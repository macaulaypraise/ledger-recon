"""Operational improvements: break lifecycle, requeue, budgeted requery, metrics, request IDs, health."""

import asyncio
import json
import logging
import time
from datetime import datetime, timedelta, timezone

from sqlalchemy import text

from app import bank_csv, db, ingestion, recon
from app.observability import JsonFormatter, request_id_var
from app.providers.base import EventKind
from app.requery import FakeProvider, TransferStatus
from tests.conftest import send

LATER = datetime.now(timezone.utc) + timedelta(days=3)


async def _rows(engine, sql, **p):
    async with engine.connect() as conn:
        return (await conn.execute(text(sql), p)).mappings().all()


async def _run(engine, settings, provider, as_of=LATER):
    return await recon.run_reconciliation(engine, settings, provider, as_of=as_of)


async def _statement(engine, body):
    async with engine.begin() as conn:
        await bank_csv.import_statement(conn, "value_date,reference,narration,amount,currency\n" + body)


async def test_open_breaks_are_tracked_once_and_cleared_when_healed(client, engine, settings, fake_provider, sim):
    await _statement(engine, "2026-11-28,ghost_1,X,10.00,NGN\n")
    first = await _run(engine, settings, fake_provider)
    second = await _run(engine, settings, fake_provider)
    rows = await _rows(engine, "SELECT * FROM recon_breaks")
    assert len(rows) == 1 and rows[0]["occurrences"] == 2 and rows[0]["resolution"] == "open"
    assert first["summary"]["lifecycle"]["new"] == 1 and second["summary"]["lifecycle"]["recurring"] == 1

    await send(client, sim.paystack_charge("ghost_1", 1_000, fee=0))  # the missing charge arrives
    third = await _run(engine, settings, fake_provider)
    rows = await _rows(engine, "SELECT resolution, resolved_at FROM recon_breaks")
    assert [r["resolution"] for r in rows] == ["cleared"] and rows[0]["resolved_at"] is not None
    assert third["summary"]["lifecycle"]["cleared"] == 1 and third["summary"]["lifecycle"]["active_after_run"] == 0


async def test_acknowledge_flow(client, engine, settings, fake_provider):
    await _statement(engine, "2026-11-28,ghost_2,X,10.00,NGN\n")
    await _run(engine, settings, fake_provider)
    listed = (await client.get("/v1/reconciliation/breaks")).json()
    assert len(listed) == 1
    bid = listed[0]["id"]
    ok = await client.post(f"/v1/reconciliation/breaks/{bid}/acknowledge", json={"note": "bank says reversal coming"})
    again = await client.post(f"/v1/reconciliation/breaks/{bid}/acknowledge", json={"note": "twice"})
    assert ok.status_code == 200 and again.status_code == 409
    await _run(engine, settings, fake_provider)  # still seen: stays acknowledged, not re-opened
    rows = await _rows(engine, "SELECT resolution, note, occurrences FROM recon_breaks")
    assert [(r["resolution"], r["note"], r["occurrences"]) for r in rows] == [
        ("acknowledged", "bank says reversal coming", 2)]
    assert (await client.get("/v1/reconciliation/breaks?resolution=open")).json() == []


async def test_auto_fix_closes_the_tracked_row_instead_of_adding_one(client, engine, settings, fake_provider, sim):
    ev = ingestion.synthetic_event("paystack", "po_late_row", EventKind.TRANSFER_FAILED, 400_000, "NGN", source="t")
    async with engine.begin() as conn:
        await ingestion.store_event(conn, ev, "{}")
    soon = datetime.now(timezone.utc) + timedelta(hours=1)
    first = await _run(engine, settings, fake_provider, as_of=soon)
    assert [(b["break_type"], b["resolution"]) for b in first["breaks"]] == [("stuck_reversal", "open")]

    await send(client, sim.paystack_charge("fund_late", 1_000_000, fee=0))
    await client.post("/v1/payouts", json={"provider": "paystack", "amount_minor": 400_000, "reference": "po_late_row"},
                      headers={"Idempotency-Key": "late-row-key"})
    await _run(engine, settings, fake_provider, as_of=soon)
    rows = await _rows(engine, "SELECT resolution, resolution_txn_id FROM recon_breaks")
    assert len(rows) == 1 and rows[0]["resolution"] == "auto_resolved" and rows[0]["resolution_txn_id"]


async def test_failed_events_can_be_requeued(client, engine, sim):
    d = sim.sign_paystack({"event": "charge.success", "data": {"id": 5, "amount": "abc", "reference": "x"}}, "bad")
    event_id = (await send(client, d)).json()["event_id"]
    assert (await client.post(f"/v1/events/{event_id}/requeue")).status_code == 200
    assert (await client.post(f"/v1/events/{event_id}/requeue")).status_code == 409  # now pending, not failed
    row = (await _rows(engine, "SELECT status, attempts FROM provider_events WHERE id = :i", i=event_id))[0]
    assert row["status"] == "pending" and row["attempts"] == 0


class SlowProvider(FakeProvider):
    def __init__(self, delay: float) -> None:
        super().__init__()
        self.delay = delay
        self.in_flight = 0
        self.max_in_flight = 0

    async def transfer_status(self, provider, reference):
        self.in_flight += 1
        self.max_in_flight = max(self.max_in_flight, self.in_flight)
        try:
            await asyncio.sleep(self.delay)
            return await super().transfer_status(provider, reference)
        finally:
            self.in_flight -= 1


async def _stuck_payouts(client, sim, n):
    await send(client, sim.paystack_charge("fund_many", 10_000_000, fee=0))
    for i in range(n):
        await client.post("/v1/payouts", json={"provider": "paystack", "amount_minor": 1_000, "reference": f"po_many_{i}"},
                          headers={"Idempotency-Key": f"many-key-{i}"})


async def test_requery_runs_concurrently_within_limit(client, engine, settings, sim):
    await _stuck_payouts(client, sim, 8)
    slow = SlowProvider(0.2)
    for i in range(8):
        slow.set_transfer("paystack", f"po_many_{i}", TransferStatus.PENDING)
    settings.requery_concurrency = 4
    started = time.perf_counter()
    result = await _run(engine, settings, slow)
    elapsed = time.perf_counter() - started
    assert slow.max_in_flight == 4 and elapsed < 1.2  # 8 x 0.2 s sequentially would be 1.6 s
    assert result["summary"]["requery"] == {"requery_checked": 8, "requery_skipped_budget": 0}


async def test_requery_budget_stops_the_run_from_hanging(client, engine, settings, sim):
    await _stuck_payouts(client, sim, 6)
    slow = SlowProvider(5.0)  # a provider that is effectively down
    settings.requery_concurrency = 2
    settings.requery_budget_seconds = 0.3
    started = time.perf_counter()
    result = await _run(engine, settings, slow)
    assert time.perf_counter() - started < 2
    assert result["summary"]["requery"]["requery_skipped_budget"] == 6
    stuck = [b for b in result["breaks"] if b["break_type"] == "stuck_payout"]
    assert len(stuck) == 6 and all(b["details"]["requery_status"] == "not_checked" for b in stuck)


async def test_metrics_endpoint(client, sim):
    await send(client, sim.paystack_charge("m_1", 1_000, fee=0))
    assert (await client.get("/metrics", headers={"X-API-Key": "wrong"})).status_code == 401
    body = (await client.get("/metrics")).text
    assert 'ledger_trial_balance_minor{currency="NGN"} 0' in body
    assert 'ledger_provider_events{status="applied"} 1' in body
    assert "ledger_webhooks_total" in body and "# TYPE ledger_http_requests_total counter" in body


async def test_request_id_is_propagated_or_generated(client):
    r = await client.get("/healthz", headers={"X-Request-ID": "abc-123-def-456"})
    assert r.headers["x-request-id"] == "abc-123-def-456"
    r2 = await client.get("/healthz", headers={"X-Request-ID": "bad id <script>"})
    assert r2.headers["x-request-id"] != "bad id <script>" and len(r2.headers["x-request-id"]) == 32


async def test_healthz_reports_pending_migrations(client, monkeypatch, tmp_path):
    assert (await client.get("/healthz")).json() == {"status": "ok"}
    import shutil

    for f in db.migration_files():
        shutil.copy(f, tmp_path / f.name)
    (tmp_path / "999_future.sql").write_text("SELECT 1;")
    monkeypatch.setattr(db, "MIGRATIONS_DIR", tmp_path)
    r = await client.get("/healthz")
    assert r.status_code == 503 and r.json()["pending"] == ["999_future.sql"]


def test_json_log_lines_carry_request_id():
    token = request_id_var.set("req-xyz-123")
    try:
        record = logging.LogRecord("t", logging.INFO, __file__, 1, "hello %s", ("world",), None)
        record.fields = {"route": "/x"}
        doc = json.loads(JsonFormatter().format(record))
    finally:
        request_id_var.reset(token)
    assert doc["msg"] == "hello world" and doc["request_id"] == "req-xyz-123" and doc["route"] == "/x"
