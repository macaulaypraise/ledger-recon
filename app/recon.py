"""Reconciliation engine: three-way match of provider events, the ledger and the bank.

A run is a point-in-time snapshot: every open problem is reported in every run
until it is fixed, and anything the engine can fix safely it fixes and reports
as `auto_resolved` with the ledger transaction that fixed it.

Checks, in order:
  1. Inbox health     stale pending/failed events -> retry; still stuck = missing_in_ledger / stuck_reversal
  2. Conflicts        events the state machine refused -> amount_mismatch / status_conflict
  3. Ledger integrity trial balance, cache drift, double bookings
  4. Payouts          pending past SLA -> requery provider; reverse ONLY on confirmed failure
  5. Bank lines       match to charges -> post settlement, or duplicate / amount_mismatch / missing_in_ledger
  6. Settlements      charges unsettled past SLA -> missing_in_bank

Auto-fixes are safe to repeat: every one of them goes through a ledger idempotency key.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from . import accounts as acc
from . import ingestion, ledger
from .config import Settings
from .ledger import credit, debit
from .providers.base import EventKind
from .requery import RequeryClient, TransferStatus

_RECON_LOCK_ID = 7_301_002
_REVERSAL_KINDS = {EventKind.TRANSFER_FAILED.value, EventKind.TRANSFER_REVERSED.value}


class ReconAlreadyRunning(RuntimeError):
    pass


@dataclass
class Break:
    break_type: str
    source: str
    provider: str | None = None
    reference: str | None = None
    expected_minor: int | None = None
    actual_minor: int | None = None
    details: dict[str, Any] = field(default_factory=dict)
    resolution: str = "open"
    resolution_txn_id: uuid.UUID | None = None
    fingerprint: str = ""


def fingerprint(b: Break) -> str:
    """Stable identity of a problem across runs: same break, same row."""
    disc = b.details.get("bank_line_id") or b.details.get("event_id") or b.details.get("kind") or ""
    raw = "|".join(str(x) for x in (b.break_type, b.source, b.provider, b.reference, disc))
    return hashlib.sha256(raw.encode()).hexdigest()[:32]


class _Collector:
    def __init__(self) -> None:
        self.breaks: list[Break] = []
        self.stats: dict[str, int] = {"requery_checked": 0, "requery_skipped_budget": 0}

    def add(self, break_type: str, source: str, *, resolved_by: Any = None, **kw: Any) -> None:
        txn_id = uuid.UUID(str(resolved_by)) if resolved_by else None
        b = Break(break_type, source, resolution="auto_resolved" if txn_id else "open", resolution_txn_id=txn_id, **kw)
        b.fingerprint = fingerprint(b)
        self.breaks.append(b)


async def run_reconciliation(
    engine: AsyncEngine,
    settings: Settings,
    requery: RequeryClient,
    *,
    as_of: datetime | None = None,
) -> dict[str, Any]:
    as_of = as_of or datetime.now(timezone.utc)
    async with engine.connect() as lock_conn:
        got = (await lock_conn.execute(text("SELECT pg_try_advisory_lock(:id)"), {"id": _RECON_LOCK_ID})).scalar()
        await lock_conn.commit()
        if not got:
            raise ReconAlreadyRunning("another reconciliation run is in progress")
        try:
            return await _run(engine, settings, requery, as_of)
        finally:
            await lock_conn.execute(text("SELECT pg_advisory_unlock(:id)"), {"id": _RECON_LOCK_ID})
            await lock_conn.commit()


async def _run(engine: AsyncEngine, settings: Settings, requery: RequeryClient, as_of: datetime) -> dict[str, Any]:
    async with engine.begin() as conn:
        run_id = (await conn.execute(text("INSERT INTO recon_runs (as_of) VALUES (:a) RETURNING id"),
                                     {"a": as_of})).scalar()
    c = _Collector()

    await _check_inbox(engine, c, as_of - timedelta(minutes=settings.pending_event_grace_minutes))
    await _check_conflicts(engine, c)
    integrity = await _check_ledger(engine, c)
    await _check_payouts(engine, c, requery, as_of - timedelta(hours=settings.payout_sla_hours), settings)
    exception_refs = await _match_bank_lines(engine, c)
    await _check_unsettled(engine, c, as_of - timedelta(hours=settings.settlement_sla_hours), exception_refs)

    async with engine.begin() as conn:
        lifecycle = await _persist(conn, run_id, c.breaks)
        summary = await _summarise(conn, c, integrity, as_of, lifecycle)
        await conn.execute(text("UPDATE recon_runs SET finished_at = now(), summary = CAST(:s AS jsonb) WHERE id = :id"),
                           {"s": json.dumps(summary, default=str), "id": run_id})
    return {"run_id": run_id, "as_of": as_of, "summary": summary, "breaks": [asdict(b) for b in c.breaks]}


async def _persist(conn, run_id: uuid.UUID, breaks: list[Break]) -> dict[str, int]:
    """Upsert this run's findings into the break lifecycle; clear what is no longer seen."""
    counts = {"new": 0, "recurring": 0, "auto_resolved": 0, "cleared": 0}
    for b in breaks:
        params = {**asdict(b), "run": run_id, "details": json.dumps(b.details, default=str)}
        if b.resolution == "auto_resolved":
            # If this problem was being tracked as open, close that row; otherwise record the fix.
            closed = (await conn.execute(text(
                "UPDATE recon_breaks SET resolution = 'auto_resolved', resolution_txn_id = :resolution_txn_id,"
                " last_seen_run_id = :run, resolved_at = now(), updated_at = now(), details = CAST(:details AS jsonb)"
                " WHERE fingerprint = :fingerprint AND resolution IN ('open', 'acknowledged') RETURNING id"),
                params)).scalar()
            if closed is None:
                await conn.execute(text(
                    "INSERT INTO recon_breaks (first_seen_run_id, last_seen_run_id, fingerprint, break_type, source,"
                    " provider, reference, expected_minor, actual_minor, details, resolution, resolution_txn_id,"
                    " resolved_at) VALUES (:run, :run, :fingerprint, :break_type, :source, :provider, :reference,"
                    " :expected_minor, :actual_minor, CAST(:details AS jsonb), 'auto_resolved', :resolution_txn_id,"
                    " now())"), params)
            counts["auto_resolved"] += 1
            continue
        inserted = (await conn.execute(text(
            "INSERT INTO recon_breaks (first_seen_run_id, last_seen_run_id, fingerprint, break_type, source, provider,"
            " reference, expected_minor, actual_minor, details, resolution)"
            " VALUES (:run, :run, :fingerprint, :break_type, :source, :provider, :reference, :expected_minor,"
            " :actual_minor, CAST(:details AS jsonb), 'open')"
            " ON CONFLICT (fingerprint) WHERE resolution IN ('open', 'acknowledged') DO UPDATE SET"
            "   last_seen_run_id = EXCLUDED.last_seen_run_id, occurrences = recon_breaks.occurrences + 1,"
            "   details = EXCLUDED.details, expected_minor = EXCLUDED.expected_minor,"
            "   actual_minor = EXCLUDED.actual_minor, updated_at = now()"
            " RETURNING (xmax = 0) AS inserted"), params)).scalar()
        counts["new" if inserted else "recurring"] += 1
    counts["cleared"] = len((await conn.execute(text(
        "UPDATE recon_breaks SET resolution = 'cleared', resolved_at = now(), updated_at = now()"
        " WHERE resolution IN ('open', 'acknowledged') AND last_seen_run_id <> :run RETURNING id"),
        {"run": run_id})).all())
    return counts


async def list_breaks(engine: AsyncEngine, *, resolution: str = "active", break_type: str | None = None,
                      limit: int = 200) -> list[dict[str, Any]]:
    async with engine.connect() as conn:
        rows = (await conn.execute(text(
            "SELECT * FROM recon_breaks WHERE"
            " (CAST(:res AS text) = 'all'"
            "  OR (CAST(:res AS text) = 'active' AND resolution IN ('open', 'acknowledged'))"
            "  OR resolution = CAST(:res AS text))"
            " AND (CAST(:bt AS text) IS NULL OR break_type = :bt) ORDER BY id DESC LIMIT :lim"),
            {"res": resolution, "bt": break_type, "lim": limit})).mappings().all()
    return [dict(r) for r in rows]


async def acknowledge_break(engine: AsyncEngine, break_id: int, note: str) -> bool:
    async with engine.begin() as conn:
        updated = (await conn.execute(text(
            "UPDATE recon_breaks SET resolution = 'acknowledged', note = :note, updated_at = now()"
            " WHERE id = :id AND resolution = 'open' RETURNING id"), {"id": break_id, "note": note})).scalar()
    return updated is not None


# --------------------------------------------------------------------------- 1. inbox


async def _event(engine: AsyncEngine, event_id: int) -> dict[str, Any]:
    async with engine.connect() as conn:
        return dict((await conn.execute(
            text("SELECT id, provider, kind, reference, amount_minor, status, result, last_error, attempts"
                 " FROM provider_events WHERE id = :id"), {"id": event_id})).mappings().one())


async def _check_inbox(engine: AsyncEngine, c: _Collector, stale_before: datetime) -> None:
    async with engine.connect() as conn:
        ids = (await conn.execute(
            text("SELECT id FROM provider_events WHERE status = 'pending' AND received_at <= :t ORDER BY id"),
            {"t": stale_before})).scalars().all()

    # Retry in passes so chains (refund waiting on its charge) resolve in one run.
    remaining = list(ids)
    for _ in range(5):
        progressed = False
        for event_id in list(remaining):
            if await ingestion.apply_event(engine, event_id, wait=True) not in (None, "pending"):
                remaining.remove(event_id)
                progressed = True
        if not progressed:
            break

    for event_id in ids:
        ev = await _event(engine, event_id)
        is_reversal = ev["kind"] in _REVERSAL_KINDS
        kw = {"provider": ev["provider"], "reference": ev["reference"], "actual_minor": ev["amount_minor"]}
        if ev["status"] == "applied":
            c.add("stuck_reversal" if is_reversal else "missing_in_ledger", "provider",
                  resolved_by=(ev["result"] or {}).get("txn_id"),
                  details={"event_id": event_id, "fix": "applied stale event", "attempts": ev["attempts"]}, **kw)
        elif ev["status"] == "pending":
            c.add("stuck_reversal" if is_reversal else "missing_in_ledger", "provider",
                  details={"event_id": event_id, "last_error": ev["last_error"], "attempts": ev["attempts"]}, **kw)

    async with engine.connect() as conn:
        failed = (await conn.execute(text(
            "SELECT id, provider, kind, reference, amount_minor, last_error, event_type FROM provider_events"
            " WHERE status = 'failed'"))).mappings().all()
    for ev in failed:
        c.add("stuck_reversal" if ev["kind"] in _REVERSAL_KINDS else "missing_in_ledger", "provider",
              provider=ev["provider"], reference=ev["reference"], actual_minor=ev["amount_minor"],
              details={"event_id": ev["id"], "event_type": ev["event_type"], "last_error": ev["last_error"],
                       "action": "inspect payload; fix and re-queue"})


# --------------------------------------------------------------------------- 2. conflicts

_AMOUNT_REASONS = {"amount_mismatch", "over_refund", "unsupported_currency", "invalid_amount"}


async def _check_conflicts(engine: AsyncEngine, c: _Collector) -> None:
    async with engine.connect() as conn:
        rows = (await conn.execute(text(
            "SELECT id, provider, event_type, reference, amount_minor, result FROM provider_events"
            " WHERE status = 'conflict' ORDER BY id"))).mappings().all()
    for ev in rows:
        result = ev["result"] or {}
        reason = result.get("reason")
        c.add("amount_mismatch" if reason in _AMOUNT_REASONS else "status_conflict", "provider",
              provider=ev["provider"], reference=ev["reference"],
              expected_minor=result.get("ledger_amount"), actual_minor=ev["amount_minor"],
              details={"event_id": ev["id"], "event_type": ev["event_type"], **result})


# --------------------------------------------------------------------------- 3. ledger


async def _check_ledger(engine: AsyncEngine, c: _Collector) -> dict[str, Any]:
    async with engine.connect() as conn:
        report = await ledger.integrity_report(conn)
        doubles = (await conn.execute(text(
            "SELECT kind, external_ref, count(*) AS n FROM transactions"
            " WHERE kind IN ('charge', 'payout_initiation', 'payout_success', 'payout_return')"
            " GROUP BY kind, external_ref HAVING count(*) > 1"))).mappings().all()
        charge_drift = (await conn.execute(text(
            "SELECT c.provider, c.reference, c.amount_minor, -e.amount AS booked"
            " FROM charges c JOIN entries e ON e.transaction_id = c.ledger_txn_id"
            " JOIN accounts a ON a.id = e.account_id AND a.code = :funds"
            " WHERE -e.amount <> c.amount_minor"), {"funds": acc.CUSTOMER_FUNDS})).mappings().all()

    if not report["balanced"] or report["balance_drift"] or report["unbalanced_transactions"]:
        c.add("ledger_integrity", "ledger", details=report)
    for d in doubles:
        c.add("duplicate", "ledger", reference=d["external_ref"],
              details={"kind": d["kind"], "count": d["n"], "action": "investigate: idempotency bypassed"})
    for d in charge_drift:
        c.add("amount_mismatch", "ledger", provider=d["provider"], reference=d["reference"],
              expected_minor=d["amount_minor"], actual_minor=d["booked"])
    return report


# --------------------------------------------------------------------------- 4. payouts

_REQUERY_KIND = {
    TransferStatus.SUCCEEDED: EventKind.TRANSFER_SUCCEEDED,
    TransferStatus.FAILED: EventKind.TRANSFER_FAILED,
    TransferStatus.REVERSED: EventKind.TRANSFER_REVERSED,
}


async def _requery_all(rows: list[Any], requery: RequeryClient, settings: Settings) -> list[TransferStatus | None]:
    """Ask the provider about every stuck payout with bounded concurrency and a total time budget.
    None = not checked this run (budget spent); it is retried on the next run."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + settings.requery_budget_seconds
    sem = asyncio.Semaphore(max(1, settings.requery_concurrency))

    async def ask(p: Any) -> TransferStatus | None:
        async with sem:
            remaining = deadline - loop.time()
            if remaining <= 0:
                return None
            try:
                return await asyncio.wait_for(requery.transfer_status(p["provider"], p["reference"]), remaining)
            except TimeoutError:
                return None
            except Exception:  # noqa: BLE001 - a broken client must not abort the whole run
                return TransferStatus.UNKNOWN

    return await asyncio.gather(*(ask(p) for p in rows))


async def _check_payouts(engine: AsyncEngine, c: _Collector, requery: RequeryClient, sla_cutoff: datetime,
                         settings: Settings) -> None:
    async with engine.connect() as conn:
        rows = (await conn.execute(text(
            "SELECT provider, reference, amount_minor, currency, created_at FROM payouts"
            " WHERE status = 'pending' AND created_at <= :t ORDER BY created_at"), {"t": sla_cutoff})).mappings().all()

    statuses = await _requery_all(list(rows), requery, settings)
    for p, status in zip(rows, statuses, strict=True):
        base = {"provider": p["provider"], "reference": p["reference"], "expected_minor": p["amount_minor"]}
        if status is None:
            c.stats["requery_skipped_budget"] += 1
            c.add("stuck_payout", "ledger", details={
                "requery_status": "not_checked", "created_at": p["created_at"],
                "action": "requery budget exhausted this run; it will be checked on the next run"}, **base)
            continue
        c.stats["requery_checked"] += 1
        kind = _REQUERY_KIND.get(status)
        if kind is None:
            c.add("stuck_payout", "ledger", details={
                "requery_status": status.value, "created_at": p["created_at"],
                "action": "escalate to provider; do not auto-reverse an unconfirmed transfer"}, **base)
            continue

        ev = ingestion.synthetic_event(p["provider"], p["reference"], kind, p["amount_minor"],
                                       p["currency"].strip(), source="requery")
        async with engine.begin() as conn:
            stored = await ingestion.store_event(conn, ev, json.dumps({"source": "requery", "status": status.value}))
        await ingestion.apply_event(engine, stored.event_id, wait=True)
        applied = await _event(engine, stored.event_id)
        txn_id = (applied["result"] or {}).get("txn_id") if applied["status"] == "applied" else None
        btype = "missing_in_ledger" if status is TransferStatus.SUCCEEDED else "stuck_reversal"
        c.add(btype, "provider", resolved_by=txn_id, details={
            "requery_status": status.value, "event_id": stored.event_id, "event_status": applied["status"],
            "fix": "lost webhook recovered by requery" if txn_id else applied["last_error"]}, **base)


# --------------------------------------------------------------------------- 5. bank


async def _match_bank_lines(engine: AsyncEngine, c: _Collector) -> set[str]:
    async with engine.connect() as conn:
        line_ids = (await conn.execute(text(
            "SELECT id FROM bank_statement_lines WHERE match_status IN ('unmatched', 'exception') ORDER BY id"
        ))).scalars().all()

    exception_refs: set[str] = set()
    for line_id in line_ids:
        async with engine.begin() as conn:
            line = (await conn.execute(text(
                "SELECT id, statement_id, line_no, value_date, reference, narration, amount_minor, currency"
                " FROM bank_statement_lines WHERE id = :id FOR UPDATE SKIP LOCKED"), {"id": line_id})).mappings().first()
            if line is None:
                continue
            outcome = await _match_one(conn, dict(line))
            await conn.execute(text(
                "UPDATE bank_statement_lines SET match_status = :s, matched_txn_id = :t WHERE id = :id"),
                {"s": outcome["status"], "t": outcome.get("txn_id"), "id": line_id})
        if outcome["status"] == "exception":
            exception_refs.add(line["reference"])
            c.add(outcome["break_type"], "bank", reference=line["reference"] or None,
                  expected_minor=outcome.get("expected"), actual_minor=line["amount_minor"],
                  provider=outcome.get("provider"),
                  details={"bank_line_id": line_id, "line_no": line["line_no"], "value_date": line["value_date"],
                           "narration": line["narration"], **outcome.get("details", {})})
    return exception_refs


async def _match_one(conn, line: dict[str, Any]) -> dict[str, Any]:
    if line["amount_minor"] < 0:
        return {"status": "exception", "break_type": "missing_in_ledger",
                "details": {"reason": "bank debit with no ledger counterpart (bank charge? reversal?)"}}
    if line["currency"].strip() != acc.LEDGER_CURRENCY:
        return {"status": "exception", "break_type": "amount_mismatch", "details": {"reason": "currency"}}

    charges = (await conn.execute(text(
        "SELECT id, provider, reference, amount_minor, fee_minor, settlement_txn_id FROM charges"
        " WHERE reference = :r FOR UPDATE"), {"r": line["reference"]})).mappings().all()
    if not charges:
        return {"status": "exception", "break_type": "missing_in_ledger",
                "details": {"reason": "bank credit with no booked charge; requery provider for the charge"}}
    if len(charges) > 1:
        return {"status": "exception", "break_type": "duplicate",
                "details": {"reason": "reference matches charges at more than one provider"}}

    ch = charges[0]
    expected = ch["amount_minor"] - ch["fee_minor"]
    if ch["settlement_txn_id"] is not None:
        return {"status": "exception", "break_type": "duplicate", "provider": ch["provider"], "expected": expected,
                "details": {"reason": "charge already settled by an earlier bank line",
                            "settlement_txn_id": ch["settlement_txn_id"]}}
    if line["amount_minor"] != expected:
        return {"status": "exception", "break_type": "amount_mismatch", "provider": ch["provider"], "expected": expected,
                "details": {"gross": ch["amount_minor"], "fee": ch["fee_minor"]}}

    txn = await ledger.post_transaction(
        conn,
        idempotency_key=f"settlement:bankline:{line['id']}",
        kind="settlement",
        legs=[debit(acc.BANK, expected), credit(acc.clearing(ch["provider"]), expected)],
        description=f"{ch['provider']} settlement for {ch['reference']}",
        external_ref=f"{ch['provider']}:{ch['reference']}",
        metadata={"bank_line_id": line["id"], "statement_id": str(line["statement_id"])},
    )
    await conn.execute(text("UPDATE charges SET settlement_txn_id = :t WHERE id = :id"), {"t": txn.id, "id": ch["id"]})
    return {"status": "matched", "txn_id": txn.id}


# --------------------------------------------------------------------------- 6. settlement SLA


async def _check_unsettled(engine: AsyncEngine, c: _Collector, cutoff: datetime, exception_refs: set[str]) -> None:
    async with engine.connect() as conn:
        rows = (await conn.execute(text(
            "SELECT provider, reference, amount_minor, fee_minor, paid_at FROM charges"
            " WHERE settlement_txn_id IS NULL AND paid_at <= :t AND refunded_minor < amount_minor"
            " ORDER BY paid_at"), {"t": cutoff})).mappings().all()
    for ch in rows:
        if ch["reference"] in exception_refs:
            continue  # already reported against its bank line
        c.add("missing_in_bank", "bank", provider=ch["provider"], reference=ch["reference"],
              expected_minor=ch["amount_minor"] - ch["fee_minor"],
              details={"paid_at": ch["paid_at"], "action": "chase provider settlement report"})


# --------------------------------------------------------------------------- summary


async def _summarise(conn, c: _Collector, integrity: dict[str, Any], as_of: datetime,
                     lifecycle: dict[str, int]) -> dict[str, Any]:
    by_type: dict[str, dict[str, int]] = {}
    for b in c.breaks:
        slot = by_type.setdefault(b.break_type, {"open": 0, "auto_resolved": 0})
        slot[b.resolution] += 1
    events = dict((await conn.execute(text(
        "SELECT status, count(*) FROM provider_events GROUP BY status"))).all())
    dup_deliveries = (await conn.execute(text(
        "SELECT COALESCE(sum(duplicate_deliveries), 0) FROM provider_events"))).scalar()
    dup_business = (await conn.execute(text(
        "SELECT count(*) FROM provider_events WHERE result->>'reason' = 'duplicate_business_event'"))).scalar()
    bank = dict((await conn.execute(text(
        "SELECT match_status, count(*) FROM bank_statement_lines GROUP BY match_status"))).all())
    active = (await conn.execute(text(
        "SELECT count(*) FROM recon_breaks WHERE resolution IN ('open', 'acknowledged')"))).scalar()
    return {
        "as_of": as_of.isoformat(),
        "breaks_total": len(c.breaks),
        "open": sum(b.resolution == "open" for b in c.breaks),
        "auto_resolved": sum(b.resolution == "auto_resolved" for b in c.breaks),
        "by_type": by_type,
        "events_by_status": events,
        "duplicates_absorbed": {"identical_deliveries": int(dup_deliveries), "same_business_event": int(dup_business)},
        "bank_lines": bank,
        "trial_balance": integrity["trial_balance"],
        "ledger_balanced": integrity["balanced"] and not integrity["balance_drift"],
        "lifecycle": {**lifecycle, "active_after_run": int(active)},
        "requery": c.stats,
    }
