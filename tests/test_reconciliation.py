import asyncio
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import text

from app import bank_csv, ingestion, ledger, recon
from app.providers.base import EventKind
from app.requery import TransferStatus
from app.simulator import paystack_fee
from tests.conftest import send

LATER = datetime.now(timezone.utc) + timedelta(days=3)  # every SLA has elapsed


def csv(*rows):
    return "value_date,reference,narration,amount,currency\n" + "\n".join(
        f"2026-11-28,{ref},PSTK SETTLEMENT {ref},{amount},NGN" for ref, amount in rows) + "\n"


def naira(kobo):
    return f"{kobo / 100:.2f}"


async def run(engine, settings, fake_provider, as_of=LATER):
    return await recon.run_reconciliation(engine, settings, fake_provider, as_of=as_of)


def types(result, resolution=None):
    return sorted(b["break_type"] for b in result["breaks"] if resolution is None or b["resolution"] == resolution)


async def upload(engine, content, name="stmt.csv"):
    async with engine.begin() as conn:
        return await bank_csv.import_statement(conn, content, filename=name)


async def bal(engine, code):
    async with engine.connect() as conn:
        return await ledger.account_balance(conn, code)


async def test_clean_settlement_matches_and_moves_cash_to_bank(client, engine, settings, fake_provider, sim):
    await send(client, sim.paystack_charge("s_1", 1_000_000))
    net = 1_000_000 - paystack_fee(1_000_000)
    await upload(engine, csv(("s_1", naira(net))))
    result = await run(engine, settings, fake_provider)
    assert result["breaks"] == []
    assert await bal(engine, "assets:bank:settlement") == net
    assert await bal(engine, "assets:paystack:clearing") == 0
    assert result["summary"]["ledger_balanced"]


async def test_bank_breaks_are_classified(client, engine, settings, fake_provider, sim):
    for ref in ("b_ok", "b_wrong", "b_dup", "b_missing"):
        await send(client, sim.paystack_charge(ref, 500_000, fee=0))
    content = csv(("b_ok", "5000.00"), ("b_wrong", "4999.00"), ("b_dup", "5000.00"), ("b_dup", "5000.00"),
                  ("b_ghost", "1234.00")) + "2026-11-28,,BANK SMS CHARGE,-4.00,NGN\n"
    first = await upload(engine, content)
    again = await upload(engine, content)
    assert first.imported and not again.imported  # byte-identical re-upload is a no-op

    result = await run(engine, settings, fake_provider)
    assert types(result) == ["amount_mismatch", "duplicate", "missing_in_bank", "missing_in_ledger", "missing_in_ledger"]
    by_ref = {b["reference"]: b for b in result["breaks"]}
    assert by_ref["b_wrong"]["expected_minor"] == 500_000 and by_ref["b_wrong"]["actual_minor"] == 499_900
    assert by_ref["b_missing"]["break_type"] == "missing_in_bank"
    assert all(b["resolution"] == "open" for b in result["breaks"])
    assert await bal(engine, "assets:bank:settlement") == 1_000_000  # b_ok + first b_dup only


async def test_bank_credit_before_charge_heals_on_next_run(client, engine, settings, fake_provider, sim):
    await upload(engine, csv(("early_1", "1000.00")))
    first = await run(engine, settings, fake_provider)
    assert types(first) == ["missing_in_ledger"]
    await send(client, sim.paystack_charge("early_1", 100_000, fee=0))
    second = await run(engine, settings, fake_provider)
    assert second["breaks"] == []


async def _payout(client, sim, ref):
    await send(client, sim.paystack_charge(f"fund_{ref}", 1_000_000, fee=0))
    r = await client.post("/v1/payouts", json={"provider": "paystack", "amount_minor": 400_000, "reference": ref},
                          headers={"Idempotency-Key": f"key-{ref}"})
    assert r.status_code == 201


@pytest.mark.parametrize(
    "truth, expected_type, resolution, final_status, funds",
    [
        (TransferStatus.FAILED, "stuck_reversal", "auto_resolved", "failed", -1_000_000),
        (TransferStatus.REVERSED, "stuck_reversal", "auto_resolved", "reversed", -1_000_000),
        (TransferStatus.SUCCEEDED, "missing_in_ledger", "auto_resolved", "succeeded", -600_000),
        (TransferStatus.PENDING, "stuck_payout", "open", "pending", -600_000),
        (TransferStatus.UNKNOWN, "stuck_payout", "open", "pending", -600_000),
    ],
)
async def test_stuck_payout_requery(client, engine, settings, fake_provider, sim,
                                    truth, expected_type, resolution, final_status, funds):
    await _payout(client, sim, "po_stuck")
    fake_provider.set_transfer("paystack", "po_stuck", truth)
    result = await run(engine, settings, fake_provider)
    payout_breaks = [b for b in result["breaks"] if b["reference"] == "po_stuck"]
    assert [(b["break_type"], b["resolution"]) for b in payout_breaks] == [(expected_type, resolution)]
    assert (await client.get("/v1/payouts/paystack/po_stuck")).json()["status"] == final_status
    assert await bal(engine, "liabilities:customer_funds") == funds


async def test_payout_inside_sla_is_not_requeried(client, engine, settings, fake_provider, sim):
    await _payout(client, sim, "po_fresh")
    await run(engine, settings, fake_provider, as_of=datetime.now(timezone.utc))
    assert fake_provider.calls == []


async def test_stale_unapplied_failure_event_becomes_auto_resolved_stuck_reversal(client, engine, settings,
                                                                                    fake_provider, sim):
    await _payout(client, sim, "po_inbox")
    ev = ingestion.synthetic_event("paystack", "po_inbox", EventKind.TRANSFER_FAILED, 400_000, "NGN", source="test")
    async with engine.begin() as conn:  # stored but never applied: the worker "crashed"
        await ingestion.store_event(conn, ev, "{}")
    result = await run(engine, settings, fake_provider, as_of=datetime.now(timezone.utc) + timedelta(hours=1))
    assert [(b["break_type"], b["resolution"]) for b in result["breaks"]] == [("stuck_reversal", "auto_resolved")]
    assert result["breaks"][0]["resolution_txn_id"] is not None
    assert await bal(engine, "liabilities:customer_funds") == -1_000_000


async def test_conflicts_surface_as_breaks(client, engine, settings, fake_provider, sim):
    await send(client, sim.paystack_charge("c_1", 100_000, fee=0))
    await send(client, sim.paystack_charge("c_1", 100_500, fee=0, resource_id=123))
    await upload(engine, csv(("c_1", "1000.00")))
    result = await run(engine, settings, fake_provider)
    assert types(result) == ["amount_mismatch"]
    assert result["breaks"][0]["source"] == "provider"


async def test_rerun_is_idempotent(client, engine, settings, fake_provider, sim):
    await send(client, sim.paystack_charge("r_1", 200_000, fee=0))
    await upload(engine, csv(("r_1", "2000.00"), ("r_ghost", "10.00")))
    await _payout(client, sim, "po_rerun")
    fake_provider.set_transfer("paystack", "po_rerun", TransferStatus.FAILED)
    first = await run(engine, settings, fake_provider)
    second = await run(engine, settings, fake_provider)
    # fund_po_rerun has no bank line (missing_in_bank); r_ghost has no charge (missing_in_ledger)
    assert types(first) == ["missing_in_bank", "missing_in_ledger", "stuck_reversal"]
    assert types(second) == ["missing_in_bank", "missing_in_ledger"]  # open ones re-reported; the fixed one is gone
    async with engine.connect() as conn:
        n = (await conn.execute(text("SELECT count(*) FROM transactions WHERE kind IN ('settlement','payout_reversal')"))).scalar()
    assert n == 2


async def test_only_one_run_at_a_time(engine, settings, fake_provider):
    results = await asyncio.gather(*(run(engine, settings, fake_provider) for _ in range(3)), return_exceptions=True)
    assert sum(isinstance(r, recon.ReconAlreadyRunning) for r in results) >= 1
    assert sum(isinstance(r, dict) for r in results) >= 1
