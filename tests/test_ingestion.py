import asyncio

from sqlalchemy import text

from app import ingestion, ledger
from app.simulator import paystack_fee
from tests.conftest import send

FUNDS = "liabilities:customer_funds"
PS_CLEARING = "assets:paystack:clearing"
FW_CLEARING = "assets:flutterwave:clearing"
FEES = "expenses:provider_fees"
IN_FLIGHT = "liabilities:payouts_in_flight"


async def bal(engine, code):
    async with engine.connect() as conn:
        return await ledger.account_balance(conn, code)


async def count(engine, sql, **params):
    async with engine.connect() as conn:
        return (await conn.execute(text(sql), params)).scalar()


async def test_paystack_charge_posts_gross_net_and_fee(client, engine, sim):
    r = await send(client, sim.paystack_charge("ref_A", 500_000))
    assert r.status_code == 200 and r.json()["status"] == "applied"
    fee = paystack_fee(500_000)
    assert await bal(engine, FUNDS) == -500_000
    assert await bal(engine, PS_CLEARING) == 500_000 - fee
    assert await bal(engine, FEES) == fee


async def test_identical_redelivery_is_absorbed_by_inbox(client, engine, sim):
    d = sim.paystack_charge("ref_B", 100_000)
    first, second = await send(client, d), await send(client, d)
    assert not first.json()["duplicate"] and second.json()["duplicate"]
    assert second.json()["status"] == "applied"  # reports the original's real status
    assert await count(engine, "SELECT count(*) FROM transactions WHERE kind='charge'") == 1
    assert await count(engine, "SELECT duplicate_deliveries FROM provider_events") == 1


async def test_concurrent_duplicate_deliveries_post_once(client, engine, sim):
    d = sim.paystack_charge("ref_C", 250_000)
    results = await asyncio.gather(*(send(client, d) for _ in range(20)))
    assert all(r.status_code == 200 for r in results)
    assert await count(engine, "SELECT count(*) FROM transactions WHERE kind='charge'") == 1
    assert await bal(engine, FUNDS) == -250_000


async def test_bad_signature_is_rejected_and_not_stored(client, engine, sim):
    d = sim.paystack_charge("ref_D", 100_000)
    tampered = d.body.replace(b"100000", b"900000")
    r = await client.post(d.path, content=tampered, headers=d.headers)
    assert r.status_code == 401
    assert await count(engine, "SELECT count(*) FROM provider_events") == 0


async def test_same_charge_under_two_webhook_ids_is_booked_once(client, engine, sim):
    a = sim.flutterwave_charge("fw_ref_1", 300_000, webhook_id="wbk_one", charge_id="chg_x")
    b = sim.flutterwave_charge("fw_ref_1", 300_000, webhook_id="wbk_two", charge_id="chg_x")
    assert (await send(client, a)).json()["status"] == "applied"
    assert (await send(client, b)).json()["status"] == "ignored"
    assert await bal(engine, FUNDS) == -300_000
    assert await bal(engine, FW_CLEARING) == 300_000 - 300_000 * 14 // 1000


async def test_conflicting_amount_for_same_reference_is_flagged_not_booked(client, engine, sim):
    await send(client, sim.paystack_charge("ref_E", 100_000))
    r = await send(client, sim.paystack_charge("ref_E", 120_000))
    assert r.json()["status"] == "conflict"
    assert await bal(engine, FUNDS) == -100_000


async def test_refund_before_charge_waits_then_applies(client, engine, sim):
    r = await send(client, sim.paystack_refund("ref_F", 40_000))
    assert r.json()["status"] == "pending"
    await send(client, sim.paystack_charge("ref_F", 100_000))
    await ingestion.drain(engine)
    assert await bal(engine, FUNDS) == -60_000
    assert await count(engine, "SELECT refunded_minor FROM charges WHERE reference='ref_F'") == 40_000


async def test_over_refund_is_a_conflict(client, engine, sim):
    await send(client, sim.paystack_charge("ref_G", 100_000))
    assert (await send(client, sim.paystack_refund("ref_G", 70_000))).json()["status"] == "applied"
    assert (await send(client, sim.paystack_refund("ref_G", 40_000))).json()["status"] == "conflict"
    assert await bal(engine, FUNDS) == -30_000


async def test_signed_but_unparseable_body_is_kept_for_humans(client, engine, sim):
    d = sim.sign_paystack({"event": "charge.success", "data": {"id": 5, "amount": "abc", "reference": "x"}}, "bad")
    r = await send(client, d)
    assert r.status_code == 200 and r.json()["status"] == "failed"


async def _fund(client, sim, ref="fund_1", amount=2_000_000):
    await send(client, sim.paystack_charge(ref, amount, fee=0))


async def test_payout_lifecycle_success_then_reversal(client, engine, sim):
    await _fund(client, sim)
    body = {"provider": "paystack", "amount_minor": 500_000, "reference": "po_life_1"}
    created = await client.post("/v1/payouts", json=body, headers={"Idempotency-Key": "payout-key-1"})
    replay = await client.post("/v1/payouts", json=body, headers={"Idempotency-Key": "payout-key-1"})
    assert created.status_code == 201 and replay.status_code == 200
    assert replay.headers["Idempotent-Replayed"] == "true"
    assert await bal(engine, IN_FLIGHT) == -500_000

    await send(client, sim.paystack_transfer("transfer.success", "po_life_1", 500_000, 77))
    assert await bal(engine, IN_FLIGHT) == 0
    await send(client, sim.paystack_transfer("transfer.reversed", "po_life_1", 500_000, 77))
    assert (await client.get("/v1/payouts/paystack/po_life_1")).json()["status"] == "reversed"
    assert await bal(engine, FUNDS) == -2_000_000  # customer made whole
    assert await bal(engine, PS_CLEARING) == 2_000_000


async def test_reversed_before_success_refunds_once_and_late_success_is_a_conflict(client, engine, sim):
    await _fund(client, sim)
    await client.post("/v1/payouts", json={"provider": "paystack", "amount_minor": 300_000, "reference": "po_ooo_1"},
                      headers={"Idempotency-Key": "payout-key-2"})
    assert (await send(client, sim.paystack_transfer("transfer.reversed", "po_ooo_1", 300_000, 88))).json()["status"] == "applied"
    late = await send(client, sim.paystack_transfer("transfer.success", "po_ooo_1", 300_000, 88))
    assert late.json()["status"] == "conflict"
    assert await bal(engine, FUNDS) == -2_000_000
    assert await bal(engine, IN_FLIGHT) == 0


async def test_transfer_webhook_before_payout_row_is_retried(client, engine, sim):
    await _fund(client, sim)
    early = await send(client, sim.paystack_transfer("transfer.failed", "po_early_1", 100_000, 99))
    assert early.json()["status"] == "pending"
    await client.post("/v1/payouts", json={"provider": "paystack", "amount_minor": 100_000, "reference": "po_early_1"},
                      headers={"Idempotency-Key": "payout-key-3"})
    await ingestion.drain(engine)
    assert (await client.get("/v1/payouts/paystack/po_early_1")).json()["status"] == "failed"
    assert await bal(engine, FUNDS) == -2_000_000


async def test_payout_without_funds_is_rejected(client, engine):
    r = await client.post("/v1/payouts", json={"provider": "paystack", "amount_minor": 1},
                          headers={"Idempotency-Key": "payout-key-4"})
    assert r.status_code == 422 and r.json()["error"] == "insufficient_funds"


async def test_admin_api_requires_key(client):
    r = await client.get("/v1/accounts", headers={"X-API-Key": "nope"})
    assert r.status_code == 401
