import asyncio
import random
import uuid

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from app import ledger
from app.ledger import Leg, credit, debit

CAPITAL = "equity:capital"
BANK = "assets:bank:settlement"
FUNDS = "liabilities:customer_funds"
CLEARING = "assets:paystack:clearing"
SUSPENSE = "liabilities:suspense"


async def post(engine, key, legs, **kw):
    async with engine.begin() as conn:
        return await ledger.post_transaction(conn, idempotency_key=key, kind=kw.pop("kind", "test"), legs=legs, **kw)


async def balance(engine, code):
    async with engine.connect() as conn:
        return await ledger.account_balance(conn, code)


async def test_balanced_posting_updates_balances_and_trial_balance(engine):
    txn = await post(engine, "k1", [debit(BANK, 500_000), credit(CAPITAL, 500_000)])
    assert len(txn.entries) == 2 and not txn.replayed
    assert await balance(engine, BANK) == 500_000
    assert await balance(engine, CAPITAL) == -500_000
    async with engine.connect() as conn:
        report = await ledger.integrity_report(conn)
    assert report["balanced"] and report["trial_balance"] == {"NGN": 0}
    assert report["balance_drift"] == [] and report["unbalanced_transactions"] == []


async def test_app_rejects_unbalanced_and_malformed_legs(engine):
    with pytest.raises(ledger.LedgerValidationError):
        await post(engine, "u1", [debit(BANK, 100), credit(CAPITAL, 99)])
    with pytest.raises(ledger.LedgerValidationError):
        await post(engine, "u2", [debit(BANK, 100)])
    with pytest.raises(ledger.LedgerValidationError):
        await post(engine, "u3", [Leg(BANK, 100), Leg(BANK, -100)])
    with pytest.raises(ledger.LedgerValidationError):
        await post(engine, "u4", [Leg(BANK, 1.5), Leg(CAPITAL, -1.5)])  # type: ignore[arg-type]
    with pytest.raises(ledger.LedgerValidationError):
        await post(engine, "u6", [Leg(BANK, 10**15 + 1), Leg(CAPITAL, -(10**15 + 1))])
    for helper in (debit, credit):  # sign mistakes are errors, never silently abs()-ed
        for bad in (0, -5, 1.0, True):
            with pytest.raises(ledger.LedgerValidationError):
                helper(BANK, bad)
    with pytest.raises(ledger.AccountNotFound):
        await post(engine, "u5", [debit("assets:nope", 1), credit(CAPITAL, 1)])


async def _account_id(conn, code):
    return (await conn.execute(text("SELECT id FROM accounts WHERE code=:c"), {"c": code})).scalar()


async def test_database_rejects_unbalanced_transaction_even_without_the_app(engine):
    with pytest.raises(DBAPIError, match="unbalanced"):
        async with engine.begin() as conn:
            tid = (await conn.execute(text(
                "INSERT INTO transactions (idempotency_key, request_hash, kind) VALUES ('raw1','x','raw') RETURNING id"
            ))).scalar()
            for code, amt in ((BANK, 100), (CAPITAL, -90)):
                await conn.execute(
                    text("INSERT INTO entries (transaction_id, account_id, currency, amount) VALUES (:t, :a, 'NGN', :m)"),
                    {"t": tid, "a": await _account_id(conn, code), "m": amt},
                )
    assert await balance(engine, BANK) == 0  # whole DB transaction rolled back at COMMIT


async def test_database_rejects_transaction_with_no_entries(engine):
    with pytest.raises(DBAPIError, match="at least 2"):
        async with engine.begin() as conn:
            await conn.execute(text(
                "INSERT INTO transactions (idempotency_key, request_hash, kind) VALUES ('raw2','x','raw')"
            ))


async def test_database_rejects_currency_mismatch(engine):
    with pytest.raises(DBAPIError):
        async with engine.begin() as conn:
            tid = (await conn.execute(text(
                "INSERT INTO transactions (idempotency_key, request_hash, kind) VALUES ('raw3','x','raw') RETURNING id"
            ))).scalar()
            await conn.execute(
                text("INSERT INTO entries (transaction_id, account_id, currency, amount) VALUES (:t, :a, 'USD', 100)"),
                {"t": tid, "a": await _account_id(conn, BANK)},
            )


async def test_history_is_immutable_and_balances_cannot_be_edited(engine, owner_engine):
    txn = await post(engine, "imm", [debit(BANK, 1000), credit(CAPITAL, 1000)])
    statements = [
        "UPDATE entries SET amount = amount + 1",
        "DELETE FROM entries",
        "UPDATE transactions SET kind = 'x'",
        "DELETE FROM transactions",
        "TRUNCATE entries CASCADE",
        "UPDATE accounts SET balance = 0 WHERE code = 'assets:bank:settlement'",
    ]
    for sql in statements:
        with pytest.raises(DBAPIError, match="permission denied|must be owner"):
            async with engine.begin() as conn:
                await conn.execute(text(sql))
    # Second layer: even the schema owner (who has the privileges) is stopped by the triggers.
    for sql in statements:
        with pytest.raises(DBAPIError, match="not allowed|only change by posting"):
            async with owner_engine.begin() as conn:
                await conn.execute(text(sql))
    async with engine.connect() as conn:
        assert (await ledger.get_transaction(conn, txn.id)).entries[0].amount in (1000, -1000)
    assert await balance(engine, BANK) == 1000


async def test_overdraft_is_rejected_and_outer_transaction_survives(engine):
    await post(engine, "fund", [debit(CLEARING, 10_000), credit(FUNDS, 10_000)])
    async with engine.begin() as conn:
        with pytest.raises(ledger.InsufficientFunds):
            await ledger.post_transaction(
                conn, idempotency_key="over", kind="test",
                legs=[debit(FUNDS, 10_001), credit(SUSPENSE, 10_001)],
            )
        # Same DB transaction is still usable and back in deferred-check mode.
        ok = await ledger.post_transaction(
            conn, idempotency_key="ok", kind="test", legs=[debit(FUNDS, 10_000), credit(SUSPENSE, 10_000)]
        )
    assert not ok.replayed
    assert await balance(engine, FUNDS) == 0


async def test_idempotent_replay_and_conflict(engine):
    legs = [debit(BANK, 700), credit(CAPITAL, 700)]
    first = await post(engine, "idem", legs, description="first")
    again = await post(engine, "idem", legs, description="different free text is fine")
    assert again.replayed and again.id == first.id
    assert await balance(engine, BANK) == 700
    with pytest.raises(ledger.IdempotencyConflict):
        await post(engine, "idem", [debit(BANK, 701), credit(CAPITAL, 701)])


async def test_concurrent_requests_with_same_key_post_once(engine):
    legs = [debit(BANK, 250), credit(CAPITAL, 250)]
    results = await asyncio.gather(*(post(engine, "race", legs) for _ in range(12)))
    assert len({r.id for r in results}) == 1
    assert sum(not r.replayed for r in results) == 1
    assert await balance(engine, BANK) == 250


async def test_reversal_once_only(engine):
    txn = await post(engine, "orig", [debit(BANK, 900), credit(CAPITAL, 900)])
    async with engine.begin() as conn:
        rev = await ledger.reverse_transaction(conn, txn.id, idempotency_key="rev1", description="test")
    assert rev.reverses_transaction_id == txn.id
    assert await balance(engine, BANK) == 0
    async with engine.begin() as conn:  # same key replays
        again = await ledger.reverse_transaction(conn, txn.id, idempotency_key="rev1", description="test")
    assert again.replayed and again.id == rev.id
    with pytest.raises(ledger.AlreadyReversed):
        async with engine.begin() as conn:
            await ledger.reverse_transaction(conn, txn.id, idempotency_key="rev2")
    with pytest.raises(ledger.LedgerValidationError):
        async with engine.begin() as conn:
            await ledger.reverse_transaction(conn, rev.id, idempotency_key="rev3")


async def test_concurrent_random_postings_never_deadlock_or_drift(engine):
    await post(engine, "seed", [debit(BANK, 10_000_000), credit(CAPITAL, 10_000_000)])
    codes = [BANK, CLEARING, SUSPENSE, "assets:flutterwave:clearing"]
    rng = random.Random(7)

    async def worker(i):
        a, b = rng.sample(codes, 2)
        amt = rng.randint(1, 5_000)
        try:
            await post(engine, f"r{i}-{uuid.uuid4()}", [debit(a, amt), credit(b, amt)])
        except ledger.InsufficientFunds:
            pass  # bank account cannot go negative; that's a legitimate rejection

    await asyncio.gather(*(worker(i) for i in range(150)))
    async with engine.connect() as conn:
        report = await ledger.integrity_report(conn)
    assert report["balanced"] and report["balance_drift"] == []
