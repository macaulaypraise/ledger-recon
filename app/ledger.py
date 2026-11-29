"""Ledger service: the only code path that writes transactions and entries.

Every function takes an open AsyncConnection inside a transaction owned by the
caller, so a ledger posting and the business-state change that caused it
(charge row, payout status, inbox status) commit or roll back together.
Each posting runs inside a SAVEPOINT, so a rejected posting does not poison
the caller's transaction.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import bindparam, text
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncConnection

from .money import MAX_MINOR

# --------------------------------------------------------------------------- errors


class LedgerError(Exception):
    code = "ledger_error"


class LedgerValidationError(LedgerError):
    code = "validation_error"


class AccountNotFound(LedgerError):
    code = "account_not_found"


class TransactionNotFound(LedgerError):
    code = "transaction_not_found"


class IdempotencyConflict(LedgerError):
    """Same idempotency key, different financial content."""

    code = "idempotency_conflict"

    def __init__(self, key: str, existing_id: UUID):
        super().__init__(f"idempotency key {key!r} was already used for a different request")
        self.key = key
        self.existing_id = existing_id


class InsufficientFunds(LedgerError):
    code = "insufficient_funds"


class DuplicateReference(LedgerError):
    """A business reference (e.g. payout reference) is already used by another request."""

    code = "duplicate_reference"


class SystemTransaction(LedgerError):
    """Manual API tried to create or reverse a transaction owned by an automated flow."""

    code = "system_transaction"


class AlreadyReversed(LedgerError):
    code = "already_reversed"

    def __init__(self, original_id: UUID, reversal_id: UUID | None):
        super().__init__(f"transaction {original_id} is already reversed by {reversal_id}")
        self.original_id = original_id
        self.reversal_id = reversal_id


# --------------------------------------------------------------------------- types


@dataclass(frozen=True)
class Leg:
    account_code: str
    amount: int  # signed minor units: debit > 0, credit < 0


def debit(account_code: str, amount: int) -> Leg:
    """Debit leg. `amount` must be positive: a sign mistake upstream is an error, not something to hide."""
    if isinstance(amount, bool) or not isinstance(amount, int) or amount <= 0:
        raise LedgerValidationError(f"debit amount for {account_code} must be a positive integer, got {amount!r}")
    return Leg(account_code, amount)


def credit(account_code: str, amount: int) -> Leg:
    """Credit leg. `amount` must be positive; it is stored negative."""
    if isinstance(amount, bool) or not isinstance(amount, int) or amount <= 0:
        raise LedgerValidationError(f"credit amount for {account_code} must be a positive integer, got {amount!r}")
    return Leg(account_code, -amount)


@dataclass
class PostedEntry:
    account_code: str
    currency: str
    amount: int


@dataclass
class PostedTransaction:
    id: UUID
    idempotency_key: str
    kind: str
    description: str
    external_ref: str | None
    reverses_transaction_id: UUID | None
    metadata: dict[str, Any]
    posted_at: datetime
    entries: list[PostedEntry] = field(default_factory=list)
    replayed: bool = False


# --------------------------------------------------------------------------- helpers


def _pg_info(exc: DBAPIError) -> tuple[str | None, str | None]:
    """(sqlstate, constraint_name) from an asyncpg error wrapped by SQLAlchemy."""
    orig = getattr(exc, "orig", None)
    cause = getattr(orig, "__cause__", None) or orig
    return getattr(cause, "sqlstate", None), getattr(cause, "constraint_name", None)


def request_hash(kind: str, external_ref: str | None, reverses: UUID | None, legs: list[Leg]) -> str:
    canonical = {
        "kind": kind,
        "external_ref": external_ref,
        "reverses": str(reverses) if reverses else None,
        "legs": sorted([leg.account_code, leg.amount] for leg in legs),
    }
    return hashlib.sha256(json.dumps(canonical, separators=(",", ":")).encode()).hexdigest()


async def _load_accounts(conn: AsyncConnection, codes: list[str]) -> dict[str, dict[str, Any]]:
    stmt = text("SELECT id, code, currency, type FROM accounts WHERE code IN :codes").bindparams(
        bindparam("codes", expanding=True)
    )
    rows = (await conn.execute(stmt, {"codes": codes})).mappings().all()
    found = {r["code"]: dict(r) for r in rows}
    missing = sorted(set(codes) - found.keys())
    if missing:
        raise AccountNotFound(f"unknown account(s): {', '.join(missing)}")
    return found


def _validate_legs(legs: list[Leg]) -> None:
    if len(legs) < 2:
        raise LedgerValidationError("a transaction needs at least two legs")
    seen: set[str] = set()
    for leg in legs:
        if isinstance(leg.amount, bool) or not isinstance(leg.amount, int):
            raise LedgerValidationError(f"amount for {leg.account_code} must be an integer number of minor units")
        if leg.amount == 0:
            raise LedgerValidationError(f"zero amount on {leg.account_code}")
        if abs(leg.amount) > MAX_MINOR:
            raise LedgerValidationError(f"amount on {leg.account_code} exceeds the {MAX_MINOR} minor-unit limit")
        if leg.account_code in seen:
            # Keeps the per-row overdraft CHECK meaningful; net the legs before posting.
            raise LedgerValidationError(f"account {leg.account_code} appears twice; net the legs first")
        seen.add(leg.account_code)


async def get_transaction(conn: AsyncConnection, txn_id: UUID) -> PostedTransaction:
    row = (
        await conn.execute(
            text(
                "SELECT id, idempotency_key, kind, description, external_ref, reverses_transaction_id,"
                " metadata, posted_at FROM transactions WHERE id = :id"
            ),
            {"id": txn_id},
        )
    ).mappings().first()
    if row is None:
        raise TransactionNotFound(str(txn_id))
    entries = (
        await conn.execute(
            text(
                "SELECT a.code, e.currency, e.amount FROM entries e JOIN accounts a ON a.id = e.account_id"
                " WHERE e.transaction_id = :id ORDER BY e.id"
            ),
            {"id": txn_id},
        )
    ).all()
    return PostedTransaction(
        **dict(row),
        entries=[PostedEntry(code, cur.strip(), amt) for code, cur, amt in entries],
    )


async def find_by_idempotency_key(conn: AsyncConnection, key: str) -> PostedTransaction | None:
    txn_id = (
        await conn.execute(text("SELECT id FROM transactions WHERE idempotency_key = :k"), {"k": key})
    ).scalar()
    return await get_transaction(conn, txn_id) if txn_id else None


# --------------------------------------------------------------------------- posting


async def post_transaction(
    conn: AsyncConnection,
    *,
    idempotency_key: str,
    kind: str,
    legs: list[Leg],
    description: str = "",
    external_ref: str | None = None,
    metadata: dict[str, Any] | None = None,
    reverses: UUID | None = None,
) -> PostedTransaction:
    """Post a balanced transaction exactly once per idempotency key.

    Replaying the same key with the same financial content returns the original
    transaction with `replayed=True`. Reusing a key for different content raises
    IdempotencyConflict.
    """
    if not idempotency_key or len(idempotency_key) > 255:
        raise LedgerValidationError("idempotency_key must be 1-255 characters")
    _validate_legs(legs)
    accounts = await _load_accounts(conn, [leg.account_code for leg in legs])

    totals: dict[str, int] = {}
    for leg in legs:
        cur = accounts[leg.account_code]["currency"].strip()
        totals[cur] = totals.get(cur, 0) + leg.amount
    unbalanced = {c: t for c, t in totals.items() if t != 0}
    if unbalanced:
        raise LedgerValidationError(f"legs do not balance: {unbalanced}")

    digest = request_hash(kind, external_ref, reverses, legs)

    try:
        async with conn.begin_nested():
            txn_id = (
                await conn.execute(
                    text(
                        "INSERT INTO transactions (idempotency_key, request_hash, kind, description,"
                        " external_ref, reverses_transaction_id, metadata)"
                        " VALUES (:key, :hash, :kind, :desc, :ref, :rev, CAST(:meta AS jsonb))"
                        " ON CONFLICT (idempotency_key) DO NOTHING RETURNING id"
                    ),
                    {
                        "key": idempotency_key,
                        "hash": digest,
                        "kind": kind,
                        "desc": description,
                        "ref": external_ref,
                        "rev": reverses,
                        "meta": json.dumps(metadata or {}),
                    },
                )
            ).scalar()

            if txn_id is not None:
                # Insert in account-id order so concurrent postings lock accounts in
                # the same order and cannot deadlock each other.
                ordered = sorted(legs, key=lambda leg: str(accounts[leg.account_code]["id"]))
                await conn.execute(
                    text(
                        "INSERT INTO entries (transaction_id, account_id, currency, amount)"
                        " VALUES (:txn, :acc, :cur, :amt)"
                    ),
                    [
                        {
                            "txn": txn_id,
                            "acc": accounts[leg.account_code]["id"],
                            "cur": accounts[leg.account_code]["currency"],
                            "amt": leg.amount,
                        }
                        for leg in ordered
                    ],
                )
                # Fire the deferred balance checks now, inside the savepoint, so a
                # failure surfaces here rather than at the caller's COMMIT.
                await conn.execute(text("SET CONSTRAINTS transactions_must_balance, entries_must_balance IMMEDIATE"))
                await conn.execute(text("SET CONSTRAINTS transactions_must_balance, entries_must_balance DEFERRED"))
    except DBAPIError as exc:
        # The savepoint is rolled back; make sure the outer transaction is back to
        # deferred checking before anything else is posted on this connection.
        await conn.execute(text("SET CONSTRAINTS transactions_must_balance, entries_must_balance DEFERRED"))
        if not isinstance(exc, IntegrityError):
            raise
        sqlstate, constraint = _pg_info(exc)
        if constraint == "balance_within_normal_side":
            raise InsufficientFunds(_overdraft_message(exc)) from exc
        if constraint == "transactions_reverses_transaction_id_key":
            existing = (
                await conn.execute(
                    text("SELECT id FROM transactions WHERE reverses_transaction_id = :id"), {"id": reverses}
                )
            ).scalar()
            raise AlreadyReversed(reverses, existing) from exc  # type: ignore[arg-type]
        if sqlstate == "23503":
            raise LedgerValidationError("referenced transaction or account does not exist") from exc
        if sqlstate == "23514":
            raise LedgerValidationError(str(getattr(exc, "orig", exc)).splitlines()[0]) from exc
        raise

    if txn_id is None:
        existing = await find_by_idempotency_key(conn, idempotency_key)
        assert existing is not None  # the conflicting row is committed and visible
        stored_hash = (
            await conn.execute(text("SELECT request_hash FROM transactions WHERE id = :id"), {"id": existing.id})
        ).scalar()
        if stored_hash != digest:
            raise IdempotencyConflict(idempotency_key, existing.id)
        existing.replayed = True
        return existing

    return await get_transaction(conn, txn_id)


def _overdraft_message(exc: DBAPIError) -> str:
    detail = str(getattr(exc, "orig", exc))
    return f"posting would overdraw an account that does not allow overdraft ({detail.splitlines()[0]})"


async def reverse_transaction(
    conn: AsyncConnection,
    original_id: UUID,
    *,
    idempotency_key: str,
    kind: str = "reversal",
    description: str = "",
    metadata: dict[str, Any] | None = None,
) -> PostedTransaction:
    """Post the exact mirror of a transaction. A transaction can be reversed only once."""
    original = await get_transaction(conn, original_id)
    if original.reverses_transaction_id is not None:
        raise LedgerValidationError("reversing a reversal is not allowed; post a new transaction instead")
    legs = [Leg(e.account_code, -e.amount) for e in original.entries]
    return await post_transaction(
        conn,
        idempotency_key=idempotency_key,
        kind=kind,
        legs=legs,
        description=description or f"Reversal of {original.id}",
        external_ref=original.external_ref,
        metadata={"reason": description, **(metadata or {})},
        reverses=original.id,
    )


# --------------------------------------------------------------------------- reads


def natural_balance(account_type: str, signed_balance: int) -> int:
    """Balance as an accountant reads it: positive on the account's normal side."""
    return signed_balance if account_type in ("asset", "expense") else -signed_balance


async def list_accounts(conn: AsyncConnection) -> list[dict[str, Any]]:
    rows = (
        await conn.execute(
            text("SELECT code, name, type::text AS type, currency, allow_overdraft, balance FROM accounts ORDER BY code")
        )
    ).mappings().all()
    return [
        {**dict(r), "currency": r["currency"].strip(), "natural_balance": natural_balance(r["type"], r["balance"])}
        for r in rows
    ]


async def account_balance(conn: AsyncConnection, code: str) -> int:
    """Signed cached balance (debit-positive)."""
    bal = (await conn.execute(text("SELECT balance FROM accounts WHERE code = :c"), {"c": code})).scalar()
    if bal is None:
        raise AccountNotFound(code)
    return bal


async def integrity_report(conn: AsyncConnection) -> dict[str, Any]:
    """Trial balance per currency plus cache-vs-entries drift. Empty problem lists = healthy."""
    trial = (
        await conn.execute(text("SELECT currency, sum(balance) AS total FROM accounts GROUP BY currency"))
    ).all()
    drift = (
        await conn.execute(
            text(
                "SELECT a.code, a.balance AS cached, COALESCE(sum(e.amount), 0) AS actual"
                " FROM accounts a LEFT JOIN entries e ON e.account_id = a.id"
                " GROUP BY a.id HAVING a.balance <> COALESCE(sum(e.amount), 0)"
            )
        )
    ).mappings().all()
    unbalanced_txns = (
        await conn.execute(
            text(
                "SELECT transaction_id::text, currency, sum(amount) AS total FROM entries"
                " GROUP BY transaction_id, currency HAVING sum(amount) <> 0 LIMIT 50"
            )
        )
    ).mappings().all()
    return {
        "trial_balance": {cur.strip(): int(total) for cur, total in trial},
        "balanced": all(int(total) == 0 for _, total in trial),
        "balance_drift": [dict(r) for r in drift],
        "unbalanced_transactions": [dict(r) for r in unbalanced_txns],
    }
