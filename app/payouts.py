"""Payout initiation. Money leaves customer funds into `payouts_in_flight` until the
provider confirms (success), fails it (reversal) or reverses it later.

Sending the transfer to the provider is intentionally out of scope for this
weekend build: in production the provider call is dispatched from a transactional
outbox written in the same DB transaction as the initiation below, so a crash can
never produce "ledger says sent, provider never heard of it" without the stuck-payout
check in reconciliation catching it.
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from typing import Any

from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncConnection

from . import accounts as acc
from . import ledger
from .ledger import credit, debit
from .money import MoneyError, check_minor


@dataclass
class Payout:
    id: uuid.UUID
    provider: str
    reference: str
    amount_minor: int
    currency: str
    status: str
    initiation_txn_id: uuid.UUID
    replayed: bool = False


async def _by_txn(conn: AsyncConnection, txn_id: uuid.UUID) -> Payout | None:
    row = (
        await conn.execute(
            text("SELECT id, provider, reference, amount_minor, currency, status, initiation_txn_id"
                 " FROM payouts WHERE initiation_txn_id = :t"),
            {"t": txn_id},
        )
    ).mappings().first()
    return Payout(**{**dict(row), "currency": row["currency"].strip()}) if row else None


async def get_payout(conn: AsyncConnection, provider: str, reference: str) -> Payout | None:
    row = (
        await conn.execute(
            text("SELECT id, provider, reference, amount_minor, currency, status, initiation_txn_id"
                 " FROM payouts WHERE provider = :p AND reference = :r"),
            {"p": provider, "r": reference},
        )
    ).mappings().first()
    return Payout(**{**dict(row), "currency": row["currency"].strip()}) if row else None


async def initiate_payout(
    conn: AsyncConnection,
    *,
    idempotency_key: str,
    provider: str,
    amount_minor: int,
    currency: str = acc.LEDGER_CURRENCY,
    reference: str | None = None,
    destination: dict[str, Any] | None = None,
) -> Payout:
    try:
        check_minor(amount_minor)
    except MoneyError as exc:
        raise ledger.LedgerValidationError(str(exc)) from exc
    if currency != acc.LEDGER_CURRENCY:
        raise ledger.LedgerValidationError(f"only {acc.LEDGER_CURRENCY} payouts are supported")

    key = f"payout_init:{idempotency_key}"

    async def replay() -> Payout | None:
        existing = await ledger.find_by_idempotency_key(conn, key)
        if existing is None:
            return None
        payout = await _by_txn(conn, existing.id)
        if payout is None or payout.amount_minor != amount_minor or payout.provider != provider \
                or (reference is not None and payout.reference != reference):
            raise ledger.IdempotencyConflict(idempotency_key, existing.id)
        payout.replayed = True
        return payout

    if (found := await replay()) is not None:
        return found

    ref = reference or f"po_{uuid.uuid4().hex[:24]}"
    if reference is not None and await get_payout(conn, provider, reference) is not None:
        raise ledger.DuplicateReference(f"payout reference {reference!r} is already used by another request")
    try:
        txn = await ledger.post_transaction(
            conn,
            idempotency_key=key,
            kind="payout_initiation",
            legs=[debit(acc.CUSTOMER_FUNDS, amount_minor), credit(acc.PAYOUTS_IN_FLIGHT, amount_minor)],
            description=f"payout {ref} via {provider}",
            external_ref=f"{provider}:{ref}",
        )
    except ledger.IdempotencyConflict:
        # A concurrent request with the same key won the race with a different generated reference.
        if (found := await replay()) is not None:
            return found
        raise

    if txn.replayed:  # identical content (client-supplied reference) committed concurrently
        payout = await _by_txn(conn, txn.id)
        if payout:
            payout.replayed = True
            return payout

    try:
        async with conn.begin_nested():
            row = (
                await conn.execute(
                    text(
                        "INSERT INTO payouts (provider, reference, amount_minor, currency, destination, initiation_txn_id)"
                        " VALUES (:p, :r, :a, :c, CAST(:d AS jsonb), :t) RETURNING id"
                    ),
                    {"p": provider, "r": ref, "a": amount_minor, "c": currency,
                     "d": json.dumps(destination or {}), "t": txn.id},
                )
            ).one()
    except IntegrityError as exc:
        # Lost a race on the same reference with a different idempotency key. Raising aborts
        # the caller's transaction, so the ledger posting above is rolled back with it.
        raise ledger.DuplicateReference(f"payout reference {ref!r} is already used by another request") from exc
    return Payout(row.id, provider, ref, amount_minor, currency, "pending", txn.id)
