"""Webhook inbox + event application (the provider-event state machine).

Flow:  verify signature -> normalise -> store in inbox (dedupe) -> 200 OK
       -> apply (inline best-effort, then the worker retries with backoff).

Duplicates are absorbed at two levels:
  1. delivery level - UNIQUE (provider, dedupe_key) on provider_events;
  2. business level - ledger idempotency keys such as charge:<provider>:<reference>,
     so the same charge delivered under two different webhook ids is booked once.

Out-of-order delivery (refund before its charge, transfer webhook before our payout
row commits) raises RetryLater: the event stays `pending` and is retried.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from . import accounts as acc
from . import ledger
from .ledger import credit, debit
from .providers.base import EventKind, NormalizedEvent

log = logging.getLogger(__name__)

MAX_ATTEMPTS = 20

_EVENT_COLUMNS = ("SELECT id, provider, kind, reference, parent_reference, amount_minor, fee_minor, currency,"
                  " occurred_at, received_at, attempts FROM provider_events WHERE id = :id AND status = 'pending'")
_LOCK_EVENT_WAIT = _EVENT_COLUMNS + " FOR UPDATE"
_LOCK_EVENT_SKIP = _EVENT_COLUMNS + " FOR UPDATE SKIP LOCKED"


class RetryLater(Exception):
    """A dependency is not there yet (out-of-order delivery). Keep the event pending."""


@dataclass
class StoreResult:
    event_id: int
    created: bool
    status: str  # current status (for a duplicate delivery: the original's status)


@dataclass
class Outcome:
    status: str               # applied | ignored | conflict
    result: dict[str, Any]


# --------------------------------------------------------------------------- inbox


async def store_event(
    conn: AsyncConnection,
    ev: NormalizedEvent,
    payload_json: str,
    *,
    status: str = "pending",
    error: str | None = None,
) -> StoreResult:
    row = (
        await conn.execute(
            text(
                "INSERT INTO provider_events (provider, dedupe_key, event_type, kind, reference, parent_reference,"
                " amount_minor, fee_minor, currency, payload, status, last_error, occurred_at)"
                " VALUES (:provider, :dedupe_key, :event_type, :kind, :reference, :parent_reference,"
                " :amount_minor, :fee_minor, :currency, CAST(:payload AS jsonb), :status, :error, :occurred_at)"
                " ON CONFLICT (provider, dedupe_key) DO UPDATE"
                "   SET duplicate_deliveries = provider_events.duplicate_deliveries + 1"
                " RETURNING id, (xmax = 0) AS inserted, status"
            ),
            {
                **ev.as_columns(),
                "parent_reference": ev.parent_reference,
                "fee_minor": ev.fee_minor,
                "payload": payload_json,
                "status": status,
                "error": error,
            },
        )
    ).one()
    return StoreResult(event_id=row.id, created=bool(row.inserted), status=row.status)


# --------------------------------------------------------------------------- apply


async def apply_event(engine: AsyncEngine, event_id: int, *, max_backoff: int = 300, wait: bool = False) -> str | None:
    """Apply one pending event. Returns the new status, or None if it is no longer pending.

    Background workers use SKIP LOCKED (wait=False) so they never queue behind each other.
    Inline apply and reconciliation use wait=True: they block on the row lock (a duplicate
    delivery's upsert, or a worker), then Postgres re-checks `status = 'pending'` against
    the committed row, so the event is still applied exactly once."""
    async with engine.begin() as conn:
        row = (
            await conn.execute(
                text(_LOCK_EVENT_WAIT if wait else _LOCK_EVENT_SKIP),
                {"id": event_id},
            )
        ).mappings().first()
        if row is None:
            return None

        try:
            async with conn.begin_nested():
                outcome = await _dispatch(conn, dict(row))
        except RetryLater as exc:
            return await _defer(conn, row, str(exc), max_backoff)
        except ledger.LedgerError as exc:
            log.warning("event %s rejected by ledger: %s", event_id, exc)
            return await _defer(conn, row, f"{exc.code}: {exc}", max_backoff)
        except Exception as exc:  # noqa: BLE001 - recorded on the event, retried, surfaced by recon
            log.exception("event %s failed", event_id)
            return await _defer(conn, row, f"{type(exc).__name__}: {exc}", max_backoff)

        await conn.execute(
            text(
                "UPDATE provider_events SET status = :status, result = CAST(:result AS jsonb),"
                " attempts = attempts + 1, last_error = NULL, processed_at = now() WHERE id = :id"
            ),
            {"status": outcome.status, "result": json.dumps(outcome.result, default=str), "id": event_id},
        )
        return outcome.status


async def _defer(conn: AsyncConnection, row: Any, error: str, max_backoff: int) -> str:
    attempts = row["attempts"] + 1
    status = "failed" if attempts >= MAX_ATTEMPTS else "pending"
    delay = min(2 ** min(attempts, 16), max_backoff)
    await conn.execute(
        text(
            "UPDATE provider_events SET attempts = :a, last_error = :e, status = :s,"
            " next_attempt_at = now() + make_interval(secs => :d) WHERE id = :id"
        ),
        {"a": attempts, "e": error[:2000], "s": status, "d": delay, "id": row["id"]},
    )
    return status


async def process_pending(engine: AsyncEngine, *, limit: int = 500, force: bool = False) -> dict[str, int]:
    """One worker pass over due pending events. `force` ignores backoff (tests, drains, recon)."""
    async with engine.connect() as conn:
        ids = (
            await conn.execute(
                text("SELECT id FROM provider_events WHERE status = 'pending'"
                     " AND (CAST(:force AS boolean) OR next_attempt_at <= now()) ORDER BY id LIMIT :limit"),
                {"limit": limit, "force": force},
            )
        ).scalars().all()
    counts: dict[str, int] = {}
    for event_id in ids:
        status = await apply_event(engine, event_id)
        if status:
            counts[status] = counts.get(status, 0) + 1
    return counts


async def drain(engine: AsyncEngine, *, max_passes: int = 10) -> dict[str, int]:
    """Repeat forced passes until a pass makes no progress (resolves out-of-order chains)."""
    total: dict[str, int] = {}
    for _ in range(max_passes):
        counts = await process_pending(engine, force=True)
        for k, v in counts.items():
            total[k] = total.get(k, 0) + v
        if not any(v for k, v in counts.items() if k != "pending"):
            break
    return total


# --------------------------------------------------------------------------- state machine


async def _dispatch(conn: AsyncConnection, ev: dict[str, Any]) -> Outcome:
    kind = EventKind(ev["kind"]) if ev["kind"] else None
    if kind is None or kind in (EventKind.CHARGE_FAILED, EventKind.REFUND_FAILED):
        return Outcome("ignored", {"reason": "no_ledger_effect"})
    if not isinstance(ev["amount_minor"], int) or ev["amount_minor"] <= 0:
        return Outcome("conflict", {"reason": "invalid_amount", "event_amount": ev["amount_minor"]})
    if (ev["currency"] or "").strip() != acc.LEDGER_CURRENCY:
        return Outcome("conflict", {"reason": "unsupported_currency", "currency": ev["currency"]})
    if kind is EventKind.CHARGE_SUCCEEDED:
        return await _charge_succeeded(conn, ev)
    if kind is EventKind.REFUND_PROCESSED:
        return await _refund_processed(conn, ev)
    return await _transfer_event(conn, ev, kind)


async def _charge_succeeded(conn: AsyncConnection, ev: dict[str, Any]) -> Outcome:
    provider, ref = ev["provider"], ev["reference"]
    gross, fee = ev["amount_minor"], ev["fee_minor"]
    existing = (
        await conn.execute(
            text("SELECT amount_minor, fee_minor, ledger_txn_id FROM charges"
                 " WHERE provider = :p AND reference = :r FOR UPDATE"),
            {"p": provider, "r": ref},
        )
    ).mappings().first()
    if existing:
        if existing["amount_minor"] == gross and existing["fee_minor"] == fee:
            return Outcome("ignored", {"reason": "duplicate_business_event", "txn_id": existing["ledger_txn_id"]})
        return Outcome("conflict", {"reason": "amount_mismatch", "ledger_amount": existing["amount_minor"],
                                    "event_amount": gross, "ledger_fee": existing["fee_minor"], "event_fee": fee})

    legs = [credit(acc.CUSTOMER_FUNDS, gross)]
    if gross - fee > 0:
        legs.append(debit(acc.clearing(provider), gross - fee))
    if fee > 0:
        legs.append(debit(acc.FEES, fee))
    try:
        txn = await ledger.post_transaction(
            conn,
            idempotency_key=f"charge:{provider}:{ref}",
            kind="charge",
            legs=legs,
            description=f"{provider} charge {ref}",
            external_ref=f"{provider}:{ref}",
            metadata={"event_id": ev["id"], "gross": gross, "fee": fee},
        )
    except ledger.IdempotencyConflict as exc:
        return Outcome("conflict", {"reason": "amount_mismatch", "existing_txn_id": exc.existing_id, "event_amount": gross})

    await conn.execute(
        text(
            "INSERT INTO charges (provider, reference, amount_minor, fee_minor, currency, paid_at, ledger_txn_id)"
            " VALUES (:p, :r, :a, :f, :c, :paid, :txn) ON CONFLICT (provider, reference) DO NOTHING"
        ),
        {"p": provider, "r": ref, "a": gross, "f": fee, "c": ev["currency"],
         "paid": ev["occurred_at"] or ev["received_at"], "txn": txn.id},
    )
    if txn.replayed:
        return Outcome("ignored", {"reason": "duplicate_business_event", "txn_id": txn.id})
    return Outcome("applied", {"txn_id": txn.id})


async def _refund_processed(conn: AsyncConnection, ev: dict[str, Any]) -> Outcome:
    provider, refund_ref, charge_ref, amount = ev["provider"], ev["reference"], ev["parent_reference"], ev["amount_minor"]
    charge = (
        await conn.execute(
            text("SELECT amount_minor, refunded_minor FROM charges WHERE provider = :p AND reference = :r FOR UPDATE"),
            {"p": provider, "r": charge_ref},
        )
    ).mappings().first()
    if charge is None:
        raise RetryLater(f"charge {provider}:{charge_ref} not booked yet")

    key = f"refund:{provider}:{refund_ref}"
    prior = await ledger.find_by_idempotency_key(conn, key)
    if prior is not None:
        prior_amount = max(e.amount for e in prior.entries)
        if prior_amount == amount:
            return Outcome("ignored", {"reason": "duplicate_business_event", "txn_id": prior.id})
        return Outcome("conflict", {"reason": "amount_mismatch", "ledger_amount": prior_amount, "event_amount": amount})

    if charge["refunded_minor"] + amount > charge["amount_minor"]:
        return Outcome("conflict", {"reason": "over_refund", "charge_amount": charge["amount_minor"],
                                    "already_refunded": charge["refunded_minor"], "event_amount": amount})

    txn = await ledger.post_transaction(
        conn,
        idempotency_key=key,
        kind="refund",
        legs=[debit(acc.CUSTOMER_FUNDS, amount), credit(acc.clearing(provider), amount)],
        description=f"{provider} refund {refund_ref} for charge {charge_ref}",
        external_ref=f"{provider}:{charge_ref}",
        metadata={"event_id": ev["id"], "refund_ref": refund_ref},
    )
    await conn.execute(
        text("UPDATE charges SET refunded_minor = refunded_minor + :a WHERE provider = :p AND reference = :r"),
        {"a": amount, "p": provider, "r": charge_ref},
    )
    return Outcome("applied", {"txn_id": txn.id})


async def _transfer_event(conn: AsyncConnection, ev: dict[str, Any], kind: EventKind) -> Outcome:
    provider, ref = ev["provider"], ev["reference"]
    payout = (
        await conn.execute(
            text("SELECT id, amount_minor, status, initiation_txn_id FROM payouts"
                 " WHERE provider = :p AND reference = :r FOR UPDATE"),
            {"p": provider, "r": ref},
        )
    ).mappings().first()
    if payout is None:
        raise RetryLater(f"payout {provider}:{ref} not found yet")
    if payout["amount_minor"] != ev["amount_minor"]:
        return Outcome("conflict", {"reason": "amount_mismatch", "ledger_amount": payout["amount_minor"],
                                    "event_amount": ev["amount_minor"]})

    status, amount = payout["status"], payout["amount_minor"]

    async def set_status(new: str) -> None:
        await conn.execute(text("UPDATE payouts SET status = :s, updated_at = now() WHERE id = :id"),
                           {"s": new, "id": payout["id"]})

    async def reverse_initiation(new_status: str) -> Outcome:
        txn = await ledger.reverse_transaction(
            conn, payout["initiation_txn_id"],
            idempotency_key=f"payout_reversal:{provider}:{ref}",
            kind="payout_reversal",
            description=f"payout {ref} {new_status} at {provider}; funds returned to customer",
            metadata={"event_id": ev["id"]},
        )
        await set_status(new_status)
        return Outcome("applied", {"txn_id": txn.id, "transition": f"pending->{new_status}"})

    if kind is EventKind.TRANSFER_SUCCEEDED:
        if status == "pending":
            txn = await ledger.post_transaction(
                conn,
                idempotency_key=f"payout_success:{provider}:{ref}",
                kind="payout_success",
                legs=[debit(acc.PAYOUTS_IN_FLIGHT, amount), credit(acc.clearing(provider), amount)],
                description=f"payout {ref} confirmed by {provider}",
                external_ref=f"{provider}:{ref}",
                metadata={"event_id": ev["id"]},
            )
            await set_status("succeeded")
            return Outcome("applied", {"txn_id": txn.id, "transition": "pending->succeeded"})
        if status == "succeeded":
            return Outcome("ignored", {"reason": "duplicate_business_event"})
        # Provider said failed/reversed earlier and success now. A stale success that
        # arrived late is the common case; never move money on a regression.
        return Outcome("conflict", {"reason": "status_regression", "current": status, "event": "succeeded"})

    if kind is EventKind.TRANSFER_FAILED:
        if status == "pending":
            return await reverse_initiation("failed")
        if status in ("failed", "reversed"):
            return Outcome("ignored", {"reason": "duplicate_business_event"})
        return Outcome("conflict", {"reason": "failed_after_success", "current": status})

    # TRANSFER_REVERSED
    if status == "pending":
        # The success webhook was lost or is still in flight; net effect is a refund.
        return await reverse_initiation("reversed")
    if status == "succeeded":
        txn = await ledger.post_transaction(
            conn,
            idempotency_key=f"payout_return:{provider}:{ref}",
            kind="payout_return",
            legs=[debit(acc.clearing(provider), amount), credit(acc.CUSTOMER_FUNDS, amount)],
            description=f"payout {ref} reversed by {provider} after success",
            external_ref=f"{provider}:{ref}",
            metadata={"event_id": ev["id"]},
        )
        await set_status("reversed")
        return Outcome("applied", {"txn_id": txn.id, "transition": "succeeded->reversed"})
    return Outcome("ignored", {"reason": "duplicate_business_event"})


def synthetic_event(provider: str, reference: str, kind: EventKind, amount_minor: int, currency: str,
                    source: str, at: datetime | None = None) -> NormalizedEvent:
    """An event we created ourselves (e.g. from a provider requery), stored in the inbox for audit."""
    return NormalizedEvent(
        provider=provider,
        dedupe_key=f"{source}:{reference}:{kind.value}",
        event_type=f"{source}.{kind.value}",
        kind=kind,
        reference=reference,
        amount_minor=amount_minor,
        currency=currency,
        occurred_at=at,
    )


async def requeue_failed(engine: AsyncEngine, event_id: int) -> bool:
    """Move a `failed` event back to `pending` with a fresh retry budget."""
    async with engine.begin() as conn:
        updated = (await conn.execute(
            text("UPDATE provider_events SET status = 'pending', attempts = 0, next_attempt_at = now()"
                 " WHERE id = :id AND status = 'failed' RETURNING id"), {"id": event_id})).scalar()
    return updated is not None
