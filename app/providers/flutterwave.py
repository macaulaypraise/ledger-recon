"""Flutterwave v4 webhook verification and normalisation.

Signature: `flutterwave-signature` = base64(HMAC-SHA256(raw body, secret hash)).
The v3 `verif-hash` header (a static shared secret) is deliberately NOT accepted.

Scope for v1 of this project: charges only (`charge.completed`). The v4 transfer and
refund webhook shapes and the charge fee fields were not confirmed from primary docs
when this was written, so they are not guessed at. Verify field names against the
v4 sandbox before relying on them:
  * top-level `id` (webhook id) and `type` (older payloads use `event`)
  * `data.reference` (v3 used `data.tx_ref`), `data.status` == "succeeded"
  * `data.amount` in MAJOR units (naira, not kobo)
  * `data.fees`: number, or a list of {"type", "amount"} objects - treated as optional
"""

from __future__ import annotations

import base64
import hashlib
import hmac
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from ..money import MoneyError, to_minor
from .base import EventKind, NormalizedEvent, PayloadError, SignatureError, body_digest, lower_headers, parse_ts

PROVIDER = "flutterwave"
_SUCCESS = {"succeeded", "successful", "success"}


def verify(raw_body: bytes, headers: Mapping[str, str], *, secret_hash: str) -> str:
    if not secret_hash:
        raise SignatureError("Flutterwave secret hash not configured")
    sig = lower_headers(headers).get("flutterwave-signature")
    if not sig:
        raise SignatureError("missing flutterwave-signature header")
    sig = sig.strip()
    # compare_digest raises TypeError on non-ASCII str; that must be a 401, not a 500.
    if not sig.isascii() or len(sig) > 128:
        raise SignatureError("malformed flutterwave-signature header")
    if hmac.compare_digest(sign(raw_body, secret_hash), sig):
        return "hmac-sha256"
    raise SignatureError("flutterwave-signature mismatch")


def sign(raw_body: bytes, secret_hash: str) -> str:
    digest = hmac.new(secret_hash.encode(), raw_body, hashlib.sha256).digest()
    return base64.b64encode(digest).decode()


def _fee_major(fees: Any) -> Decimal:
    if fees in (None, ""):
        return Decimal(0)
    if isinstance(fees, list):
        return sum((Decimal(str(f.get("amount", 0))) for f in fees if isinstance(f, Mapping)), Decimal(0))
    return Decimal(str(fees))


def normalize(payload: Mapping[str, Any], raw_body: bytes) -> NormalizedEvent:
    event_type = payload.get("type") or payload.get("event")
    data = payload.get("data")
    if not isinstance(event_type, str) or not isinstance(data, Mapping):
        raise PayloadError("Flutterwave payload needs `type` (or `event`) and object `data`")

    status = str(data.get("status") or "").lower()
    resource_id = data.get("id")
    webhook_id = payload.get("id")
    dedupe_key = (
        f"wh:{webhook_id}" if webhook_id else
        f"{event_type}:{resource_id}:{status}" if resource_id is not None else
        f"body:{body_digest(raw_body)}"
    )

    if event_type != "charge.completed":
        return NormalizedEvent(PROVIDER, dedupe_key, event_type, None,
                               resource_id=str(resource_id) if resource_id else None)

    kind = EventKind.CHARGE_SUCCEEDED if status in _SUCCESS else EventKind.CHARGE_FAILED
    reference = data.get("reference") or data.get("tx_ref")
    currency = str(data.get("currency") or "NGN").upper()
    if not reference:
        raise PayloadError("charge.completed without data.reference")
    try:
        amount = to_minor(data.get("amount"), currency)
        fee = to_minor(_fee_major(data.get("fees")), currency)
    except (MoneyError, ArithmeticError, TypeError) as exc:
        raise PayloadError(f"bad amount: {exc}") from exc
    if amount <= 0 or fee < 0 or fee > amount:
        raise PayloadError(f"implausible amount/fee: {amount}/{fee}")

    return NormalizedEvent(
        PROVIDER, dedupe_key, event_type, kind,
        reference=str(reference), amount_minor=amount, fee_minor=fee, currency=currency,
        occurred_at=parse_ts(data.get("created_datetime") or data.get("created_at") or payload.get("timestamp")),
        resource_id=str(resource_id) if resource_id is not None else None,
    )
