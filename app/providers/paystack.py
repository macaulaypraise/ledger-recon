"""Paystack webhook verification and normalisation.

Signature schemes (checked against paystack.com/docs, Nov 2026):
  * `Paystack-Signature: t=<unix>,v1=<whk_kid>:<hex>` - HMAC-SHA512 over `f"{t}." + raw_body`,
    keyed with the full `whsec_...` signing secret. Reject if |now - t| > 300 s. During
    secret rotation there can be two v1 values; accept if any matches.
  * `X-Paystack-Signature: <hex>` (deprecated) - HMAC-SHA512 over the raw body keyed with
    the secret key. No timestamp, so no replay protection; inbox dedupe covers replays.

Amounts are integers in the currency subunit (kobo).
"""

from __future__ import annotations

import hashlib
import hmac
import time
from collections.abc import Mapping
from typing import Any

from ..money import check_minor
from .base import EventKind, NormalizedEvent, PayloadError, SignatureError, body_digest, lower_headers, parse_ts

PROVIDER = "paystack"
_HEX128 = set("0123456789abcdef")

_KINDS = {
    "charge.success": EventKind.CHARGE_SUCCEEDED,
    "charge.failed": EventKind.CHARGE_FAILED,
    "refund.processed": EventKind.REFUND_PROCESSED,
    "refund.failed": EventKind.REFUND_FAILED,
    "transfer.success": EventKind.TRANSFER_SUCCEEDED,
    "transfer.failed": EventKind.TRANSFER_FAILED,
    "transfer.reversed": EventKind.TRANSFER_REVERSED,
}


def _is_hex128(sig: str) -> bool:
    return len(sig) == 128 and set(sig) <= _HEX128


def _parse_signature_header(header: str) -> tuple[int, list[tuple[str, str]]]:
    timestamp: int | None = None
    sigs: list[tuple[str, str]] = []
    for part in header.split(","):
        key, sep, value = part.partition("=")
        if not sep:
            continue
        key, value = key.strip(), value.strip()
        if key == "t":
            # isascii(): "²".isdigit() is True but int("²") raises -> must be a 401, never a 500.
            if timestamp is not None or not (value.isascii() and value.isdigit()) or len(value) > 12:
                raise SignatureError("malformed Paystack-Signature timestamp")
            timestamp = int(value)
        elif key == "v1":
            kid, sep2, sig = value.partition(":")
            if sep2:
                sigs.append((kid, sig))
        # unknown fields are ignored on purpose (forward compatibility)
    if timestamp is None or not sigs:
        raise SignatureError("Paystack-Signature missing t or v1")
    return timestamp, sigs


def verify(
    raw_body: bytes,
    headers: Mapping[str, str],
    *,
    secrets: list[str],
    legacy_secret_key: str = "",
    accept_legacy: bool = False,
    tolerance_seconds: int = 300,
    now: int | None = None,
) -> str:
    """Return the scheme that authenticated the request, or raise SignatureError."""
    h = lower_headers(headers)
    new_header = h.get("paystack-signature")
    if secrets and new_header:
        timestamp, sigs = _parse_signature_header(new_header)
        now = int(time.time()) if now is None else now
        if abs(now - timestamp) > tolerance_seconds:
            raise SignatureError("Paystack-Signature timestamp outside tolerance (possible replay)")
        signed = f"{timestamp}.".encode("ascii") + raw_body
        for secret in secrets:
            expected = hmac.new(secret.encode(), signed, hashlib.sha512).hexdigest()
            for kid, sig in sigs:
                if _is_hex128(sig) and hmac.compare_digest(expected, sig):
                    return f"v1:{kid}"
        raise SignatureError("Paystack-Signature did not match any configured secret")

    # Legacy header: no timestamp, so no replay window. Only used when no whsec_ secret is
    # configured, or when explicitly allowed during the switch-over (blocks downgrade attacks).
    legacy = h.get("x-paystack-signature")
    if legacy_secret_key and legacy and (accept_legacy or not secrets):
        candidate = legacy.strip().lower()
        if not _is_hex128(candidate):
            raise SignatureError("malformed X-Paystack-Signature")
        expected = hmac.new(legacy_secret_key.encode(), raw_body, hashlib.sha512).hexdigest()
        if hmac.compare_digest(expected, candidate):
            return "legacy"
        raise SignatureError("X-Paystack-Signature mismatch")

    raise SignatureError("no verifiable Paystack signature header")


def sign(raw_body: bytes, secret: str, *, timestamp: int | None = None, kid: str = "whk_local") -> str:
    """Build a `Paystack-Signature` header value (tests, chaos script, local tooling)."""
    t = int(time.time()) if timestamp is None else timestamp
    sig = hmac.new(secret.encode(), f"{t}.".encode() + raw_body, hashlib.sha512).hexdigest()
    return f"t={t},v1={kid}:{sig}"


def sign_legacy(raw_body: bytes, secret_key: str) -> str:
    return hmac.new(secret_key.encode(), raw_body, hashlib.sha512).hexdigest()


def _int(value: Any, field: str) -> int:
    if isinstance(value, bool):
        raise PayloadError(f"{field} is not an integer subunit amount: {value!r}")
    try:
        number = int(str(value).strip()) if len(str(value)) <= 20 else None
        if number is None:
            raise ValueError("too long")
        return check_minor(number, allow_zero=True, allow_negative=True)
    except (TypeError, ValueError) as exc:  # MoneyError is a ValueError
        raise PayloadError(f"{field} is not a valid integer subunit amount: {value!r}") from exc


def normalize(payload: Mapping[str, Any], raw_body: bytes) -> NormalizedEvent:
    event_type = payload.get("event")
    data = payload.get("data")
    if not isinstance(event_type, str) or not isinstance(data, Mapping):
        raise PayloadError("Paystack payload needs string `event` and object `data`")

    kind = _KINDS.get(event_type)
    resource_id = data.get("id")
    # Paystack payloads carry no event id: dedupe on (event, resource id). A retry of the
    # same delivery has the same body, so this key is stable across retries.
    dedupe_key = f"{event_type}:{resource_id}" if resource_id is not None else f"body:{body_digest(raw_body)}"

    if kind is None:
        return NormalizedEvent(PROVIDER, dedupe_key, event_type, None, resource_id=str(resource_id))

    currency = str(data.get("currency") or "NGN").upper()
    occurred = parse_ts(data.get("paid_at") or data.get("paidAt") or data.get("updated_at")
                        or data.get("updatedAt") or data.get("created_at") or data.get("createdAt"))

    if kind in (EventKind.REFUND_PROCESSED, EventKind.REFUND_FAILED):
        refund_ref = data.get("refund_reference") or resource_id
        parent = data.get("transaction_reference")
        if refund_ref is None or not parent:
            raise PayloadError("refund event needs refund id/reference and transaction_reference")
        refund_amount = _int(data.get("amount"), "amount")
        if refund_amount <= 0:
            raise PayloadError(f"refund amount must be positive: {refund_amount}")
        return NormalizedEvent(
            PROVIDER, dedupe_key, event_type, kind,
            reference=str(refund_ref), parent_reference=str(parent),
            amount_minor=refund_amount, currency=currency,
            occurred_at=occurred, resource_id=str(resource_id),
        )

    reference = data.get("reference")
    if not reference:
        raise PayloadError(f"{event_type} without data.reference")
    amount = _int(data.get("amount"), "amount")
    fee = _int(data.get("fees") or 0, "fees") if kind is EventKind.CHARGE_SUCCEEDED else 0
    if amount <= 0 or fee < 0 or fee > amount:
        raise PayloadError(f"implausible amount/fee: {amount}/{fee}")
    return NormalizedEvent(
        PROVIDER, dedupe_key, event_type, kind,
        reference=str(reference), amount_minor=amount, fee_minor=fee, currency=currency,
        occurred_at=occurred, resource_id=str(resource_id),
    )
