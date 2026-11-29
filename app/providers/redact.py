"""Allow-list projection of webhook payloads before they are stored.

Provider payloads carry personal data (customer email, phone, names) and, for
Paystack, the card `authorization` object, whose `authorization_code` can be used
with the secret key to charge the card again (charge_authorization). None of that
is needed to run a ledger, so it is never written to the database. Data
minimisation is also what the Nigeria Data Protection Act asks for.

Allow-list, not deny-list: a field a provider adds tomorrow is dropped by default.
A SHA-256 of the original body is kept, so a stored event can still be matched
against the provider's dashboard copy during an investigation.
"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from typing import Any

TOP_LEVEL = {"event", "type", "id", "timestamp"}
DATA_FIELDS = {
    "id", "domain", "status", "reference", "tx_ref", "amount", "currency", "fees", "channel",
    "gateway_response", "paid_at", "paidAt", "created_at", "createdAt", "updated_at", "updatedAt",
    "created_datetime", "transaction_reference", "refund_reference", "transfer_code", "processor",
}


def _scrub_fees(value: Any) -> Any:
    if isinstance(value, list):  # Flutterwave v4: [{"type": "...", "amount": ...}]
        return [{k: v for k, v in f.items() if k in ("type", "amount")} for f in value if isinstance(f, Mapping)]
    return value


def project(payload: Mapping[str, Any], raw_body: bytes) -> dict[str, Any]:
    out: dict[str, Any] = {k: payload[k] for k in TOP_LEVEL if k in payload}
    data = payload.get("data")
    if isinstance(data, Mapping):
        kept = {k: v for k, v in data.items() if k in DATA_FIELDS and not isinstance(v, Mapping)}
        if "fees" in kept:
            kept["fees"] = _scrub_fees(kept["fees"])
        out["data"] = kept
    out["_redacted"] = True
    out["_body_sha256"] = hashlib.sha256(raw_body).hexdigest()
    out["_body_bytes"] = len(raw_body)
    return out


def unparseable(raw_body: bytes) -> dict[str, Any]:
    """For authentic bodies we could not read: keep a fingerprint, never the content."""
    return {"_unparseable": True, "_body_sha256": hashlib.sha256(raw_body).hexdigest(), "_body_bytes": len(raw_body)}
