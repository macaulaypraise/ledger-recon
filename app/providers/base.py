from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import StrEnum
from typing import Any


class EventKind(StrEnum):
    CHARGE_SUCCEEDED = "charge_succeeded"
    CHARGE_FAILED = "charge_failed"
    REFUND_PROCESSED = "refund_processed"
    REFUND_FAILED = "refund_failed"
    TRANSFER_SUCCEEDED = "transfer_succeeded"
    TRANSFER_FAILED = "transfer_failed"
    TRANSFER_REVERSED = "transfer_reversed"


TRANSFER_KINDS = {EventKind.TRANSFER_SUCCEEDED, EventKind.TRANSFER_FAILED, EventKind.TRANSFER_REVERSED}


class SignatureError(Exception):
    """Webhook could not be authenticated. Respond 401; never process it."""


class PayloadError(Exception):
    """Authenticated webhook whose body we cannot interpret. Store it for humans; respond 200."""


@dataclass(frozen=True)
class NormalizedEvent:
    provider: str
    dedupe_key: str
    event_type: str
    kind: EventKind | None              # None = authenticated but not handled by this service
    reference: str | None = None        # charge ref, refund id, or transfer ref
    parent_reference: str | None = None # refunds: the charge they belong to
    amount_minor: int | None = None
    fee_minor: int = 0
    currency: str | None = None
    occurred_at: datetime | None = None
    resource_id: str | None = None

    def as_columns(self) -> dict[str, Any]:
        return {
            "provider": self.provider,
            "dedupe_key": self.dedupe_key,
            "event_type": self.event_type,
            "kind": self.kind.value if self.kind else None,
            "reference": self.reference,
            "amount_minor": self.amount_minor,
            "currency": self.currency,
            "occurred_at": self.occurred_at,
        }


def body_digest(raw_body: bytes) -> str:
    return hashlib.sha256(raw_body).hexdigest()


def parse_ts(value: Any) -> datetime | None:
    if value in (None, ""):
        return None
    if isinstance(value, (int, float)):
        # Some providers send epoch seconds, some milliseconds.
        seconds = value / 1000 if value > 10_000_000_000 else value
        return datetime.fromtimestamp(seconds, tz=timezone.utc)
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def lower_headers(headers: Any) -> dict[str, str]:
    return {k.lower(): v for k, v in headers.items()}
