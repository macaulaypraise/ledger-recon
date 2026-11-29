"""Provider status requery, used by reconciliation for payouts stuck past their SLA.

Rule: reconciliation auto-reverses a stuck payout ONLY when the provider positively
confirms failure or reversal. "Pending" or "unknown" is escalated to a human,
because reversing a transfer that actually landed pays the customer twice.
"""

from __future__ import annotations

import logging
from enum import StrEnum
from typing import Protocol

import httpx

log = logging.getLogger(__name__)


class TransferStatus(StrEnum):
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    REVERSED = "reversed"
    PENDING = "pending"
    UNKNOWN = "unknown"


class RequeryClient(Protocol):
    async def transfer_status(self, provider: str, reference: str) -> TransferStatus: ...


class NoRequery:
    async def transfer_status(self, provider: str, reference: str) -> TransferStatus:
        return TransferStatus.UNKNOWN


class FakeProvider:
    """In-memory stand-in for the provider's source of truth (tests and the chaos script)."""

    def __init__(self) -> None:
        self.transfers: dict[tuple[str, str], TransferStatus] = {}
        self.calls: list[tuple[str, str]] = []

    def set_transfer(self, provider: str, reference: str, status: TransferStatus) -> None:
        self.transfers[(provider, reference)] = status

    async def transfer_status(self, provider: str, reference: str) -> TransferStatus:
        self.calls.append((provider, reference))
        return self.transfers.get((provider, reference), TransferStatus.UNKNOWN)


class PaystackRequery:
    """GET https://api.paystack.co/transfer/verify/{reference} (Bearer secret key).

    Only Paystack is wired; other providers return UNKNOWN and are escalated.
    """

    _MAP = {
        "success": TransferStatus.SUCCEEDED,
        "failed": TransferStatus.FAILED,
        "reversed": TransferStatus.REVERSED,
        "pending": TransferStatus.PENDING,
        "processing": TransferStatus.PENDING,
        "queued": TransferStatus.PENDING,
        "otp": TransferStatus.PENDING,
    }

    def __init__(self, secret_key: str, *, base_url: str = "https://api.paystack.co",
                 transport: httpx.AsyncBaseTransport | None = None) -> None:
        self._client = httpx.AsyncClient(
            base_url=base_url, transport=transport, timeout=10.0,
            headers={"Authorization": f"Bearer {secret_key}"},
        )

    async def transfer_status(self, provider: str, reference: str) -> TransferStatus:
        if provider != "paystack":
            return TransferStatus.UNKNOWN
        try:
            resp = await self._client.get(f"/transfer/verify/{reference}")
        except httpx.HTTPError as exc:
            log.warning("paystack requery failed for %s: %s", reference, exc)
            return TransferStatus.UNKNOWN
        if resp.status_code != 200:
            return TransferStatus.UNKNOWN
        status = str((resp.json().get("data") or {}).get("status", "")).lower()
        return self._MAP.get(status, TransferStatus.UNKNOWN)

    async def aclose(self) -> None:
        await self._client.aclose()


def requery_from_settings(settings) -> RequeryClient:  # noqa: ANN001 - avoids a config import cycle
    if settings.requery_client == "fake":
        return FakeProvider()
    if settings.requery_client == "paystack" and settings.paystack_secret_key:
        return PaystackRequery(settings.paystack_secret_key)
    return NoRequery()
