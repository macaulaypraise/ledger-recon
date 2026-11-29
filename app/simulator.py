"""Builds provider-shaped, correctly signed webhook deliveries.

Used by tests, the chaos script and scripts/send_webhook.py. Payload shapes follow
the providers' documented webhook bodies, trimmed to the fields this service reads.
"""

from __future__ import annotations

import json
import random
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal

from .providers import flutterwave, paystack


@dataclass
class Delivery:
    provider: str
    body: bytes
    headers: dict[str, str]
    label: str  # human description for chaos output

    @property
    def path(self) -> str:
        return f"/webhooks/{self.provider}"


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def paystack_fee(amount_kobo: int) -> int:
    """Paystack local-card pricing: 1.5% + NGN 100 (waived under NGN 2,500), capped at NGN 2,000."""
    fee = amount_kobo * 15 // 1000 + (10_000 if amount_kobo >= 250_000 else 0)
    return min(fee, 200_000)


class Simulator:
    def __init__(self, *, paystack_secret: str, flutterwave_hash: str, seed: int = 42) -> None:
        self.paystack_secret = paystack_secret
        self.flutterwave_hash = flutterwave_hash
        self.rng = random.Random(seed)
        self._ids = 4_000_000_000

    def _next_id(self) -> int:
        self._ids += self.rng.randint(1, 999)
        return self._ids

    # ------------------------------------------------------------------ signing

    def sign_paystack(self, payload: dict, label: str, *, timestamp: int | None = None) -> Delivery:
        body = json.dumps(payload, separators=(",", ":")).encode()
        header = paystack.sign(body, self.paystack_secret, timestamp=timestamp or int(time.time()))
        return Delivery("paystack", body, {"content-type": "application/json", "paystack-signature": header}, label)

    def sign_flutterwave(self, payload: dict, label: str) -> Delivery:
        body = json.dumps(payload, separators=(",", ":")).encode()
        return Delivery("flutterwave", body, {"content-type": "application/json",
                                              "flutterwave-signature": flutterwave.sign(body, self.flutterwave_hash)},
                        label)

    # ------------------------------------------------------------------ paystack

    def paystack_charge(self, reference: str, amount_kobo: int, *, fee: int | None = None,
                        resource_id: int | None = None) -> Delivery:
        payload = {
            "event": "charge.success",
            "data": {
                "id": resource_id or self._next_id(),
                "domain": "test",
                "status": "success",
                "reference": reference,
                "amount": amount_kobo,
                "currency": "NGN",
                "channel": "card",
                "fees": paystack_fee(amount_kobo) if fee is None else fee,
                "paid_at": _now_iso(),
                "customer": {"customer_code": f"CUS_{reference[-8:]}"},
            },
        }
        return self.sign_paystack(payload, f"paystack charge.success {reference}")

    def paystack_refund(self, charge_reference: str, amount_kobo: int, refund_id: int | None = None) -> Delivery:
        rid = refund_id or self._next_id()
        payload = {
            "event": "refund.processed",
            "data": {
                "id": rid,
                "status": "processed",
                "transaction_reference": charge_reference,
                "refund_reference": f"RF_{rid}",
                "amount": amount_kobo,
                "currency": "NGN",
                "processor": "card",
                "updated_at": _now_iso(),
            },
        }
        return self.sign_paystack(payload, f"paystack refund.processed for {charge_reference}")

    def paystack_transfer(self, event: str, reference: str, amount_kobo: int, transfer_id: int) -> Delivery:
        status = {"transfer.success": "success", "transfer.failed": "failed", "transfer.reversed": "reversed"}[event]
        payload = {
            "event": event,
            "data": {
                "id": transfer_id,
                "domain": "test",
                "status": status,
                "reference": reference,
                "amount": amount_kobo,
                "currency": "NGN",
                "transfer_code": f"TRF_{transfer_id}",
                "updated_at": _now_iso(),
            },
        }
        return self.sign_paystack(payload, f"paystack {event} {reference}")

    # ------------------------------------------------------------------ flutterwave v4

    def flutterwave_charge(self, reference: str, amount_kobo: int, *, fee_kobo: int | None = None,
                           status: str = "succeeded", webhook_id: str | None = None,
                           charge_id: str | None = None) -> Delivery:
        fee = amount_kobo * 14 // 1000 if fee_kobo is None else fee_kobo  # 1.4% local, illustrative
        payload = {
            "id": webhook_id or f"wbk_{uuid.UUID(int=self.rng.getrandbits(128)).hex[:20]}",
            "type": "charge.completed",
            "timestamp": int(time.time() * 1000),
            "data": {
                "id": charge_id or f"chg_{uuid.UUID(int=self.rng.getrandbits(128)).hex[:16]}",
                "amount": float(Decimal(amount_kobo) / 100),  # JSON number, as the provider sends it
                "currency": "NGN",
                "reference": reference,
                "status": status,
                "fees": [{"type": "app", "amount": float(Decimal(fee) / 100)}],
                "created_datetime": _now_iso(),
            },
        }
        return self.sign_flutterwave(payload, f"flutterwave charge.completed {reference}")
