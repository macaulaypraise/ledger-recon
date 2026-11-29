from __future__ import annotations

import json
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from ..config import Settings
from . import flutterwave, paystack
from .base import EventKind, NormalizedEvent, PayloadError, SignatureError, body_digest

SUPPORTED = ("paystack", "flutterwave")


def authenticate(provider: str, raw_body: bytes, headers: Mapping[str, str], settings: Settings) -> str:
    if provider == "paystack":
        return paystack.verify(
            raw_body, headers,
            secrets=settings.paystack_secrets,
            legacy_secret_key=settings.paystack_secret_key,
            accept_legacy=settings.paystack_accept_legacy_signature,
            tolerance_seconds=settings.paystack_signature_tolerance_seconds,
        )
    if provider == "flutterwave":
        return flutterwave.verify(raw_body, headers, secret_hash=settings.flutterwave_secret_hash)
    raise SignatureError(f"unknown provider {provider!r}")


def parse_json(raw_body: bytes) -> dict[str, Any]:
    try:
        payload = json.loads(raw_body, parse_float=Decimal)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise PayloadError(f"body is not JSON: {exc}") from exc
    if not isinstance(payload, dict):
        raise PayloadError("body must be a JSON object")
    return payload


def normalize(provider: str, payload: Mapping[str, Any], raw_body: bytes) -> NormalizedEvent:
    if provider == "paystack":
        return paystack.normalize(payload, raw_body)
    if provider == "flutterwave":
        return flutterwave.normalize(payload, raw_body)
    raise PayloadError(f"unknown provider {provider!r}")


__all__ = [
    "SUPPORTED", "EventKind", "NormalizedEvent", "PayloadError", "SignatureError",
    "authenticate", "body_digest", "normalize", "parse_json",
]
