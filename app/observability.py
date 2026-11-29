"""Structured logging, request IDs and Prometheus-format metrics (no extra dependencies)."""

from __future__ import annotations

import contextvars
import json
import logging
import re
import threading
import time
import uuid
from collections import Counter
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

request_id_var: contextvars.ContextVar[str] = contextvars.ContextVar("request_id", default="-")
_VALID_REQUEST_ID = re.compile(r"^[A-Za-z0-9._\-]{8,64}$")


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        doc: dict[str, Any] = {
            "ts": self.formatTime(record, "%Y-%m-%dT%H:%M:%S%z"),
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
            "request_id": request_id_var.get(),
        }
        extra = getattr(record, "fields", None)
        if isinstance(extra, dict):
            doc.update(extra)
        if record.exc_info:
            doc["exc"] = self.formatException(record.exc_info)
        return json.dumps(doc, default=str)


def configure_logging(json_logs: bool = True, level: int = logging.INFO) -> None:
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter() if json_logs else logging.Formatter(
        "%(asctime)s %(levelname)s %(name)s %(message)s"))
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(level)


# --------------------------------------------------------------------------- in-process counters


class Counters:
    """Process-local counters. Each replica exposes its own; Prometheus sums them."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.http: Counter[tuple[str, str, int]] = Counter()
        self.webhooks: Counter[tuple[str, str]] = Counter()

    def http_request(self, method: str, route: str, status: int) -> None:
        with self._lock:
            self.http[(method, route, status)] += 1

    def webhook(self, provider: str, outcome: str) -> None:
        with self._lock:
            self.webhooks[(provider, outcome)] += 1


COUNTERS = Counters()


class RequestContextMiddleware:
    """Pure ASGI middleware: request id in/out, one access log line per request, HTTP counters."""

    def __init__(self, app: Any) -> None:
        self.app = app
        self.log = logging.getLogger("access")

    async def __call__(self, scope: dict, receive: Any, send: Any) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        incoming = dict(scope.get("headers") or []).get(b"x-request-id", b"").decode("latin-1")
        rid = incoming if _VALID_REQUEST_ID.match(incoming) else uuid.uuid4().hex
        token = request_id_var.set(rid)
        status_holder = {"status": 500}
        started = time.perf_counter()

        async def send_wrapper(message: dict) -> None:
            if message["type"] == "http.response.start":
                status_holder["status"] = message["status"]
                message.setdefault("headers", []).append((b"x-request-id", rid.encode()))
            await send(message)

        try:
            await self.app(scope, receive, send_wrapper)
        finally:
            route = scope.get("route")
            path = getattr(route, "path", None) or "unmatched"
            COUNTERS.http_request(scope["method"], path, status_holder["status"])
            self.log.info("request", extra={"fields": {
                "method": scope["method"], "route": path, "status": status_holder["status"],
                "duration_ms": round((time.perf_counter() - started) * 1000, 2)}})
            request_id_var.reset(token)


# --------------------------------------------------------------------------- Prometheus text


def _esc(value: Any) -> str:
    return str(value).replace("\\", "\\\\").replace('"', '\\"').replace("\n", " ")


def _sample(name: str, value: float, **labels: Any) -> str:
    if labels:
        body = ",".join(f'{k}="{_esc(v)}"' for k, v in labels.items())
        return f"{name}{{{body}}} {value}"
    return f"{name} {value}"


async def render_metrics(engine: AsyncEngine) -> str:
    lines: list[str] = []

    def family(name: str, kind: str, help_text: str) -> None:
        lines.append(f"# HELP {name} {help_text}")
        lines.append(f"# TYPE {name} {kind}")

    async with engine.connect() as conn:
        events = (await conn.execute(text("SELECT status, count(*) FROM provider_events GROUP BY status"))).all()
        payouts = (await conn.execute(text("SELECT status, count(*) FROM payouts GROUP BY status"))).all()
        breaks = (await conn.execute(text(
            "SELECT break_type, resolution, count(*) FROM recon_breaks"
            " WHERE resolution IN ('open', 'acknowledged') GROUP BY break_type, resolution"))).all()
        last_run = (await conn.execute(text(
            "SELECT extract(epoch FROM max(finished_at)) FROM recon_runs WHERE finished_at IS NOT NULL"))).scalar()
        trial = (await conn.execute(text("SELECT currency, sum(balance) FROM accounts GROUP BY currency"))).all()
        oldest_pending = (await conn.execute(text(
            "SELECT extract(epoch FROM now() - min(received_at)) FROM provider_events WHERE status = 'pending'"))).scalar()

    family("ledger_provider_events", "gauge", "Inbox events by status")
    lines += [_sample("ledger_provider_events", n, status=s) for s, n in events]
    family("ledger_oldest_pending_event_age_seconds", "gauge", "Age of the oldest pending inbox event")
    lines.append(_sample("ledger_oldest_pending_event_age_seconds", float(oldest_pending or 0)))
    family("ledger_payouts", "gauge", "Payouts by status")
    lines += [_sample("ledger_payouts", n, status=s) for s, n in payouts]
    family("ledger_recon_breaks_active", "gauge", "Open and acknowledged reconciliation breaks")
    lines += [_sample("ledger_recon_breaks_active", n, type=t, resolution=r) for t, r, n in breaks]
    family("ledger_last_recon_run_timestamp_seconds", "gauge", "Unix time the last reconciliation run finished")
    lines.append(_sample("ledger_last_recon_run_timestamp_seconds", float(last_run or 0)))
    family("ledger_trial_balance_minor", "gauge", "Sum of all account balances per currency; must be 0")
    lines += [_sample("ledger_trial_balance_minor", int(total), currency=c.strip()) for c, total in trial]
    family("ledger_http_requests_total", "counter", "HTTP requests handled by this process")
    lines += [_sample("ledger_http_requests_total", n, method=m, route=r, status=s)
              for (m, r, s), n in sorted(COUNTERS.http.items())]
    family("ledger_webhooks_total", "counter", "Webhook deliveries by outcome in this process")
    lines += [_sample("ledger_webhooks_total", n, provider=p, outcome=o) for (p, o), n in sorted(COUNTERS.webhooks.items())]
    return "\n".join(lines) + "\n"
