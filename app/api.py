"""HTTP API.

  /webhooks/{provider}            public, authenticated by provider signature, body size capped
  /v1/...  and  /metrics          admin/internal, authenticated by X-API-Key
  /healthz                        liveness + DB + migrations current
"""

from __future__ import annotations

import hmac
import json
import logging
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Annotated, Any
from uuid import UUID

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, Response
from fastapi.responses import JSONResponse, PlainTextResponse
from pydantic import BaseModel, Field
from sqlalchemy import text

from . import bank_csv, ingestion, ledger, payouts, providers, recon
from .config import Settings, get_settings
from .db import make_engine, migrate, pending_migrations, role_report
from .ledger import Leg
from .money import MAX_MINOR
from .observability import COUNTERS, RequestContextMiddleware, configure_logging, render_metrics
from .providers import redact
from .providers.base import NormalizedEvent
from .requery import RequeryClient, requery_from_settings

log = logging.getLogger(__name__)

_STATUS = {
    "validation_error": 422,
    "account_not_found": 404,
    "transaction_not_found": 404,
    "idempotency_conflict": 409,
    "insufficient_funds": 422,
    "already_reversed": 409,
    "duplicate_reference": 409,
    "system_transaction": 409,
}

# Kinds an operator may post or reverse by hand. Everything else (charge, refund, payout_*,
# settlement, reversal) belongs to an automated flow with its own state; editing it by hand
# would desynchronise the ledger from that state (e.g. a payout still "pending" after its
# money was returned).
MANUAL_KINDS = frozenset({"manual", "adjustment", "correction", "capital"})

# Module level on purpose: with postponed annotations FastAPI resolves this name from module globals.
IdemKey = Annotated[str, Header(alias="Idempotency-Key", min_length=8, max_length=200)]
Minor = Annotated[int, Field(ge=-MAX_MINOR, le=MAX_MINOR)]


class ConfigError(RuntimeError):
    pass


# --------------------------------------------------------------------------- schemas


class EntryIn(BaseModel):
    account_code: str = Field(max_length=100)
    amount_minor: Minor = Field(description="Signed minor units: debit > 0, credit < 0")


class TransactionIn(BaseModel):
    kind: str = Field(default="manual", description=f"One of {sorted(MANUAL_KINDS)}")
    description: str = Field(default="", max_length=500)
    external_ref: str | None = Field(default=None, max_length=200)
    metadata: dict[str, Any] = Field(default_factory=dict, max_length=50)
    entries: list[EntryIn] = Field(min_length=2, max_length=50)


class ReverseIn(BaseModel):
    reason: str = Field(min_length=3, max_length=500)


class PayoutIn(BaseModel):
    provider: str = Field(pattern=r"^(paystack|flutterwave)$")
    amount_minor: int = Field(gt=0, le=MAX_MINOR)
    currency: str = Field(default="NGN", pattern=r"^[A-Z]{3}$")
    reference: str | None = Field(default=None, pattern=r"^[A-Za-z0-9_\-]{6,64}$")
    destination: dict[str, Any] = Field(default_factory=dict, max_length=20)


class ReconRunIn(BaseModel):
    as_of: datetime | None = None


class AcknowledgeIn(BaseModel):
    note: str = Field(min_length=3, max_length=1000)


# --------------------------------------------------------------------------- helpers


def check_serving_config(settings: Settings) -> list[str]:
    """Raise on fatal misconfiguration in production; return warnings otherwise."""
    problems = settings.serving_problems()
    if settings.is_production and settings.fatal_problems():
        raise ConfigError("refusing to start: " + "; ".join(settings.fatal_problems()))
    return problems


async def check_db_role(engine, settings: Settings) -> dict[str, object]:
    """The ledger's append-only guarantees only hold if the app is neither superuser nor owner."""
    report = await role_report(engine)
    if report["superuser"] or report["owns_ledger"]:
        msg = (f"app is connected as {report['role']!r} (superuser={report['superuser']}, "
               f"owns_ledger={report['owns_ledger']}); this role can disable the ledger's triggers. "
               "Connect DATABASE_URL as ledger_app (scripts/db/bootstrap.sql).")
        if settings.is_production:
            raise ConfigError(msg)
        log.warning(msg)
    return report


async def read_capped(request: Request, limit: int) -> bytes:
    """Read a request body without ever buffering more than `limit` bytes."""
    declared = request.headers.get("content-length", "")
    if declared.isascii() and declared.isdigit() and int(declared) > limit:
        raise HTTPException(status_code=413, detail=f"body exceeds {limit} bytes")
    chunks: list[bytes] = []
    size = 0
    async for chunk in request.stream():
        size += len(chunk)
        if size > limit:
            raise HTTPException(status_code=413, detail=f"body exceeds {limit} bytes")
        chunks.append(chunk)
    return b"".join(chunks)


# --------------------------------------------------------------------------- app factory


def create_app(settings: Settings | None = None, requery: RequeryClient | None = None) -> FastAPI:
    settings = settings or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        configure_logging(settings.log_json)
        for warning in check_serving_config(settings):
            log.warning("config: %s", warning)
        if settings.auto_migrate:
            owner_engine = make_engine(settings.migrations_url)
            try:
                applied = await migrate(owner_engine)
            finally:
                await owner_engine.dispose()
            if applied:
                log.info("applied migrations: %s", applied)
        app.state.engine = make_engine(settings.database_url)
        await check_db_role(app.state.engine, settings)
        yield
        close = getattr(app.state.requery, "aclose", None)
        if close:
            await close()
        await app.state.engine.dispose()

    docs = {} if not settings.is_production else {"docs_url": None, "redoc_url": None, "openapi_url": None}
    app = FastAPI(title="ledger-recon", version="0.2.0", lifespan=lifespan, **docs)
    app.add_middleware(RequestContextMiddleware)
    app.state.settings = settings
    app.state.requery = requery or requery_from_settings(settings)

    @app.exception_handler(ledger.LedgerError)
    async def _ledger_error(_: Request, exc: ledger.LedgerError) -> JSONResponse:
        body: dict[str, Any] = {"error": exc.code, "detail": str(exc)}
        if isinstance(exc, ledger.IdempotencyConflict):
            body["existing_transaction_id"] = str(exc.existing_id)
        return JSONResponse(status_code=_STATUS.get(exc.code, 400), content=body)

    def engine(request: Request):
        return request.app.state.engine

    def require_api_key(x_api_key: Annotated[str | None, Header()] = None) -> None:
        configured = settings.api_key
        if not configured or not x_api_key or not hmac.compare_digest(
                x_api_key.encode("utf-8", "surrogateescape"), configured.encode()):
            raise HTTPException(status_code=401, detail="invalid or missing X-API-Key")

    admin = [Depends(require_api_key)]

    # ------------------------------------------------------------------ health / metrics

    @app.get("/healthz")
    async def healthz(eng=Depends(engine)):
        async with eng.connect() as conn:
            await conn.execute(text("SELECT 1"))
        pending = await pending_migrations(eng)
        if pending:
            return JSONResponse(status_code=503, content={"status": "migrations_pending", "pending": pending})
        return {"status": "ok"}

    @app.get("/metrics", dependencies=admin, response_class=PlainTextResponse)
    async def metrics(eng=Depends(engine)) -> str:
        return await render_metrics(eng)

    # ------------------------------------------------------------------ webhooks

    @app.post("/webhooks/{provider}")
    async def webhook(provider: str, request: Request, eng=Depends(engine)) -> dict[str, Any]:
        if provider not in providers.SUPPORTED:
            raise HTTPException(status_code=404, detail="unknown provider")
        try:
            raw = await read_capped(request, settings.max_webhook_body_bytes)
        except HTTPException:
            COUNTERS.webhook(provider, "too_large")
            raise
        try:
            scheme = providers.authenticate(provider, raw, request.headers, settings)
        except (providers.SignatureError, ValueError, TypeError) as exc:
            # ValueError/TypeError: belt and braces for any malformed header the parsers miss.
            COUNTERS.webhook(provider, "bad_signature")
            log.warning("rejected %s webhook: %s", provider, exc)
            raise HTTPException(status_code=401, detail="invalid signature") from exc

        try:
            payload = providers.parse_json(raw)
            ev = providers.normalize(provider, payload, raw)
            status, error = ("pending" if ev.kind else "ignored"), None
            stored_payload = redact.project(payload, raw)
        except (providers.PayloadError, RecursionError) as exc:
            # Authentic but unreadable: keep a fingerprint for a human and stop the provider retrying.
            ev = NormalizedEvent(provider, f"body:{providers.body_digest(raw)}", "unparseable", None)
            status, error = "failed", str(exc)[:500]
            stored_payload = redact.unparseable(raw)

        async with eng.begin() as conn:
            stored = await ingestion.store_event(conn, ev, json.dumps(stored_payload, default=str),
                                                 status=status, error=error)

        result_status = stored.status
        if stored.created and status == "pending" and settings.inline_apply:
            try:
                result_status = await ingestion.apply_event(
                    eng, stored.event_id, max_backoff=settings.max_backoff_seconds, wait=True) or stored.status
            except Exception:  # noqa: BLE001 - stored durably; the worker retries. Never 500 the provider here.
                log.exception("inline apply failed for event %s; worker will retry", stored.event_id)
                result_status = "pending"
        COUNTERS.webhook(provider, "duplicate" if not stored.created else result_status)
        return {"received": True, "duplicate": not stored.created, "event_id": stored.event_id,
                "status": result_status, "verified_by": scheme}

    # ------------------------------------------------------------------ ledger

    @app.post("/v1/transactions", status_code=201, dependencies=admin)
    async def create_transaction(body: TransactionIn, response: Response, key: IdemKey, eng=Depends(engine)):
        if body.kind not in MANUAL_KINDS:
            raise ledger.SystemTransaction(
                f"kind {body.kind!r} is reserved for automated flows; use one of {sorted(MANUAL_KINDS)}")
        async with eng.begin() as conn:
            txn = await ledger.post_transaction(
                conn, idempotency_key=f"api:{key}", kind=body.kind, description=body.description,
                external_ref=body.external_ref, metadata={**body.metadata, "source": "api"},
                legs=[Leg(e.account_code, e.amount_minor) for e in body.entries],
            )
        if txn.replayed:
            response.status_code = 200
            response.headers["Idempotent-Replayed"] = "true"
        return txn

    @app.get("/v1/transactions/{txn_id}", dependencies=admin)
    async def read_transaction(txn_id: UUID, eng=Depends(engine)):
        async with eng.connect() as conn:
            return await ledger.get_transaction(conn, txn_id)

    @app.post("/v1/transactions/{txn_id}/reverse", status_code=201, dependencies=admin)
    async def reverse(txn_id: UUID, body: ReverseIn, response: Response, key: IdemKey, eng=Depends(engine)):
        async with eng.begin() as conn:
            original = await ledger.get_transaction(conn, txn_id)
            if original.kind not in MANUAL_KINDS:
                raise ledger.SystemTransaction(
                    f"{original.kind!r} transactions are corrected through their own flow (provider events, "
                    "reconciliation), not reversed by hand")
            txn = await ledger.reverse_transaction(conn, txn_id, idempotency_key=f"api:{key}",
                                                   kind="manual_reversal", description=body.reason)
        if txn.replayed:
            response.status_code = 200
            response.headers["Idempotent-Replayed"] = "true"
        return txn

    @app.get("/v1/accounts", dependencies=admin)
    async def accounts(eng=Depends(engine)):
        async with eng.connect() as conn:
            return await ledger.list_accounts(conn)

    @app.get("/v1/ledger/integrity", dependencies=admin)
    async def integrity(eng=Depends(engine)):
        async with eng.connect() as conn:
            return await ledger.integrity_report(conn)

    # ------------------------------------------------------------------ payouts

    @app.post("/v1/payouts", status_code=201, dependencies=admin)
    async def create_payout(body: PayoutIn, response: Response, key: IdemKey, eng=Depends(engine)):
        async with eng.begin() as conn:
            p = await payouts.initiate_payout(
                conn, idempotency_key=key, provider=body.provider, amount_minor=body.amount_minor,
                currency=body.currency, reference=body.reference, destination=body.destination,
            )
        if p.replayed:
            response.status_code = 200
            response.headers["Idempotent-Replayed"] = "true"
        return p

    @app.get("/v1/payouts/{provider}/{reference}", dependencies=admin)
    async def read_payout(provider: str, reference: str, eng=Depends(engine)):
        async with eng.connect() as conn:
            p = await payouts.get_payout(conn, provider, reference)
        if p is None:
            raise HTTPException(status_code=404, detail="payout not found")
        return p

    # ------------------------------------------------------------------ events

    @app.get("/v1/events", dependencies=admin)
    async def list_events(status: Annotated[str | None, Query(pattern=r"^(pending|applied|ignored|conflict|failed)$")] = None,
                          limit: Annotated[int, Query(ge=1, le=1000)] = 100, eng=Depends(engine)):
        async with eng.connect() as conn:
            rows = (await conn.execute(text(
                "SELECT id, provider, event_type, kind, reference, amount_minor, status, attempts,"
                " duplicate_deliveries, last_error, result, received_at FROM provider_events"
                " WHERE (CAST(:s AS text) IS NULL OR status = :s) ORDER BY id DESC LIMIT :l"),
                {"s": status, "l": limit})).mappings().all()
        return [dict(r) for r in rows]

    @app.post("/v1/events/process", dependencies=admin)
    async def process_events(force: bool = False, eng=Depends(engine)):
        return await ingestion.process_pending(eng, force=force)

    @app.post("/v1/events/{event_id}/requeue", dependencies=admin)
    async def requeue_event(event_id: int, eng=Depends(engine)):
        """Send a `failed` event back to the worker (e.g. after fixing the data it depended on)."""
        if not await ingestion.requeue_failed(eng, event_id):
            raise HTTPException(status_code=409, detail="only events in status 'failed' can be requeued")
        return {"event_id": event_id, "status": "pending"}

    # ------------------------------------------------------------------ reconciliation

    @app.post("/v1/reconciliation/bank-statements", status_code=201, dependencies=admin)
    async def upload_statement(request: Request, filename: Annotated[str, Query(max_length=200)] = "",
                               eng=Depends(engine)):
        raw = await read_capped(request, settings.max_statement_bytes)
        try:
            content = raw.decode("utf-8-sig")
            async with eng.begin() as conn:
                result = await bank_csv.import_statement(conn, content, filename=filename)
        except UnicodeDecodeError as exc:
            raise HTTPException(status_code=422, detail="statement must be UTF-8 CSV") from exc
        except bank_csv.BankStatementError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        return result

    @app.post("/v1/reconciliation/runs", dependencies=admin)
    async def reconcile(body: ReconRunIn | None = None, eng=Depends(engine)):
        try:
            return await recon.run_reconciliation(eng, settings, app.state.requery,
                                                  as_of=body.as_of if body else None)
        except recon.ReconAlreadyRunning as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

    @app.get("/v1/reconciliation/runs/{run_id}", dependencies=admin)
    async def read_run(run_id: UUID, eng=Depends(engine)):
        async with eng.connect() as conn:
            run = (await conn.execute(text("SELECT * FROM recon_runs WHERE id = :id"), {"id": run_id})).mappings().first()
            if run is None:
                raise HTTPException(status_code=404, detail="run not found")
            first_seen = (await conn.execute(text(
                "SELECT * FROM recon_breaks WHERE first_seen_run_id = :id ORDER BY id"), {"id": run_id})).mappings().all()
        return {**dict(run), "breaks_first_seen": [dict(b) for b in first_seen]}

    @app.get("/v1/reconciliation/breaks", dependencies=admin)
    async def list_breaks(
        resolution: Annotated[str, Query(pattern=r"^(active|open|acknowledged|auto_resolved|cleared|all)$")] = "active",
        break_type: Annotated[str | None, Query(max_length=40)] = None,
        limit: Annotated[int, Query(ge=1, le=1000)] = 200,
        eng=Depends(engine),
    ):
        return await recon.list_breaks(eng, resolution=resolution, break_type=break_type, limit=limit)

    @app.post("/v1/reconciliation/breaks/{break_id}/acknowledge", dependencies=admin)
    async def acknowledge_break(break_id: int, body: AcknowledgeIn, eng=Depends(engine)):
        """A human has seen it and owns it. It stays tracked until a run no longer sees it."""
        if not await recon.acknowledge_break(eng, break_id, body.note):
            raise HTTPException(status_code=409, detail="only open breaks can be acknowledged")
        return {"id": break_id, "resolution": "acknowledged"}

    return app


app = create_app()
