"""Regression tests for the 2026-11-28 security review. Each test started life as a
proof of concept that demonstrated the issue; it now asserts the fixed behaviour."""

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from app import db
from app.api import ConfigError, check_db_role, check_serving_config, create_app
from app.config import Settings
from app.providers import flutterwave, paystack
from tests.conftest import API_KEY, PAYSTACK_SK, TEST_DATABASE_URL, send

# --------------------------------------------------------------------------- high


@pytest.mark.parametrize("url", [
    "postgresql+asyncpg://u:p@localhost/ledger",
    "postgresql+asyncpg://u:p@localhost/ledger_prod",
    "postgresql+asyncpg://u:p@localhost/testing_ledger",
    "postgresql+asyncpg://u:p@localhost/",
])
async def test_reset_refuses_non_disposable_databases(url):
    engine = db.make_engine(url)  # never connects: the guard fires first
    with pytest.raises(db.UnsafeDatabaseError):
        await db.reset_schema(engine)
    await engine.dispose()


def test_tests_and_chaos_never_read_database_url():
    assert "DATABASE_URL\"" not in open("tests/conftest.py").read().replace("TEST_DATABASE_URL\"", "").replace(
        "TEST_MIGRATION_DATABASE_URL\"", "")
    chaos = open("scripts/chaos.py").read()
    assert 'os.environ.get("DATABASE_URL"' not in chaos and "assert_disposable(db_url)" in chaos


async def test_app_role_cannot_bypass_ledger_protections(engine, client, sim):
    await send(client, sim.paystack_charge("sec_b", 100_000, fee=0))
    attempts = [
        "SET session_replication_role = replica",
        "ALTER TABLE entries DISABLE TRIGGER ALL",
        "DROP TRIGGER entries_immutable ON entries",
        "UPDATE entries SET amount = amount * 10",
        "UPDATE accounts SET allow_overdraft = true",
        "DELETE FROM provider_events",
        "CREATE TABLE sneaky (id int)",
    ]
    for sql in attempts:
        with pytest.raises(DBAPIError, match="permission denied|must be owner"):
            async with engine.begin() as conn:
                await conn.execute(text(sql))
    report = await db.role_report(engine)
    assert report == {"role": "ledger_app", "superuser": False, "owns_ledger": False}


async def test_production_refuses_superuser_or_owner_connection(owner_engine):
    prod = Settings(_env_file=None, app_env="production", api_key=API_KEY)
    with pytest.raises(ConfigError, match="disable the ledger's triggers"):
        await check_db_role(owner_engine, prod)  # the schema owner can ALTER TABLE ... DISABLE TRIGGER


@pytest.mark.parametrize("key", ["", "dev-api-key-change-me", "change-me-long-random", "short-key"])
def test_production_refuses_weak_api_key(key):
    with pytest.raises(ConfigError, match="API_KEY"):
        check_serving_config(Settings(_env_file=None, app_env="production", api_key=key))
    # dev only warns
    assert check_serving_config(Settings(_env_file=None, app_env="dev", api_key=key))


async def test_api_key_rejects_empty_configuration_and_wrong_keys(engine):
    import httpx

    app = create_app(Settings(_env_file=None, app_env="dev", api_key="", database_url=TEST_DATABASE_URL))
    app.state.engine = engine
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
        assert (await c.get("/v1/accounts")).status_code == 401
        assert (await c.get("/v1/accounts", headers={"X-API-Key": ""})).status_code == 401
    assert "compare_digest" in open("app/api.py").read()


def _repo_file(name):
    import os

    if not os.path.exists(name):
        pytest.skip(f"{name} not present (running inside the image)")
    return open(name).read()


def test_compose_does_not_publish_postgres_publicly():
    _repo_file("docker-compose.yml")
    compose = open("docker-compose.yml").read()
    assert '"5432:5432"' not in compose and "127.0.0.1:5432:5432" in compose


# --------------------------------------------------------------------------- medium


@pytest.mark.parametrize("provider, headers", [
    ("paystack", {"paystack-signature": "t=²,v1=whk_x:abc"}),
    ("paystack", {"paystack-signature": "t=99999999999999999999,v1=whk_x:abc"}),
    ("paystack", {"x-paystack-signature": "é" * 128}),
    ("flutterwave", {"flutterwave-signature": "é"}),
    ("flutterwave", {"flutterwave-signature": "a" * 10_000}),
])
async def test_malformed_signature_headers_are_401_not_500(client, provider, headers):
    raw = {k: v.encode("latin-1") for k, v in headers.items()}
    r = await client.post(f"/webhooks/{provider}", content=b"{}", headers=raw)
    assert r.status_code == 401


def test_verifiers_raise_only_signature_errors():
    from app.providers.base import SignatureError

    for fn in (
        lambda: flutterwave.verify(b"{}", {"flutterwave-signature": "é"}, secret_hash="h"),
        lambda: paystack.verify(b"{}", {"x-paystack-signature": "é"}, secrets=[], legacy_secret_key="k"),
        lambda: paystack.verify(b"{}", {"paystack-signature": "t=²,v1=a:b"}, secrets=["s"]),
    ):
        with pytest.raises(SignatureError):
            fn()


async def test_oversized_webhook_body_is_rejected_before_buffering(client, engine):
    big = b"x" * (256 * 1024 + 1)
    r = await client.post("/webhooks/paystack", content=big)
    assert r.status_code == 413
    # streamed body without Content-Length is capped too
    async def gen():
        for _ in range(300):
            yield b"y" * 1024
    r2 = await client.post("/webhooks/paystack", content=gen())
    assert r2.status_code == 413
    async with engine.connect() as conn:
        assert (await conn.execute(text("SELECT count(*) FROM provider_events"))).scalar() == 0


async def test_oversized_bank_statement_is_rejected(client, settings):
    r = await client.post("/v1/reconciliation/bank-statements", content=b"a" * (settings.max_statement_bytes + 1),
                          headers={"content-type": "text/csv"})
    assert r.status_code == 413


async def test_stored_payload_has_no_card_token_or_personal_data(engine, client, sim):
    d = sim.sign_paystack({"event": "charge.success", "data": {
        "id": 9, "reference": "sec_g", "amount": 100000, "currency": "NGN", "fees": 0, "status": "success",
        "customer": {"email": "ada@example.ng", "phone": "+2348000000000", "first_name": "Ada"},
        "authorization": {"authorization_code": "AUTH_reusable123", "last4": "4081", "bin": "408408"},
        "metadata": {"custom_fields": [{"value": "BVN 22222222222"}]}, "ip_address": "102.89.0.1"}}, "g")
    assert (await send(client, d)).json()["status"] == "applied"
    async with engine.connect() as conn:
        stored = (await conn.execute(text("SELECT payload FROM provider_events"))).scalar()
    flat = str(stored)
    for secret in ("AUTH_reusable123", "ada@example.ng", "+2348000000000", "Ada", "22222222222", "102.89.0.1", "408408"):
        assert secret not in flat
    assert stored["_redacted"] is True and len(stored["_body_sha256"]) == 64
    assert stored["data"]["reference"] == "sec_g" and stored["data"]["amount"] == 100000


async def test_unparseable_authentic_body_is_fingerprinted_not_stored(engine, client, sim):
    d = sim.sign_paystack({"event": "charge.success", "data": {"id": 5, "amount": "abc", "reference": "x",
                                                               "customer": {"email": "leak@example.ng"}}}, "bad")
    assert (await send(client, d)).json()["status"] == "failed"
    async with engine.connect() as conn:
        stored = (await conn.execute(text("SELECT payload::text FROM provider_events"))).scalar()
    assert "leak@example.ng" not in stored and "_unparseable" in stored


async def _funded_payout(client, sim, ref):
    await send(client, sim.paystack_charge(f"fund_{ref}", 1_000_000, fee=0))
    r = await client.post("/v1/payouts", json={"provider": "paystack", "amount_minor": 400_000, "reference": ref},
                          headers={"Idempotency-Key": f"key-{ref}"})
    return r.json()


async def test_system_transactions_cannot_be_reversed_by_hand(client, sim):
    p = await _funded_payout(client, sim, "sec_h_po")
    r = await client.post(f"/v1/transactions/{p['initiation_txn_id']}/reverse", json={"reason": "oops"},
                          headers={"Idempotency-Key": "sec-h-key-2"})
    assert r.status_code == 409 and r.json()["error"] == "system_transaction"
    w = await send(client, sim.paystack_transfer("transfer.success", "sec_h_po", 400_000, 5))
    assert w.json()["status"] == "applied"  # state machine intact


@pytest.mark.parametrize("kind", ["charge", "settlement", "payout_initiation", "refund", "reversal"])
async def test_system_kinds_cannot_be_posted_by_hand(client, kind):
    r = await client.post("/v1/transactions", headers={"Idempotency-Key": f"sec-kind-{kind}"}, json={
        "kind": kind, "entries": [{"account_code": "assets:paystack:clearing", "amount_minor": 5},
                                  {"account_code": "liabilities:customer_funds", "amount_minor": -5}]})
    assert r.status_code == 409 and r.json()["error"] == "system_transaction"


async def test_manual_kinds_still_work_and_can_be_reversed(client):
    r = await client.post("/v1/transactions", headers={"Idempotency-Key": "sec-manual-1"}, json={
        "kind": "capital", "entries": [{"account_code": "assets:bank:settlement", "amount_minor": 500},
                                       {"account_code": "equity:capital", "amount_minor": -500}]})
    assert r.status_code == 201
    rev = await client.post(f"/v1/transactions/{r.json()['id']}/reverse", json={"reason": "test entry"},
                            headers={"Idempotency-Key": "sec-manual-2"})
    assert rev.status_code == 201 and rev.json()["kind"] == "manual_reversal"


def test_dependencies_are_locked_with_hashes_and_image_is_pinned():
    _repo_file("Dockerfile")
    lock = open("requirements.lock").read()
    assert "--hash=sha256:" in lock and "fastapi==" in lock and "pytest" not in lock
    dockerfile = open("Dockerfile").read()
    assert "python@sha256:" in dockerfile and "--require-hashes" in dockerfile
    runtime = dockerfile.split("AS runtime")[1].split("AS test")[0]
    assert "COPY tests" not in runtime and "requirements-dev" not in runtime


# --------------------------------------------------------------------------- low


async def test_reused_payout_reference_with_new_key_is_409_and_moves_no_money(client, engine, sim):
    await send(client, sim.paystack_charge("sec_i_fund", 1_000_000, fee=0))
    body = {"provider": "paystack", "amount_minor": 1000, "reference": "sec_i_ref"}
    assert (await client.post("/v1/payouts", json=body, headers={"Idempotency-Key": "sec-i-key-1"})).status_code == 201
    r = await client.post("/v1/payouts", json=body, headers={"Idempotency-Key": "sec-i-key-2"})
    assert r.status_code == 409 and r.json()["error"] == "duplicate_reference"
    async with engine.connect() as conn:
        n = (await conn.execute(text("SELECT count(*) FROM transactions WHERE kind='payout_initiation'"))).scalar()
    assert n == 1


async def test_out_of_range_inputs_are_422(client):
    cases = [
        client.get("/v1/events?limit=-1"),
        client.get("/v1/events?limit=100000"),
        client.get("/v1/events?status=drop"),
        client.post("/v1/transactions", headers={"Idempotency-Key": "sec-j-key-1"}, json={"entries": [
            {"account_code": "assets:bank:settlement", "amount_minor": 2**63},
            {"account_code": "equity:capital", "amount_minor": -(2**63)}]}),
        client.post("/v1/payouts", headers={"Idempotency-Key": "sec-j-key-2"},
                    json={"provider": "paystack", "amount_minor": 10**16}),
        client.get("/v1/reconciliation/breaks?resolution=everything"),
    ]
    for coro in cases:
        assert (await coro).status_code == 422


def test_provider_amounts_are_bounded():
    from app.money import MoneyError, to_minor
    from app.providers import PayloadError

    with pytest.raises(MoneyError):
        to_minor("1E+999999999", "NGN")  # must not try to build a billion-digit int
    with pytest.raises(PayloadError):
        paystack.normalize({"event": "charge.success", "data": {"id": 1, "reference": "r", "amount": 10**19}}, b"{}")
    with pytest.raises(PayloadError):
        paystack.normalize({"event": "refund.processed", "data": {
            "id": 1, "transaction_reference": "r", "refund_reference": "rf", "amount": -500}}, b"{}")
    with pytest.raises(PayloadError):
        paystack.normalize({"event": "refund.processed", "data": {
            "id": 1, "transaction_reference": "r", "refund_reference": "rf", "amount": 0}}, b"{}")


async def test_legacy_signature_refused_when_whsec_configured(client, sim):
    d = sim.paystack_charge("sec_l", 100_000)
    r = await client.post(d.path, content=d.body, headers={
        "content-type": "application/json", "x-paystack-signature": paystack.sign_legacy(d.body, PAYSTACK_SK)})
    assert r.status_code == 401


async def test_edited_migration_is_detected(owner_engine, tmp_path, monkeypatch):
    import shutil

    for f in db.migration_files():
        shutil.copy(f, tmp_path / f.name)
    (tmp_path / "002_ingestion.sql").write_text((tmp_path / "002_ingestion.sql").read_text() + "\n-- edited\n")
    monkeypatch.setattr(db, "MIGRATIONS_DIR", tmp_path)
    with pytest.raises(db.MigrationChecksumMismatch, match="002_ingestion.sql"):
        await db.migrate(owner_engine)


def test_api_docs_hidden_in_production():
    prod = create_app(Settings(_env_file=None, app_env="production", api_key=API_KEY))
    dev = create_app(Settings(_env_file=None, app_env="dev", api_key=API_KEY))
    assert prod.openapi_url is None and prod.docs_url is None
    assert dev.openapi_url == "/openapi.json"
