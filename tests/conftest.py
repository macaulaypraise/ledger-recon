import os

import pytest

from app.db import assert_disposable, make_engine, migrate, reset_schema

# Tests NEVER read DATABASE_URL: a production URL exported in the shell or set in a
# container must not be the database the suite wipes. Both URLs must point at a
# database whose name ends in _test (enforced by reset_schema and checked here).
TEST_DATABASE_URL = os.environ.get(
    "TEST_DATABASE_URL", "postgresql+asyncpg://ledger_app:app_dev@localhost:5432/ledger_test")
TEST_MIGRATION_DATABASE_URL = os.environ.get(
    "TEST_MIGRATION_DATABASE_URL", "postgresql+asyncpg://ledger_owner:owner_dev@localhost:5432/ledger_test")
assert_disposable(TEST_DATABASE_URL)
assert_disposable(TEST_MIGRATION_DATABASE_URL)


@pytest.fixture
async def owner_engine():
    eng = make_engine(TEST_MIGRATION_DATABASE_URL)
    await reset_schema(eng)
    await migrate(eng)
    yield eng
    await eng.dispose()


@pytest.fixture
async def engine(owner_engine):
    """The app's view of the database: the least-privilege ledger_app role."""
    eng = make_engine(TEST_DATABASE_URL)
    yield eng
    await eng.dispose()


PAYSTACK_SECRET = "whsec_test_0123456789abcdef"
PAYSTACK_SK = "sk_test_legacy_key"
FLW_HASH = "flw_test_secret_hash_0123456789"
API_KEY = "test-api-key-0123456789abcdef0123456789"


@pytest.fixture
def settings():
    from app.config import Settings

    return Settings(
        _env_file=None,
        app_env="dev",
        database_url=TEST_DATABASE_URL,
        migration_database_url=TEST_MIGRATION_DATABASE_URL,
        api_key=API_KEY,
        paystack_webhook_secrets=PAYSTACK_SECRET,
        paystack_secret_key=PAYSTACK_SK,
        flutterwave_secret_hash=FLW_HASH,
        auto_migrate=False,
    )


@pytest.fixture
def fake_provider():
    from app.requery import FakeProvider

    return FakeProvider()


@pytest.fixture
async def client(engine, settings, fake_provider):
    import httpx

    from app.api import create_app

    app = create_app(settings, requery=fake_provider)
    app.state.engine = engine  # lifespan is not run under ASGITransport; inject the test engine
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test",
                                 headers={"X-API-Key": API_KEY}) as c:
        yield c


@pytest.fixture
def sim():
    from app.simulator import Simulator

    return Simulator(paystack_secret=PAYSTACK_SECRET, flutterwave_hash=FLW_HASH, seed=1)


async def send(client, delivery):
    return await client.post(delivery.path, content=delivery.body, headers=delivery.headers)
