import hashlib
import logging
from pathlib import Path

from sqlalchemy import make_url, text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, create_async_engine

log = logging.getLogger(__name__)

MIGRATIONS_DIR = Path(__file__).resolve().parent.parent / "migrations"
_MIGRATION_LOCK_ID = 7_301_001  # arbitrary, app-wide advisory lock id

# Only databases with these name suffixes may ever be wiped by tests or the chaos script.
DISPOSABLE_SUFFIXES = ("_test", "_chaos")


class UnsafeDatabaseError(RuntimeError):
    """Refusing to run a destructive operation against a database that is not disposable."""


class MigrationChecksumMismatch(RuntimeError):
    """An already-applied migration file was edited. Add a new migration instead."""


def make_engine(url: str) -> AsyncEngine:
    return create_async_engine(url, pool_size=10, max_overflow=10, pool_pre_ping=True)


def database_name(url: str) -> str:
    return make_url(url).database or ""


def assert_disposable(url: str) -> None:
    name = database_name(url)
    if not name.endswith(DISPOSABLE_SUFFIXES):
        raise UnsafeDatabaseError(
            f"refusing to wipe database {name!r}: only databases named *{' or *'.join(DISPOSABLE_SUFFIXES)} "
            "can be reset. Point TEST_DATABASE_URL / the chaos DATABASE_URL at a disposable database."
        )


async def _exec_script(conn: AsyncConnection, sql: str) -> None:
    # asyncpg runs multi-statement scripts through the simple query protocol only
    # when no parameters are passed, so go to the driver connection directly.
    raw = await conn.get_raw_connection()
    await raw.driver_connection.execute(sql)


def _checksum(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def migration_files() -> list[Path]:
    return sorted(MIGRATIONS_DIR.glob("*.sql"))


async def migrate(engine: AsyncEngine) -> list[str]:
    """Apply pending migrations in filename order. Safe to call concurrently.

    Run this with the schema-owner role (MIGRATION_DATABASE_URL), never the app role.
    Applied files are checksummed; editing one afterwards fails loudly instead of being
    silently skipped.
    """
    applied_now: list[str] = []
    async with engine.begin() as conn:
        await conn.execute(text("SELECT pg_advisory_xact_lock(:id)"), {"id": _MIGRATION_LOCK_ID})
        await conn.execute(
            text(
                "CREATE TABLE IF NOT EXISTS schema_migrations ("
                " version text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())"
            )
        )
        await conn.execute(text("ALTER TABLE schema_migrations ADD COLUMN IF NOT EXISTS checksum text"))
        done = dict((await conn.execute(text("SELECT version, checksum FROM schema_migrations"))).all())
        for path in migration_files():
            digest = _checksum(path)
            if path.name in done:
                stored = done[path.name]
                if stored is None:  # applied before checksums existed: record, don't fail
                    log.warning("recording checksum for previously applied migration %s", path.name)
                    await conn.execute(text("UPDATE schema_migrations SET checksum = :c WHERE version = :v"),
                                       {"c": digest, "v": path.name})
                elif stored != digest:
                    raise MigrationChecksumMismatch(
                        f"{path.name} changed after it was applied (stored {stored[:12]}, file {digest[:12]})")
                continue
            await _exec_script(conn, path.read_text())
            await conn.execute(text("INSERT INTO schema_migrations (version, checksum) VALUES (:v, :c)"),
                               {"v": path.name, "c": digest})
            applied_now.append(path.name)
    return applied_now


async def pending_migrations(engine: AsyncEngine) -> list[str]:
    """Migration files not yet recorded as applied (readable by the app role)."""
    async with engine.connect() as conn:
        try:
            done = set((await conn.execute(text("SELECT version FROM schema_migrations"))).scalars())
        except Exception:  # noqa: BLE001 - table missing = nothing applied
            return [p.name for p in migration_files()]
    return [p.name for p in migration_files() if p.name not in done]


async def reset_schema(engine: AsyncEngine) -> None:
    """Drop everything. Tests and chaos runs only; refuses non-disposable databases."""
    assert_disposable(engine.url.render_as_string(hide_password=False))
    async with engine.begin() as conn:
        await _exec_script(conn, "DROP SCHEMA public CASCADE; CREATE SCHEMA public;")


async def role_report(engine: AsyncEngine) -> dict[str, object]:
    """Who the app is connected as, and whether that role could bypass ledger protections."""
    async with engine.connect() as conn:
        row = (await conn.execute(text(
            "SELECT current_user AS role, r.rolsuper AS superuser,"
            " COALESCE(pg_has_role(current_user, t.tableowner, 'USAGE'), false) AS owns_ledger"
            " FROM pg_roles r LEFT JOIN pg_tables t ON t.schemaname = 'public' AND t.tablename = 'entries'"
            " WHERE r.rolname = current_user"))).mappings().one()
    return dict(row)
