"""Operational commands.

    python -m app.cli migrate
    python -m app.cli worker [--interval 2]          # retries pending webhook events
    python -m app.cli reconcile [--as-of ISO8601]    # prints the run summary as JSON
    python -m app.cli import-bank statement.csv
    python -m app.cli integrity
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import signal
from datetime import datetime
from pathlib import Path

from . import bank_csv, ingestion, ledger, recon
from .config import get_settings
from .db import make_engine, migrate, pending_migrations
from .observability import configure_logging
from .requery import requery_from_settings

log = logging.getLogger("ledger-recon")


async def _main(args: argparse.Namespace) -> int:
    settings = get_settings()
    configure_logging(settings.log_json)
    if args.cmd == "migrate":  # schema-owner role, not the app role
        owner = make_engine(settings.migrations_url)
        try:
            print(json.dumps({"applied": await migrate(owner)}))
        finally:
            await owner.dispose()
        return 0
    engine = make_engine(settings.database_url)
    try:
        if args.cmd == "worker":
            stop = asyncio.Event()
            loop = asyncio.get_running_loop()
            for sig in (signal.SIGINT, signal.SIGTERM):
                loop.add_signal_handler(sig, stop.set)
            # Don't start processing against a schema that isn't fully migrated yet.
            while not stop.is_set() and (pending := await pending_migrations(engine)):
                log.info("waiting for migrations: %s", pending)
                try:
                    await asyncio.wait_for(stop.wait(), timeout=args.interval)
                except TimeoutError:
                    pass
            log.info("worker started (interval=%ss)", args.interval)
            while not stop.is_set():
                counts = await ingestion.process_pending(engine)
                if counts:
                    log.info("processed %s", counts)
                try:
                    await asyncio.wait_for(stop.wait(), timeout=args.interval)
                except TimeoutError:
                    pass
        elif args.cmd == "reconcile":
            as_of = datetime.fromisoformat(args.as_of) if args.as_of else None
            result = await recon.run_reconciliation(engine, settings, requery_from_settings(settings), as_of=as_of)
            print(json.dumps(result if args.full else result["summary"], indent=2, default=str))
            return 0 if result["summary"]["ledger_balanced"] else 2
        elif args.cmd == "import-bank":
            async with engine.begin() as conn:
                res = await bank_csv.import_statement(conn, Path(args.file).read_text(encoding="utf-8-sig"),
                                                      filename=Path(args.file).name)
            print(json.dumps(res.__dict__, default=str))
        elif args.cmd == "integrity":
            async with engine.connect() as conn:
                report = await ledger.integrity_report(conn)
            print(json.dumps(report, indent=2, default=str))
            return 0 if report["balanced"] and not report["balance_drift"] else 2
    finally:
        await engine.dispose()
    return 0


def main() -> None:
    p = argparse.ArgumentParser(prog="ledger-recon")
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("migrate")
    w = sub.add_parser("worker")
    w.add_argument("--interval", type=float, default=2.0)
    r = sub.add_parser("reconcile")
    r.add_argument("--as-of")
    r.add_argument("--full", action="store_true", help="print every break, not just the summary")
    i = sub.add_parser("import-bank")
    i.add_argument("file")
    sub.add_parser("integrity")
    raise SystemExit(asyncio.run(_main(p.parse_args())))


if __name__ == "__main__":
    main()
