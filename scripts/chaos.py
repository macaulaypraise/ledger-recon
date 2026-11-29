"""Chaos run: break the system on purpose, then watch reconciliation heal it.

What it does (seeded, reproducible break counts):
  1. Collections: Paystack + Flutterwave charges and Paystack refunds, every delivery
     duplicated 1-4x, Flutterwave charges re-sent under new webhook ids, a tampered
     signature, a conflicting amount, all shuffled and fired concurrently.
  2. Payouts: each request sent twice concurrently (client retry); outcomes include
     success, failure, success-then-reversal (often delivered reversed-first), lost
     webhooks the provider later confirms, a payout stuck at the provider, and a
     webhook that arrives before our own payout row exists.
  3. Bank statement: settlement lines with a missing line, a wrong amount, a
     double credit, an unknown credit and a bank charge; uploaded twice.
  4. Reconciliation 72 h later (every SLA elapsed), then invariant checks.

Runs in-process through the real HTTP stack (httpx ASGITransport), so signatures,
routing and the inbox are exercised exactly as in production.

    python -m scripts.chaos --reset   # CHAOS_DATABASE_URL (*_chaos only); --reset wipes that DB
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import random
import sys
import uuid
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

import httpx
from sqlalchemy import text

from app import accounts as acc
from app import ingestion, ledger
from app.api import create_app
from app.config import Settings
from app.db import assert_disposable, make_engine, migrate, reset_schema
from app.money import fmt
from app.requery import FakeProvider, TransferStatus
from app.simulator import Delivery, Simulator, paystack_fee

PAYSTACK_SECRET = "whsec_chaos_demo_secret"
FLW_HASH = "flw_chaos_demo_secret_hash"
API_KEY = "chaos-api-key-0123456789abcdef0123456789"

OUTCOMES = {  # share of payouts
    "success": 0.35,
    "failed": 0.20,
    "success_then_reversed": 0.15,
    "lost_failed": 0.10,
    "lost_success": 0.10,
    "stuck_pending": 0.10,
}
FINAL_STATUS = {
    "success": "succeeded", "failed": "failed", "success_then_reversed": "reversed",
    "lost_failed": "failed", "lost_success": "succeeded", "stuck_pending": "pending", "early_failed": "failed",
}


@dataclass
class Truth:
    charges: dict[str, dict] = field(default_factory=dict)       # ref -> provider, gross, fee
    refunds: int = 0
    payouts: dict[str, dict] = field(default_factory=dict)       # ref -> amount, outcome
    expected_breaks: Counter = field(default_factory=Counter)    # (type, resolution) -> n
    bank_matched_net: int = 0


def allocate(n: int, rng: random.Random) -> list[str]:
    names = list(OUTCOMES)
    counts = {k: int(OUTCOMES[k] * n) for k in names}
    for k in names[: n - sum(counts.values())]:
        counts[k] += 1
    out = [k for k in names for _ in range(counts[k])]
    rng.shuffle(out)
    return out


async def fire(client: httpx.AsyncClient, deliveries: list[Delivery], concurrency: int = 16) -> Counter:
    sem = asyncio.Semaphore(concurrency)
    codes: Counter = Counter()

    async def one(d: Delivery) -> None:
        async with sem:
            r = await client.post(d.path, content=d.body, headers=d.headers)
            codes[r.status_code] += 1

    await asyncio.gather(*(one(d) for d in deliveries))
    return codes


def duplicate(deliveries: list[Delivery], rng: random.Random, max_copies: int) -> list[Delivery]:
    out = [d for d in deliveries for _ in range(rng.randint(1, max_copies))]
    rng.shuffle(out)
    return out


async def main(args: argparse.Namespace) -> int:
    rng = random.Random(args.seed)
    db_url = os.environ.get("CHAOS_DATABASE_URL", "postgresql+asyncpg://ledger_app:app_dev@localhost:5432/ledger_chaos")
    owner_url = os.environ.get("CHAOS_MIGRATION_DATABASE_URL",
                               "postgresql+asyncpg://ledger_owner:owner_dev@localhost:5432/ledger_chaos")
    assert_disposable(db_url)  # the chaos run writes fake money; never point it at a real ledger
    assert_disposable(owner_url)
    settings = Settings(_env_file=None, app_env="dev", database_url=db_url, migration_database_url=owner_url,
                        api_key=API_KEY, paystack_webhook_secrets=PAYSTACK_SECRET,
                        flutterwave_secret_hash=FLW_HASH, auto_migrate=False)
    owner = make_engine(owner_url)
    if args.reset:
        await reset_schema(owner)
    await migrate(owner)
    await owner.dispose()
    engine = make_engine(db_url)

    provider = FakeProvider()
    app = create_app(settings, requery=provider)
    app.state.engine = engine
    sim = Simulator(paystack_secret=PAYSTACK_SECRET, flutterwave_hash=FLW_HASH, seed=args.seed)
    truth = Truth()
    report: dict = {"seed": args.seed}

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://chaos",
                                 headers={"X-API-Key": API_KEY}, timeout=60) as client:
        # ------------------------------------------------------------ 1. collections
        base: list[Delivery] = []
        extra: list[Delivery] = []
        for i in range(args.charges):
            ref = f"chg_{args.seed}_{i:04d}"
            gross = rng.randrange(50_000, 25_000_000, 50)  # NGN 500 - 250,000
            if rng.random() < 0.7:
                fee = paystack_fee(gross)
                base.append(sim.paystack_charge(ref, gross, fee=fee))
                truth.charges[ref] = {"provider": "paystack", "gross": gross, "fee": fee}
                if rng.random() < 0.15:
                    refund = rng.randrange(100, gross // 2, 50)
                    base.append(sim.paystack_refund(ref, refund))
                    truth.refunds += refund
            else:
                fee = gross * 14 // 1000
                charge_id = f"chg_fw_{i:04d}"
                base.append(sim.flutterwave_charge(ref, gross, fee_kobo=fee, charge_id=charge_id))
                truth.charges[ref] = {"provider": "flutterwave", "gross": gross, "fee": fee}
                if rng.random() < 0.3:  # provider re-sends the same charge under a NEW webhook id
                    extra.append(sim.flutterwave_charge(ref, gross, fee_kobo=fee, charge_id=charge_id))

        victim = next(r for r, c in truth.charges.items() if c["provider"] == "paystack")
        conflicting = sim.paystack_charge(victim, truth.charges[victim]["gross"] + 10_000, fee=0, resource_id=1)
        truth.expected_breaks[("amount_mismatch", "open")] += 1
        tampered = sim.paystack_charge("chg_tampered", 100_000)
        tampered = Delivery(tampered.provider, tampered.body.replace(b"100000", b"9900000"), tampered.headers, "tampered")

        wave1 = duplicate(base + extra, rng, args.dup_max) + [tampered]
        rng.shuffle(wave1)
        codes1 = await fire(client, wave1)
        # Sent after the original lands on purpose. If it raced the original, whichever arrived
        # first would be booked and the other flagged; the engine never overwrites a booking.
        codes1.update(await fire(client, [conflicting]))
        wave1.append(conflicting)
        drained1 = await ingestion.drain(engine)
        report["collections"] = {"unique_events": len(base) + len(extra), "deliveries_sent": len(wave1),
                                 "http": dict(codes1), "drain": drained1}

        # ------------------------------------------------------------ 2. payouts
        outcomes = allocate(args.payouts, rng)
        funds_available = sum(c["gross"] for c in truth.charges.values()) - truth.refunds
        budget = funds_available // (args.payouts + 2)
        wave2: list[Delivery] = []
        create_codes: Counter = Counter()
        tid = 1000

        async def create(ref: str, amount: int, key: str) -> None:
            r = await client.post("/v1/payouts", json={"provider": "paystack", "amount_minor": amount,
                                                       "reference": ref}, headers={"Idempotency-Key": key})
            create_codes[r.status_code] += 1

        # early webhook: the provider's failure notice beats our own commit
        early_ref, early_amt = f"po_{args.seed}_early", rng.randrange(10_000, budget, 50)
        await fire(client, [sim.paystack_transfer("transfer.failed", early_ref, early_amt, tid)])
        truth.payouts[early_ref] = {"amount": early_amt, "outcome": "early_failed"}

        creations = [create(early_ref, early_amt, f"key-{early_ref}")]
        for i, outcome in enumerate(outcomes):
            ref, amount, tid = f"po_{args.seed}_{i:03d}", rng.randrange(10_000, budget, 50), tid + 1
            truth.payouts[ref] = {"amount": amount, "outcome": outcome}
            key = f"key-{ref}-{uuid.uuid4().hex[:6]}"
            creations += [create(ref, amount, key), create(ref, amount, key)]  # client retry
            if outcome == "success":
                wave2.append(sim.paystack_transfer("transfer.success", ref, amount, tid))
            elif outcome == "failed":
                wave2.append(sim.paystack_transfer("transfer.failed", ref, amount, tid))
            elif outcome == "success_then_reversed":
                wave2 += [sim.paystack_transfer("transfer.success", ref, amount, tid),
                          sim.paystack_transfer("transfer.reversed", ref, amount, tid)]
            elif outcome == "lost_failed":
                provider.set_transfer("paystack", ref, TransferStatus.FAILED)
                truth.expected_breaks[("stuck_reversal", "auto_resolved")] += 1
            elif outcome == "lost_success":
                provider.set_transfer("paystack", ref, TransferStatus.SUCCEEDED)
                truth.expected_breaks[("missing_in_ledger", "auto_resolved")] += 1
            elif outcome == "stuck_pending":
                provider.set_transfer("paystack", ref, TransferStatus.PENDING)
                truth.expected_breaks[("stuck_payout", "open")] += 1
        await asyncio.gather(*creations)

        wave2 = duplicate(wave2, rng, args.dup_max)
        codes2 = await fire(client, wave2)
        drained2 = await ingestion.drain(engine)
        report["payouts"] = {"payouts": len(truth.payouts), "create_http": dict(create_codes),
                             "deliveries_sent": len(wave2) + 1, "http": dict(codes2), "drain": drained2,
                             "outcomes": dict(Counter(p["outcome"] for p in truth.payouts.values()))}

        # ------------------------------------------------------------ 3. bank statement
        refs = list(truth.charges)
        rng.shuffle(refs)
        missing, wrong, doubled = refs[:2], refs[2], refs[3]
        lines = []
        for ref in refs[2:]:
            c = truth.charges[ref]
            net = c["gross"] - c["fee"]
            if ref == wrong:
                lines.append((ref, net - 100))
                continue
            lines.append((ref, net))
            truth.bank_matched_net += net
            if ref == doubled:
                lines.append((ref, net))
        lines.append(("UNKNOWN_CREDIT_77", 1_500_000))
        lines.append(("", -5_375))  # SMS / stamp duty style bank debit
        rng.shuffle(lines)
        truth.expected_breaks[("missing_in_bank", "open")] += len(missing)
        truth.expected_breaks[("amount_mismatch", "open")] += 1
        truth.expected_breaks[("duplicate", "open")] += 1
        truth.expected_breaks[("missing_in_ledger", "open")] += 2

        csv_text = "value_date,reference,narration,amount,currency\n" + "".join(
            f"2026-11-28,{r},{'SETTLEMENT ' + r if r else 'SMS ALERT CHARGES'},{a / 100:.2f},NGN\n" for r, a in lines)
        if args.write_csv:
            with open(args.write_csv, "w") as fh:
                fh.write(csv_text)
        up1 = await client.post("/v1/reconciliation/bank-statements?filename=chaos.csv", content=csv_text,
                                headers={"content-type": "text/csv"})
        up2 = await client.post("/v1/reconciliation/bank-statements?filename=chaos.csv", content=csv_text,
                                headers={"content-type": "text/csv"})
        report["bank"] = {"lines": len(lines), "first_upload": up1.json(), "second_upload_imported": up2.json()["imported"]}

        # ------------------------------------------------------------ 4. reconcile
        as_of = datetime.now(timezone.utc) + timedelta(hours=72)
        run = (await client.post("/v1/reconciliation/runs", json={"as_of": as_of.isoformat()})).json()
        rerun = (await client.post("/v1/reconciliation/runs", json={"as_of": as_of.isoformat()})).json()

    # ---------------------------------------------------------------- invariants
    checks: list[tuple[str, bool, str]] = []

    def check(name: str, ok: bool, detail: str = "") -> None:
        checks.append((name, ok, detail))

    async with engine.connect() as conn:
        integrity = await ledger.integrity_report(conn)
        q = lambda sql, **p: conn.execute(text(sql), p)  # noqa: E731
        n_charge_txns = (await q("SELECT count(*) FROM transactions WHERE kind='charge'")).scalar()
        n_payouts = (await q("SELECT count(*) FROM payouts")).scalar()
        statuses = dict((await q("SELECT reference, status FROM payouts")).all())
        regressions = (await q("SELECT count(*) FROM provider_events WHERE result->>'reason'='status_regression'")).scalar()
        funds = -await ledger.account_balance(conn, acc.CUSTOMER_FUNDS)
        in_flight = -await ledger.account_balance(conn, acc.PAYOUTS_IN_FLIGHT)
        bank = await ledger.account_balance(conn, acc.BANK)
        active_rows = (await q("SELECT count(*) FROM recon_breaks WHERE resolution IN ('open','acknowledged')")).scalar()
        role = (await q("SELECT current_user")).scalar()

    check("trial balance is zero", integrity["balanced"], str(integrity["trial_balance"]))
    check("cached balances == sum(entries)", not integrity["balance_drift"], str(integrity["balance_drift"])[:200])
    check("each charge booked exactly once", n_charge_txns == len(truth.charges),
          f"{n_charge_txns} booked / {len(truth.charges)} real")
    check("tampered webhook rejected (401)", codes1.get(401, 0) == 1, str(dict(codes1)))
    check("duplicate payout requests created one payout each", n_payouts == len(truth.payouts),
          f"{n_payouts} rows / {len(truth.payouts)} payouts")
    wrong_status = {r: (statuses.get(r), FINAL_STATUS[p["outcome"]]) for r, p in truth.payouts.items()
                    if statuses.get(r) != FINAL_STATUS[p["outcome"]]}
    check("every payout ends in the provider's true state", not wrong_status, str(wrong_status)[:300])

    debited = sum(p["amount"] for p in truth.payouts.values() if FINAL_STATUS[p["outcome"]] in ("succeeded", "pending"))
    expected_funds = sum(c["gross"] for c in truth.charges.values()) - truth.refunds - debited
    check("customer funds == charges - refunds - payouts that left", funds == expected_funds,
          f"{fmt(funds)} vs expected {fmt(expected_funds)}")
    expected_in_flight = sum(p["amount"] for p in truth.payouts.values() if p["outcome"] == "stuck_pending")
    check("only genuinely stuck payouts remain in flight", in_flight == expected_in_flight,
          f"{fmt(in_flight)} vs {fmt(expected_in_flight)}")
    check("bank balance == matched settlements", bank == truth.bank_matched_net, f"{fmt(bank)}")

    found = Counter((b["break_type"], b["resolution"]) for b in run["breaks"])
    expected = Counter(truth.expected_breaks)
    expected[("status_conflict", "open")] += regressions  # late success after a reversal; order is concurrency-dependent
    check("reconciliation found exactly the injected breaks", found == expected,
          f"diff found-expected={dict(found - expected)} expected-found={dict(expected - found)}")
    rerun_found = Counter((b["break_type"], b["resolution"]) for b in rerun["breaks"])
    check("second run: auto-fixes not repeated, open breaks re-reported",
          all(r == "open" for _, r in rerun_found) and sum(rerun_found.values()) == sum(
              v for (t, r), v in expected.items() if r == "open"), str(dict(rerun_found)))

    expected_open = sum(v for (t, r), v in expected.items() if r == "open")
    check("break lifecycle: one tracked row per open problem after two runs", active_rows == expected_open,
          f"{active_rows} active rows vs {expected_open} open problems")
    check("chaos ran as the least-privilege app role", role == "ledger_app", str(role))

    await engine.dispose()

    # ---------------------------------------------------------------- report
    report["recon"] = run["summary"]
    report["checks"] = [{"check": n, "ok": ok, "detail": d} for n, ok, d in checks]
    if args.report:
        with open(args.report, "w") as fh:
            json.dump(report, fh, indent=2, default=str)

    print(f"\nCHAOS RUN  seed={args.seed}  charges={args.charges}  payouts={len(truth.payouts)}")
    print(f"  wave 1  {report['collections']['deliveries_sent']} deliveries for "
          f"{report['collections']['unique_events']} events  http={report['collections']['http']}")
    print(f"  wave 2  {report['payouts']['deliveries_sent']} deliveries  payout creates={report['payouts']['create_http']}")
    s = run["summary"]
    print(f"  absorbed duplicates: {s['duplicates_absorbed']}")
    print(f"\nRECONCILIATION  ({s['breaks_total']} breaks: {s['auto_resolved']} auto-resolved, {s['open']} open)")
    for btype, counts in sorted(s["by_type"].items()):
        print(f"  {btype:<18} open={counts['open']:<3} auto_resolved={counts['auto_resolved']}")
    print("\nINVARIANTS")
    for name, ok, detail in checks:
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}" + ("" if ok else f"  -> {detail}"))
    print(f"\n  customer funds {fmt(funds)} | in flight {fmt(in_flight)} | bank {fmt(bank)}")
    failed = [n for n, ok, _ in checks if not ok]
    print("\nRESULT:", "ALL CHECKS PASSED" if not failed else f"{len(failed)} CHECK(S) FAILED")
    return 1 if failed else 0


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--seed", type=int, default=2026)
    p.add_argument("--charges", type=int, default=80)
    p.add_argument("--payouts", type=int, default=30)
    p.add_argument("--dup-max", type=int, default=4)
    p.add_argument("--reset", action="store_true", help="drop and recreate the schema first (destroys data)")
    p.add_argument("--report", help="write a JSON report here")
    p.add_argument("--write-csv", help="also save the generated bank statement here")
    sys.exit(asyncio.run(main(p.parse_args())))
