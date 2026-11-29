# ledger-recon

[![CI](https://github.com/macaulaypraise/ledger-recon/actions/workflows/ci.yml/badge.svg)](https://github.com/macaulaypraise/ledger-recon/actions/workflows/ci.yml)

A Postgres double-entry ledger with idempotent webhook ingestion (Paystack and Flutterwave v4) and a reconciliation engine. The engine matches provider events against the ledger and a bank statement, flags breaks, and fixes the ones it can fix safely.

It's built to answer the question Nigerian fintech teams ask every day: *the customer was debited, so where did the money go, and has it come back?*

```
make db && make chaos
...
RECONCILIATION  (18 breaks: 6 auto-resolved, 12 open)
  amount_mismatch    open=2   auto_resolved=0
  duplicate          open=1   auto_resolved=0
  missing_in_bank    open=2   auto_resolved=0
  missing_in_ledger  open=2   auto_resolved=3
  status_conflict    open=2   auto_resolved=0
  stuck_payout       open=3   auto_resolved=0
  stuck_reversal     open=0   auto_resolved=3

INVARIANTS
  [PASS] trial balance is zero
  [PASS] cached balances == sum(entries)
  [PASS] each charge booked exactly once
  [PASS] tampered webhook rejected (401)
  [PASS] duplicate payout requests created one payout each
  [PASS] every payout ends in the provider's true state
  [PASS] customer funds == charges - refunds - payouts that left
  [PASS] only genuinely stuck payouts remain in flight
  [PASS] bank balance == matched settlements
  [PASS] reconciliation found exactly the injected breaks
  [PASS] second run: auto-fixes not repeated, open breaks re-reported
  [PASS] break lifecycle: one tracked row per open problem after two runs
  [PASS] chaos ran as the least-privilege app role
RESULT: ALL CHECKS PASSED
```

In that run, about 290 webhook deliveries for roughly 120 underlying events arrived duplicated (up to 4×), shuffled, concurrent, partly lost and partly contradictory. No money was double-booked, and every break the script injected was found.

---

## Quick start

```bash
cp .env.example .env         # then set API_KEY (>= 32 chars) and your sandbox secrets
make db                      # Postgres 16 in Docker; first start creates the roles and databases
pip install --require-hashes -r requirements-dev.lock
make test                    # 95 tests against real Postgres, as the least-privilege app role
make chaos                   # break it on purpose, watch it heal
make run                     # API on 127.0.0.1:8000 (docs at /docs when APP_ENV=dev)
make worker                  # retries pending webhook events
```

Or run everything in containers with `make up` (API + worker + Postgres). If you already have a local Postgres, run `make bootstrap` once instead of `make db`.

Poke a running server with correctly signed webhooks:

```bash
python -m scripts.send_webhook paystack-charge ORDER_123 150000 --times 3   # 3 identical deliveries, booked once
python -m scripts.send_webhook paystack-refund ORDER_123 50000
curl -H "X-API-Key: $API_KEY" localhost:8000/v1/accounts
```

## Architecture

```mermaid
flowchart LR
    PS[Paystack test mode] -- "charge / refund / transfer webhooks" --> WH
    FW[Flutterwave v4 sandbox] -- "charge.completed" --> WH
    subgraph API [FastAPI]
      WH["/webhooks/{provider}<br/>verify signature → normalise"] --> INBOX[(provider_events<br/>inbox, UNIQUE dedupe key)]
      PAY["/v1/payouts<br/>Idempotency-Key"] --> LEDGER
      INBOX -- "apply (inline, then worker)" --> SM[event state machine]
      SM --> LEDGER[(transactions + entries<br/>balanced, immutable)]
    end
    BANK[Bank statement CSV] --> LINES[(bank_statement_lines)]
    subgraph RECON [Reconciliation run]
      R1[1 stale inbox events] --> R2[2 conflicts] --> R3[3 ledger integrity] --> R4[4 stuck payouts → requery] --> R5[5 bank matching → settle] --> R6[6 unsettled past SLA]
    end
    INBOX --> RECON
    LEDGER --> RECON
    LINES --> RECON
    REQ[Provider requery<br/>Paystack transfer/verify] <--> R4
    RECON --> BRK[(recon_breaks<br/>open / auto_resolved)]
    RECON -- "reversals, settlements<br/>(idempotent)" --> LEDGER
```

### Money model

All amounts are `BIGINT` minor units (kobo), signed: **debit > 0, credit < 0**. A transaction is valid only if its entries sum to zero per currency.

| Event | Debit | Credit |
|---|---|---|
| Charge succeeded | `assets:<provider>:clearing` (net) + `expenses:provider_fees` (fee) | `liabilities:customer_funds` (gross) |
| Refund processed | `liabilities:customer_funds` | `assets:<provider>:clearing` |
| Payout initiated | `liabilities:customer_funds` | `liabilities:payouts_in_flight` |
| Payout succeeded | `liabilities:payouts_in_flight` | `assets:<provider>:clearing` |
| Payout failed / reversed while pending | *exact reversal of the initiation* | |
| Payout reversed after success | `assets:<provider>:clearing` | `liabilities:customer_funds` |
| Settlement matched on bank statement | `assets:bank:settlement` | `assets:<provider>:clearing` |

### Invariants enforced by Postgres, not just the app

| Invariant | Mechanism (`migrations/001_ledger.sql`) |
|---|---|
| Every transaction balances and has ≥ 2 entries | `DEFERRABLE INITIALLY DEFERRED` constraint triggers on both `transactions` and `entries`, checked at COMMIT. The service fires them early with `SET CONSTRAINTS … IMMEDIATE` inside a savepoint, so errors surface where they happen |
| Entry currency = account currency | Composite FK `(account_id, currency) → accounts(id, currency)` |
| History is append-only | `UPDATE`/`DELETE`/`TRUNCATE` triggers raise; corrections are reversals |
| No overdraft on accounts that forbid it | Cached balance updated by trigger + `CHECK` on the account's normal side |
| Cached balance can't be edited by hand | Guard trigger allows a balance change only from inside the entries trigger (`pg_trigger_depth()`) |
| A transaction is reversed at most once | `UNIQUE (reverses_transaction_id)`, which also makes auto-reversal safe to retry |
| The app itself can't switch any of this off | The app connects as `ledger_app` (`migrations/005_least_privilege.sql`): `INSERT`/`SELECT` only on the ledger, column-level `UPDATE` on business tables, no DDL, not an owner or superuser, so it can't disable triggers or set `session_replication_role`. Balances are updated by a `SECURITY DEFINER` trigger, so the app needs no `UPDATE` on `accounts`. In production the API refuses to start if it is connected as a superuser or the schema owner |
| No deadlocks between concurrent postings | Entries inserted in account-id order, so row locks are always taken in the same order |

The tests prove each of these by going around the app with raw SQL, as both the app role and the schema owner (`tests/test_ledger.py`, `tests/test_security.py`).

### Idempotency, at three levels

1. **HTTP:** `Idempotency-Key` header on `/v1/transactions`, `/v1/payouts` and `/reverse`. Replaying a request returns the original with `Idempotent-Replayed: true`. Reusing a key with different content returns `409`.
2. **Delivery:** `UNIQUE (provider, dedupe_key)` on the inbox. Retries of an identical webhook are counted (`duplicate_deliveries`) and acknowledged with `200`, so the provider stops retrying.
3. **Business:** ledger keys such as `charge:<provider>:<reference>`. The same charge delivered under two different webhook ids (Flutterwave does this) is booked once. The key's `request_hash` covers only the financial content, so a retry with different free text still counts as the same request.

### Out-of-order delivery

The inbox is transactional. An event whose dependency doesn't exist yet (a refund before its charge, or `transfer.failed` before our payout row commits) raises `RetryLater` and stays `pending` with exponential backoff. The payout state machine never moves money on a regression:

```
pending ──success──▶ succeeded ──reversed──▶ reversed
   │                                   ▲
   ├──failed──▶ failed                 │
   └──reversed (success lost/late) ────┘     late "success" after failed/reversed → conflict, no money moves
```

### Reconciliation breaks

| Break | Source | Meaning | Auto-fix? |
|---|---|---|---|
| `missing_in_ledger` | provider | Provider confirms something we never booked (lost or stuck webhook) | ✅ applied from the stale event or from a provider requery |
| `missing_in_ledger` | bank | Bank credit or debit with no booked charge (ghost credit, bank charges) | ❌ open. Re-checked every run and heals if the charge arrives later |
| `missing_in_bank` | bank | Charge settled by nobody after `SETTLEMENT_SLA_HOURS` | ❌ chase the provider's settlement report |
| `duplicate` | bank / ledger | Bank double credit, or a double booking (defence in depth; idempotency should make this impossible) | ❌ |
| `amount_mismatch` | provider / bank | Provider contradicts the ledger, over-refund, or the settlement amount is wrong | ❌ the engine never overwrites a booking |
| `stuck_reversal` | provider | Provider says failed/reversed but the customer's money is still in flight | ✅ reversal posted (once, DB-enforced) |
| `stuck_payout` | ledger | Pending past `PAYOUT_SLA_HOURS` (48 h, matching CBN's interbank refund window) and the provider says pending/unknown | ❌ **deliberately**. Reversing an unconfirmed transfer that actually landed pays the customer twice |
| `status_conflict` | provider | Provider contradicts itself (success after reversal) | ❌ |
| `ledger_integrity` | ledger | Trial balance ≠ 0 or cache drift | ❌ page someone |

Each problem is tracked as **one row** identified by a fingerprint, not copied on every run:

```
open ──(a person acknowledges it, with a note)──▶ acknowledged
open / acknowledged ──(a later run no longer sees it)──▶ cleared
(the engine fixed it) ──▶ auto_resolved, with the ledger transaction that fixed it
```

A run updates `last_seen_run_id` and `occurrences` on problems it still sees, and clears the ones it doesn't. Auto-fixes go through ledger idempotency keys, so re-running is safe. Runs are serialised with a Postgres advisory lock.

Provider requeries for stuck payouts run concurrently (`REQUERY_CONCURRENCY`) inside a total time budget (`REQUERY_BUDGET_SECONDS`). If a provider is slow or down, the payouts it didn't get to are reported as `stuck_payout` with `requery_status: not_checked` and retried on the next run, so the run never hangs while holding the lock.

## Provider facts this depends on (checked 27 Nov 2026)

| | Paystack | Flutterwave v4 |
|---|---|---|
| Signature header | `Paystack-Signature: t=<unix>,v1=<whk_kid>:<hex>`, with legacy `X-Paystack-Signature` as a fallback | `flutterwave-signature` (v3's `verif-hash` is rejected) |
| Algorithm | HMAC-SHA512 over `"{t}." + raw body`, keyed with the `whsec_` secret. ±300 s tolerance. Any `v1` may match (rotation) | base64 HMAC-SHA256 over the raw body, keyed with the secret hash |
| Amounts | integer kobo | **major units** (decimal), parsed with `parse_float=Decimal` and converted exactly; sub-kobo precision is rejected, not rounded |
| Covered here | `charge.success`, `refund.processed`, `transfer.success/failed/reversed` | `charge.completed` only |

Signatures are always verified against the **raw bytes**. Re-serialising parsed JSON breaks them. The legacy Paystack header has no timestamp, so it is accepted only when no `whsec_` secret is configured, or when `PAYSTACK_ACCEPT_LEGACY_SIGNATURE=true` for the short window before Paystack starts sending the new header. Otherwise an attacker could strip the new header and fall back to the weaker scheme.

**Unverified, so check in your sandbox before trusting it:** Flutterwave v4's fee field (`data.fees`) and its transfer/refund webhook shapes. These came from secondary sources, which is why v1 only handles Flutterwave charges. Paystack refund webhook amounts are assumed to be kobo.

## Pointing real sandboxes at it

1. Get the Paystack test-mode webhook signing secret (`whsec_…`) and the Flutterwave v4 sandbox secret hash, and put them in `.env`.
2. Expose the API: `cloudflared tunnel --url http://localhost:8000` (or ngrok).
3. Set the webhook URLs to `https://<tunnel>/webhooks/paystack` and `/webhooks/flutterwave`.
4. Make test payments with Paystack test cards. Set `REQUERY_CLIENT=paystack` to let reconciliation verify stuck transfers against `GET /transfer/verify/:reference`.

## API

| Method | Path | Notes |
|---|---|---|
| POST | `/webhooks/{paystack,flutterwave}` | Body capped at 256 KiB before the signature is checked (`413`). `401` if the signature is invalid or malformed. `200` once stored, including duplicates and unparseable-but-authentic bodies (kept as `failed` for a human) |
| POST | `/v1/transactions` | Manual balanced posting, kinds `manual`, `adjustment`, `correction`, `capital` only. `Idempotency-Key` required |
| POST | `/v1/transactions/{id}/reverse` | Manual kinds only. System transactions (charges, payouts, settlements) are corrected through their own flows, so they can't drift from their state machines |
| GET | `/v1/accounts`, `/v1/ledger/integrity` | Balances, trial balance, drift |
| POST / GET | `/v1/payouts`, `/v1/payouts/{provider}/{ref}` | Idempotent payout initiation |
| GET / POST | `/v1/events`, `/v1/events/process`, `/v1/events/{id}/requeue` | Inbox inspection, manual worker pass, send a `failed` event back to the worker |
| POST | `/v1/reconciliation/bank-statements` | `text/csv` body: `value_date,reference,narration,amount,currency` |
| POST / GET | `/v1/reconciliation/runs`, `/v1/reconciliation/runs/{id}` | Optional `as_of` for "what will be overdue on Monday?" |
| GET / POST | `/v1/reconciliation/breaks?resolution=active`, `/v1/reconciliation/breaks/{id}/acknowledge` | The break queue; acknowledge with a note |
| GET | `/metrics` | Prometheus text: inbox by status, oldest pending event age, payouts by status, active breaks, last run time, trial balance, HTTP and webhook counters |
| GET | `/healthz` | `503` while migrations are pending; the Docker health check and the worker both wait on it |

All `/v1` routes and `/metrics` need `X-API-Key`, compared in constant time. The CLI has the same operations: `python -m app.cli {migrate,worker,reconcile,import-bank,integrity}`.

## Security model

| Concern | What's in place |
|---|---|
| Admin API | One static `X-API-Key`, constant-time compare. In production (`APP_ENV`, the default) the API refuses to start with a missing, placeholder or short (< 32 chars) key. `/docs` and `/openapi.json` are disabled in production |
| Webhooks | Signature checked on raw bytes. Malformed headers return `401`, never `500`. Bodies capped before buffering. Inbox dedupe, plus timestamps on the new Paystack scheme, stop replays |
| Database | Separate owner and app roles. Postgres is bound to `127.0.0.1` in compose. The app refuses to run as superuser or owner in production |
| Personal data | Stored webhook payloads are an allow-list projection: ids, references, amounts, statuses and timestamps. No customer email, phone, names or IP, and no Paystack `authorization` object (its `authorization_code` plus your secret key can charge the card again). A SHA-256 of the original body is kept for investigations. This also follows the Nigeria Data Protection Act's data-minimisation principle |
| Destructive tooling | `reset_schema` refuses any database not named `*_test` or `*_chaos`. Tests read only `TEST_DATABASE_URL`, and the chaos script only `CHAOS_DATABASE_URL`, never `DATABASE_URL` |
| Supply chain | Hashed lockfiles (`requirements.lock`, `requirements-dev.lock`, `make lock`). Base image pinned by digest. The runtime image contains no tests or dev tools and runs as a non-root user |
| Migrations | Applied files are checksummed; editing one after it ran stops startup. Add a new migration instead |
| Observability | JSON logs with a request ID on every line, `X-Request-ID` propagated (or generated) |

`tests/test_security.py` started as the proof-of-concept tests from the 28 Nov 2026 review and now guards each fix.

**Still on you when deploying:** TLS in front of the API, network-level restriction of `/v1` and `/metrics` (VPN or allowlist), real secrets management instead of `.env`, and optionally Paystack's published webhook IP allowlist plus rate limiting at the proxy.

## Known limits and next steps

These are real gaps, not modesty:

- **Provider dispatch for payouts isn't wired.** The ledger side is complete; sending the transfer belongs in a transactional outbox. The stuck-payout check is what catches a crash between the two.
- **Settlement is modelled per transaction (T+1).** Paystack usually settles in batches, so one bank line covers N charges and fees net out. Batch matching (subset-sum on a settlement report) is the obvious next feature. Refunds are assumed to be settled separately, not netted.
- **Hot accounts.** `customer_funds` and the clearing accounts take a row lock on every posting, which caps throughput per account (fine at sandbox scale). The fixes are per-customer wallet accounts, sharded balance rows, or async balance projection.
- **Conflicts are first-come-first-served.** If two contradictory `charge.success` events race, the first is booked and the second flagged. Production should requery the provider's verify endpoint on conflict.
- **Break workflow is basic:** acknowledge and auto-clear exist, but there's no assignment, SLA or alerting on breaks. There are no per-customer wallets. Only NGN is configured.
- **Auth is one shared admin key.** Per-client keys with scopes (read-only ops versus posting) are the next step if more than one system calls `/v1`.
- Migrations are plain SQL with a small advisory-locked, checksummed runner. Swap in Alembic if the schema starts moving fast.

## Layout

```
migrations/      001 ledger + invariants · 002 inbox, charges, payouts · 003 bank + recon · 004 chart of accounts
                 005 least-privilege grants · 006 break lifecycle + indexes
scripts/db/      bootstrap.sql: owner + app roles and databases (run once per cluster)
app/ledger.py    posting, reversal, idempotency, integrity report
app/providers/   signature verification + normalisation (paystack.py, flutterwave.py)
app/ingestion.py inbox, event state machine, worker, drain
app/payouts.py   idempotent payout initiation
app/recon.py     reconciliation engine
app/requery.py   provider requery (Paystack real, Fake for tests/chaos)
app/bank_csv.py  statement import (file-level dedupe; in-file duplicates are kept on purpose)
app/api.py       FastAPI app · app/cli.py operations
app/observability.py  JSON logs, request IDs, /metrics
app/providers/redact.py  allow-list projection of stored payloads
scripts/chaos.py seeded chaos run with invariant checks · scripts/send_webhook.py
tests/           ledger invariants, providers, ingestion ordering, reconciliation, security regressions,
                 operations (95 tests)
```
