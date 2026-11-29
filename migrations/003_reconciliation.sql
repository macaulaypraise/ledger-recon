-- 003_reconciliation.sql

CREATE TABLE bank_statements (
    id             uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    account_code   text NOT NULL REFERENCES accounts (code),
    filename       text NOT NULL DEFAULT '',
    -- Re-uploading the same file is a no-op. Identical lines INSIDE one file are
    -- kept: a bank can genuinely double-credit, and reconciliation must see it.
    content_sha256 text NOT NULL UNIQUE,
    line_count     int NOT NULL,
    imported_at    timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE bank_statement_lines (
    id             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    statement_id   uuid NOT NULL REFERENCES bank_statements (id),
    line_no        int NOT NULL,
    value_date     date NOT NULL,
    reference      text NOT NULL DEFAULT '',
    narration      text NOT NULL DEFAULT '',
    amount_minor   bigint NOT NULL CHECK (amount_minor <> 0),  -- credit > 0, debit < 0
    currency       char(3) NOT NULL,
    matched_txn_id uuid REFERENCES transactions (id),
    match_status   text NOT NULL DEFAULT 'unmatched'
                   CHECK (match_status IN ('unmatched', 'matched', 'exception')),
    UNIQUE (statement_id, line_no)
);
CREATE INDEX bank_lines_reference_idx ON bank_statement_lines (reference);
CREATE INDEX bank_lines_unmatched_idx ON bank_statement_lines (id) WHERE match_status = 'unmatched';

CREATE TABLE recon_runs (
    id          uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    as_of       timestamptz NOT NULL,
    started_at  timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    summary     jsonb NOT NULL DEFAULT '{}'::jsonb
);

CREATE TABLE recon_breaks (
    id                bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id            uuid NOT NULL REFERENCES recon_runs (id),
    break_type        text NOT NULL CHECK (break_type IN (
                          'missing_in_ledger', 'missing_in_bank', 'duplicate', 'amount_mismatch',
                          'stuck_reversal', 'stuck_payout', 'status_conflict', 'ledger_integrity')),
    source            text NOT NULL,             -- ledger | provider | bank
    provider          text,
    reference         text,
    expected_minor    bigint,
    actual_minor      bigint,
    details           jsonb NOT NULL DEFAULT '{}'::jsonb,
    resolution        text NOT NULL CHECK (resolution IN ('open', 'auto_resolved')),
    resolution_txn_id uuid REFERENCES transactions (id),
    created_at        timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX recon_breaks_run_idx ON recon_breaks (run_id);
