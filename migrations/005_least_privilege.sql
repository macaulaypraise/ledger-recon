-- 005_least_privilege.sql
-- The app connects as `ledger_app`, which can append to the ledger but cannot
-- rewrite it: no UPDATE/DELETE/TRUNCATE on transactions/entries, no UPDATE on
-- accounts, no DDL, and (not being a superuser or owner) no way to disable
-- triggers or set session_replication_role. Migrations run as the schema owner.
--
-- Roles are cluster-level and created once by scripts/db/bootstrap.sql. If the
-- role does not exist (e.g. a throwaway single-user setup) the grants are skipped.

-- Balances change only through this trigger. Running it as the function owner
-- means the app role needs no UPDATE privilege on accounts at all.
ALTER FUNCTION trg_apply_balance() SECURITY DEFINER SET search_path = public, pg_temp;
REVOKE ALL ON FUNCTION trg_apply_balance() FROM PUBLIC;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ledger_app') THEN
        RAISE NOTICE 'role ledger_app does not exist; skipping grants (run scripts/db/bootstrap.sql)';
        RETURN;
    END IF;

    GRANT USAGE ON SCHEMA public TO ledger_app;
    GRANT SELECT ON ALL TABLES IN SCHEMA public TO ledger_app;
    GRANT USAGE ON ALL SEQUENCES IN SCHEMA public TO ledger_app;

    -- append-only ledger
    GRANT INSERT ON transactions, entries TO ledger_app;

    -- business state: insert + update of the columns that legitimately change
    GRANT INSERT ON provider_events, charges, payouts, bank_statements, bank_statement_lines, recon_runs, recon_breaks
        TO ledger_app;
    GRANT UPDATE (status, result, attempts, duplicate_deliveries, last_error, next_attempt_at, processed_at)
        ON provider_events TO ledger_app;
    GRANT UPDATE (refunded_minor, settlement_txn_id) ON charges TO ledger_app;
    GRANT UPDATE (status, updated_at) ON payouts TO ledger_app;
    GRANT UPDATE (match_status, matched_txn_id) ON bank_statement_lines TO ledger_app;
    GRANT UPDATE (finished_at, summary) ON recon_runs TO ledger_app;
END $$;
