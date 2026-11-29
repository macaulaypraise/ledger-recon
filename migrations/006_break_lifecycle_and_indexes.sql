-- 006_break_lifecycle_and_indexes.sql
-- Breaks become tracked problems instead of per-run copies: one active row per
-- fingerprint, updated on every run that still sees it, and closed ("cleared")
-- automatically by the first run that no longer sees it.
--
--   open ──(ack by a human)──▶ acknowledged
--   open / acknowledged ──(no longer seen)──▶ cleared
--   (engine fixed it) ──▶ auto_resolved

ALTER TABLE recon_breaks DROP CONSTRAINT recon_breaks_resolution_check;
ALTER TABLE recon_breaks ADD CONSTRAINT recon_breaks_resolution_check
    CHECK (resolution IN ('open', 'acknowledged', 'auto_resolved', 'cleared'));
ALTER TABLE recon_breaks RENAME COLUMN run_id TO first_seen_run_id;
ALTER TABLE recon_breaks
    ADD COLUMN fingerprint      text,
    ADD COLUMN last_seen_run_id uuid REFERENCES recon_runs (id),
    ADD COLUMN occurrences      int NOT NULL DEFAULT 1,
    ADD COLUMN updated_at       timestamptz NOT NULL DEFAULT now(),
    ADD COLUMN resolved_at      timestamptz,
    ADD COLUMN note             text;
UPDATE recon_breaks SET fingerprint = 'legacy:' || id, last_seen_run_id = first_seen_run_id;
ALTER TABLE recon_breaks ALTER COLUMN fingerprint SET NOT NULL, ALTER COLUMN last_seen_run_id SET NOT NULL;

CREATE UNIQUE INDEX recon_breaks_active_fingerprint_idx ON recon_breaks (fingerprint)
    WHERE resolution IN ('open', 'acknowledged');
CREATE INDEX recon_breaks_active_type_idx ON recon_breaks (break_type)
    WHERE resolution IN ('open', 'acknowledged');
CREATE INDEX recon_breaks_last_seen_idx ON recon_breaks (last_seen_run_id);

-- Reconciliation reads these every run; without indexes they are full scans that grow forever.
CREATE INDEX provider_events_attention_idx ON provider_events (status) WHERE status IN ('conflict', 'failed');
CREATE INDEX charges_unsettled_idx ON charges (paid_at) WHERE settlement_txn_id IS NULL;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ledger_app') THEN
        GRANT UPDATE (resolution, resolution_txn_id, last_seen_run_id, occurrences, updated_at, resolved_at, note,
                      details, expected_minor, actual_minor)
            ON recon_breaks TO ledger_app;
    END IF;
END $$;
