-- 002_ingestion.sql
-- Transactional inbox for provider webhooks + the business objects they move.

CREATE TABLE provider_events (
    id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    provider        text NOT NULL,              -- paystack | flutterwave | requery
    -- Delivery-level dedupe key: the provider's event id when it has one,
    -- otherwise a key derived from (event type, resource id, status).
    dedupe_key      text NOT NULL,
    event_type      text NOT NULL,              -- raw provider type, e.g. charge.success
    kind            text,                       -- normalised kind, NULL = not handled
    reference       text,
    parent_reference text,                      -- refunds: the charge reference
    amount_minor    bigint,
    fee_minor       bigint NOT NULL DEFAULT 0,
    currency        char(3),
    payload         jsonb NOT NULL,
    status          text NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending', 'applied', 'ignored', 'conflict', 'failed')),
    attempts        int NOT NULL DEFAULT 0,
    duplicate_deliveries int NOT NULL DEFAULT 0,  -- identical deliveries absorbed by the inbox
    last_error      text,
    result          jsonb,
    occurred_at     timestamptz,
    received_at     timestamptz NOT NULL DEFAULT now(),
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    processed_at    timestamptz,
    UNIQUE (provider, dedupe_key)
);
CREATE INDEX provider_events_due_idx ON provider_events (next_attempt_at) WHERE status = 'pending';
CREATE INDEX provider_events_ref_idx ON provider_events (reference);

-- One row per successful charge. Created in the same DB transaction as its ledger posting.
CREATE TABLE charges (
    id                uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    provider          text NOT NULL,
    reference         text NOT NULL,
    amount_minor      bigint NOT NULL CHECK (amount_minor > 0),
    fee_minor         bigint NOT NULL CHECK (fee_minor >= 0 AND fee_minor <= amount_minor),
    currency          char(3) NOT NULL,
    refunded_minor    bigint NOT NULL DEFAULT 0 CHECK (refunded_minor >= 0 AND refunded_minor <= amount_minor),
    paid_at           timestamptz NOT NULL,
    ledger_txn_id     uuid NOT NULL UNIQUE REFERENCES transactions (id),
    settlement_txn_id uuid UNIQUE REFERENCES transactions (id),
    created_at        timestamptz NOT NULL DEFAULT now(),
    UNIQUE (provider, reference)
);
CREATE INDEX charges_reference_idx ON charges (reference);

CREATE TABLE payouts (
    id                uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    provider          text NOT NULL,
    reference         text NOT NULL,
    amount_minor      bigint NOT NULL CHECK (amount_minor > 0),
    currency          char(3) NOT NULL,
    status            text NOT NULL DEFAULT 'pending'
                      CHECK (status IN ('pending', 'succeeded', 'failed', 'reversed')),
    destination       jsonb NOT NULL DEFAULT '{}'::jsonb,
    initiation_txn_id uuid NOT NULL UNIQUE REFERENCES transactions (id),
    created_at        timestamptz NOT NULL DEFAULT now(),
    updated_at        timestamptz NOT NULL DEFAULT now(),
    UNIQUE (provider, reference)
);
CREATE INDEX payouts_pending_idx ON payouts (created_at) WHERE status = 'pending';
