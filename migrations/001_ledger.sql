-- 001_ledger.sql
-- Double-entry ledger. The database, not the application, is the last line of
-- defence for every money invariant:
--   1. every transaction has >= 2 entries and sums to zero per currency (deferred constraint triggers)
--   2. an entry's currency must equal its account's currency            (composite foreign key)
--   3. posted history is immutable                                       (UPDATE/DELETE/TRUNCATE blocked)
--   4. an account cannot go past zero on its normal side unless allowed  (CHECK on cached balance)
--   5. a transaction can be reversed at most once                        (UNIQUE reverses_transaction_id)
--
-- Sign convention: amount > 0 is a DEBIT, amount < 0 is a CREDIT, in integer minor units (kobo).

CREATE TYPE account_type AS ENUM ('asset', 'liability', 'equity', 'revenue', 'expense');

CREATE TABLE accounts (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    code            text NOT NULL UNIQUE CHECK (code ~ '^[a-z0-9_]+(:[a-z0-9_]+)*$'),
    name            text NOT NULL,
    type            account_type NOT NULL,
    currency        char(3) NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    allow_overdraft boolean NOT NULL DEFAULT false,
    -- Cached signed balance, maintained ONLY by trg_entries_apply_balance.
    balance         bigint NOT NULL DEFAULT 0,
    created_at      timestamptz NOT NULL DEFAULT now(),
    UNIQUE (id, currency),
    CONSTRAINT balance_within_normal_side CHECK (
        allow_overdraft
        OR (type IN ('asset', 'expense') AND balance >= 0)
        OR (type IN ('liability', 'equity', 'revenue') AND balance <= 0)
    )
);

CREATE TABLE transactions (
    id                      uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    idempotency_key         text NOT NULL UNIQUE,
    -- sha256 of the financial content only (kind, external_ref, legs), so a retry
    -- with different free-text metadata is still recognised as the same request.
    request_hash            text NOT NULL,
    kind                    text NOT NULL,
    description             text NOT NULL DEFAULT '',
    external_ref            text,
    reverses_transaction_id uuid UNIQUE REFERENCES transactions (id),
    metadata                jsonb NOT NULL DEFAULT '{}'::jsonb,
    posted_at               timestamptz NOT NULL DEFAULT now(),
    CHECK (reverses_transaction_id IS DISTINCT FROM id)
);
CREATE INDEX transactions_kind_ref_idx ON transactions (kind, external_ref);

CREATE TABLE entries (
    id             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    transaction_id uuid NOT NULL REFERENCES transactions (id),
    account_id     uuid NOT NULL,
    currency       char(3) NOT NULL,
    amount         bigint NOT NULL CHECK (amount <> 0),
    FOREIGN KEY (account_id, currency) REFERENCES accounts (id, currency)
);
CREATE INDEX entries_transaction_idx ON entries (transaction_id);
CREATE INDEX entries_account_idx ON entries (account_id);

-- ---------------------------------------------------------------------------
-- Invariant 1: balanced transactions, checked at COMMIT (deferred).
-- ---------------------------------------------------------------------------
CREATE FUNCTION ledger_assert_balanced(p_txn uuid) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
    v_count  int;
    v_bad    record;
BEGIN
    SELECT count(*) INTO v_count FROM entries WHERE transaction_id = p_txn;
    IF v_count < 2 THEN
        RAISE EXCEPTION 'ledger: transaction % has % entries, need at least 2', p_txn, v_count
            USING ERRCODE = 'check_violation';
    END IF;

    SELECT currency, sum(amount) AS total INTO v_bad
    FROM entries WHERE transaction_id = p_txn
    GROUP BY currency HAVING sum(amount) <> 0
    LIMIT 1;
    IF FOUND THEN
        RAISE EXCEPTION 'ledger: transaction % is unbalanced in % by %', p_txn, v_bad.currency, v_bad.total
            USING ERRCODE = 'check_violation';
    END IF;
END $$;

CREATE FUNCTION trg_transactions_balanced() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM ledger_assert_balanced(NEW.id);
    RETURN NULL;
END $$;

CREATE FUNCTION trg_entries_balanced() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM ledger_assert_balanced(NEW.transaction_id);
    RETURN NULL;
END $$;

-- Fires once per transaction row: catches a transaction with zero entries.
CREATE CONSTRAINT TRIGGER transactions_must_balance
    AFTER INSERT ON transactions
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION trg_transactions_balanced();

-- Fires per entry: catches entries appended to an already-committed transaction.
CREATE CONSTRAINT TRIGGER entries_must_balance
    AFTER INSERT ON entries
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION trg_entries_balanced();

-- ---------------------------------------------------------------------------
-- Invariant 3: append-only history. Corrections are made with reversals.
-- ---------------------------------------------------------------------------
CREATE FUNCTION trg_block_mutation() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'ledger: % on % is not allowed; post a reversal instead', TG_OP, TG_TABLE_NAME
        USING ERRCODE = 'insufficient_privilege';
END $$;

CREATE TRIGGER entries_immutable BEFORE UPDATE OR DELETE ON entries
    FOR EACH ROW EXECUTE FUNCTION trg_block_mutation();
CREATE TRIGGER entries_no_truncate BEFORE TRUNCATE ON entries
    FOR EACH STATEMENT EXECUTE FUNCTION trg_block_mutation();
CREATE TRIGGER transactions_immutable BEFORE UPDATE OR DELETE ON transactions
    FOR EACH ROW EXECUTE FUNCTION trg_block_mutation();
CREATE TRIGGER transactions_no_truncate BEFORE TRUNCATE ON transactions
    FOR EACH STATEMENT EXECUTE FUNCTION trg_block_mutation();

-- ---------------------------------------------------------------------------
-- Invariant 4: cached balance + overdraft CHECK. The UPDATE also takes a row
-- lock on the account, which serialises concurrent postings to the same account.
-- ---------------------------------------------------------------------------
CREATE FUNCTION trg_apply_balance() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    UPDATE accounts SET balance = balance + NEW.amount WHERE id = NEW.account_id;
    RETURN NULL;
END $$;

CREATE TRIGGER entries_apply_balance AFTER INSERT ON entries
    FOR EACH ROW EXECUTE FUNCTION trg_apply_balance();

-- Only the entries trigger may change a cached balance. A direct
-- "UPDATE accounts SET balance = ..." runs at trigger depth 1 and is rejected;
-- the update issued from trg_apply_balance runs at depth 2.
CREATE FUNCTION trg_guard_balance() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.balance IS DISTINCT FROM OLD.balance AND pg_trigger_depth() < 2 THEN
        RAISE EXCEPTION 'ledger: account balance can only change by posting entries'
            USING ERRCODE = 'insufficient_privilege';
    END IF;
    IF NEW.currency IS DISTINCT FROM OLD.currency OR NEW.type IS DISTINCT FROM OLD.type THEN
        RAISE EXCEPTION 'ledger: account currency and type are immutable'
            USING ERRCODE = 'insufficient_privilege';
    END IF;
    RETURN NEW;
END $$;

CREATE TRIGGER accounts_guard_balance BEFORE UPDATE ON accounts
    FOR EACH ROW EXECUTE FUNCTION trg_guard_balance();
