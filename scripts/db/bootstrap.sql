-- Run ONCE per Postgres cluster as a superuser:
--   psql -U postgres -v owner_password=... -v app_password=... -f scripts/db/bootstrap.sql
--
-- ledger_owner  owns the schema and runs migrations (MIGRATION_DATABASE_URL)
-- ledger_app    what the API and worker connect as (DATABASE_URL): append-only on the ledger
\set ON_ERROR_STOP on

SELECT 'CREATE ROLE ledger_owner LOGIN' WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ledger_owner') \gexec
SELECT 'CREATE ROLE ledger_app LOGIN'   WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ledger_app') \gexec
ALTER ROLE ledger_owner WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD :'owner_password';
ALTER ROLE ledger_app   WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS NOINHERIT PASSWORD :'app_password';

SELECT format('CREATE DATABASE %I OWNER ledger_owner', d)
FROM unnest(ARRAY['ledger', 'ledger_test', 'ledger_chaos']) AS d
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = d) \gexec

-- On PG15+ the public schema belongs to pg_database_owner, so owning the
-- database means owning its public schema.
SELECT format('ALTER DATABASE %I OWNER TO ledger_owner', d) FROM unnest(ARRAY['ledger', 'ledger_test', 'ledger_chaos']) AS d \gexec
SELECT format('REVOKE ALL ON DATABASE %I FROM PUBLIC', d) FROM unnest(ARRAY['ledger', 'ledger_test', 'ledger_chaos']) AS d \gexec
SELECT format('GRANT CONNECT, TEMPORARY ON DATABASE %I TO ledger_app', d) FROM unnest(ARRAY['ledger', 'ledger_test', 'ledger_chaos']) AS d \gexec
