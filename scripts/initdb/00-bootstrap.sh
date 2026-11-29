#!/bin/sh
# Runs on first start of the Postgres container (docker-entrypoint-initdb.d).
set -eu
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d postgres \
  -v owner_password="${LEDGER_OWNER_PASSWORD:?set LEDGER_OWNER_PASSWORD}" \
  -v app_password="${LEDGER_APP_PASSWORD:?set LEDGER_APP_PASSWORD}" \
  -f /bootstrap/bootstrap.sql
