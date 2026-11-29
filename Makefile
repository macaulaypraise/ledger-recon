# Postgres on localhost:5432 with roles from scripts/db/bootstrap.sql (`make db` does both).
APP   ?= postgresql+asyncpg://ledger_app:app_dev@localhost:5432
OWNER ?= postgresql+asyncpg://ledger_owner:owner_dev@localhost:5432
PY    ?= python

.PHONY: up down db bootstrap lock test chaos run worker migrate reconcile lint image

up:            ## API + worker + Postgres
	docker compose up --build

down:
	docker compose down -v

db:            ## Postgres in Docker; first start creates roles and databases
	docker compose up -d db

bootstrap:     ## create roles/databases on an existing local Postgres (needs superuser)
	psql -U postgres -v owner_password=owner_dev -v app_password=app_dev -f scripts/db/bootstrap.sql

lock:          ## re-pin dependencies with hashes after editing pyproject.toml
	uv pip compile pyproject.toml --python-version 3.12 --generate-hashes -o requirements.lock
	uv pip compile pyproject.toml --extra dev --python-version 3.12 --generate-hashes -o requirements-dev.lock

test:          ## tests use ledger_test only (TEST_DATABASE_URL); they never read DATABASE_URL
	TEST_DATABASE_URL=$(APP)/ledger_test TEST_MIGRATION_DATABASE_URL=$(OWNER)/ledger_test $(PY) -m pytest -q

chaos:         ## break it on purpose and watch it heal (refuses any DB not named *_chaos)
	CHAOS_DATABASE_URL=$(APP)/ledger_chaos CHAOS_MIGRATION_DATABASE_URL=$(OWNER)/ledger_chaos \
	  $(PY) -m scripts.chaos --reset --report chaos-report.json --write-csv chaos-bank.csv

lint:
	ruff check .

migrate:
	MIGRATION_DATABASE_URL=$(OWNER)/ledger $(PY) -m app.cli migrate

run:
	DATABASE_URL=$(APP)/ledger MIGRATION_DATABASE_URL=$(OWNER)/ledger uvicorn app.api:app --reload

worker:
	DATABASE_URL=$(APP)/ledger $(PY) -m app.cli worker

reconcile:
	DATABASE_URL=$(APP)/ledger $(PY) -m app.cli reconcile

image:
	docker build --target runtime -t ledger-recon:latest .
