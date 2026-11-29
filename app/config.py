from functools import lru_cache
from typing import Literal

from pydantic_settings import BaseSettings, SettingsConfigDict

# Values that must never protect a production admin API.
_KNOWN_WEAK_KEYS = {"", "dev-api-key-change-me", "change-me-long-random", "changeme", "secret"}
MIN_API_KEY_LENGTH = 32


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    # "production" is the default so a missing .env fails closed; .env.example sets "dev".
    app_env: Literal["dev", "production"] = "production"

    # App role (ledger_app): append-only on the ledger. See scripts/db/bootstrap.sql.
    database_url: str = "postgresql+asyncpg://ledger_app:app_dev@localhost:5432/ledger"
    # Schema-owner role (ledger_owner): used only to run migrations. Falls back to database_url.
    migration_database_url: str | None = None
    auto_migrate: bool = True  # apply migrations on API startup (advisory-locked, safe with replicas)

    # Admin API (/v1/*, /metrics). Webhook routes use provider signatures instead.
    api_key: str = ""

    # Paystack: new `Paystack-Signature` header is keyed with whsec_ secrets
    # (comma-separated so two can be active during rotation). The legacy
    # `X-Paystack-Signature` header is keyed with the secret key (sk_test_...).
    paystack_webhook_secrets: str = ""
    paystack_secret_key: str = ""
    # Legacy header has no timestamp. It is accepted when no whsec_ secret is configured,
    # or when this is explicitly true (the short window before Paystack sends the new header).
    paystack_accept_legacy_signature: bool = False
    paystack_signature_tolerance_seconds: int = 300

    # Flutterwave v4: `flutterwave-signature` = base64(HMAC-SHA256(raw body, secret hash)).
    flutterwave_secret_hash: str = ""

    # Request size caps (bytes). Webhooks are read and capped BEFORE signature checks.
    max_webhook_body_bytes: int = 256 * 1024
    max_statement_bytes: int = 10 * 1024 * 1024

    # Reconciliation SLAs.
    settlement_sla_hours: int = 48       # charge paid -> bank credit expected (T+1 plus slack)
    payout_sla_hours: int = 48           # CBN: failed interbank transfers refunded within 48 h
    pending_event_grace_minutes: int = 15

    # Provider requery for stuck payouts: "fake" | "paystack" | "none".
    requery_client: str = "none"
    requery_concurrency: int = 8
    requery_budget_seconds: float = 120.0  # stop requerying after this; the rest wait for the next run

    # Event worker.
    inline_apply: bool = True            # try to apply a webhook in the request that received it
    max_backoff_seconds: int = 300

    log_json: bool = True

    @property
    def paystack_secrets(self) -> list[str]:
        return [s.strip() for s in self.paystack_webhook_secrets.split(",") if s.strip()]

    @property
    def is_production(self) -> bool:
        return self.app_env == "production"

    @property
    def migrations_url(self) -> str:
        return self.migration_database_url or self.database_url

    def serving_problems(self) -> list[str]:
        """Configuration that is unsafe for serving traffic. Fatal in production, warned in dev."""
        problems = []
        if self.api_key in _KNOWN_WEAK_KEYS or len(self.api_key) < MIN_API_KEY_LENGTH:
            problems.append(f"API_KEY is missing, a known placeholder, or shorter than {MIN_API_KEY_LENGTH} characters")
        if not self.paystack_secrets and not self.paystack_secret_key:
            problems.append("no Paystack webhook secret configured; Paystack webhooks will all be rejected")
        if not self.flutterwave_secret_hash:
            problems.append("FLUTTERWAVE_SECRET_HASH not set; Flutterwave webhooks will all be rejected")
        return problems

    def fatal_problems(self) -> list[str]:
        return [p for p in self.serving_problems() if p.startswith("API_KEY")]


@lru_cache
def get_settings() -> Settings:
    return Settings()
