"""Account codes used by the business flows (see migrations/004_chart_of_accounts.sql)."""

LEDGER_CURRENCY = "NGN"

BANK = "assets:bank:settlement"
FEES = "expenses:provider_fees"
CUSTOMER_FUNDS = "liabilities:customer_funds"
PAYOUTS_IN_FLIGHT = "liabilities:payouts_in_flight"
SUSPENSE = "liabilities:suspense"
CAPITAL = "equity:capital"


def clearing(provider: str) -> str:
    return f"assets:{provider}:clearing"
