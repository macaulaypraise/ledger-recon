"""Money helpers. All amounts inside the system are integer minor units (kobo for NGN).

Never use float for money: providers that send major units (Flutterwave v4) are
parsed with `json.loads(..., parse_float=Decimal)` and converted here exactly.
"""

from decimal import Decimal, InvalidOperation

# ISO 4217 minor-unit exponents for the currencies this project touches.
MINOR_UNITS: dict[str, int] = {"NGN": 2, "USD": 2, "GHS": 2, "KES": 2, "ZAR": 2, "XOF": 0}


# Upper bound for any single amount: 10^15 minor units (NGN 10 trillion). Far above any
# real transaction, far below BIGINT (9.2e18), so sums of many amounts cannot overflow.
MAX_MINOR = 10**15


class MoneyError(ValueError):
    pass


def check_minor(amount: int, *, allow_zero: bool = False, allow_negative: bool = False) -> int:
    """Validate an integer minor-unit amount against sign and magnitude rules."""
    if isinstance(amount, bool) or not isinstance(amount, int):
        raise MoneyError(f"amount must be an integer number of minor units, got {amount!r}")
    if abs(amount) > MAX_MINOR:
        raise MoneyError(f"amount {amount} exceeds the {MAX_MINOR} minor-unit limit")
    if amount == 0 and not allow_zero:
        raise MoneyError("amount must not be zero")
    if amount < 0 and not allow_negative:
        raise MoneyError(f"amount must be positive, got {amount}")
    return amount


def exponent(currency: str) -> int:
    try:
        return MINOR_UNITS[currency.upper()]
    except KeyError as exc:
        raise MoneyError(f"unsupported currency {currency!r}") from exc


def to_minor(amount: Decimal | int | str, currency: str) -> int:
    """Convert a major-unit amount (e.g. Decimal('1500.50')) to minor units, exactly."""
    if isinstance(amount, float):
        raise MoneyError("float amounts are not accepted; parse JSON with parse_float=Decimal")
    try:
        value = Decimal(str(amount))
    except InvalidOperation as exc:
        raise MoneyError(f"invalid amount {amount!r}") from exc
    if not value.is_finite():
        raise MoneyError(f"invalid amount {amount!r}")
    # Reject absurd magnitudes BEFORE converting: int(Decimal("1E+999999999")) would try to
    # build a billion-digit integer.
    if value != 0 and value.adjusted() > 15:
        raise MoneyError(f"amount {amount} is out of range")
    scaled = value.scaleb(exponent(currency))
    if scaled != scaled.to_integral_value():
        raise MoneyError(f"{amount} has more precision than {currency} allows")
    return check_minor(int(scaled), allow_zero=True, allow_negative=True)


def to_major(amount_minor: int, currency: str) -> Decimal:
    return Decimal(amount_minor).scaleb(-exponent(currency))


def fmt(amount_minor: int, currency: str = "NGN") -> str:
    return f"{currency} {to_major(amount_minor, currency):,.{exponent(currency)}f}"
