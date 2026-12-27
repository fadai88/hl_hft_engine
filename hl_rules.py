# Hyperliquid's precision rules for perp orders, so every price and size the
# strategy sends is one the exchange accepts.
#
#   size:  at most szDecimals decimal places (BTC: 5, so 0.00001 BTC steps)
#   price: at most 5 significant figures AND at most 6 - szDecimals decimal
#          places; a whole number is always allowed, however many digits
#   value: at least $10 per order (price * size)
#
# szDecimals comes from the exchange's meta, logged as market_rules, so the
# state machine rounds the same way live and in replay.
from decimal import Decimal, ROUND_DOWN, ROUND_UP

MAX_PRICE_DECIMALS_PERP = 6
MAX_SIGNIFICANT_FIGURES = 5
MIN_ORDER_VALUE = Decimal("10")


def _price_decimals(price, sz_decimals):
    """How many decimal places `price` may have."""
    integer_digits = price.adjusted() + 1  # 49310.5 -> 5
    by_significance = MAX_SIGNIFICANT_FIGURES - integer_digits
    return max(0, min(MAX_PRICE_DECIMALS_PERP - sz_decimals, by_significance))


def round_price(price, sz_decimals, rounding):
    """`price` rounded to a valid perp price, in direction `rounding`:
    ROUND_DOWN for a bid, ROUND_UP for an ask, so rounding only ever moves a
    quote away from the mid."""
    if not isinstance(price, Decimal) or price <= 0:
        raise ValueError(f"price must be a positive Decimal, got {price!r}")
    decimals = _price_decimals(price, sz_decimals)
    rounded = price.quantize(Decimal(1).scaleb(-decimals), rounding=rounding)
    # Rounding up can add a digit (9.99995 -> 10.0000): check again.
    decimals = _price_decimals(rounded, sz_decimals)
    rounded = rounded.quantize(Decimal(1).scaleb(-decimals), rounding=rounding)
    if rounded <= 0:
        # Below the smallest tick, rounded down: no price can be sent.
        raise ValueError(f"price {price} rounds to {rounded}")
    return rounded


def bid_price(price, sz_decimals):
    return round_price(price, sz_decimals, ROUND_DOWN)


def ask_price(price, sz_decimals):
    return round_price(price, sz_decimals, ROUND_UP)


def round_size(size, sz_decimals):
    """`size` rounded down to the lot: never more than asked for."""
    return size.quantize(Decimal(1).scaleb(-sz_decimals), rounding=ROUND_DOWN)


def tick(price, sz_decimals):
    """The price step at `price`'s magnitude."""
    return Decimal(1).scaleb(-_price_decimals(price, sz_decimals))


def is_valid_price(price, sz_decimals):
    return price == round_price(price, sz_decimals, ROUND_DOWN)
