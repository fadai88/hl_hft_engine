# State machine 2 of 3 (step 11): desired quotes. From the state
# (market_state.MarketState) a quoter says which orders it wants resting
# right now. It never sends anything and knows nothing about requests in
# flight: reconcile.py compares what it wants with what is out there,
# pending states included, and decides the actions.
#
# A quoter's answer is a Desired: one entry per slot, a slot being a place
# for at most one order (here: a coin and a side). An entry of None means
# "nothing resting in this slot". Returning None instead of a Desired means
# "no opinion on this event": the reconciler then does nothing at all.
#
# TODO (helpers for the quoters, as they get smarter):
#   - fair value: microprice / book imbalance instead of the plain mid, and
#     the other venue's price once there is one (step 12);
#   - volatility: an estimate from recent mids, to widen the distance when
#     the market moves fast (the step 10 run was picked off on fast moves);
#   - signals: short-horizon predictions (step 15) as a skew on fair value;
#   - fees and edge: never quote inside the round-trip fee;
#   - queue position: keep a quote that is near the front of the queue even
#     when its target moved a little.
import math
from dataclasses import dataclass
from decimal import Decimal, ROUND_DOWN
from typing import Optional

import orders


@dataclass(frozen=True)
class Quote:
    """One order a quoter wants resting. The venue: venues.HYPERLIQUID or
    venues.LIGHTER (step 12); the coin is named the same on both."""
    coin: str
    is_buy: bool
    price: Decimal
    size: Decimal
    post_only: bool = False
    venue: str = "hyperliquid"


@dataclass(frozen=True)
class Desired:
    # slot -> Quote or None. Dict order is the order actions come out in.
    quotes: dict
    # A resting order is left alone while its price is within this of the
    # desired one, so small moves don't churn orders.
    tolerance: Decimal = Decimal(0)


def slot(coin, is_buy, venue="hyperliquid"):
    """Hyperliquid slots stay (coin, is_buy), as before step 12; others
    carry their venue first (venues.venue_of)."""
    return (coin, is_buy) if venue == "hyperliquid" else (venue, coin, is_buy)


# The test strategy (steps 5-9): one BTC buy 10% below the best bid, which
# can't fill, wanted for CANCEL_AFTER_UPDATES book updates and then not at
# all. It places once per session: once its order is final, it wants
# nothing more.
TEST_COIN = "BTC"
TEST_SIZE = Decimal("0.001")
TEST_DISCOUNT = Decimal("0.9")
CANCEL_AFTER_UPDATES = 10


class TestQuoter:
    coin = TEST_COIN

    def __init__(self):
        self.price = None     # set on the first decision, then fixed
        self.updates = 0      # book updates seen since then

    def desired(self, state):
        # Decides on book updates only, with both sides of the book known.
        if not state.book_updated or state.mid() is None:
            return None
        if self.price is None:
            self.price = (state.best_bid * TEST_DISCOUNT).quantize(Decimal("1"), rounding=ROUND_DOWN)
            self.updates = 0
        else:
            self.updates += 1
        done = (self.updates >= CANCEL_AFTER_UPDATES
                or any(o.state in orders.FINAL for o in state.orders.orders.values()))
        quote = None if done else Quote(TEST_COIN, True, self.price, TEST_SIZE)
        return Desired({slot(TEST_COIN, True): quote})


# The Lighter test strategy (step 12, stage 5): the same idea on Lighter.
# One post-only BTC buy LIGHTER_TEST_DISCOUNT below Lighter's best bid,
# just over its minimum order value, wanted for LIGHTER_TEST_UPDATES Lighter
# book updates (about 50 ms apart) and then not at all; once its order is
# final, nothing more. Quotes nothing on Hyperliquid.
LIGHTER_TEST_DISCOUNT = Decimal("0.95")
LIGHTER_TEST_VALUE = Decimal("11")   # USD; Lighter's minimum is $10
LIGHTER_TEST_UPDATES = 100
LIGHTER_MARKET = 1                   # BTC


class LighterTestQuoter:
    coin = TEST_COIN
    venues = ("lighter",)

    def __init__(self):
        self.quote = None    # set on the first decision, then fixed
        self.updates = 0     # Lighter book updates seen since then
        self.last_book_ns = None

    def desired(self, state):
        key = slot(TEST_COIN, True, "lighter")
        rules = state.lighter_rules.get(LIGHTER_MARKET)
        book_ns = state.lighter_ns
        if rules is None or book_ns is None or book_ns == self.last_book_ns or state.lighter.best_bid() is None:
            return None  # decides on new Lighter book messages only
        self.last_book_ns = book_ns
        if self.quote is None:
            step = Decimal(1).scaleb(-rules["price_decimals"])
            price = (state.lighter.best_bid() * LIGHTER_TEST_DISCOUNT).quantize(step, rounding=ROUND_DOWN)
            units = Decimal(10) ** rules["size_decimals"]
            value = max(LIGHTER_TEST_VALUE, Decimal(rules["min_quote_amount"]) * Decimal("1.1"))
            size = Decimal(math.ceil(max(Decimal(rules["min_base_amount"]), value / price) * units)) / units
            self.quote = Quote(TEST_COIN, True, price, size, post_only=True, venue="lighter")
            self.updates = 0
        else:
            self.updates += 1
        done = (self.updates >= LIGHTER_TEST_UPDATES
                or any(o.state in orders.FINAL for o in state.lighter_orders.orders.values()))
        return Desired({key: None if done else self.quote})
