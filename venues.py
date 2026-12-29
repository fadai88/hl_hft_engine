# What the reconciler and the risk checks need to know about an exchange
# (step 12, stage 4), so the same code decides for Hyperliquid and Lighter:
# its order tracker, its book, the position, its minimum order value, ids
# and actions, and any reason it can't take orders right now.
#
# Every answer comes from market_state, itself built from logged events
# only, so replay decides the same on both exchanges.
import dataclasses
from decimal import Decimal

import actions
import hl_rules

HYPERLIQUID = "hyperliquid"
LIGHTER = "lighter"

# Lighter: keep this much volume quota for what must still go out (a
# cancel-all, the dead man's switch); below it no new orders.
LIGHTER_QUOTA_RESERVE = 20


def venue_of(slot):
    """Hyperliquid slots are (coin, is_buy), as before; others start with the venue."""
    return slot[0] if len(slot) == 3 else HYPERLIQUID


class HyperliquidVenue:
    name = HYPERLIQUID

    def __init__(self, cloids):
        self.cloids = cloids

    def tracker(self, state):
        return state.orders

    def book(self, state):
        """(mid, best bid, best ask, mono_ns of the book)."""
        return state.mid(), state.best_bid, state.best_ask, state.book_ns

    def position(self, state, coin):
        return state.position(coin)

    def min_order_value(self, state, coin):
        return hl_rules.MIN_ORDER_VALUE

    def refusal(self, state):
        """Why no new order may be placed here right now, or None."""
        return None

    def paused(self, state):
        """True while nothing at all should be sent (not even cancels)."""
        return False

    def new_id(self):
        return self.cloids.new()

    def place(self, candidate, order_id):
        return dataclasses.replace(candidate, cloid=order_id)

    def cancel(self, order):
        return actions.Cancel(order.coin, order.cloid)


class LighterIds:
    """Client order indexes: unique across sessions, identical in replay, so
    from the log like Hyperliquid's cloids, and below 2^48 (Lighter's limit):
    the session's first ts in seconds, mod 2^27 (about 4 years), above a
    20-bit counter (a million orders a session)."""

    COUNTER_BITS = 20

    def __init__(self):
        self.base = None
        self.next = 1

    def start(self, first_ts):
        if self.base is None:
            self.base = ((first_ts // 1_000_000_000) % (1 << 27)) << self.COUNTER_BITS

    def new(self):
        if self.next >= 1 << self.COUNTER_BITS:
            raise RuntimeError("out of Lighter client order indexes for this session")
        n = self.base | self.next
        self.next += 1
        return n or 1 << self.COUNTER_BITS  # never 0, Lighter's "none"


class LighterVenue:
    name = LIGHTER

    def __init__(self, ids, markets=None):
        self.ids = ids
        self.markets = markets or {"BTC": 1}  # coin -> Lighter market id

    def tracker(self, state):
        return state.lighter_orders

    def book(self, state):
        book = state.lighter
        if not book.valid:
            return None, None, None, None
        return book.mid(), book.best_bid(), book.best_ask(), state.lighter_ns

    def position(self, state, coin):
        return state.lighter_position(self.markets[coin])

    def min_order_value(self, state, coin):
        rules = state.lighter_rules.get(self.markets.get(coin))
        return Decimal(rules["min_quote_amount"]) if rules else None

    def refusal(self, state):
        if state.lighter_trading_blocked:
            return state.lighter_trading_blocked
        if not state.lighter_rules:
            return "no Lighter market rules (no Lighter account in this session)"
        quota = state.lighter_orders.volume_quota
        if quota is not None and quota < LIGHTER_QUOTA_RESERVE:
            return f"Lighter volume quota {quota} below the reserve {LIGHTER_QUOTA_RESERVE}"
        return None

    def paused(self, state):
        return state.lighter_orders.nonce_resync

    def new_id(self):
        return self.ids.new()

    def place(self, candidate, order_id):
        return actions.LighterPlace(market_id=self.markets[candidate.coin], is_buy=candidate.is_buy,
                                    price=candidate.price, size=candidate.size,
                                    client_order_index=order_id, post_only=candidate.post_only)

    def cancel(self, order):
        return actions.LighterCancel(order.market_id, order.client_order_index)
