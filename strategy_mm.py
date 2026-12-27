# Step 10: naive market making. One bid and one ask around the mid, skewed
# by inventory, inside the hard limits of risk.py.
#
# Skew (the guide's rule): with x = |position| / MAX_INVENTORY, the side we
# were filled on (the bid when long) moves away from the mid by
# distance * x / (1 - x), and the other side moves towards it by
# distance * x. At x = 1 the filled side stops quoting altogether, and the
# other side sits at the mid, to unwind.
#
# This is only the quoting (state machine 2 of 3): what we want resting.
# reconcile.py turns it into places and cancels, inside risk.py's limits.
# Everything comes from market_state, itself built only from logged events,
# so replay quotes exactly the same.
from decimal import Decimal

import hl_rules
import quoting

COIN = "BTC"
QUOTE_SIZE = Decimal("0.0003")      # BTC per quote, about $15
MAX_INVENTORY = Decimal("0.0009")   # BTC either way, about $45
DISTANCE_BPS = Decimal("5")         # from the mid with no inventory
REQUOTE_BPS = Decimal("2")          # move a resting quote only if the target moved more
MAX_BOOK_AGE_NS = 5_000_000_000     # no quotes on an older book: pull them
BPS = Decimal("10000")


def skewed_distances(distance, position, max_inventory):
    """(bid distance, ask distance) from the mid; None means don't quote."""
    x = min(abs(position) / max_inventory, Decimal(1))
    away = None if x >= 1 else distance / (1 - x)  # distance + distance * x / (1 - x)
    towards = distance * (1 - x)                   # distance - distance * x
    if position > 0:
        return away, towards  # long: the bid was hit, so the bid backs off
    if position < 0:
        return towards, away
    return distance, distance


def target_quotes(mid, best_bid, best_ask, position, sz_decimals):
    """What the strategy wants resting: {True: (price, size) or None, False: ...},
    True for the bid, False for the ask."""
    distance = mid * DISTANCE_BPS / BPS
    bid_distance, ask_distance = skewed_distances(distance, position, MAX_INVENTORY)
    targets = {True: None, False: None}
    if bid_distance is not None:
        size = hl_rules.round_size(min(QUOTE_SIZE, MAX_INVENTORY - position), sz_decimals)
        raw = mid - bid_distance
        # Near the maximum, the skew can push the bid to (or past) zero: no
        # bid then. hl_rules would refuse the price, and the reader with it.
        if size > 0 and raw >= hl_rules.tick(raw.copy_abs(), sz_decimals):
            price = hl_rules.bid_price(raw, sz_decimals)
            # Post-only: never at or through the ask, or the exchange rejects it.
            price = min(price, best_ask - hl_rules.tick(best_ask, sz_decimals))
            if price > 0 and price * size >= hl_rules.MIN_ORDER_VALUE:
                targets[True] = (price, size)
    if ask_distance is not None:
        size = hl_rules.round_size(min(QUOTE_SIZE, MAX_INVENTORY + position), sz_decimals)
        if size > 0:
            price = hl_rules.ask_price(mid + ask_distance, sz_decimals)
            price = max(price, best_bid + hl_rules.tick(best_bid, sz_decimals))
            if price * size >= hl_rules.MIN_ORDER_VALUE:
                targets[False] = (price, size)
    return targets


class MarketMakerQuoter:
    """Step 10's market maker as a quoter (quoting.py): a bid and an ask
    slot, at the skewed targets, or empty when the book is missing or
    stale (so resting quotes get pulled)."""
    coin = COIN

    def desired(self, state):
        sz_decimals = state.sz_decimals.get(COIN)
        mid = state.mid()
        age = state.book_age_ns()
        bid_slot, ask_slot = quoting.slot(COIN, True), quoting.slot(COIN, False)
        if mid is None or sz_decimals is None or age is None or age > MAX_BOOK_AGE_NS:
            return quoting.Desired({bid_slot: None, ask_slot: None})
        targets = target_quotes(mid, state.best_bid, state.best_ask, state.position(COIN), sz_decimals)
        quotes = {s: None if targets[is_buy] is None
                  else quoting.Quote(COIN, is_buy, *targets[is_buy], post_only=True)
                  for s, is_buy in ((bid_slot, True), (ask_slot, False))}
        return quoting.Desired(quotes, tolerance=mid * REQUOTE_BPS / BPS)
