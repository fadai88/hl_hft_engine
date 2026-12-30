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
from decimal import ROUND_CEILING, ROUND_DOWN, ROUND_FLOOR, Decimal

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


# Step 12: the same market maker on
# Lighter (HL_STRATEGY=lighter_mm). Lighter's mid and Lighter's position
# only; nothing on Hyperliquid (hedging comes later). Lighter's grid: a
# price tick of 10^-price_decimals ($0.1 on BTC), sizes in 10^-size_decimals.
#
# Placements are what cost volume quota (one each, beyond Lighter's free
# transaction every 15 s; cancels are free), so this quotes a little
# wider-tolerant than on Hyperliquid, and risk.LIGHTER_MM_LIMITS paces
# places at a few a minute.
LIGHTER_MARKET = 1                         # BTC
LIGHTER_QUOTE_SIZE = Decimal("0.00025")    # about $12: Lighter's minimum is $10
LIGHTER_MAX_INVENTORY = Decimal("0.00075")  # three fills either way, about $36
LIGHTER_DISTANCE_BPS = Decimal("5")
LIGHTER_REQUOTE_BPS = Decimal("3")


def lighter_target_quotes(mid, best_bid, best_ask, position, rules):
    """As target_quotes, on Lighter's grid: {True: (price, size) or None, False: ...}."""
    tick = Decimal(1).scaleb(-rules["price_decimals"])
    step = Decimal(1).scaleb(-rules["size_decimals"])
    minimum = Decimal(rules["min_quote_amount"])
    distance = mid * LIGHTER_DISTANCE_BPS / BPS
    bid_distance, ask_distance = skewed_distances(distance, position, LIGHTER_MAX_INVENTORY)
    targets = {True: None, False: None}
    if bid_distance is not None:
        size = min(LIGHTER_QUOTE_SIZE, LIGHTER_MAX_INVENTORY - position).quantize(step, rounding=ROUND_DOWN)
        price = (mid - bid_distance).quantize(tick, rounding=ROUND_FLOOR)
        price = min(price, best_ask - tick)   # post-only: never at or through the ask
        if size > 0 and price > 0 and price * size >= minimum:
            targets[True] = (price, size)
    if ask_distance is not None:
        size = min(LIGHTER_QUOTE_SIZE, LIGHTER_MAX_INVENTORY + position).quantize(step, rounding=ROUND_DOWN)
        price = (mid + ask_distance).quantize(tick, rounding=ROUND_CEILING)
        price = max(price, best_bid + tick)
        if size > 0 and price * size >= minimum:
            targets[False] = (price, size)
    return targets


class LighterMarketMakerQuoter:
    """The market maker on Lighter: a bid and an ask slot at the skewed
    targets, or empty when Lighter's book is missing or stale (so resting
    quotes get pulled; cancels cost no quota)."""
    coin = COIN
    venues = ("lighter",)

    def desired(self, state):
        bid_slot = quoting.slot(COIN, True, "lighter")
        ask_slot = quoting.slot(COIN, False, "lighter")
        book = state.lighter
        rules = state.lighter_rules.get(LIGHTER_MARKET)
        mid = book.mid()
        age = None if state.now_ns is None or state.lighter_ns is None else state.now_ns - state.lighter_ns
        if mid is None or rules is None or age is None or age > MAX_BOOK_AGE_NS:
            return quoting.Desired({bid_slot: None, ask_slot: None})
        targets = lighter_target_quotes(mid, book.best_bid(), book.best_ask(),
                                        state.lighter_position(LIGHTER_MARKET), rules)
        quotes = {s: None if targets[is_buy] is None
                  else quoting.Quote(COIN, is_buy, *targets[is_buy], post_only=True, venue="lighter")
                  for s, is_buy in ((bid_slot, True), (ask_slot, False))}
        return quoting.Desired(quotes, tolerance=mid * LIGHTER_REQUOTE_BPS / BPS)
