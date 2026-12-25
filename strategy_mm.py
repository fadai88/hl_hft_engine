# Step 10: naive market making. One bid and one ask around the mid, skewed
# by inventory, inside the hard limits of risk.py.
#
# Skew (the guide's rule): with x = |position| / MAX_INVENTORY, the side we
# were filled on (the bid when long) moves away from the mid by
# distance * x / (1 - x), and the other side moves towards it by
# distance * x. At x = 1 the filled side stops quoting altogether, and the
# other side sits at the mid, to unwind.
#
# Everything is decided from the state machine's state, itself built only
# from logged events, so replay quotes exactly the same.
import dataclasses
from decimal import Decimal

import actions
import hl_rules
import orders

COIN = "BTC"
QUOTE_SIZE = Decimal("0.0003")      # BTC per quote, about $15
MAX_INVENTORY = Decimal("0.0009")   # BTC either way, about $45
DISTANCE_BPS = Decimal("5")         # from the mid with no inventory
REQUOTE_BPS = Decimal("2")          # move a resting quote only if the target moved more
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
        price = hl_rules.bid_price(mid - bid_distance, sz_decimals)
        # Post-only: never at or through the ask, or the exchange rejects it.
        price = min(price, best_ask - hl_rules.tick(best_ask, sz_decimals))
        size = hl_rules.round_size(min(QUOTE_SIZE, MAX_INVENTORY - position), sz_decimals)
        if size > 0 and price * size >= hl_rules.MIN_ORDER_VALUE:
            targets[True] = (price, size)
    if ask_distance is not None:
        price = hl_rules.ask_price(mid + ask_distance, sz_decimals)
        price = max(price, best_bid + hl_rules.tick(best_bid, sz_decimals))
        size = hl_rules.round_size(min(QUOTE_SIZE, MAX_INVENTORY + position), sz_decimals)
        if size > 0 and price * size >= hl_rules.MIN_ORDER_VALUE:
            targets[False] = (price, size)
    return targets


class MarketMaker:
    def __init__(self):
        self.quotes = {True: None, False: None}  # side -> cloid of our current quote
        self.last_refusal = None                 # printed once, not on every event

    def decide(self, sm, event):
        """The actions to take on this event: a list."""
        now_ns = event.get("mono_ns")
        tracker = sm.orders
        sz_decimals = sm.sz_decimals.get(COIN)
        book_ok = (sm.best_bid is not None and sm.best_ask is not None and sz_decimals is not None
                   and now_ns is not None and sm.book_ns is not None
                   and now_ns - sm.book_ns <= sm.risk.limits.max_book_age_ns)
        position = sm.position(COIN)
        if book_ok:
            mid = (sm.best_bid + sm.best_ask) / 2
            targets = target_quotes(mid, sm.best_bid, sm.best_ask, position, sz_decimals)
        else:
            mid = None
            targets = {True: None, False: None}  # no book, or a stale one: pull the quotes

        decisions = []
        for is_buy in (True, False):
            cloid = self.quotes[is_buy]
            order = tracker.orders.get(cloid) if cloid is not None else None
            target = targets[is_buy]
            if order is not None and order.state not in orders.FINAL:
                # A quote is out there (or may be). Only a resting one can be
                # moved; anything in flight waits for its answer.
                if order.state != orders.RESTING:
                    continue
                if target is None or abs(target[0] - order.price) > mid * REQUOTE_BPS / BPS:
                    tracker.cancel_requested(order.cloid, now_ns)
                    decisions.append(actions.Cancel(COIN, order.cloid))
                continue
            if target is None:
                continue
            price, size = target
            # The cloid is only taken once the order passes: refused ones use none.
            candidate = actions.Place(coin=COIN, is_buy=is_buy, price=price, size=size,
                                      cloid="", post_only=True)
            refusal = sm.risk.check_place(candidate, now_ns=now_ns, mid=mid, best_bid=sm.best_bid,
                                          best_ask=sm.best_ask, book_ns=sm.book_ns,
                                          position=position, tracker=tracker)
            if refusal is not None:
                if refusal != self.last_refusal:
                    print(event["ts"], f"Risk: not placing {'bid' if is_buy else 'ask'} "
                                       f"{size} @ {price}: {refusal}")
                    self.last_refusal = refusal
                continue
            self.last_refusal = None
            place = dataclasses.replace(candidate, cloid=sm.new_cloid())
            sm.risk.placed(now_ns)
            tracker.place_requested(place, now_ns)
            self.quotes[is_buy] = place.cloid
            decisions.append(place)
        return decisions
