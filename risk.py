# Hard limits, separate from the strategy. They can only make it trade less:
# refuse a Place, or stop trading altogether (the kill switch). The strategy
# can be wrong; these are checked whatever it wants.
#
# Everything here is decided from logged events only (event mono_ns, the
# book, order states), so replay reaches the same verdicts.
from collections import deque
from dataclasses import dataclass
from decimal import Decimal

import hl_rules
import orders

S = 1_000_000_000  # ns in a second


@dataclass(frozen=True)
class Limits:
    max_order_size: Decimal = Decimal("0.0005")    # BTC per order
    max_order_value: Decimal = Decimal("30")       # USD per order
    max_position: Decimal = Decimal("0.0012")      # BTC long or short, counting open orders as filled
    max_open_orders: int = 2
    max_distance_from_mid: Decimal = Decimal("0.02")  # 2%
    max_places: int = 10                           # per places_window_ns
    places_window_ns: int = 10 * S
    max_book_age_ns: int = 5 * S                   # no new quotes on an older book
    max_rejections_in_a_row: int = 3
    max_cancel_attempts: int = 3


# The test strategy's one order (quoting.TestQuoter): 0.001 BTC, 10% below
# the bid so it can't fill, and not post-only. Same checks, wider bounds.
# It doesn't trade the position, so a leftover one (from a market-making
# session, say) is no reason to stop it; a large one still is.
TEST_LIMITS = Limits(max_order_size=Decimal("0.001"), max_order_value=Decimal("100"),
                     max_distance_from_mid=Decimal("0.11"), max_position=Decimal("0.01"))


# Lighter (step 12): the same bounds as market making on Hyperliquid; its
# own minimum order value ($10) comes from the market rules (venues.py).
LIGHTER_LIMITS = Limits()
# The Lighter test strategy's one order (quoting.LighterTestQuoter): ~$11,
# 5% below the bid. Like TEST_LIMITS, a leftover position is no reason to
# stop it; a large one still is.
LIGHTER_TEST_LIMITS = Limits(max_distance_from_mid=Decimal("0.06"), max_position=Decimal("0.01"))
# Market making on Lighter (strategy_mm.LighterMarketMakerQuoter): every
# place beyond Lighter's free one per 15 s costs volume quota, so at most 4
# a minute (both sides together); the position cap is above the quoter's
# inventory (0.00075) plus a quote.
LIGHTER_MM_LIMITS = Limits(max_places=4, places_window_ns=60 * S)

class Risk:
    def __init__(self, limits=Limits()):
        self.limits = limits
        self.place_times = deque()   # mono_ns of recent Places
        self.rejections_in_a_row = 0

    def check_place(self, place, *, now_ns, mid, best_bid, best_ask, book_ns, position, tracker,
                    min_order_value=hl_rules.MIN_ORDER_VALUE):
        """None if `place` may go out, otherwise why not. `tracker` is the
        venue's (orders.OrderTracker or lighter_orders.LighterOrderTracker),
        `min_order_value` the venue's minimum."""
        lim = self.limits
        if now_ns is None or book_ns is None or now_ns - book_ns > lim.max_book_age_ns:
            return "book too old"
        if place.size > lim.max_order_size:
            return f"size {place.size} > {lim.max_order_size}"
        value = place.price * place.size
        if value > lim.max_order_value:
            return f"value {value} > {lim.max_order_value}"
        if min_order_value is None:
            return "the exchange's minimum order value is unknown"
        if value < min_order_value:
            return f"value {value} < the exchange's minimum {min_order_value}"
        if mid is None:
            return "no mid"
        if abs(place.price - mid) / mid > lim.max_distance_from_mid:
            return f"price {place.price} more than {lim.max_distance_from_mid:%} from mid {mid}"
        if place.is_buy and best_ask is not None and place.price >= best_ask:
            return f"buy at {place.price} would cross the ask {best_ask}"
        if not place.is_buy and best_bid is not None and place.price <= best_bid:
            return f"sell at {place.price} would cross the bid {best_bid}"
        live = [o for o in tracker.open_orders() if o.coin == place.coin]
        if len(tracker.open_orders()) >= lim.max_open_orders:
            return f"already {len(tracker.open_orders())} open orders"
        # Worst case: every open order on this side fills, and this one too.
        if place.is_buy:
            worst = position + sum(o.size - o.filled_size for o in live if o.is_buy) + place.size
        else:
            worst = position - sum(o.size - o.filled_size for o in live if not o.is_buy) - place.size
        if abs(worst) > lim.max_position:
            return f"position could reach {worst}, limit {lim.max_position}"
        while self.place_times and now_ns - self.place_times[0] >= lim.places_window_ns:
            self.place_times.popleft()
        if len(self.place_times) >= lim.max_places:
            return f"{lim.max_places} places in {lim.places_window_ns // S} s already"
        return None

    def placed(self, now_ns):
        self.place_times.append(now_ns)

    def on_transition(self, old, new):
        """Order state changes, for the rejection streak."""
        if new == orders.REJECTED and old == orders.PLACE_REQUESTED:
            self.rejections_in_a_row += 1
        elif new in (orders.RESTING, orders.FILLED):
            self.rejections_in_a_row = 0

    def kill_reason(self, position, tracker):
        """A reason to stop trading altogether, or None."""
        lim = self.limits
        if abs(position) > lim.max_position:
            return f"position {position} beyond the limit {lim.max_position}"
        if self.rejections_in_a_row >= lim.max_rejections_in_a_row:
            return f"{self.rejections_in_a_row} rejections in a row"
        for order in tracker.open_orders():
            if order.state == orders.UNKNOWN:
                return f"order {order.cloid} is in an unknown state"
            if order.cancel_attempts >= lim.max_cancel_attempts and order.state == orders.RESTING:
                return f"cancelling {order.cloid} failed {order.cancel_attempts} times"
        return None
