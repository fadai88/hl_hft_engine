import json
from decimal import Decimal, ROUND_DOWN
import actions
import orders
import risk
import strategy_mm

# The connection id main.py gives the Hyperliquid WebSocket. When a second
# venue is added (step 12), the state machine will need a map from connection
# id to venue/feed instead of this single name.
WS_CONN_ID = "ws_1"

# Any of these means the WebSocket can no longer be used.
WS_CLOSE_EVENTS = {
    "ws_closed",
    "ws_closed_by_peer",
    "ws_close_unacknowledged",
    "tls_closed_by_peer",
    "tcp_closed_by_peer",
    "tcp_closed",
}


# The network thread's echo of our own decisions. Ignored: replay must
# regenerate decisions, not read them back. (Everything else the network
# thread logs about orders, such as action_not_sent, order_sent and the
# exchange's replies, is input: it's how order states move on.)
ACTION_EVENTS = {"action"}

# Test strategy: cancel the order after this many book updates, retrying a
# failed cancel at most this many times in total.
CANCEL_AFTER_UPDATES = 10
MAX_CANCEL_ATTEMPTS = 3

# The network thread logs a "timer" event every second. It needs no case of
# its own here: every event, this one included, moves the clock that order
# reply timeouts run on (orders.OrderTracker), so time passes for the state
# machine even when no message arrives. A strategy that acts on time alone
# would act on it.

# The network thread logs this before it starts closing connections. From then
# on the strategy places nothing new: the state machine only cancels what is
# still open, and says when it's done (shutdown_complete). It's an ordinary log
# event, so replay switches to shutdown at exactly the same point.
SHUTDOWN_EVENT = "shutdown_requested"

# Logged at startup with the account's positions and open orders, as the
# exchange reported them before this session did anything.
SNAPSHOT_EVENT = "account_snapshot"
# Logged at startup: each perp's szDecimals, which sets its price and size
# precision (hl_rules).
MARKET_RULES_EVENT = "market_rules"


class StateMachine:
    def __init__(self):
        self.best_bid = None
        self.best_ask = None
        self.ws_open = False
        self.shutting_down = False
        self.orders = orders.OrderTracker()
        self.order_cloid = None  # the test strategy's one order
        # Client order ids must be unique across sessions and identical in
        # replay, so they come from the log, never from the clock or random:
        # top 64 bits = ts of the session's first event, bottom 64 = a counter.
        self.cloid_base = None
        self.next_cloid = 1
        self.updates_since_place = 0
        # From account_snapshot: coin -> signed position size (negative = short).
        self.positions = {}
        # Set when the strategy must not place anything, with the reason.
        self.trading_blocked = None
        # From session_config: which strategy this session runs. Logs from
        # before the setting existed ran the test strategy.
        self.strategy = "test"
        self.mm = None
        self.sz_decimals = {}  # coin -> szDecimals, from market_rules
        self.book_ns = None    # mono_ns of the last book update
        self.risk = risk.Risk()
        # Set by the kill switch, with the reason: from then on the state
        # machine only cancels, as at shutdown, for the rest of the session.
        self.halted = None

    def new_cloid(self):
        n = self.cloid_base | self.next_cloid
        self.next_cloid += 1
        return f"0x{n:032x}"

    _new_cloid = new_cloid

    def position(self, coin):
        """Signed position: the startup snapshot's, plus every fill of this
        session's orders since (as counted by OrderTracker)."""
        position = self.positions.get(coin, Decimal(0))
        for order in self.orders.orders.values():
            if order.coin == coin and order.filled_size:
                position += order.filled_size if order.is_buy else -order.filled_size
        return position

    def update(self, event):
        """Apply one logged event. Returns the actions decided on it: a list,
        usually empty, because at shutdown one event can need several cancels."""
        kind = event["event"]
        if self.cloid_base is None:
            self.cloid_base = event["ts"] << 64
        if kind in ACTION_EVENTS:
            return []

        if kind == SHUTDOWN_EVENT:
            self.shutting_down = True
        elif kind == SNAPSHOT_EVENT:
            self._apply_snapshot(event)
        elif kind == "session_config":
            self.strategy = event.get("strategy") or "test"
            if self.strategy == "mm":
                self.mm = strategy_mm.MarketMaker()
        elif kind == MARKET_RULES_EVENT:
            self.sz_decimals = event.get("sz_decimals", {})

        payload = json.loads(event["payload"]) if kind == "ws_receive" else None
        changes = self.orders.on_event(event, payload)
        for cloid, old, new, why in changes:
            print(event["ts"], f"Order {cloid}: {old} -> {new} ({why})")
            self.risk.on_transition(old, new)
        if changes and self.strategy == "mm":
            print(event["ts"], f"Position {strategy_mm.COIN}: {self.position(strategy_mm.COIN)}")

        if self.shutting_down or self.halted:
            # Track the book and connection as usual below, but only so the
            # state stays right: the only decisions now are cancels.
            self._track(event, kind, payload)
            return self._shutdown_cancels(event)
        decision = self._track(event, kind, payload)
        if self.strategy == "mm":
            return self._market_making(event)
        return [decision] if decision is not None else []

    def _market_making(self, event):
        if not self.ws_open or self.trading_blocked:
            return []
        reason = self.risk.kill_reason(self.position(strategy_mm.COIN), self.orders)
        if reason is not None:
            self.halted = reason
            print(event["ts"], f"Kill switch: {reason}. Cancelling everything, placing nothing more")
            return self._shutdown_cancels(event)
        return self.mm.decide(self, event)

    def _track(self, event, kind, payload):
        """Update book and connection state; returns the strategy's decision."""
        if kind == "ws_receive":
            if payload.get("channel") == "l2Book":
                levels = payload["data"]["levels"]
                self.best_bid = Decimal(levels[0][0]["px"]) if len(levels[0]) > 0 else None
                self.best_ask = Decimal(levels[1][0]["px"]) if len(levels[1]) > 0 else None
                self.book_ns = event.get("mono_ns")
                if self.best_bid is not None and self.best_ask is not None:
                    mid_price = (self.best_bid + self.best_ask) / 2
                    print(event["ts"], f"Mid Price: {mid_price}")
                    # Keep tracking the book, but let the strategy decide nothing
                    # while shutting down or while the WebSocket isn't open:
                    # after a reconnect, the book would be stale until fresh
                    # messages arrive.
                    if (self.shutting_down or not self.ws_open or self.trading_blocked
                            or self.strategy != "test"):
                        return None
                    return self._test_strategy(event)

        # Connection events: only those for our WebSocket connection count.
        # .get() because not every event carries a conn_id (e.g. session_end).
        elif event.get("conn_id") == WS_CONN_ID:
            if kind == "ws_accepted":
                self.ws_open = True
            elif kind in WS_CLOSE_EVENTS:
                self.ws_open = False
                # Nothing updates the book any more: forget it, so nothing
                # (a timer-driven decision, say) can act on stale prices.
                self.best_bid = self.best_ask = None
        return None

    def _apply_snapshot(self, event):
        self.positions = {p["coin"]: Decimal(p["size"]) for p in event.get("positions", [])
                          if p.get("coin") is not None and p.get("size") is not None}
        open_orders = event.get("open_orders", [])
        print(event["ts"], f"Account: positions {self.positions or 'none'}, "
                           f"{len(open_orders)} open order(s)")
        if open_orders:
            # Orders this session didn't place, and so doesn't track: it can't
            # tell what they'd do to inventory, and won't cancel them. Trading
            # around them would be guessing. Cancel them by hand first.
            self.trading_blocked = f"{len(open_orders)} open order(s) at startup"
            print(event["ts"], f"Not trading: {self.trading_blocked}; cancel them first")

    def _test_strategy(self, event):
        """Place one BTC buy 10% below the best bid (it can't fill), then
        cancel it after CANCEL_AFTER_UPDATES book updates, once the exchange
        has it (resting) or we can't tell (unknown). Decisions depend on the
        order's state as the exchange reported it, not on what we asked for."""
        mono_ns = event.get("mono_ns")
        if self.order_cloid is None:
            self.order_cloid = self._new_cloid()
            self.updates_since_place = 0
            price = (self.best_bid * Decimal("0.9")).quantize(Decimal("1"), rounding=ROUND_DOWN)
            place = actions.Place(coin="BTC", is_buy=True, price=price, size=Decimal("0.001"),
                                  cloid=self.order_cloid)
            self.orders.place_requested(place, mono_ns)
            return place

        order = self.orders.orders[self.order_cloid]
        self.updates_since_place += 1
        if (self.updates_since_place >= CANCEL_AFTER_UPDATES
                and order.state in (orders.RESTING, orders.UNKNOWN)
                and order.cancel_attempts < MAX_CANCEL_ATTEMPTS):
            self.orders.cancel_requested(order.cloid, mono_ns)
            return actions.Cancel(order.coin, order.cloid)
        return None

    def _shutdown_cancels(self, event):
        """Cancel every order the exchange may still hold. Orders whose request
        is still in flight are left until its answer arrives (or they time out
        into unknown), then cancelled. A failed cancel is retried on the next
        event, up to MAX_CANCEL_ATTEMPTS in total."""
        cancels = []
        for order in self.orders.open_orders():
            if (order.state in (orders.RESTING, orders.UNKNOWN)
                    and order.cancel_attempts < MAX_CANCEL_ATTEMPTS):
                self.orders.cancel_requested(order.cloid, event.get("mono_ns"))
                cancels.append(actions.Cancel(order.coin, order.cloid))
        return cancels

    def all_orders_final(self):
        """True if no order can still be open on the exchange."""
        return all(order.state in orders.FINAL for order in self.orders.orders.values())

    def shutdown_complete(self):
        """True once shutdown has nothing left to wait for: every order is
        final, or has used all its cancel attempts and no request is in
        flight. What's left then is for the exchange's dead man's switch."""
        if not self.shutting_down:
            return False
        return all(order.state not in orders.REQUESTED
                   and (order.state in orders.FINAL or order.cancel_attempts >= MAX_CANCEL_ATTEMPTS)
                   for order in self.orders.orders.values())
