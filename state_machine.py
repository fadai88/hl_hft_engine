import json
from decimal import Decimal, ROUND_DOWN
import actions
import orders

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

# The network thread logs this before it starts closing connections. From then
# on the state machine decides nothing new, so every action is decided before
# the network thread's last drain. It's an ordinary log event, so replay stops
# deciding at exactly the same point.
SHUTDOWN_EVENT = "shutdown_requested"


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

    def _new_cloid(self):
        n = self.cloid_base | self.next_cloid
        self.next_cloid += 1
        return f"0x{n:032x}"

    def update(self, event):
        kind = event["event"]
        if self.cloid_base is None:
            self.cloid_base = event["ts"] << 64
        if kind in ACTION_EVENTS:
            return None

        if kind == SHUTDOWN_EVENT:
            self.shutting_down = True
            return None

        payload = json.loads(event["payload"]) if kind == "ws_receive" else None
        for cloid, old, new, why in self.orders.on_event(event, payload):
            print(event["ts"], f"Order {cloid}: {old} -> {new} ({why})")

        if kind == "ws_receive":
            if payload.get("channel") == "l2Book":
                levels = payload["data"]["levels"]
                self.best_bid = Decimal(levels[0][0]["px"]) if len(levels[0]) > 0 else None
                self.best_ask = Decimal(levels[1][0]["px"]) if len(levels[1]) > 0 else None
                if self.best_bid is not None and self.best_ask is not None:
                    mid_price = (self.best_bid + self.best_ask) / 2
                    print(event["ts"], f"Mid Price: {mid_price}")
                    # Keep tracking the book, but decide nothing while shutting
                    # down or while the WebSocket isn't open: after a reconnect,
                    # the book would be stale until fresh messages arrive.
                    if self.shutting_down or not self.ws_open:
                        return None
                    return self._test_strategy(event)

        # Connection events: only those for our WebSocket connection count.
        # .get() because not every event carries a conn_id (e.g. session_end).
        elif event.get("conn_id") == WS_CONN_ID:
            if kind == "ws_accepted":
                self.ws_open = True
            elif kind in WS_CLOSE_EVENTS:
                self.ws_open = False
        return None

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
