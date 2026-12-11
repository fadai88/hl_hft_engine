import json
from decimal import Decimal, ROUND_DOWN
import actions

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


# Events the network thread writes about our own actions. Replay must ignore
# them: the state machine regenerates its actions from the market events alone.
ACTION_EVENTS = {"action", "action_not_sent"}


class StateMachine:
    def __init__(self):
        self.best_bid = None
        self.best_ask = None
        self.last_ts = None
        self.ws_open = False
        self.order_state = "none"
        self.order_cloid = None
        self.next_cloid = 1
        self.updates_since_place = 0

    def update(self, event):
        kind = event["event"]
        if kind in ACTION_EVENTS:
            return None
        self.last_ts = event["ts"]

        if kind == "ws_receive":
            payload = json.loads(event["payload"])
            if payload.get("channel") == "l2Book":
                levels = payload["data"]["levels"]
                self.best_bid = Decimal(levels[0][0]["px"]) if len(levels[0]) > 0 else None
                self.best_ask = Decimal(levels[1][0]["px"]) if len(levels[1]) > 0 else None
                if self.best_bid is not None and self.best_ask is not None:
                    mid_price = (self.best_bid + self.best_ask) / 2
                    print(event["ts"], f"Mid Price: {mid_price}")
                    if self.order_state == "none":
                        self.order_cloid = self.next_cloid
                        self.next_cloid += 1
                        self.order_state = "placed"
                        self.updates_since_place = 0
                        price = (self.best_bid * Decimal("0.9")).quantize(Decimal("1"), rounding=ROUND_DOWN)
                        return actions.Place(coin="BTC", is_buy=True, price=price, size=Decimal("0.001"), cloid=self.order_cloid)

                    if self.order_state == "placed":
                        self.updates_since_place += 1
                        if self.updates_since_place >= 10:
                            self.order_state = "cancelled"
                            return actions.Cancel("BTC", self.order_cloid)

        # Connection events: only those for our WebSocket connection count.
        # .get() because not every event carries a conn_id (e.g. session_end).
        elif event.get("conn_id") == WS_CONN_ID:
            if kind == "ws_accepted":
                self.ws_open = True
            elif kind in WS_CLOSE_EVENTS:
                self.ws_open = False
        return None
