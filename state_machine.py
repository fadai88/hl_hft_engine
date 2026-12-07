import json
import decimal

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


class StateMachine:
    def __init__(self):
        self.best_bid = None
        self.best_ask = None
        self.last_ts = None
        self.ws_open = False

    def update(self, event):
        self.last_ts = event["ts"]
        kind = event["event"]

        if kind == "ws_receive":
            payload = json.loads(event["payload"])
            if payload.get("channel") == "l2Book":
                levels = payload["data"]["levels"]
                self.best_bid = decimal.Decimal(levels[0][0]["px"]) if len(levels[0]) > 0 else None
                self.best_ask = decimal.Decimal(levels[1][0]["px"]) if len(levels[1]) > 0 else None
                if self.best_bid is not None and self.best_ask is not None:
                    mid_price = (self.best_bid + self.best_ask) / 2
                    print(event["ts"], f"Mid Price: {mid_price}")

        # Connection events: only those for our WebSocket connection count.
        # .get() because not every event carries a conn_id (e.g. session_end).
        elif event.get("conn_id") == WS_CONN_ID:
            if kind == "ws_accepted":
                self.ws_open = True
            elif kind in WS_CLOSE_EVENTS:
                self.ws_open = False
