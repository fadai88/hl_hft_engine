# State machine 1 of 3 (step 11): inputs and state. It reads every logged
# event and keeps what the session knows: the book, the connection, the
# account at startup, the market rules, and every order this session sent
# (orders.OrderTracker). It decides nothing. The other two read it:
# quoting.py works out the quotes we want, reconcile.py the actions that
# get us there.
#
# Built only from logged events, so a replay rebuilds exactly this state.
import json
from decimal import Decimal

import lighter_book
import lighter_orders
import orders

# The connection id main.py gives the Hyperliquid WebSocket. When a second
# venue is added (step 12), this becomes a map from connection id to
# venue/feed.
WS_CONN_ID = "ws_1"
# Lighter's market-data WebSocket (lighter_feed.py), when LIGHTER_FEED is on.
LIGHTER_CONN_ID = "ws_2"

# Any of these means the WebSocket can no longer be used.
WS_CLOSE_EVENTS = {
    "ws_closed",
    "ws_closed_by_peer",
    "ws_close_unacknowledged",
    "tls_closed_by_peer",
    "tcp_closed_by_peer",
    "tcp_closed",
}

# The network thread logs this before it starts closing connections. From
# then on nothing new is placed: what's still open is cancelled. It's an
# ordinary log event, so replay switches to shutdown at the same point.
SHUTDOWN_EVENT = "shutdown_requested"

# Logged at startup with the account's positions and open orders, as the
# exchange reported them before this session did anything.
SNAPSHOT_EVENT = "account_snapshot"

# Logged at startup with the Lighter account's positions, open orders and
# next nonce (lighter_account.py), when there's a Lighter key.
LIGHTER_SNAPSHOT_EVENT = "lighter_account_snapshot"

# Logged at startup: each perp's szDecimals, which sets its price and size
# precision (hl_rules).
MARKET_RULES_EVENT = "market_rules"

# The network thread also logs a "timer" event every second. It needs no case
# of its own: every event, this one included, moves the clock that order
# reply timeouts run on (OrderTracker), and the time the strategy sees
# (now_ns), so time passes even when no message arrives.


class MarketState:
    def __init__(self):
        self.best_bid = None
        self.best_ask = None
        self.book_ns = None          # mono_ns of the last book update
        self.book_updated = False    # True while handling an event that updated the book
        self.ws_open = False
        self.shutting_down = False
        self.now_ns = None           # mono_ns of the event being handled
        self.orders = orders.OrderTracker()
        # From account_snapshot: coin -> signed position size (negative = short).
        self.positions = {}
        # Set when nothing may be placed, with the reason.
        self.trading_blocked = None
        # From session_config: the strategy this session runs. Logs from
        # before the setting existed ran the test strategy.
        self.strategy = "test"
        self.sz_decimals = {}        # coin -> szDecimals, from market_rules
        # Lighter's BTC book (step 12, stage 1: market data only, no trading).
        self.lighter = lighter_book.LighterBook()
        self.lighter_ns = None       # mono_ns of the last Lighter book message applied
        self.lighter_positions = {}  # market id (int) -> signed size, from the snapshot
        self.lighter_trading_blocked = None  # why nothing may be placed on Lighter
        self.lighter_orders = lighter_orders.LighterOrderTracker()
        self.lighter_rules = {}      # market id (int) -> size/price decimals, minimums
        self.lighter_changes = []    # the last event's Lighter order changes

    def mid(self):
        if self.best_bid is None or self.best_ask is None:
            return None
        return (self.best_bid + self.best_ask) / 2

    def book_age_ns(self):
        if self.now_ns is None or self.book_ns is None:
            return None
        return self.now_ns - self.book_ns

    def position(self, coin):
        """Signed position: the startup snapshot's, plus every fill of this
        session's orders since (as counted by OrderTracker)."""
        return self.positions.get(coin, Decimal(0)) + self.orders.filled_position.get(coin, Decimal(0))

    def update(self, event):
        """Apply one logged event (not our own "action" echoes: the caller
        skips those). Returns the order state changes it caused, as
        (cloid, old, new, why)."""
        kind = event["event"]
        self.now_ns = event.get("mono_ns")
        self.book_updated = False

        if kind == SHUTDOWN_EVENT:
            self.shutting_down = True
        elif kind == SNAPSHOT_EVENT:
            self._apply_snapshot(event)
        elif kind == "session_config":
            self.strategy = event.get("strategy") or "test"
        elif kind == LIGHTER_SNAPSHOT_EVENT:
            self._apply_lighter_snapshot(event)
        elif kind == MARKET_RULES_EVENT:
            self.sz_decimals = event.get("sz_decimals", {})

        conn_id = event.get("conn_id")
        if kind == "ws_receive" and conn_id == LIGHTER_CONN_ID:
            message = json.loads(event["payload"])
            self._lighter(event, message)
            self._lighter_orders(event, message)
            return self.orders.on_event(event)  # moves order timeouts on, like any event
        if conn_id == LIGHTER_CONN_ID and kind in WS_CLOSE_EVENTS:
            self.lighter.invalidate()
        # Every other event: our own not-sent / sent / result events, and the
        # clock that moves Lighter order timeouts on.
        self._lighter_orders(event, None)

        payload = json.loads(event["payload"]) if kind == "ws_receive" else None
        changes = self.orders.on_event(event, payload)
        for cloid, old, new, why in changes:
            print(event["ts"], f"Order {cloid}: {old} -> {new} ({why})")

        if kind == "ws_receive":
            if payload.get("channel") == "l2Book":
                levels = payload["data"]["levels"]
                self.best_bid = Decimal(levels[0][0]["px"]) if len(levels[0]) > 0 else None
                self.best_ask = Decimal(levels[1][0]["px"]) if len(levels[1]) > 0 else None
                self.book_ns = event.get("mono_ns")
                self.book_updated = True
                if self.mid() is not None:
                    print(event["ts"], f"Mid Price: {self.mid()}")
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
        if kind == "timer":
            self._print_mids(event)
        return changes

    def _lighter(self, event, message):
        if not str(message.get("type", "")).endswith("/order_book"):
            return
        result = self.lighter.apply(message)
        if result in ("snapshot", "update"):
            self.lighter_ns = event.get("mono_ns")
        if result == "gap":
            print(event["ts"], "Lighter book: gap in updates, waiting for a new snapshot")
        elif result == "snapshot":
            print(event["ts"], f"Lighter book: snapshot, {len(self.lighter.bids)} bids, "
                               f"{len(self.lighter.asks)} asks, mid {self.lighter.mid()}")

    def _lighter_orders(self, event, message):
        self.lighter_changes = self.lighter_orders.on_event(event, message)
        for key, old, new, why in self.lighter_changes:
            print(event["ts"], f"Lighter order {key}: {old} -> {new} ({why})")

    def lighter_position(self, market_id):
        """Signed Lighter position: the snapshot's plus this session's fills."""
        return (self.lighter_positions.get(market_id, Decimal(0))
                + self.lighter_orders.filled_position.get(market_id, Decimal(0)))

    def _print_mids(self, event):
        hl, lighter = self.mid(), self.lighter.mid()
        if lighter is None:
            return  # no Lighter feed in this session (or no valid book yet)
        diff = f", Lighter - HL {(lighter - hl) / hl * 10000:+.2f} bps" if hl is not None else ""
        print(event["ts"], f"Mids: HL {hl}, Lighter {lighter}{diff}")

    def _apply_lighter_snapshot(self, event):
        self.lighter_positions = {int(m): Decimal(size) for m, size in event.get("positions", {}).items()}
        self.lighter_rules = {int(m): r for m, r in event.get("market_rules", {}).items()}
        if event.get("volume_quota") is not None:
            self.lighter_orders.volume_quota = event["volume_quota"]
        open_orders = event.get("open_orders", [])
        print(event["ts"], f"Lighter account: positions {self.lighter_positions or 'none'}, "
                           f"{len(open_orders)} open order(s), collateral {event.get('collateral')}, "
                           f"tier {event.get('tier')}, volume quota {event.get('volume_quota')}")
        if open_orders:
            # As on Hyperliquid: orders this session didn't place block trading.
            self.lighter_trading_blocked = f"{len(open_orders)} open Lighter order(s) at startup"
            print(event["ts"], f"Not trading on Lighter: {self.lighter_trading_blocked}; cancel them first")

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
