# The network thread's side of Lighter's order book feed: subscribing, and
# getting a fresh snapshot after a gap. It only checks that updates chain
# (lighter_book.continues); the book itself is built by the state machine
# from the log. On a gap it logs lighter_book_gap and resubscribes; the
# state machine, seeing the same gap in the log, ignores updates until the
# new snapshot arrives.
#
# Resubscribing is two steps: Lighter ignores a subscribe sent straight
# after an unsubscribe (measured: updates just carry on, no snapshot). It
# answers an unsubscribe with {"type": "unsubscribed"}; a subscribe after
# that brings a fresh snapshot. If none has come RESYNC_TIMEOUT after the
# gap, the connection is failed, which ends the session.
import json

import lighter_book
import logger

HOST = "mainnet.zklighter.elliot.ai"
PATH = "/stream"
CONN_ID = "ws_2"
# Lighter closes a connection that sends nothing for 2 minutes; a ping (one
# client message) well inside that, and a silence check like Hyperliquid's.
PING_MESSAGE = json.dumps({"type": "ping"})
PING_INTERVAL = 30   # seconds
SILENCE_TIMEOUT = 15  # seconds: book updates arrive every ~50 ms
RESYNC_TIMEOUT = 5    # seconds from a gap to its new snapshot


def channel(market_id):
    return f"order_book/{market_id}"


class LighterFeed:
    def __init__(self, market_id):
        self.market_id = market_id
        self.ws = None
        self.nonce = None  # of the last book message; None while waiting for a snapshot
        self.resync_timer = None  # running from a gap until its new snapshot

    def start(self, ws):
        """Subscribe on `ws`, once it's open."""
        self.ws = ws
        self._subscribe()

    def _subscribe(self):
        self.nonce = None
        self.ws.send_text(json.dumps({"type": "subscribe", "channel": channel(self.market_id)}))

    def on_message(self, text):
        """Every message on the Lighter WebSocket, after it's logged."""
        if '"order_book' not in text:
            return
        message = json.loads(text)
        kind = message.get("type")
        if kind == lighter_book.SNAPSHOT:
            self.nonce = message["order_book"]["nonce"]
            if self.resync_timer is not None:
                self.resync_timer.cancel()
                self.resync_timer = None
        elif kind == "unsubscribed" and self.resync_timer is not None:
            self._subscribe()  # the second step of a resync
        elif kind == lighter_book.UPDATE and self.nonce is not None:
            if lighter_book.continues(self.nonce, message):
                self.nonce = message["order_book"]["nonce"]
                return
            logger.log("lighter_book_gap", conn_id=CONN_ID, expected=self.nonce,
                       got=message["order_book"].get("begin_nonce"))
            self.nonce = None
            self.resync_timer = self.ws.conn.loop.call_later(RESYNC_TIMEOUT, self._resync_timeout)
            self.ws.send_text(json.dumps({"type": "unsubscribe", "channel": channel(self.market_id)}))

    def _resync_timeout(self):
        self.resync_timer = None
        logger.log("lighter_resync_timeout", conn_id=CONN_ID, timeout=RESYNC_TIMEOUT)
        return self.ws.conn.fail(TimeoutError(f"no new Lighter book within {RESYNC_TIMEOUT} s of a gap"),
                                 "lighter_resync_timeout")
