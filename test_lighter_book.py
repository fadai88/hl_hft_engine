# Tests for Lighter's order book (lighter_book), the network side's gap
# handling (lighter_feed) and the book in the state machine (market_state),
# with messages in the shapes Lighter sends.
#
# Usage: python3 test_lighter_book.py
import contextlib
import io
import json
import sys
from decimal import Decimal as D

import lighter_book
import lighter_feed
import market_state

failures = 0


def check(name, condition, detail=""):
    global failures
    if not condition:
        failures += 1
    print(f"{'ok  ' if condition else 'FAIL'}  {name}" + ("" if condition else f": {detail}"))


def levels(pairs):
    return [{"price": p, "size": s} for p, s in pairs]


def snapshot(bids, asks, nonce=100):
    return {"type": "subscribed/order_book", "channel": "order_book:1", "timestamp": 1,
            "order_book": {"code": 0, "bids": levels(bids), "asks": levels(asks), "offset": 1,
                           "nonce": nonce, "begin_nonce": 0}}


def update(bids, asks, begin, nonce):
    return {"type": "update/order_book", "channel": "order_book:1", "timestamp": 2,
            "order_book": {"code": 0, "bids": levels(bids), "asks": levels(asks), "offset": 2,
                           "nonce": nonce, "begin_nonce": begin}}


SNAP = snapshot([("48542.3", "0.1"), ("48542.1", "0.05"), ("48540.0", "1")],
                [("48543.7", "0.01"), ("48544.4", "0.002"), ("48550.0", "2")])

# ------------------------------------------------------------ the book

b = lighter_book.LighterBook()
check("empty: no book", not b.valid and b.mid() is None)
check("update before any snapshot: ignored", b.apply(update([], [], 99, 100)) == "ignored")
check("snapshot", b.apply(SNAP) == "snapshot" and b.valid)
check("best bid and ask", (b.best_bid(), b.best_ask()) == (D("48542.3"), D("48543.7")))
check("mid", b.mid() == D("48543.0"), b.mid())
check("an update that chains", b.apply(update([("48542.4", "0.2")], [("48543.7", "0")], 100, 105)) == "update")
check("a new best bid; a level removed by size 0", (b.best_bid(), b.best_ask()) == (D("48542.4"), D("48544.4")))
b.apply(update([("48542.4", "0.00000")], [], 105, 106))
check("size written as 0.00000 also removes", b.best_bid() == D("48542.3") and len(b.bids) == 3)
b.apply(update([("48542.3", "0.5")], [], 106, 107))
check("a changed size replaces, doesn't add", b.bids.sizes[D("48542.3")] == D("0.5") and len(b.bids) == 3)
check("a gap invalidates the book", b.apply(update([], [], 999, 1000)) == "gap" and not b.valid
      and b.mid() is None and b.gaps == 1)
check("updates after a gap are ignored", b.apply(update([], [], 1000, 1001)) == "ignored")
b.apply(snapshot([("48000", "1")], [("48001", "1")], nonce=2000))
check("a new snapshot replaces the old book entirely",
      (b.best_bid(), b.best_ask(), len(b.bids), len(b.asks)) == (D("48000"), D("48001"), 1, 1))
b.apply(update([("48002", "1")], [], 2000, 2001))
check("crossed: no mid", b.mid() is None and b.valid)
b = lighter_book.LighterBook()
b.apply(snapshot([("1", "1")], []))
check("one-sided: no mid", b.mid() is None and b.best_ask() is None)

# ------------------------------------------------------------ the network side


class FakeTimer:
    def __init__(self, delay, callback):
        self.delay, self.callback, self.cancelled = delay, callback, False

    def cancel(self):
        self.cancelled = True


class FakeLoop:
    def __init__(self):
        self.timers = []

    def call_later(self, delay, callback):
        self.timers.append(FakeTimer(delay, callback))
        return self.timers[-1]


class FakeConn:
    def __init__(self):
        self.loop = FakeLoop()
        self.failed = None

    def fail(self, error, why):
        self.failed = why


class FakeWs:
    def __init__(self):
        self.sent = []
        self.conn = FakeConn()

    def send_text(self, text):
        self.sent.append(json.loads(text))


ws = FakeWs()
feed = lighter_feed.LighterFeed(market_id=1)
with contextlib.redirect_stdout(io.StringIO()):
    import logger
    logger.log = lambda *a, **k: None  # no log file in this test
feed.start(ws)
check("feed: subscribes to order_book/1", ws.sent == [{"type": "subscribe", "channel": "order_book/1"}])
feed.on_message(json.dumps(SNAP))
feed.on_message(json.dumps(update([], [], 100, 105)))
feed.on_message('{"type":"pong"}')
check("feed: chained updates: nothing sent", len(ws.sent) == 1 and feed.nonce == 105)
feed.on_message(json.dumps(update([], [], 200, 201)))
check("feed: gap: unsubscribe first, and only that",
      ws.sent[1:] == [{"type": "unsubscribe", "channel": "order_book/1"}], ws.sent)
check("feed: gap: a resync timeout is running", len(ws.conn.loop.timers) == 1
      and ws.conn.loop.timers[0].delay == lighter_feed.RESYNC_TIMEOUT)
feed.on_message(json.dumps(update([], [], 201, 202)))
check("feed: updates still arriving: nothing more sent", len(ws.sent) == 2)
feed.on_message('{"type": "unsubscribed", "channel": "order_book:1"}')
check("feed: once unsubscribed: subscribe again", ws.sent[2:] == [{"type": "subscribe", "channel": "order_book/1"}])
feed.on_message(json.dumps(update([], [], 202, 203)))
check("feed: still waiting for the snapshot: no second resync", len(ws.sent) == 3)
feed.on_message(json.dumps(snapshot([("1", "1")], [("2", "1")], nonce=300)))
feed.on_message(json.dumps(update([], [], 300, 301)))
check("feed: back to normal after the snapshot, timeout cancelled",
      len(ws.sent) == 3 and feed.nonce == 301 and ws.conn.loop.timers[0].cancelled)
feed.on_message('{"type": "unsubscribed", "channel": "order_book:1"}')
check("feed: a stray unsubscribed outside a resync: ignored", len(ws.sent) == 3)
feed.on_message(json.dumps(update([], [], 400, 401)))
ws.conn.loop.timers[-1].callback()
check("feed: no snapshot within the timeout: the connection is failed",
      ws.conn.failed == "lighter_resync_timeout")

# ------------------------------------------------------------ in the state machine


def lighter_event(message, mono, conn="ws_2"):
    return {"ts": mono, "mono_ns": mono, "event": "ws_receive", "conn_id": conn, "payload": json.dumps(message)}


def hl_book(mono):
    return {"ts": mono, "mono_ns": mono, "event": "ws_receive", "conn_id": "ws_1", "payload": json.dumps(
        {"channel": "l2Book", "data": {"coin": "BTC", "levels": [
            [{"px": "48541", "sz": "1", "n": 1}], [{"px": "48542", "sz": "1", "n": 1}]]}})}


st = market_state.MarketState()
out = io.StringIO()
with contextlib.redirect_stdout(out):
    st.update(hl_book(1))
    st.update(lighter_event(SNAP, 2))
    st.update({"ts": 3, "mono_ns": 3, "event": "timer", "n": 1})
check("state: the Lighter book from ws_2", st.lighter.mid() == D("48543.0") and st.lighter_ns == 2)
check("state: Lighter messages leave the Hyperliquid book alone",
      (st.best_bid, st.best_ask, st.book_ns) == (D("48541"), D("48542"), 1))
check("state: a Lighter message isn't a Hyperliquid book update", not st.book_updated)
check("state: timer prints both mids and the difference",
      "Mids: HL 48541.5, Lighter 48543.0, Lighter - HL +0.31 bps" in out.getvalue(), out.getvalue())
with contextlib.redirect_stdout(io.StringIO()):
    st.update(lighter_event(update([], [], 7, 8), 4))
check("state: a gap in the log invalidates the book", st.lighter.mid() is None and st.lighter.gaps == 1)
with contextlib.redirect_stdout(io.StringIO()):
    st.update(lighter_event(SNAP, 5))
    st.update({"ts": 6, "mono_ns": 6, "event": "tls_closed_by_peer", "conn_id": "ws_2"})
check("state: the Lighter connection closing forgets its book", st.lighter.mid() is None)
check("state: ...but not Hyperliquid's", st.mid() == D("48541.5") and st.ws_open is False)
st = market_state.MarketState()
with contextlib.redirect_stdout(io.StringIO()):
    st.update(lighter_event({"type": "connected", "session_id": "x"}, 1))
    st.update(lighter_event({"type": "pong"}, 2))
check("state: other Lighter messages are ignored", not st.lighter.valid)

print("PASS: all Lighter book cases" if failures == 0 else f"FAIL: {failures} cases")
sys.exit(1 if failures else 0)
