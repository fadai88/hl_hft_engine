# Tests for step 10: the market maker's quotes and skew (strategy_mm), the
# hard limits and kill switch (risk), and both inside the state machine, fed
# logged events in the shapes the exchange sends.
#
# Usage: python3 test_strategy_mm.py
import contextlib
import io
import json
import sys
from decimal import Decimal as D

import actions
import orders
import risk
import state_machine
import strategy_mm as mm

failures = 0
S = 1_000_000_000


def check(name, condition, detail=""):
    global failures
    if not condition:
        failures += 1
    print(f"{'ok  ' if condition else 'FAIL'}  {name}" + ("" if condition else f": {detail}"))


# ------------------------------------------------------------ the skew rule

d = D("10")
check("no inventory: same distance both sides", mm.skewed_distances(d, D(0), D("0.0009")) == (d, d))
bid_d, ask_d = mm.skewed_distances(d, D("0.0003"), D("0.0009"))  # x = 1/3, long
check("long 1/3: bid backs off by d*x/(1-x)", bid_d == d + d * (D(1) / 3) / (1 - D(1) / 3), bid_d)
check("long 1/3: ask comes in by d*x", abs(ask_d - (d - d * D(1) / 3)) < D("1e-20"), ask_d)
bid_d, ask_d = mm.skewed_distances(d, D("-0.0003"), D("0.0009"))
check("short: mirrored", abs(ask_d - D(15)) < D("1e-20") and abs(bid_d - (d - d / 3)) < D("1e-20"), (bid_d, ask_d))
check("at the maximum: no bid, ask at the mid",
      mm.skewed_distances(d, D("0.0009"), D("0.0009")) == (None, D(0)))
check("beyond the maximum: same as at it", mm.skewed_distances(d, D("0.0012"), D("0.0009")) == (None, D(0)))

# ------------------------------------------------------------ target quotes

BID, ASK = D("49310"), D("49311")
MID = (BID + ASK) / 2
t = mm.target_quotes(MID, BID, ASK, D(0), 5)
# 5 bps of 49310.5 = 24.65525: bid 49285.84 -> 49285 (down), ask 49335.16 -> 49336 (up).
check("flat: bid 5 bps under, rounded down", t[True] == (D("49285"), D("0.0003")), t)
check("flat: ask 5 bps over, rounded up", t[False] == (D("49336"), D("0.0003")), t)
t = mm.target_quotes(MID, BID, ASK, D("0.0009"), 5)
check("max long: no bid", t[True] is None, t)
check("max long: ask joins the best ask, never through the bid", t[False][0] == ASK, t)
t = mm.target_quotes(MID, BID, ASK, D("-0.0009"), 5)
check("max short: bid joins the best bid", t[True][0] == BID and t[False] is None, t)
t = mm.target_quotes(MID, BID, ASK, D("0.0007"), 5)
check("bid shrinks to the room left, dropped under $10", t[True] is None, t)
t = mm.target_quotes(MID, BID, ASK, D("0.0006"), 5)
check("bid shrinks to the room left", t[True][1] == D("0.0003"), t)

# ------------------------------------------------------------ risk limits

r = risk.Risk()
tracker = orders.OrderTracker()
def place(price, size="0.0003", is_buy=True):
    return actions.Place("BTC", is_buy, D(price), D(size), "", post_only=True)
def refusal(p, now=100 * S, book=100 * S, position=D(0)):
    return r.check_place(p, now_ns=now, mid=MID, best_bid=BID, best_ask=ASK, book_ns=book,
                         position=position, tracker=tracker)
check("risk: a normal quote passes", refusal(place("49285")) is None, refusal(place("49285")))
check("risk: size", "size" in (refusal(place("49285", "0.0006")) or ""))
# At ~$49k the size limit binds first ($24.6): check the value limit on its own.
strict = risk.Risk(risk.Limits(max_order_value=D("20")))
check("risk: value over the cap", "value" in (strict.check_place(
    place("49285", "0.0005"), now_ns=100 * S, mid=MID, best_bid=BID, best_ask=ASK, book_ns=100 * S,
    position=D(0), tracker=tracker) or ""))
check("risk: under the exchange's $10", "minimum" in (refusal(place("49285", "0.0001")) or ""))
check("risk: crossing the ask", "cross" in (refusal(place("49311")) or ""))
check("risk: crossing the bid", "cross" in (refusal(place("49310", is_buy=False)) or ""))
check("risk: far from the mid", "from mid" in (refusal(place("47000")) or ""))
check("risk: stale book", refusal(place("49285"), now=106 * S, book=100 * S) == "book too old")
check("risk: position cap counts the order", "position" in (refusal(place("49285"), position=D("0.001")) or ""))
for i in range(10):
    r.placed(100 * S + i)
check("risk: 10 places in 10 s, then refused", "places" in (refusal(place("49285")) or ""))
check("risk: allowed again once they age out", refusal(place("49285"), now=111 * S, book=111 * S) is None)
r.on_transition(orders.PLACE_REQUESTED, orders.REJECTED)
r.on_transition(orders.PLACE_REQUESTED, orders.REJECTED)
check("kill: 2 rejections, not yet", r.kill_reason(D(0), tracker) is None)
r.on_transition(orders.PLACE_REQUESTED, orders.REJECTED)
check("kill: 3 rejections in a row", "rejections" in (r.kill_reason(D(0), tracker) or ""))
r.on_transition(orders.PLACE_REQUESTED, orders.RESTING)
check("kill: a resting order resets the streak", r.kill_reason(D(0), tracker) is None)
check("kill: position beyond the cap", "position" in (r.kill_reason(D("0.0013"), tracker) or ""))


# ------------------------------------------------------------ in the state machine

class Session:
    """A StateMachine running the mm strategy, fed events like a live session."""

    def __init__(self, position="0"):
        self.sm = state_machine.StateMachine()
        self.mono = 0
        self.post_id = 0
        self.post_ids = {}
        self.oids = {}
        self.feed({"event": "session_start"})
        self.feed({"event": "session_config", "strategy": "mm", "dry_run": False})
        self.feed({"event": "market_rules", "sz_decimals": {"BTC": 5}})
        self.feed({"event": "account_snapshot", "open_orders": [],
                   "positions": [{"coin": "BTC", "size": position, "entry_px": "49000"}]})
        self.feed({"event": "ws_accepted", "conn_id": "ws_1"})

    def feed(self, event, dt=S // 2):
        self.mono += dt
        event = {"ts": 1_797_000_000_000_000_000 + self.mono, "mono_ns": self.mono, **event}
        with contextlib.redirect_stdout(io.StringIO()):
            return self.sm.update(event)

    def ws(self, payload, dt=S // 2):
        return self.feed({"event": "ws_receive", "conn_id": "ws_1", "payload": json.dumps(payload)}, dt)

    def book(self, bid="49310", ask="49311", dt=S // 2):
        return self.ws({"channel": "l2Book", "data": {"coin": "BTC", "levels": [
            [{"px": bid, "sz": "1", "n": 1}], [{"px": ask, "sz": "1", "n": 1}]]}}, dt)

    def timer(self, dt):
        return self.feed({"event": "timer", "n": 1}, dt)

    def send(self, decisions):
        """What the network thread logs as it sends each decision."""
        for a in decisions:
            self.post_id += 1
            self.post_ids[(type(a).__name__, a.cloid)] = self.post_id
            self.feed({"event": "order_sent", "kind": type(a).__name__, "cloid": a.cloid,
                       "post_id": self.post_id, "nonce": 1}, dt=0)

    def rest(self, place):
        oid = 1000 + len(self.oids)
        self.oids[place.cloid] = oid
        return self.ws({"channel": "post", "data": {"id": self.post_ids[("Place", place.cloid)], "response": {
            "type": "action", "payload": {"status": "ok", "response": {"type": "order", "data": {
                "statuses": [{"resting": {"oid": oid, "cloid": place.cloid}}]}}}}}}, dt=0)

    def reject(self, place):
        return self.ws({"channel": "post", "data": {"id": self.post_ids[("Place", place.cloid)], "response": {
            "type": "action", "payload": {"status": "ok", "response": {"type": "order", "data": {
                "statuses": [{"error": "Post only order would have immediately matched"}]}}}}}}, dt=0)

    def cancelled(self, cancel):
        return self.ws({"channel": "post", "data": {"id": self.post_ids[("Cancel", cancel.cloid)], "response": {
            "type": "action", "payload": {"status": "ok", "response": {"type": "cancel", "data": {
                "statuses": ["success"]}}}}}}, dt=0)

    def fill(self, place, size, tid):
        return self.ws({"channel": "userFills", "data": {"isSnapshot": False, "user": "0xabc", "fills": [
            {"coin": "BTC", "px": str(place.price), "sz": size, "side": "B" if place.is_buy else "A",
             "oid": self.oids[place.cloid], "tid": tid}]}}, dt=0)


def by_kind(decisions):
    return [(type(a).__name__, getattr(a, "is_buy", None)) for a in decisions]


# 1. Flat: both sides quoted, post-only, 5 bps out.
s = Session()
quotes = s.book()
check("sm: two post-only quotes", by_kind(quotes) == [("Place", True), ("Place", False)]
      and all(q.post_only for q in quotes), quotes)
check("sm: at the target prices", [q.price for q in quotes] == [D("49285"), D("49336")], quotes)
s.send(quotes)
check("sm: nothing more while they're in flight", s.book() == [])
for q in quotes:
    s.rest(q)
bid, ask = quotes

# 2. A small move doesn't requote; a bigger one does, and the new quote
#    goes out once the old one is confirmed cancelled.
check("sm: under 2 bps: quotes left alone", s.book("49315", "49316") == [])
moved = s.book("49340", "49341")  # +30: 6 bps
check("sm: over 2 bps: both cancelled", by_kind(moved) == [("Cancel", None), ("Cancel", None)], moved)
s.send(moved)
check("sm: no new quote before the cancel is confirmed", s.book("49340", "49341") == [])
# Each new quote goes out on the very event that confirms its cancel.
requoted = []
for c in moved:
    requoted += s.cancelled(c)
check("sm: requoted at the new prices", [q.price for q in requoted] == [D("49315"), D("49366")], requoted)
s.send(requoted)
for q in requoted:
    s.rest(q)
bid, ask = requoted

# 3. The bid fills: long 0.0003 (x = 1/3), so the bid backs off and the ask
#    comes in, on the next requote.
after_fill = s.fill(bid, "0.0003", tid=1)  # decided on the fill itself
check("sm: position from the fill", s.sm.state.position("BTC") == D("0.0003"), s.sm.state.position("BTC"))
# The bid is filled (final): a new one goes out at 7.5 bps; the resting ask
# targets 3.33 bps now, 1.67 bps from where it rests: under 2 bps, left alone.
check("sm: new bid backs off to 1.5x the distance", by_kind(after_fill) == [("Place", True)]
      and after_fill[0].price == D("49303"), after_fill)

# 4. A starting position counts: long at the maximum, only an ask, near the mid.
s = Session(position="0.0009")
quotes = s.book()
check("sm: snapshot at the maximum: only the ask, at the best ask",
      by_kind(quotes) == [("Place", False)] and quotes[0].price == ASK, quotes)

# 5. The book goes quiet: after 5 s with no update (timer events only), the
#    resting quotes are pulled.
s = Session()
quotes = s.book(); s.send(quotes)
for q in quotes:
    s.rest(q)
check("sm: 4 s of timer only: quotes stay", s.timer(4 * S) == [])
pulled = s.timer(2 * S)
check("sm: book over 5 s old: both quotes cancelled", by_kind(pulled) == [("Cancel", None), ("Cancel", None)],
      pulled)

# 6. Three post-only rejections in a row trip the kill switch: nothing more is
#    placed for the rest of the session. A rejected side waits for a newer
#    book before trying again, so each try is on a fresh book.
s = Session()
pending = s.book()
s.send(pending)
bid_q = pending[0]
check("sm: rejected side not re-placed on the rejection itself", s.reject(bid_q) == [])
check("sm: ...nor on a non-book event", s.timer(S // 10) == [])
retry = s.book()
check("sm: re-placed on the next book update", by_kind(retry) == [("Place", True)], retry)
s.send(retry)
s.reject(retry[0])
retry = s.book()
s.send(retry)
s.reject(retry[0])
check("sm: kill switch after 3 rejections", s.sm.halted is not None and "rejections" in s.sm.halted, s.sm.halted)
after = s.book()
check("sm: halted: no new places", all(isinstance(a, actions.Cancel) for a in after), after)

# 6b. Near the maximum the skewed bid would be far below the mid (and, with
#     bigger limits, below zero): no bid, never an exception.
saved = mm.MAX_INVENTORY
mm.MAX_INVENTORY = D("0.1")
try:
    t = mm.target_quotes(MID, BID, ASK, D("0.09999"), 5)
    check("bid distance past the mid: no bid, no crash", t[True] is None and t[False] is not None, t)
finally:
    mm.MAX_INVENTORY = saved

# 7. Dry run: places are logged as not sent, so the strategy tries again,
#    and the rate limit caps it at 10 per 10 s.
s = Session()
places = 0
for _ in range(40):  # 20 s of book updates
    for a in s.book():
        places += 1
        s.feed({"event": "action_not_sent", "kind": "Place", "cloid": a.cloid, "reason": "dry_run"}, dt=0)
check("sm: dry run: one place per side per book update, at most", places <= 2 * 40, places)
check("sm: dry run capped by the rate limit (at most 10 per 10 s)", places <= 22, places)

# 8. The test strategy still runs when the log says so (or says nothing).
s2 = state_machine.StateMachine()
with contextlib.redirect_stdout(io.StringIO()):
    s2.update({"ts": 1, "mono_ns": 1, "event": "session_start"})
    s2.update({"ts": 2, "mono_ns": 2, "event": "ws_accepted", "conn_id": "ws_1"})
    out = s2.update({"ts": 3, "mono_ns": 3, "event": "ws_receive", "conn_id": "ws_1", "payload": json.dumps(
        {"channel": "l2Book", "data": {"coin": "BTC", "levels": [[{"px": "49310", "sz": "1", "n": 1}],
                                                                [{"px": "49311", "sz": "1", "n": 1}]]}})})
check("sm: no session_config: the test strategy", len(out) == 1 and out[0].size == D("0.001")
      and not out[0].post_only, out)

print("PASS: all market-making cases" if failures == 0 else f"FAIL: {failures} cases")
sys.exit(1 if failures else 0)
