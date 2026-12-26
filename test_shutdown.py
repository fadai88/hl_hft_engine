# Tests for the state machine's shutdown: which cancels it decides after
# shutdown_requested, and when it reports shutdown_complete (which is when the
# reader puts HandoverDone on the queue). Messages have the exact shapes the
# testnet exchange sent.
#
# Usage: python3 test_shutdown.py
import json
import sys
from decimal import Decimal

import actions
import state_machine

failures = 0
S = 1_000_000_000  # one second in ns


class Session:
    """Feeds a StateMachine events, numbering post ids like the network thread."""

    def __init__(self):
        self.sm = state_machine.StateMachine()
        self.next_post_id = 1
        self.post_ids = {}   # (kind, cloid) -> latest post id
        self.mono = 0
        self.feed({"event": "session_start"})
        self.feed({"event": "ws_accepted", "conn_id": "ws_1"})

    def feed(self, event, at=None):
        self.mono = at if at is not None else self.mono + S // 2
        event = {"ts": 1_797_000_000_000_000_000 + self.mono, "mono_ns": self.mono, **event}
        return self.sm.update(event)

    def ws(self, payload, at=None):
        return self.feed({"event": "ws_receive", "conn_id": "ws_1", "payload": json.dumps(payload)}, at)

    def book(self, at=None):
        return self.ws({"channel": "l2Book", "data": {"coin": "BTC", "levels": [
            [{"px": "43000", "sz": "1", "n": 1}], [{"px": "43001", "sz": "1", "n": 1}]]}}, at)

    def sent(self, action):
        """What the network thread logs when it sends an action."""
        post_id = self.next_post_id
        self.next_post_id += 1
        self.post_ids[(type(action).__name__, action.cloid)] = post_id
        return self.feed({"event": "order_sent", "kind": type(action).__name__,
                          "cloid": action.cloid, "post_id": post_id, "nonce": 1})

    def not_sent(self, action, reason="connection_closed"):
        return self.feed({"event": "action_not_sent", "kind": type(action).__name__,
                          "cloid": action.cloid, "reason": reason})

    def resting(self, place, at=None):
        return self.ws({"channel": "post", "data": {"id": self.post_ids[("Place", place.cloid)], "response": {
            "type": "action", "payload": {"status": "ok", "response": {"type": "order", "data": {
                "statuses": [{"resting": {"oid": 1, "cloid": place.cloid}}]}}}}}}, at)

    def cancel_ok(self, cancel):
        return self.ws({"channel": "post", "data": {"id": self.post_ids[("Cancel", cancel.cloid)], "response": {
            "type": "action", "payload": {"status": "ok", "response": {"type": "cancel", "data": {
                "statuses": ["success"]}}}}}})

    def shutdown(self, at=None):
        return self.feed({"event": "shutdown_requested"}, at)

    def place(self):
        """First book update: the test strategy places its order."""
        (place,) = self.book()
        assert isinstance(place, actions.Place)
        return place


def check(name, condition, detail=""):
    global failures
    if not condition:
        failures += 1
    print(f"{'ok  ' if condition else 'FAIL'}  {name}" + ("" if condition else f": {detail}"))


def kinds(decisions):
    return [type(d).__name__ for d in decisions]


# 1. No orders at all: done at once.
s = Session()
check("no orders: nothing to cancel", s.shutdown() == [])
check("no orders: complete", s.sm.shutdown_complete())

# 2. Nothing new is placed after shutdown.
s = Session()
s.shutdown()
check("no place after shutdown", s.book() == [] and s.book() == [])

# 3. Dry run: the place was never sent, so there's nothing to cancel.
s = Session()
p = s.place(); s.not_sent(p, "dry_run")
check("dry run: no cancel", s.shutdown() == [])
check("dry run: complete", s.sm.shutdown_complete())

# 4. Resting at shutdown: cancelled, complete once the exchange confirms.
s = Session()
p = s.place(); s.sent(p); s.resting(p)
d = s.shutdown()
check("resting: one cancel", kinds(d) == ["Cancel"] and d[0].cloid == p.cloid, d)
check("resting: not complete before the reply", not s.sm.shutdown_complete())
check("resting: no duplicate cancel on later events", s.book() == [])
s.sent(d[0]); s.cancel_ok(d[0])
check("resting: complete after cancel success", s.sm.shutdown_complete())

# 5. Place still in flight at shutdown: wait for its reply, then cancel.
s = Session()
p = s.place(); s.sent(p)
check("in flight: no cancel yet", s.shutdown() == [])
check("in flight: not complete", not s.sm.shutdown_complete())
d = s.resting(p)
check("in flight: cancel when the reply says resting", kinds(d) == ["Cancel"], d)
s.sent(d[0]); s.cancel_ok(d[0])
check("in flight: complete after cancel success", s.sm.shutdown_complete())

# 6. Place never answered: unknown after 10 s, then cancelled anyway.
s = Session()
p = s.place(); place_mono = s.mono; s.sent(p)
s.shutdown()
check("no answer: still waiting at 9 s", s.book(at=place_mono + 9 * S) == [])
d = s.book(at=place_mono + 10 * S + 1)
check("no answer: cancel once unknown", kinds(d) == ["Cancel"], d)

# 7. Connection gone: each cancel is logged as not sent; 3 attempts, then done.
s = Session()
p = s.place(); s.sent(p); s.resting(p)
d = s.shutdown()
attempts = 0
while d:
    attempts += 1
    d = s.not_sent(d[0])
check("connection gone: exactly 3 attempts", attempts == 3, attempts)
check("connection gone: complete (left to the dead man's switch)", s.sm.shutdown_complete())

# 8. A cancel already in flight at shutdown: no second cancel, wait for it.
s = Session()
p = s.place(); s.sent(p); s.resting(p)
cancel = None
for _ in range(state_machine.CANCEL_AFTER_UPDATES):
    out = s.book()
    cancel = out[0] if out else cancel
check("cancel in flight: strategy cancelled", cancel is not None)
s.sent(cancel)
check("cancel in flight: no second cancel at shutdown", s.shutdown() == [])
check("cancel in flight: not complete", not s.sm.shutdown_complete())
s.cancel_ok(cancel)
check("cancel in flight: complete after its success", s.sm.shutdown_complete())

# 9. Cancelled before shutdown: done at once.
s = Session()
p = s.place(); s.sent(p); s.resting(p)
for _ in range(state_machine.CANCEL_AFTER_UPDATES):
    out = s.book()
    if out:
        s.sent(out[0]); s.cancel_ok(out[0])
check("already cancelled: nothing to do", s.shutdown() == [] and s.sm.shutdown_complete())

# 10. Quiet market: no message at all after shutdown, only timer events.
#     The order still becomes unknown after 10 s, and is cancelled.
s = Session()
p = s.place(); place_mono = s.mono; s.sent(p)
s.shutdown()
check("quiet: nothing at 9 s", s.feed({"event": "timer", "n": 9}, at=place_mono + 9 * S) == [])
d = s.feed({"event": "timer", "n": 11}, at=place_mono + 11 * S)
check("quiet: timer event alone cancels once unknown", kinds(d) == ["Cancel"], d)

# 11. The account snapshot: positions recorded; orders left open by someone
#     else (or an earlier session) block trading.
s = Session()
s.feed({"event": "account_snapshot", "positions": [{"coin": "BTC", "size": "-0.002", "entry_px": "47000"}],
        "open_orders": []})
check("snapshot: position recorded", s.sm.state.positions == {"BTC": Decimal("-0.002")}, s.sm.state.positions)
check("snapshot: no open orders, trading as usual", kinds(s.book()) == ["Place"])
s = Session()
s.feed({"event": "account_snapshot", "positions": [], "open_orders": [
    {"coin": "BTC", "oid": 1, "cloid": None, "is_buy": True, "price": "40000", "size": "0.001"}]})
check("snapshot: open orders block trading", s.book() == [] and s.sm.state.trading_blocked, s.sm.state.trading_blocked)

# 12. The WebSocket closing forgets the book: nothing may act on stale prices.
s = Session()
s.book()
s.feed({"event": "tcp_closed_by_peer", "conn_id": "ws_1"})
check("ws closed: book forgotten", s.sm.state.best_bid is None and s.sm.state.best_ask is None and not s.sm.state.ws_open)

print("PASS: all shutdown cases" if failures == 0 else f"FAIL: {failures} cases")
sys.exit(1 if failures else 0)
