# Tests for step 11's three state machines, each on its own:
#   market_state (inputs and state), quoting (desired quotes) and reconcile
#   (desired vs actual, pending states included, to actions).
# test_strategy_mm.py and test_shutdown.py test them together, through
# StateMachine; check_replay.py tests them against every real session.
#
# Usage: python3 test_reconcile.py
import contextlib
import io
import json
import sys
from decimal import Decimal as D

import actions
import market_state
import orders
import quoting
import reconcile
import risk

failures = 0
S = 1_000_000_000
BTC_BID = quoting.slot("BTC", True)
BTC_ASK = quoting.slot("BTC", False)


def check(name, condition, detail=""):
    global failures
    if not condition:
        failures += 1
    print(f"{'ok  ' if condition else 'FAIL'}  {name}" + ("" if condition else f": {detail}"))


def quiet(f, *args):
    with contextlib.redirect_stdout(io.StringIO()):
        return f(*args)


def book_event(bid="49310", ask="49311", mono=100 * S):
    return {"ts": mono, "mono_ns": mono, "event": "ws_receive", "conn_id": "ws_1", "payload": json.dumps(
        {"channel": "l2Book", "data": {"coin": "BTC", "levels": [
            [{"px": bid, "sz": "1", "n": 1}], [{"px": ask, "sz": "1", "n": 1}]]}})}


def fresh_state(mono=100 * S):
    st = market_state.MarketState()
    quiet(st.update, {"ts": 1, "mono_ns": 1, "event": "market_rules", "sz_decimals": {"BTC": 5}})
    quiet(st.update, {"ts": 2, "mono_ns": 2, "event": "ws_accepted", "conn_id": "ws_1"})
    quiet(st.update, book_event(mono=mono))
    return st


# ------------------------------------------------------------ 1. market_state

st = market_state.MarketState()
quiet(st.update, {"ts": 1, "mono_ns": 1, "event": "session_config", "strategy": "mm"})
check("state: strategy from session_config", st.strategy == "mm")
check("state: no session_config means the test strategy", market_state.MarketState().strategy == "test")
quiet(st.update, book_event(mono=10 * S))
check("state: book and its time", st.best_bid == D("49310") and st.book_ns == 10 * S and st.book_updated)
check("state: mid", st.mid() == D("49310.5"))
quiet(st.update, {"ts": 2, "mono_ns": 13 * S, "event": "timer", "n": 1})
check("state: a timer moves the clock, not the book", st.book_age_ns() == 3 * S and not st.book_updated)
quiet(st.update, {"ts": 3, "mono_ns": 14 * S, "event": "tls_closed_by_peer", "conn_id": "ws_1"})
check("state: connection lost forgets the book", st.mid() is None and not st.ws_open)
quiet(st.update, {"ts": 4, "mono_ns": 15 * S, "event": "tls_closed_by_peer", "conn_id": "http_1"})
quiet(st.update, {"ts": 5, "mono_ns": 16 * S, "event": "ws_accepted", "conn_id": "ws_1"})
check("state: other connections don't count", st.ws_open)

# ------------------------------------------------------------ 2. quoting: the test quoter

st = fresh_state()
tq = quoting.TestQuoter()
first = tq.desired(st)
check("test quoter: wants a bid 10% under, 0.001, not post-only",
      first.quotes == {BTC_BID: quoting.Quote("BTC", True, D("44379"), D("0.001"))}, first)
quiet(st.update, {"ts": 3, "mono_ns": 101 * S, "event": "timer", "n": 1})
check("test quoter: no opinion on a non-book event", tq.desired(st) is None)
quiet(st.update, book_event("49000", "49001", mono=102 * S))
check("test quoter: price fixed at the first decision",
      tq.desired(st).quotes[BTC_BID].price == D("44379"))
for _ in range(8):
    quiet(st.update, book_event(mono=103 * S))
    last = tq.desired(st)
check("test quoter: still wanted after 9 more updates", last.quotes[BTC_BID] is not None)
quiet(st.update, book_event(mono=104 * S))
check("test quoter: not wanted after 10", tq.desired(st).quotes[BTC_BID] is None)

st = fresh_state()
tq = quoting.TestQuoter()
tq.desired(st)
st.orders.place_requested(actions.Place("BTC", True, D("44379"), D("0.001"), "0x01"), 100 * S)
st.orders.orders["0x01"].state = orders.NOT_SENT
quiet(st.update, book_event(mono=101 * S))
check("test quoter: once its order is final, wants nothing more", tq.desired(st).quotes[BTC_BID] is None)

# ------------------------------------------------------------ 3. reconcile


class Fixture:
    """A reconciler with its state, and orders put in any state by hand."""

    def __init__(self, limits=risk.Limits()):
        self.state = fresh_state()
        cloids = reconcile.CloidSource()
        cloids.start(1)
        self.rec = reconcile.Reconciler(risk.Risk(limits), cloids)

    def run(self, quotes, tolerance=D("10")):
        return quiet(self.rec.reconcile, quoting.Desired(quotes, tolerance), self.state, {"ts": 0})

    def put(self, key, state, price="49285", cancel_attempts=0):
        """Make `state` the current order of slot `key`."""
        cloid = self.rec.cloids.new()
        coin, is_buy = key
        self.state.orders.place_requested(actions.Place(coin, is_buy, D(price), D("0.0003"), cloid), 100 * S)
        order = self.state.orders.orders[cloid]
        order.state = state
        order.cancel_attempts = cancel_attempts
        self.rec.slots[key] = cloid
        return order


def bid(price="49285"):
    return quoting.Quote("BTC", True, D(price), D("0.0003"), post_only=True)


def ask(price="49336"):
    return quoting.Quote("BTC", False, D(price), D("0.0003"), post_only=True)


def kinds(decisions):
    return [type(a).__name__ for a in decisions]


f = Fixture()
out = f.run({BTC_BID: bid(), BTC_ASK: ask()})
check("reconcile: empty slots, two quotes wanted: two places, in slot order",
      kinds(out) == ["Place", "Place"] and out[0].is_buy and not out[1].is_buy and out[0].post_only, out)
check("reconcile: each place is now tracked, in flight",
      all(f.state.orders.orders[p.cloid].state == orders.PLACE_REQUESTED for p in out))
check("reconcile: nothing more while they're in flight", f.run({BTC_BID: bid("49200"), BTC_ASK: None}) == [])

for state in (orders.PLACE_REQUESTED, orders.CANCEL_REQUESTED):
    f = Fixture()
    f.put(BTC_BID, state)
    check(f"reconcile: {state}: waits, whatever is wanted",
          f.run({BTC_BID: None}) == [] and f.run({BTC_BID: bid("49000")}) == [])

f = Fixture()
order = f.put(BTC_BID, orders.RESTING)
check("reconcile: resting, wanted as is: left alone", f.run({BTC_BID: bid()}) == [])
check("reconcile: resting, moved within tolerance: left alone", f.run({BTC_BID: bid("49295")}) == [])
out = f.run({BTC_BID: bid("49296")})
check("reconcile: resting, moved beyond tolerance: cancelled", kinds(out) == ["Cancel"]
      and out[0].cloid == order.cloid and order.state == orders.CANCEL_REQUESTED, out)
check("reconcile: the replacement waits for the cancel's answer", f.run({BTC_BID: bid("49296")}) == [])
order.state = orders.CANCELLED
out = f.run({BTC_BID: bid("49296")})
check("reconcile: once cancelled, the new quote goes out", kinds(out) == ["Place"]
      and out[0].price == D("49296") and f.rec.slots[BTC_BID] == out[0].cloid, out)

f = Fixture()
f.put(BTC_BID, orders.RESTING)
check("reconcile: resting, not wanted: cancelled", kinds(f.run({BTC_BID: None})) == ["Cancel"])
f = Fixture()
f.put(BTC_BID, orders.RESTING)
check("reconcile: a slot left out of desired counts as unwanted", kinds(f.run({})) == ["Cancel"])
f = Fixture()
f.put(BTC_BID, orders.UNKNOWN)
check("reconcile: unknown, wanted as is: left alone", f.run({BTC_BID: bid()}) == [])
check("reconcile: unknown, not wanted: cancelled", kinds(f.run({BTC_BID: None})) == ["Cancel"])
f = Fixture()
f.put(BTC_BID, orders.RESTING, cancel_attempts=reconcile.MAX_CANCEL_ATTEMPTS)
check("reconcile: out of cancel attempts: no more cancels", f.run({BTC_BID: None}) == [])

for state in (orders.FILLED, orders.REJECTED, orders.NOT_SENT):
    f = Fixture()
    f.put(BTC_BID, state)
    check(f"reconcile: {state}, quote wanted: a new place", kinds(f.run({BTC_BID: bid()})) == ["Place"])
    check(f"reconcile: {state}, nothing wanted: nothing", f.run({BTC_BID: None}) == [])

f = Fixture()
order = f.put(BTC_BID, orders.RESTING)
order.fills_size = D("0.0001")  # partly filled: 0.0002 left
check("reconcile: remaining size within the wanted size: left alone",
      f.run({BTC_BID: quoting.Quote("BTC", True, D("49285"), D("0.0002"), True)}) == [])
check("reconcile: more left than now wanted: cancelled", kinds(
    f.run({BTC_BID: quoting.Quote("BTC", True, D("49285"), D("0.00015"), True)})) == ["Cancel"])

for failed in reconcile.FAILED_PLACE:
    f = Fixture()
    order = f.put(BTC_BID, orders.PLACE_REQUESTED)
    order.state = failed
    f.rec.on_changes([(order.cloid, orders.PLACE_REQUESTED, failed, "")], 100 * S)
    check(f"reconcile: {failed}: no re-place on the same book", f.run({BTC_BID: bid()}) == [])
    quiet(f.state.update, {"ts": 3, "mono_ns": 100 * S + 1, "event": "timer", "n": 1})
    check(f"reconcile: {failed}: nor once time passes without a book", f.run({BTC_BID: bid()}) == [])
    quiet(f.state.update, book_event(mono=100 * S + 2))
    check(f"reconcile: {failed}: re-placed once a newer book arrives", kinds(f.run({BTC_BID: bid()})) == ["Place"])
f = Fixture()
order = f.put(BTC_BID, orders.CANCEL_REQUESTED)
order.state = orders.CANCELLED
f.rec.on_changes([(order.cloid, orders.CANCEL_REQUESTED, orders.CANCELLED, "")], 100 * S)
check("reconcile: after a cancel (a requote), the new quote goes out at once", kinds(f.run({BTC_BID: bid()})) == ["Place"])

f = Fixture()
before = f.rec.cloids.next
out = f.run({BTC_BID: bid("49311")})  # at the ask: risk says it would cross
check("reconcile: risk refuses: no place, slot still empty, no cloid used",
      out == [] and BTC_BID not in f.rec.slots and f.rec.cloids.next == before, out)
check("reconcile: refused again on the next event, still nothing", f.run({BTC_BID: bid("49311")}) == [])

f = Fixture()
a = f.put(BTC_BID, orders.RESTING)
b = f.put(BTC_ASK, orders.PLACE_REQUESTED, price="49336")
c = f.put(quoting.slot("BTC", False), orders.UNKNOWN, price="49340")  # replaces b in the slot; b still open
out = quiet(f.rec.cancel_all, f.state)
check("cancel_all: every cancellable open order, in tracker order; in-flight ones wait",
      [x.cloid for x in out] == [a.cloid, c.cloid], out)

print("PASS: all reconcile cases" if failures == 0 else f"FAIL: {failures} cases")
sys.exit(1 if failures else 0)
