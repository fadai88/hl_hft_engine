# Tests for deciding on two exchanges (step 12, stage 4): venues.py, the
# venue-aware reconciler and the state machine, driven by logged events
# only, with a quoter that wants Lighter quotes. Hyperliquid's own decisions
# are covered by test_reconcile, test_strategy_mm and test_shutdown (and
# replay of every real session), which this stage must leave unchanged.
#
# Usage: python3 test_venues.py
import contextlib
import io
import json
import sys
from decimal import Decimal as D

import actions
import lighter_orders as lo
import orders
import quoting
import state_machine
import venues

failures = 0
S = 1_000_000_000
ACCOUNT = 900001
FIRST_TS = 1_798_500_000_123_456_789


def check(name, condition, detail=""):
    global failures
    if not condition:
        failures += 1
    print(f"{'ok  ' if condition else 'FAIL'}  {name}" + ("" if condition else f": {detail}"))


class LighterQuoter:
    """Wants whatever `quotes` holds, on Lighter."""
    coin = "BTC"
    venues = (venues.HYPERLIQUID, venues.LIGHTER)

    def __init__(self):
        self.quotes = {}
        self.tolerance = D("1")

    def desired(self, state):
        return quoting.Desired(dict(self.quotes), self.tolerance)


BID = quoting.slot("BTC", True, venues.LIGHTER)
ASK = quoting.slot("BTC", False, venues.LIGHTER)


def bid(price="48500.0", size="0.00030"):
    return quoting.Quote("BTC", True, D(price), D(size), post_only=True, venue=venues.LIGHTER)


def levels(pairs):
    return [{"price": p, "size": s} for p, s in pairs]


class Session:
    def __init__(self, quota=998, open_orders=(), rules=True):
        self.sm = state_machine.StateMachine()
        self.sm.quoter = LighterQuoter()
        self.ns = 100 * S
        self.ts = FIRST_TS
        self.book_nonce = 0
        self.feed({"event": "session_start"})
        snapshot = {"account_index": ACCOUNT, "collateral": "231", "positions": {}, "open_orders": list(open_orders),
                    "next_nonce": 1, "cancel_all_time": 0, "tier": "advanced", "volume_quota": quota,
                    "market_rules": {"1": {"size_decimals": 5, "price_decimals": 1, "min_base_amount": "0.00007",
                                           "min_quote_amount": "10.000000"}} if rules else {}}
        self.feed({"event": "lighter_account_snapshot", **snapshot})

    def feed(self, event, dt=0.01):
        self.ns += int(dt * S)
        self.ts += int(dt * S)
        with contextlib.redirect_stdout(io.StringIO()) as out:
            decided = self.sm.update({"ts": self.ts, "mono_ns": self.ns, **event})
        self.out = out.getvalue()
        return decided

    def ws2(self, message, dt=0.01):
        return self.feed({"event": "ws_receive", "conn_id": "ws_2", "payload": json.dumps(message)}, dt)

    def book(self, best_bid="48600.0", best_ask="48600.1"):
        if self.book_nonce == 0:
            message = {"type": "subscribed/order_book", "channel": "order_book:1",
                       "order_book": {"bids": levels([(best_bid, "1")]), "asks": levels([(best_ask, "1")]),
                                      "nonce": 1, "begin_nonce": 0}}
        else:
            # Replace both sides, as Lighter does: size 0 removes a level.
            old_bid, old_ask = self.levels
            bids = [(best_bid, "2")] + ([(old_bid, "0")] if old_bid != best_bid else [])
            asks = [(best_ask, "2")] + ([(old_ask, "0")] if old_ask != best_ask else [])
            message = {"type": "update/order_book", "channel": "order_book:1",
                       "order_book": {"bids": levels(bids), "asks": levels(asks), "nonce": self.book_nonce + 1,
                                      "begin_nonce": self.book_nonce}}
        self.levels = (best_bid, best_ask)
        self.book_nonce += 1
        return self.ws2(message)

    def order_update(self, coi, status, filled="0.00000", kind="update/account_orders"):
        info = {"order_index": (1 << 48) + coi, "client_order_index": coi, "market_index": 1,
                "initial_base_amount": "0.00030", "filled_base_amount": filled, "status": status, "price": "48500.0"}
        return self.ws2({"type": kind, "channel": "account_orders:1", "orders": {"1": [info]}})

    def tracker(self):
        return self.sm.state.lighter_orders


# --- ids
ids = venues.LighterIds()
ids.start(FIRST_TS)
first, second = ids.new(), ids.new()
check("Lighter ids: from the session's first ts, distinct, below 2^48", first != second
      and 0 < first < (1 << 48) and 0 < second < (1 << 48) and second == first + 1)
again = venues.LighterIds()
again.start(FIRST_TS)
check("Lighter ids: the same in replay", again.new() == first)
later = venues.LighterIds()
later.start(FIRST_TS + 5 * S)
check("Lighter ids: a later session uses others", later.new() != first)
check("slots: Hyperliquid's unchanged, Lighter's carry the venue",
      quoting.slot("BTC", True) == ("BTC", True) and venues.venue_of(("BTC", True)) == venues.HYPERLIQUID
      and venues.venue_of(BID) == venues.LIGHTER)

# --- placing on Lighter
s = Session()
s.sm.quoter.quotes = {BID: bid()}
check("no Lighter book yet: nothing", s.feed({"event": "timer"}) == [])
decided = s.book()
check("with a book: one LighterPlace", len(decided) == 1 and isinstance(decided[0], actions.LighterPlace), decided)
place = decided[0]
check("the place: market 1, buy, price, size, post-only, a Lighter id",
      (place.market_id, place.is_buy, place.price, place.size, place.post_only) == (1, True, D("48500.0"),
                                                                                   D("0.00030"), True)
      and 0 < place.client_order_index < (1 << 48))
coi = place.client_order_index
check("tracked as place_requested on the Lighter tracker, not Hyperliquid's",
      s.tracker().orders[coi].state == orders.PLACE_REQUESTED and not s.sm.state.orders.orders)
check("in flight: nothing more", s.book() == [])
s.feed({"event": lo.TX_SENT_EVENT, "tx_id": "L1", "kind": lo.PLACE, "client_order_index": coi, "nonce": 1})
s.feed({"event": lo.TX_RESULT_EVENT, "tx_id": "L1", "accepted": True, "volume_quota": 997})
s.order_update(coi, "open")
check("open: resting, and wanted as it is: nothing", s.tracker().orders[coi].state == orders.RESTING
      and s.book() == [])
s.sm.quoter.quotes = {BID: bid(price="48500.9")}
check("within the tolerance: left alone", s.book() == [])
s.sm.quoter.quotes = {BID: bid(price="48502.0")}
decided = s.book()
check("moved beyond the tolerance: a LighterCancel by client order index",
      decided == [actions.LighterCancel(1, coi)], decided)
decided = s.order_update(coi, "canceled")
check("cancelled: the new price placed on that same event, with a new id", len(decided) == 1 and decided[0].price == D("48502.0")
      and decided[0].client_order_index == coi + 1, decided)

# --- refusals
s = Session(quota=5)
s.sm.quoter.quotes = {BID: bid()}
check("volume quota below the reserve: no place", s.book() == [] and "quota" in s.out, s.out)
s = Session(open_orders=[{"order_index": 5}])
s.sm.quoter.quotes = {BID: bid()}
check("open Lighter orders at startup: no place", s.book() == [] and "open Lighter order" in s.out, s.out)
s = Session(rules=False)
s.sm.quoter.quotes = {BID: bid()}
check("no market rules: no place", s.book() == [] and "market rules" in s.out, s.out)
s = Session()
s.sm.quoter.quotes = {BID: bid(size="0.00010")}
check("below Lighter's $10 minimum: no place", s.book() == [] and "minimum 10" in s.out, s.out)
s = Session()
s.sm.quoter.quotes = {BID: bid(price="48600.1")}
check("a buy at the ask: no place", s.book() == [] and "cross the ask" in s.out, s.out)
s = Session()
s.book()
s.sm.quoter.quotes = {BID: bid()}
decided = s.feed({"event": "timer"}, dt=6)
check("a Lighter book older than 5 s: no place", decided == [] and "book too old" in s.out, (decided, s.out))

# --- the nonce resync pauses Lighter decisions
s = Session()
s.sm.quoter.quotes = {BID: bid()}
s.feed({"event": lo.RESYNC_STARTED_EVENT, "reason": "L1 refused"})
check("during a nonce resync: nothing decided for Lighter", s.book() == [])
decided = s.feed({"event": lo.RESYNCED_EVENT, "local_next_nonce": 3, "lighter_next_nonce": 2})
check("placed as soon as it's over", len(decided) == 1 and isinstance(decided[0], actions.LighterPlace), decided)

# --- a rejected place waits for a newer Lighter book
s = Session()
s.sm.quoter.quotes = {BID: bid()}
coi = s.book()[0].client_order_index
s.order_update(coi, "canceled-post-only")
check("canceled-post-only before resting: rejected", s.tracker().orders[coi].state == orders.REJECTED)
check("then not re-placed on the same book", s.feed({"event": "timer"}) == [])
check("but on the next Lighter book", len(s.book()) == 1)

# --- shutdown and the kill switch cover Lighter
s = Session()
s.sm.quoter.quotes = {BID: bid()}
coi = s.book()[0].client_order_index
s.order_update(coi, "open")
decided = s.feed({"event": "shutdown_requested"})
check("shutdown: the Lighter order cancelled", decided == [actions.LighterCancel(1, coi)], decided)
check("shutdown: not final until the cancel lands", not s.sm.all_orders_final())
s.order_update(coi, "canceled")
check("then everything final", s.sm.all_orders_final() and s.sm.shutdown_complete())
s = Session()
s.sm.quoter.quotes = {BID: bid()}
coi = s.book()[0].client_order_index
decided = s.feed({"event": "timer"}, dt=11)
check("a Lighter order with no news for 10 s: unknown, so the kill switch cancels it on that event",
      s.sm.halted and "unknown state" in s.sm.halted and s.sm.halted.startswith("Lighter")
      and decided == [actions.LighterCancel(1, coi)], (s.sm.halted, decided))
s.order_update(coi, "canceled")
check("halted: nothing placed again", s.book() == [])
s = Session()
s.sm.quoter.quotes = {BID: bid()}
coi = s.book()[0].client_order_index
s.order_update(coi, "open")
s.order_update(coi, "filled", filled="0.00030")
check("a Lighter fill moves the Lighter position", s.sm.state.lighter_position(1) == D("0.00030"))

# --- a Hyperliquid-only quoter never touches Lighter
s = Session()
s.sm.quoter = quoting.TestQuoter()
s.book()
check("the test strategy: no Lighter decisions", not s.sm.lighter_reconciler.slots
      and not s.tracker().orders)

# --- the Lighter test strategy (HL_STRATEGY=lighter_test)
s = Session()
s.feed({"event": "session_config", "strategy": "lighter_test"})
check("lighter_test: its quoter", isinstance(s.sm.quoter, quoting.LighterTestQuoter))
decided = s.book(best_bid="48600.0")
check("lighter_test: one LighterPlace on the first Lighter book", len(decided) == 1
      and isinstance(decided[0], actions.LighterPlace), decided)
place = decided[0]
check("lighter_test: post-only buy 5% below the bid, on the $0.1 grid",
      place.is_buy and place.post_only and place.price == D("46170.0"), place)
check("lighter_test: just over $11, on the size grid", D("11") <= place.price * place.size < D("11.5")
      and place.size == place.size.quantize(D("0.00001")), place.price * place.size)
check("lighter_test: nothing on Hyperliquid", not s.sm.state.orders.orders)
coi = place.client_order_index
s.order_update(coi, "open")
for _ in range(quoting.LIGHTER_TEST_UPDATES - 1):
    assert s.book() == []
decided = s.book()
check("lighter_test: cancelled after its book updates", decided == [actions.LighterCancel(1, coi)], decided)
s.order_update(coi, "canceled")
check("lighter_test: then nothing more", all(s.book() == [] for _ in range(5)))
s = Session()
s.feed({"event": "session_config", "strategy": "lighter_test"})
coi = s.book()[0].client_order_index
s.feed({"event": "action_not_sent", "kind": "LighterPlace", "client_order_index": coi, "reason": "dry_run"})
check("lighter_test, dry run: one place, never again", all(s.book() == [] for _ in range(5)))

# --- the Lighter market maker (HL_STRATEGY=lighter_mm)
import strategy_mm as mm  # noqa: E402
RULES = {"size_decimals": 5, "price_decimals": 1, "min_base_amount": "0.00007", "min_quote_amount": "10.000000"}
t = mm.lighter_target_quotes(D("48600.05"), D("48600.0"), D("48600.1"), D(0), RULES)
check("lighter_mm targets: 5 bps either side, on the $0.1 grid, 0.00025 BTC",
      t[True] == (D("48575.7"), D("0.00025")) and t[False] == (D("48624.4"), D("0.00025")), t)
t = mm.lighter_target_quotes(D("48600.05"), D("48600.0"), D("48600.1"), D("0.00050"), RULES)
check("lighter_mm targets: long 0.0005: the bid backs off, the ask comes in, the bid is smaller",
      t[True][0] < D("48575.7") and t[False][0] < D("48624.4") and t[True][1] == D("0.00025"), t)
t = mm.lighter_target_quotes(D("48600.05"), D("48600.0"), D("48600.1"), D("0.00075"), RULES)
check("lighter_mm targets: at the inventory limit, no bid", t[True] is None and t[False] is not None, t)
t = mm.lighter_target_quotes(D("48600.05"), D("48600.0"), D("48600.1"), D("0.00060"), RULES)
check("lighter_mm targets: a bid below Lighter's $10 minimum isn't quoted", t[True] is None, t)
t = mm.lighter_target_quotes(D("48600.05"), D("48599.0"), D("48599.1"), D(0), RULES)
check("lighter_mm targets: post-only, never at or through the other side",
      t[True][0] <= D("48599.0") and t[False][0] >= D("48599.1"), t)

s = Session()
s.feed({"event": "session_config", "strategy": "lighter_mm"})
check("lighter_mm: its quoter and pacing", isinstance(s.sm.quoter, mm.LighterMarketMakerQuoter)
      and s.sm.lighter_reconciler.risk.limits.max_places == 4)
decided = s.book(best_bid="48600.0", best_ask="48600.1")
check("lighter_mm: a bid and an ask on Lighter, nothing on Hyperliquid",
      [(type(a).__name__, a.is_buy) for a in decided] == [("LighterPlace", True), ("LighterPlace", False)]
      and not s.sm.state.orders.orders, decided)
bid_coi, ask_coi = decided[0].client_order_index, decided[1].client_order_index
s.order_update(bid_coi, "open")
s.order_update(ask_coi, "open")
check("lighter_mm: small moves leave the quotes alone", s.book(best_bid="48602.0", best_ask="48602.1") == [])
decided = s.book(best_bid="48630.0", best_ask="48630.1")
check("lighter_mm: a move beyond 3 bps cancels both (free)",
      sorted(type(a).__name__ for a in decided) == ["LighterCancel", "LighterCancel"], decided)


def settle(session, decided):
    """Lighter confirms every action: places rest, cancels land. Returns
    every action decided along the way (including on the confirmations)."""
    seen, queue = [], list(decided)
    while queue:
        action = queue.pop(0)
        seen.append(action)
        status = "open" if isinstance(action, actions.LighterPlace) else "canceled"
        queue += session.order_update(action.client_order_index, status)
    return seen


s = Session()
s.feed({"event": "session_config", "strategy": "lighter_mm"})
places, outs, price = [], "", 48600
for _ in range(6):  # the book moves 4 bps each time, within a few seconds
    done = settle(s, s.book(best_bid=f"{price}.0", best_ask=f"{price}.1"))
    places += [a for a in done if isinstance(a, actions.LighterPlace)]
    outs += s.out
    price += 20
check("lighter_mm: re-quotes follow the book, at most 4 places a minute",
      len(places) == 4 and "4 places in 60 s" in (s.sm.lighter_reconciler.last_refusal or ""),
      (len(places), s.sm.lighter_reconciler.last_refusal))
s.feed({"event": "timer"}, dt=61)
done = settle(s, s.book(best_bid=f"{price}.0", best_ask=f"{price}.1"))
check("lighter_mm: a minute later, quoting again", sum(isinstance(a, actions.LighterPlace) for a in done) == 2, done)

s = Session()
s.feed({"event": "session_config", "strategy": "lighter_mm"})
settle(s, s.book())
decided = s.feed({"event": "timer"}, dt=6)
check("lighter_mm: a Lighter book older than 5 s pulls both quotes (free cancels)",
      sorted(type(a).__name__ for a in decided) == ["LighterCancel", "LighterCancel"], decided)

s = Session()
s.feed({"event": "session_config", "strategy": "lighter_mm"})
decided = s.book()
s.order_update(decided[0].client_order_index, "open")
decided = s.order_update(decided[0].client_order_index, "filled", filled="0.00025")
check("lighter_mm: a bid fill makes us long on Lighter", s.sm.state.lighter_position(1) == D("0.00025"))
bids = [a for a in decided if isinstance(a, actions.LighterPlace) and a.is_buy]
check("lighter_mm: the new bid, on the fill's own event, is further away (skew)", bids and bids[0].price < D("48575.7"), decided)

import os  # noqa: E402
import tempfile  # noqa: E402

import config  # noqa: E402
with tempfile.TemporaryDirectory() as folder:
    env_path = os.path.join(folder, ".env")
    with open(env_path, "w") as f:
        f.write("HL_NETWORK=testnet\nHL_DRY_RUN=1\nHL_STRATEGY=lighter_test\n")
    saved = {k: os.environ.pop(k) for k in list(os.environ) if k.startswith(("HL_", "LIGHTER_"))}
    try:
        config.load_settings(env_path)
        check("config: lighter_test without the Lighter feed and key is refused", False)
    except config.ConfigError as e:
        check("config: lighter_test without the Lighter feed and key is refused", "LIGHTER_FEED" in str(e), e)
    finally:
        os.environ.update(saved)

print("PASS: all venue cases" if failures == 0 else f"FAIL: {failures} cases")
sys.exit(1 if failures else 0)
