# Tests for lighter_orders.LighterOrderTracker: Lighter order states from
# logged events only. The account_orders messages are shaped like the ones
# Lighter sent in a real round trip (place, rest, cancel), with a made-up
# account.
#
# Usage: python3 test_lighter_orders.py
import json
import sys
from decimal import Decimal as D

import actions
import lighter_orders as lo
from orders import CANCELLED, CANCEL_REQUESTED, FILLED, NOT_SENT, PLACE_REQUESTED, REJECTED, RESTING, UNKNOWN

failures = 0
ACCOUNT = 900001
COI = 1798480589            # our client order index
ORDER_INDEX = 844419938652172  # Lighter's
SEC = 1_000_000_000


def check(name, condition, detail=""):
    global failures
    if not condition:
        failures += 1
    print(f"{'ok  ' if condition else 'FAIL'}  {name}" + ("" if condition else f": {detail}"))


def order_info(status, coi=COI, filled="0.00000", remaining="0.00024", initial="0.00024"):
    return {"order_index": ORDER_INDEX + coi - COI, "client_order_index": coi, "order_id": str(ORDER_INDEX),
            "client_order_id": str(coi), "market_index": 1, "market_symbol": "BTC", "market_kind": "perps",
            "owner_account_index": ACCOUNT, "initial_base_amount": initial, "price": "46195.7",
            "remaining_base_amount": remaining, "is_ask": False, "filled_base_amount": filled,
            "filled_quote_amount": "0.000000", "type": "limit", "time_in_force": "post-only",
            "status": status, "order_expiry": 1798481188715}


def update(*infos, kind="update/account_orders"):
    return {"account": ACCOUNT, "channel": "account_orders:1", "nonce": 33214233488,
            "orders": {"1": list(infos)}, "type": kind}


class Run:
    def __init__(self):
        self.t = lo.LighterOrderTracker()
        self.ns = 0

    def event(self, event_name, dt=0.001, **fields):
        self.ns += int(dt * SEC)
        return self.t.on_event({"event": event_name, "ts": self.ns, "mono_ns": self.ns, **fields})

    def ws(self, message, dt=0.001):
        self.ns += int(dt * SEC)
        event = {"event": "ws_receive", "ts": self.ns, "mono_ns": self.ns, "conn_id": "ws_2",
                 "payload": json.dumps(message)}
        return self.t.on_event(event, message)

    def place(self, coi=COI, size="0.00024", is_buy=True):
        self.t.place_requested(actions.LighterPlace(1, is_buy, D("46195.7"), D(size), coi), self.ns)

    def sent(self, tx_id, kind, coi=COI):
        return self.event(lo.TX_SENT_EVENT, tx_id=tx_id, kind=kind, client_order_index=coi, nonce=1)

    def result(self, tx_id, accepted, error=None, quota=None):
        return self.event(lo.TX_RESULT_EVENT, tx_id=tx_id, accepted=accepted, error=error, volume_quota=quota)

    def state(self, coi=COI):
        return self.t.orders[coi].state


# --- the round trip as it happened
r = Run()
r.place()
r.sent("L1", lo.PLACE)
check("placed: waiting", r.state() == PLACE_REQUESTED)
r.result("L1", True, quota=999)
check("accepted (code 200) isn't resting yet", r.state() == PLACE_REQUESTED)
check("volume quota from the answer", r.t.volume_quota == 999)
changes = r.ws(update(order_info("open")))
check("open update: resting", r.state() == RESTING and changes == [(COI, PLACE_REQUESTED, RESTING,
                                                                     "account_orders: open")], changes)
check("Lighter's order index kept", r.t.orders[COI].order_index == ORDER_INDEX)
check("the same update again changes nothing", r.ws(update(order_info("open"))) == [])
r.t.cancel_requested(COI, r.ns)
r.sent("L2", lo.CANCEL)
r.result("L2", True)
check("cancel accepted: still cancel_requested", r.state() == CANCEL_REQUESTED)
r.ws(update(order_info("canceled", remaining="0.00000")))
check("canceled update: cancelled", r.state() == CANCELLED)
check("no fills: no position", r.t.filled_position == {})
check("final orders leave the open set", r.t.open_orders() == [])

# --- the update before the answer (order of arrival not relied on)
r = Run()
r.place()
r.sent("L1", lo.PLACE)
r.ws(update(order_info("open")))
r.result("L1", True)
check("update first, then the answer: resting", r.state() == RESTING)

# --- refusals
r = Run()
r.place()
r.sent("L1", lo.PLACE)
r.result("L1", False, error="invalid nonce")
check("refused place: rejected", r.state() == REJECTED and "invalid nonce" in r.t.orders[COI].last_error)
r = Run()
r.place()
r.sent("L1", lo.PLACE)
r.result("L1", True)
r.ws(update(order_info("canceled-post-only", remaining="0.00000")))
check("canceled-post-only before ever resting: rejected", r.state() == REJECTED)
r = Run()
r.place()
r.sent("L1", lo.PLACE)
r.ws(update(order_info("open")))
r.ws(update(order_info("canceled-expired", remaining="0.00000")))
check("rested, then cancelled by Lighter (expired): cancelled", r.state() == CANCELLED)
r = Run()
r.place()
r.event("action_not_sent", kind=lo.PLACE, client_order_index=COI, reason="dry_run")
check("not sent: not_sent", r.state() == NOT_SENT)

# --- cancels that fail
r = Run()
r.place()
r.sent("L1", lo.PLACE)
r.ws(update(order_info("open")))
r.t.cancel_requested(COI, r.ns)
r.sent("L2", lo.CANCEL)
r.result("L2", False, error="order not found")
check("refused cancel: back to resting", r.state() == RESTING)
r.t.cancel_requested(COI, r.ns)
r.event("action_not_sent", kind=lo.CANCEL, client_order_index=COI, reason="nonce_resync")
check("cancel not sent: back to resting", r.state() == RESTING)
r.t.cancel_requested(COI, r.ns)
r.ws(update(order_info("open")))
check("a late open doesn't undo our cancel", r.state() == CANCEL_REQUESTED)

# --- fills (cumulative filled_base_amount, never added up)
r = Run()
r.place(size="0.00024")
r.sent("L1", lo.PLACE)
r.ws(update(order_info("open")))
r.ws(update(order_info("open", filled="0.00010", remaining="0.00014")))
check("partial fill: position", r.t.filled_position == {1: D("0.00010")} and r.state() == RESTING)
r.ws(update(order_info("open", filled="0.00010", remaining="0.00014")))
check("the same total again: not counted twice", r.t.filled_position == {1: D("0.00010")})
r.ws(update(order_info("filled", filled="0.00024", remaining="0.00000")))
check("filled: all of it", r.state() == FILLED and r.t.filled_position == {1: D("0.00024")})
r = Run()
r.place(size="0.00024", is_buy=False)
r.sent("L1", lo.PLACE)
r.ws(update(order_info("open")))
r.ws(update(order_info("canceled", filled="0.00010", remaining="0.00000")))
check("sell, partly filled then cancelled: cancelled, short position",
      r.state() == CANCELLED and r.t.filled_position == {1: D("-0.00010")})
r = Run()
r.place(size="0.00024")
r.sent("L1", lo.PLACE)
r.ws(update(order_info("canceled-post-only", filled="0.00005", remaining="0.00000")))
check("a fill before any cancel status counts as cancelled, not rejected", r.state() == CANCELLED)

# --- no news
r = Run()
r.place()
r.sent("L1", lo.PLACE)
r.result("L1", None, error="no answer within 10 s")
check("unanswered: still waiting (it may be live)", r.state() == PLACE_REQUESTED)
r.event("timer", dt=11)
check("then unknown after the timeout", r.state() == UNKNOWN)
r.ws(update(order_info("open")))
check("a late update still moves it on", r.state() == RESTING)

# --- orders that aren't ours, and other messages
r = Run()
r.ws(update(order_info("open", coi=12345)))
check("someone else's order: ignored", r.t.orders == {})
r.place()
r.ws(update(kind="subscribed/account_orders"))
r.ws({"type": "update/order_book", "order_book": {}})
check("other messages: nothing", r.state() == PLACE_REQUESTED)
r.ws(update(order_info("open"), kind="subscribed/account_orders"))
check("the subscribe snapshot counts too", r.state() == RESTING)

print("PASS: all Lighter order-state cases" if failures == 0 else f"FAIL: {failures} cases")
sys.exit(1 if failures else 0)
