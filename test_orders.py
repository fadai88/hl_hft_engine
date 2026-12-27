# Tests for orders.OrderTracker: each case feeds a sequence of logged events
# and checks where the order ends up. Messages have the exact shape the
# testnet exchange sent in a real session (logs/session_20261216_195503_282).
#
# Usage: python3 test_orders.py
import json
import sys
from decimal import Decimal

import actions
import orders

CLOID = "0x" + "0" * 31 + "1"
OID = 67268367695
failures = 0


def ws(payload, mono_ns=None):
    return {"event": "ws_receive", "conn_id": "ws_1", "payload": json.dumps(payload), "mono_ns": mono_ns}


def post_reply(post_id, inner_payload):
    return ws({"channel": "post", "data": {"id": post_id, "response": {"type": "action", "payload": inner_payload}}})


def resting(post_id):
    return post_reply(post_id, {"status": "ok", "response": {"type": "order", "data": {
        "statuses": [{"resting": {"oid": OID, "cloid": CLOID}}]}}})


def filled_reply(post_id, size="0.001"):
    return post_reply(post_id, {"status": "ok", "response": {"type": "order", "data": {
        "statuses": [{"filled": {"totalSz": size, "avgPx": "38737.0", "oid": OID}}]}}})


def order_error(post_id, text):
    return post_reply(post_id, {"status": "ok", "response": {"type": "order", "data": {"statuses": [{"error": text}]}}})


def request_err(post_id, text):
    return post_reply(post_id, {"status": "err", "response": text})


def cancel_ok(post_id):
    return post_reply(post_id, {"status": "ok", "response": {"type": "cancel", "data": {"statuses": ["success"]}}})


def cancel_error(post_id, text):
    return post_reply(post_id, {"status": "ok", "response": {"type": "cancel", "data": {"statuses": [{"error": text}]}}})


def update(status, cloid=CLOID, remaining="0.001"):
    return ws({"channel": "orderUpdates", "data": [{"order": {
        "coin": "BTC", "side": "B", "limitPx": "38737.0", "sz": remaining, "oid": OID,
        "timestamp": 1, "origSz": "0.001", "cloid": cloid}, "status": status, "statusTimestamp": 1}]})


def fills(*sizes, snapshot=False, tids=None):
    tids = tids or list(range(1, len(sizes) + 1))
    return ws({"channel": "userFills", "data": {"isSnapshot": snapshot, "user": "0xabc", "fills": [
        {"coin": "BTC", "px": "38737.0", "sz": sz, "oid": OID, "tid": tid} for sz, tid in zip(sizes, tids)]}})


def sent(post_id, kind):
    return {"event": "order_sent", "kind": kind, "cloid": CLOID, "post_id": post_id, "nonce": 1}


def not_sent(kind, reason="connection_closed"):
    return {"event": "action_not_sent", "kind": kind, "cloid": CLOID, "reason": reason}


def tick(mono_ns):
    return {"event": "ws_receive_timeout", "mono_ns": mono_ns}


PLACE = "place"
CANCEL = "cancel"


def run(name, steps, expected_state, expected_filled=None):
    """steps: events, or PLACE / CANCEL for our own requests (at mono_ns 0)."""
    global failures
    tracker = orders.OrderTracker()
    for step in steps:
        if step == PLACE:
            tracker.place_requested(actions.Place("BTC", True, Decimal("38737"), Decimal("0.001"), CLOID), 0)
        elif step == CANCEL:
            tracker.cancel_requested(CLOID, 0)
        else:
            payload = json.loads(step["payload"]) if step["event"] == "ws_receive" else None
            tracker.on_event(step, payload)
    order = tracker.orders[CLOID]
    ok = order.state == expected_state and (expected_filled is None or order.filled_size == Decimal(expected_filled))
    if not ok:
        failures += 1
    detail = f"state {order.state}" + (f", filled {order.filled_size}" if expected_filled is not None else "")
    print(f"{'ok  ' if ok else 'FAIL'}  {name}: {detail}" + ("" if ok else f" (expected {expected_state})"))


R = orders
# The real session, and its messages in the other order.
run("real session: reply, then update", [PLACE, sent(1, "Place"), resting(1), update("open"),
    CANCEL, sent(2, "Cancel"), cancel_ok(2), update("canceled")], R.CANCELLED)
run("update before reply", [PLACE, sent(1, "Place"), update("open"), resting(1)], R.RESTING)
run("cancel: update before reply", [PLACE, sent(1, "Place"), resting(1), CANCEL, sent(2, "Cancel"),
    update("canceled"), cancel_ok(2)], R.CANCELLED)
# Repeated and late news.
run("duplicate replies change nothing", [PLACE, sent(1, "Place"), resting(1), resting(1), update("open")], R.RESTING)
run("late 'open' doesn't undo a cancel request", [PLACE, sent(1, "Place"), resting(1), CANCEL,
    sent(2, "Cancel"), update("open")], R.CANCEL_REQUESTED)
run("final state never moves back", [PLACE, sent(1, "Place"), resting(1), CANCEL, sent(2, "Cancel"),
    cancel_ok(2), update("open"), resting(1)], R.CANCELLED)
# Rejections and requests that never went out.
run("rejected by the order status", [PLACE, sent(1, "Place"), order_error(1, "Order must have minimum value of $10.")],
    R.REJECTED)
run("whole request failed (unknown signer)", [PLACE, sent(1, "Place"),
    request_err(1, "User or API Wallet 0x64 does not exist.")], R.REJECTED)
run("error envelope", [PLACE, sent(1, "Place"),
    ws({"channel": "post", "data": {"id": 1, "response": {"type": "error", "payload": "429 Too Many Requests"}}})],
    R.REJECTED)
run("place not sent (dry run)", [PLACE, not_sent("Place", "dry_run")], R.NOT_SENT)
run("rejected by update", [PLACE, sent(1, "Place"), update("rejected")], R.REJECTED)
# Cancels that fail.
run("cancel not sent: back to resting", [PLACE, sent(1, "Place"), resting(1), CANCEL, not_sent("Cancel")], R.RESTING)
run("cancel request failed: back to resting", [PLACE, sent(1, "Place"), resting(1), CANCEL, sent(2, "Cancel"),
    request_err(2, "rate limited")], R.RESTING)
run("cancel error because it already filled", [PLACE, sent(1, "Place"), resting(1), CANCEL, sent(2, "Cancel"),
    cancel_error(2, "Order was never placed, already canceled, or filled."), update("filled")], R.FILLED)
run("fill arrives before the cancel error", [PLACE, sent(1, "Place"), resting(1), CANCEL, sent(2, "Cancel"),
    update("filled"), cancel_error(2, "Order was never placed, already canceled, or filled.")], R.FILLED)
# Fills.
run("filled straight away (reply)", [PLACE, sent(1, "Place"), filled_reply(1)], R.FILLED, "0.001")
run("partial fill stays resting", [PLACE, sent(1, "Place"), resting(1), fills("0.0004")], R.RESTING, "0.0004")
run("two partial fills complete it", [PLACE, sent(1, "Place"), resting(1), fills("0.0004"), fills("0.0006", tids=[2])],
    R.FILLED, "0.0010")
run("a repeated fill is counted once", [PLACE, sent(1, "Place"), resting(1), fills("0.0004"), fills("0.0004")],
    R.RESTING, "0.0004")
run("snapshot fills are ignored", [PLACE, sent(1, "Place"), resting(1), fills("0.001", snapshot=True)], R.RESTING, "0")
# Fills reported both ways are never added up, and fills can come first.
run("filled reply, then its userFills: counted once", [PLACE, sent(1, "Place"), filled_reply(1), fills("0.001")],
    R.FILLED, "0.001")
run("userFills first, then the filled reply", [PLACE, sent(1, "Place"), resting(1), fills("0.001"), filled_reply(1)],
    R.FILLED, "0.001")
run("fill before the oid is known: kept, applied on the reply",
    [PLACE, sent(1, "Place"), fills("0.0004"), resting(1)], R.RESTING, "0.0004")
run("whole fill before the oid is known: filled on the reply",
    [PLACE, sent(1, "Place"), fills("0.001"), resting(1)], R.FILLED, "0.001")
run("fill before the oid, and its repeat: counted once",
    [PLACE, sent(1, "Place"), fills("0.0004"), fills("0.0004"), resting(1)], R.RESTING, "0.0004")
run("fill carrying our cloid: matched at once", [PLACE, sent(1, "Place"), ws({"channel": "userFills", "data": {
    "isSnapshot": False, "user": "0xabc", "fills": [{"coin": "BTC", "px": "38737.0", "sz": "0.0004", "oid": OID,
                                                      "tid": 9, "cloid": CLOID}]}})], R.PLACE_REQUESTED, "0.0004")
run("partial fills, then the update says filled", [PLACE, sent(1, "Place"), resting(1), fills("0.0004"),
    update("filled")], R.FILLED, "0.001")
# Exchange-side cancels and other orders.
run("dead man's switch cancel", [PLACE, sent(1, "Place"), resting(1), update("scheduledCancel")], R.CANCELLED)
run("rejected by a specific reason", [PLACE, sent(1, "Place"), update("tickRejected")], R.REJECTED)
run("margin cancel counts as cancelled", [PLACE, sent(1, "Place"), resting(1), update("marginCanceled")], R.CANCELLED)
run("someone else's order is ignored", [PLACE, sent(1, "Place"), resting(1), update("canceled", cloid="0x" + "f" * 32)],
    R.RESTING)
# Timeouts, on mono_ns.
run("no reply in 10 s: unknown", [PLACE, sent(1, "Place"), tick(10_000_000_001)], R.UNKNOWN)
run("reply just inside 10 s", [PLACE, sent(1, "Place"), tick(10_000_000_000), resting(1)], R.RESTING)
run("late reply moves unknown on", [PLACE, sent(1, "Place"), tick(11_000_000_000), resting(1)], R.RESTING)
run("cancel with no reply: unknown", [PLACE, sent(1, "Place"), resting(1), CANCEL, sent(2, "Cancel"),
    tick(10_000_000_001)], R.UNKNOWN)
run("old logs without mono_ns never time out", [PLACE, sent(1, "Place"), tick(None)], R.PLACE_REQUESTED)

# Partial fills seen in orderUpdates (origSz - sz), before or after userFills.
run("orderUpdates open with 0.0004 left: 0.0006 filled", [PLACE, sent(1, "Place"), resting(1),
    update("open", remaining="0.0004")], R.RESTING, "0.0006")
run("...then its userFills: not counted twice", [PLACE, sent(1, "Place"), resting(1),
    update("open", remaining="0.0004"), fills("0.0006")], R.RESTING, "0.0006")
run("userFills first, then the update: not counted twice", [PLACE, sent(1, "Place"), resting(1),
    fills("0.0006"), update("open", remaining="0.0004")], R.RESTING, "0.0006")
run("cancelled after a partial fill keeps the fill", [PLACE, sent(1, "Place"), resting(1),
    update("canceled", remaining="0.0007")], R.CANCELLED, "0.0003")


# The running totals: position and the open set, against a full scan.
def scan_position(tracker, coin):
    return sum((o.filled_size if o.is_buy else -o.filled_size)
               for o in tracker.orders.values() if o.coin == coin)


tracker = orders.OrderTracker()
buy = actions.Place("BTC", True, Decimal("38737"), Decimal("0.001"), CLOID)
sell = actions.Place("BTC", False, Decimal("38800"), Decimal("0.001"), "0x" + "0" * 31 + "2")
tracker.place_requested(buy, 0)
tracker.place_requested(sell, 0)
tracker.on_event(sent(1, "Place"))
tracker.on_event({"event": "order_sent", "kind": "Place", "cloid": sell.cloid, "post_id": 2, "nonce": 1})
for e in (resting(1), fills("0.0004"), update("open", remaining="0.0003"), fills("0.0004", "0.0003", tids=[1, 2])):
    tracker.on_event(e, json.loads(e["payload"]))
check = tracker.filled_position.get("BTC") == scan_position(tracker, "BTC") == Decimal("0.0007")
print(f"{'ok  ' if check else 'FAIL'}  running position matches a full scan: {tracker.filled_position}")
failures += 0 if check else 1
open_now = [o.cloid for o in tracker.open_orders()]
tracker.orders[CLOID].state = R.CANCELLED  # however an order becomes final
check = [o.cloid for o in tracker.open_orders()] == [sell.cloid] and open_now == [CLOID, sell.cloid]
print(f"{'ok  ' if check else 'FAIL'}  open set: in place order, final ones dropped")
failures += 0 if check else 1

print("PASS: all order-state cases" if failures == 0 else f"FAIL: {failures} cases")
sys.exit(1 if failures else 0)
