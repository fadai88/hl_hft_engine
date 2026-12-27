# Order states, driven only by events in the log.
#
# The state machine records its own requests (place_requested,
# cancel_requested); everything after that comes from what the network thread
# logged: action_not_sent, order_sent, and the exchange's messages on the
# "post", "orderUpdates" and "userFills" channels. So a replay reaches exactly
# the same states at exactly the same events as the live run.
#
#   place_requested --reply/update--> resting --fill--> filled
#        |                              |
#        +--> rejected / not_sent       +--cancel--> cancel_requested --> cancelled
#        |                                                  |
#        +--(no news for REPLY_TIMEOUT_NS)--> unknown       +--(cancel failed)--> back to
#                                                                where it was
#
# Rules:
# - filled, cancelled, rejected and not_sent are final: nothing moves an order
#   out of them. The same news can arrive twice (post reply and orderUpdates),
#   in either order, so every transition is idempotent.
# - A late "open" doesn't undo a cancel request: cancel_requested stays until
#   the cancel's own outcome arrives.
# - unknown isn't final: a reply that turns up late still moves the order on.
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Optional

PLACE_REQUESTED = "place_requested"
RESTING = "resting"
CANCEL_REQUESTED = "cancel_requested"
UNKNOWN = "unknown"
FILLED = "filled"
CANCELLED = "cancelled"
REJECTED = "rejected"
NOT_SENT = "not_sent"
FINAL = {FILLED, CANCELLED, REJECTED, NOT_SENT}
REQUESTED = {PLACE_REQUESTED, CANCEL_REQUESTED}

# A request with no news at all for this long becomes unknown. Measured with
# the events' mono_ns, never the clock, so replay times out at the same event.
# Real orders are answered in about 1 s on testnet.
REPLY_TIMEOUT_NS = 10_000_000_000


@dataclass
class Order:
    cloid: str
    coin: str
    is_buy: bool
    price: Decimal
    size: Decimal
    state: str = PLACE_REQUESTED
    requested_mono_ns: Optional[int] = None  # when the pending request was decided
    oid: Optional[int] = None                # the exchange's id, once it tells us
    # Two sources say how much has filled, and they must never be added up:
    # fills_size is the sum of this order's userFills, each counted once by
    # its tid (the ledger, which inventory will be built on); reported_filled
    # is a cumulative total the exchange reported (a post reply's totalSz, or
    # an orderUpdates "filled"). filled_size is whichever is further along.
    fills_size: Decimal = Decimal(0)
    reported_filled: Decimal = Decimal(0)
    counted_filled: Decimal = Decimal(0)     # how much of filled_size is in the tracker's position
    cancel_attempts: int = 0
    state_before_cancel: Optional[str] = None
    last_error: Optional[str] = None
    fill_ids: set = field(default_factory=set)  # tids already counted

    @property
    def filled_size(self):
        return max(self.fills_size, self.reported_filled)


class OrderTracker:
    def __init__(self):
        self.orders = {}    # cloid -> Order
        self.by_oid = {}    # oid -> Order, once the exchange has given one
        self.post_ids = {}  # post id -> (cloid, "Place" | "Cancel"), from order_sent
        # userFills for an oid no order has yet: a fill can arrive before the
        # reply or update that tells us our order's oid. Applied once it does;
        # fills of orders that aren't ours (placed by hand, say) stay here.
        self.unmatched_fills = {}  # oid -> [fill, ...]
        # Kept up to date as orders change, so nothing has to scan every
        # order of a long session on every event:
        self.open = {}             # cloid -> Order, the ones not final yet, in place order
        self.filled_position = {}  # coin -> signed size filled by this session's orders

    # --- our own requests (called by the strategy when it decides) ---

    def place_requested(self, place, mono_ns):
        order = Order(place.cloid, place.coin, place.is_buy, place.price, place.size,
                      requested_mono_ns=mono_ns)
        self.orders[place.cloid] = order
        self.open[place.cloid] = order

    def cancel_requested(self, cloid, mono_ns):
        order = self.orders[cloid]
        order.state_before_cancel = order.state
        order.state = CANCEL_REQUESTED
        order.requested_mono_ns = mono_ns
        order.cancel_attempts += 1

    def open_orders(self):
        """Orders that may still be live on the exchange, in the order they
        were placed. Final ones are dropped from the open set here, whatever
        made them final: nothing leaves a final state, so they never return."""
        for cloid in [c for c, o in self.open.items() if o.state in FINAL]:
            del self.open[cloid]
        return list(self.open.values())

    def _count_fills(self, order):
        """Bring the position up to date with order.filled_size, which only
        grows; call it wherever fills_size or reported_filled may have."""
        delta = order.filled_size - order.counted_filled
        if delta:
            signed = delta if order.is_buy else -delta
            self.filled_position[order.coin] = self.filled_position.get(order.coin, Decimal(0)) + signed
            order.counted_filled = order.filled_size

    # --- everything else comes from the log ---

    def on_event(self, event, payload=None):
        """Apply one logged event. `payload` is the parsed JSON of a
        ws_receive message. Returns the transitions it caused, as
        (cloid, old_state, new_state, why) tuples."""
        changes = []
        kind = event["event"]
        if kind == "action_not_sent":
            self._not_sent(event, changes)
        elif kind == "order_sent":
            self.post_ids[event["post_id"]] = (event["cloid"], event["kind"])
        elif kind == "ws_receive" and payload is not None:
            channel = payload.get("channel")
            if channel == "post":
                self._post_reply(payload["data"], changes)
            elif channel == "orderUpdates":
                self._order_updates(payload["data"], changes)
            elif channel == "userFills":
                self._user_fills(payload["data"], changes)
        self._timeouts(event.get("mono_ns"), changes)
        return changes

    def _move(self, order, new_state, why, changes):
        old = order.state
        if old in FINAL or old == new_state:
            return  # final states never change; repeated news changes nothing
        if old == CANCEL_REQUESTED and new_state == RESTING:
            return  # older news than our cancel: wait for the cancel's outcome
        order.state = new_state
        if new_state not in REQUESTED:
            order.requested_mono_ns = None
        changes.append((order.cloid, old, new_state, why))

    def _cancel_failed(self, order, why, changes):
        """The cancel request itself failed: the order is where it was before.
        If it has since filled or been cancelled, the update that says so
        moves it on (or already has, and this changes nothing)."""
        order.last_error = why
        if order.state != CANCEL_REQUESTED:
            return
        old = order.state
        order.state = order.state_before_cancel or RESTING
        order.requested_mono_ns = None
        changes.append((order.cloid, old, order.state, f"cancel failed: {why}"))

    def _set_oid(self, order, oid, changes):
        if oid is not None and order.oid is None:
            order.oid = oid
            self.by_oid[oid] = order
            for fill in self.unmatched_fills.pop(oid, []):
                self._apply_fill(order, fill, changes)

    def _not_sent(self, event, changes):
        order = self.orders.get(event.get("cloid"))
        if order is None:
            return
        why = f"not sent: {event.get('reason')}"
        if event.get("kind") == "Place":
            self._move(order, NOT_SENT, why, changes)
        else:
            self._cancel_failed(order, why, changes)

    def _post_reply(self, data, changes):
        cloid, kind = self.post_ids.get(data.get("id"), (None, None))
        order = self.orders.get(cloid)
        if order is None:
            return
        response = data.get("response", {})
        payload = response.get("payload")
        # Failure of the request as a whole: an "error" envelope, or status
        # "err" with a text reason (e.g. unknown signer, bad nonce).
        if response.get("type") == "error" or not isinstance(payload, dict) or payload.get("status") != "ok":
            why = payload.get("response") if isinstance(payload, dict) else payload
            if kind == "Place":
                order.last_error = str(why)
                self._move(order, REJECTED, f"request failed: {why}", changes)
            else:
                self._cancel_failed(order, f"request failed: {why}", changes)
            return
        inner = payload.get("response", {})
        statuses = inner.get("data", {}).get("statuses", [])
        status = statuses[0] if statuses else None
        if inner.get("type") == "order" and isinstance(status, dict):
            if "resting" in status:
                self._set_oid(order, status["resting"].get("oid"), changes)
                self._move(order, RESTING, "post reply: resting", changes)
            elif "filled" in status:
                self._set_oid(order, status["filled"].get("oid"), changes)
                order.reported_filled = max(order.reported_filled, Decimal(status["filled"]["totalSz"]))
                self._count_fills(order)
                self._move(order, FILLED, "post reply: filled", changes)
            elif "error" in status:
                order.last_error = status["error"]
                self._move(order, REJECTED, f"post reply: {status['error']}", changes)
        elif inner.get("type") == "cancel":
            if status == "success":
                self._move(order, CANCELLED, "post reply: cancel success", changes)
            elif isinstance(status, dict) and "error" in status:
                self._cancel_failed(order, status["error"], changes)

    def _order_updates(self, updates, changes):
        for update in updates:
            info = update.get("order", {})
            order = self.orders.get(info.get("cloid"))
            if order is None:
                continue  # not one of this session's orders
            self._set_oid(order, info.get("oid"), changes)
            status = update.get("status", "")
            why = f"orderUpdates: {status}"
            # origSz - sz (what's left) is how much has filled: it counts a
            # partial fill even if this arrives before its userFills.
            if info.get("origSz") is not None and info.get("sz") is not None:
                filled = Decimal(info["origSz"]) - Decimal(info["sz"])
                order.reported_filled = max(order.reported_filled, min(filled, order.size))
                self._count_fills(order)
            if status == "open":
                self._move(order, RESTING, why, changes)
            elif status == "filled":
                order.reported_filled = order.size  # "filled" means all of it
                self._count_fills(order)
                self._move(order, FILLED, why, changes)
            elif "cancel" in status.lower():
                # canceled, and the exchange's own cancels: scheduledCancel
                # (the dead man's switch), marginCanceled, selfTradeCanceled, ...
                self._move(order, CANCELLED, why, changes)
            elif "rejected" in status.lower():
                # rejected, tickRejected, perpMarginRejected, ...
                self._move(order, REJECTED, why, changes)
            # Anything else (e.g. "triggered") doesn't change our state.

    def _user_fills(self, data, changes):
        if data.get("isSnapshot"):
            return  # fills from before this session: none can be ours
        for fill in data.get("fills", []):
            oid = fill.get("oid")
            order = self.by_oid.get(oid)
            if order is None:
                # Fills may carry the cloid: then we know the order already.
                order = self.orders.get(fill.get("cloid"))
                if order is not None:
                    self._set_oid(order, oid, changes)
            if order is None:
                # Not ours, or ours before we've learnt its oid: keep it.
                pending = self.unmatched_fills.setdefault(oid, [])
                if all(f.get("tid") != fill.get("tid") for f in pending):
                    pending.append(fill)
                continue
            self._apply_fill(order, fill, changes)

    def _apply_fill(self, order, fill, changes):
        if fill.get("tid") in order.fill_ids:
            return  # already counted
        order.fill_ids.add(fill.get("tid"))
        order.fills_size += Decimal(fill["sz"])
        self._count_fills(order)
        if order.fills_size >= order.size:
            self._move(order, FILLED, "userFills: fully filled", changes)

    def _timeouts(self, mono_ns, changes):
        if mono_ns is None:
            return  # logs from before mono_ns existed
        for order in self.open_orders():
            if (order.state in REQUESTED and order.requested_mono_ns is not None
                    and mono_ns - order.requested_mono_ns > REPLY_TIMEOUT_NS):
                old = order.state
                order.state = UNKNOWN
                order.requested_mono_ns = None
                changes.append((order.cloid, old, UNKNOWN,
                                f"no reply within {REPLY_TIMEOUT_NS // 1_000_000_000} s"))
