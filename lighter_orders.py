# Lighter order states, driven only by events in the log (step 12, stage 3),
# like orders.py for Hyperliquid and with the same states and rules: the
# state machine records its own requests (place_requested, cancel_requested);
# everything after comes from what the network thread logged:
#
#   action_not_sent    the request never left (dry run, no connection, ...)
#   lighter_tx_sent    a transaction went out: its tx id, kind, client order index
#   lighter_tx_result  Lighter's answer to it, as lighter_sender matched it:
#                      accepted (code 200) or refused, and the volume quota left
#   ws_receive on ws_2 "update/account_orders": the order itself (status,
#                      Lighter's order index, how much has filled)
#
# An accepted transaction ("code 200") isn't executed yet: an order is only
# resting once an update says "open". In practice (measured) the update
# arrives within a millisecond of the answer, but nothing relies on order.
#
# Orders are keyed by our client order index (1 .. 2^48 - 1), which Lighter
# echoes in every update; its own order index (2^48 and up) is kept too.
#
# Fills: filled_base_amount in the updates is cumulative, so it's taken as a
# total (never added up). The account_all_trades channel (each trade) isn't
# used yet: its messages haven't been seen with a fill.
from dataclasses import dataclass
from decimal import Decimal
from typing import Optional

from orders import (CANCELLED, CANCEL_REQUESTED, FILLED, FINAL, NOT_SENT, PLACE_REQUESTED,
                    REJECTED, REPLY_TIMEOUT_NS, REQUESTED, RESTING, UNKNOWN)

CONN_ID = "ws_2"
PLACE, CANCEL = "LighterPlace", "LighterCancel"
TX_SENT_EVENT = "lighter_tx_sent"
TX_RESULT_EVENT = "lighter_tx_result"
RESYNC_STARTED_EVENT = "lighter_nonce_resync_started"
RESYNCED_EVENT = "lighter_nonce_resynced"
# Coins of the markets we trade, for the same order interface as
# Hyperliquid's (order.coin), which risk.py and reconcile.py use.
MARKET_COINS = {1: "BTC"}

# Lighter's statuses (its SDK's Order model). in-progress and pending change
# nothing; every "canceled-..." is a cancel, or, for an order that never
# rested and that we didn't cancel, a rejection of the placement (post-only
# would have crossed, not enough margin, ...).
STATUS_OPEN = "open"
STATUS_FILLED = "filled"
STATUSES_WAITING = {"in-progress", "pending"}


@dataclass
class LighterOrder:
    client_order_index: int
    market_id: int
    is_buy: bool
    price: Decimal
    size: Decimal
    state: str = PLACE_REQUESTED
    requested_mono_ns: Optional[int] = None
    order_index: Optional[int] = None   # Lighter's own, once an update gives it
    filled_size: Decimal = Decimal(0)   # cumulative, from the updates
    counted_filled: Decimal = Decimal(0)
    cancel_attempts: int = 0
    state_before_cancel: Optional[str] = None
    last_error: Optional[str] = None
    ever_rested: bool = False

    # The interface reconcile.py and risk.py use for Hyperliquid's orders.
    @property
    def cloid(self):
        return self.client_order_index

    @property
    def coin(self):
        return MARKET_COINS.get(self.market_id, f"market {self.market_id}")


class LighterOrderTracker:
    def __init__(self):
        self.orders = {}          # client order index -> LighterOrder
        self.txs = {}             # tx id -> (client order index, kind), from lighter_tx_sent
        self.open = {}            # client order index -> LighterOrder, not final yet
        self.filled_position = {}  # market id -> signed size filled by this session's orders
        self.volume_quota = None  # Lighter's volume_quota_remaining, as last reported
        # The sender re-reading its nonce: it sends nothing until done, so
        # nothing should be decided for it (lighter_nonce_resync_* events).
        self.nonce_resync = False

    # --- our own requests ---

    def place_requested(self, place, mono_ns):
        order = LighterOrder(place.client_order_index, place.market_id, place.is_buy, place.price,
                             place.size, requested_mono_ns=mono_ns)
        self.orders[place.client_order_index] = order
        self.open[place.client_order_index] = order

    def cancel_requested(self, client_order_index, mono_ns):
        order = self.orders[client_order_index]
        order.state_before_cancel = order.state
        order.state = CANCEL_REQUESTED
        order.requested_mono_ns = mono_ns
        order.cancel_attempts += 1

    def open_orders(self):
        for key in [k for k, o in self.open.items() if o.state in FINAL]:
            del self.open[key]
        return list(self.open.values())

    # --- from the log ---

    def on_event(self, event, payload=None):
        """Apply one logged event; `payload` is the parsed JSON of a ws_2
        ws_receive. Returns (client order index, old, new, why) changes."""
        changes = []
        kind = event["event"]
        if kind == "action_not_sent" and event.get("kind") in (PLACE, CANCEL):
            self._not_sent(event, changes)
        elif kind == TX_SENT_EVENT:
            self.txs[event["tx_id"]] = (event.get("client_order_index"), event.get("kind"))
        elif kind == TX_RESULT_EVENT:
            self._tx_result(event, changes)
        elif kind == RESYNC_STARTED_EVENT:
            self.nonce_resync = True
        elif kind == RESYNCED_EVENT:
            self.nonce_resync = False
        elif kind == "ws_receive" and event.get("conn_id") == CONN_ID and payload is not None:
            message_type = str(payload.get("type", ""))
            if message_type.endswith("/account_orders"):
                for orders in (payload.get("orders") or {}).values():
                    for info in orders:
                        self._order_update(info, changes)
        self._timeouts(event.get("mono_ns"), changes)
        return changes

    def _move(self, order, new_state, why, changes):
        old = order.state
        if old in FINAL or old == new_state:
            return
        if old == CANCEL_REQUESTED and new_state == RESTING:
            return  # older news than our cancel: wait for the cancel's outcome
        order.state = new_state
        if new_state not in REQUESTED:
            order.requested_mono_ns = None
        changes.append((order.client_order_index, old, new_state, why))

    def _cancel_failed(self, order, why, changes):
        order.last_error = why
        if order.state != CANCEL_REQUESTED:
            return
        old = order.state
        order.state = order.state_before_cancel or RESTING
        order.requested_mono_ns = None
        changes.append((order.client_order_index, old, order.state, f"cancel failed: {why}"))

    def _not_sent(self, event, changes):
        order = self.orders.get(event.get("client_order_index"))
        if order is None:
            return
        why = f"not sent: {event.get('reason')}"
        if event["kind"] == PLACE:
            self._move(order, NOT_SENT, why, changes)
        else:
            if event.get("reason") == "nonce_resync" and order.cancel_attempts > 0:
                # Never tried on Lighter: doesn't use up one of its attempts.
                order.cancel_attempts -= 1
            self._cancel_failed(order, why, changes)

    def _tx_result(self, event, changes):
        if event.get("volume_quota") is not None:
            self.volume_quota = event["volume_quota"]
        key, kind = self.txs.get(event.get("tx_id"), (None, None))
        order = self.orders.get(key)
        if order is None or event.get("accepted") is not False:
            # Accepted: the order's own update says what happened. No answer
            # (None): it may be live; the request times out to unknown.
            return
        why = f"refused: {event.get('error')}"
        if kind == PLACE:
            order.last_error = str(event.get("error"))
            self._move(order, REJECTED, why, changes)
        elif kind == CANCEL:
            self._cancel_failed(order, why, changes)

    def _order_update(self, info, changes):
        order = self.orders.get(info.get("client_order_index"))
        if order is None:
            return  # not this session's
        if order.order_index is None and info.get("order_index") is not None:
            order.order_index = info["order_index"]
        if info.get("filled_base_amount") is not None:
            order.filled_size = max(order.filled_size, min(Decimal(info["filled_base_amount"]), order.size))
            self._count_fills(order)
        status = str(info.get("status", ""))
        why = f"account_orders: {status}"
        if status == STATUS_OPEN:
            order.ever_rested = True
            self._move(order, RESTING, why, changes)
        elif status == STATUS_FILLED:
            order.filled_size = order.size
            self._count_fills(order)
            self._move(order, FILLED, why, changes)
        elif status.startswith("canceled"):
            # Never rested, and not cancelled by us: Lighter refused the
            # placement itself (e.g. canceled-post-only).
            refused = not order.ever_rested and order.state != CANCEL_REQUESTED and order.filled_size == 0
            if refused:
                order.last_error = status
            self._move(order, REJECTED if refused else CANCELLED, why, changes)
        # in-progress, pending: nothing to change

    def _count_fills(self, order):
        delta = order.filled_size - order.counted_filled
        if delta:
            signed = delta if order.is_buy else -delta
            self.filled_position[order.market_id] = self.filled_position.get(order.market_id, Decimal(0)) + signed
            order.counted_filled = order.filled_size

    def _timeouts(self, mono_ns, changes):
        if mono_ns is None:
            return
        for order in self.open_orders():
            if (order.state in REQUESTED and order.requested_mono_ns is not None
                    and mono_ns - order.requested_mono_ns > REPLY_TIMEOUT_NS):
                old = order.state
                order.state = UNKNOWN
                order.requested_mono_ns = None
                changes.append((order.client_order_index, old, UNKNOWN,
                                f"no news within {REPLY_TIMEOUT_NS // 1_000_000_000} s"))
