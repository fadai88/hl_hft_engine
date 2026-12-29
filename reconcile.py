# State machine 3 of 3 (step 11): from desired to actions. It compares what
# the quoter wants (quoting.Desired) with what is actually out there, as
# OrderTracker sees it, pending states included, and decides the places and
# cancels that close the gap. Every Place goes through risk.py first.
#
# One reconciler per exchange (step 12): everything exchange-specific (its
# tracker, book, position, minimum, ids, actions) comes from its venue
# (venues.py), so the rules below are the same on Hyperliquid and Lighter.
#
# Per slot, with `order` the slot's current order:
#
#   order in flight (place or cancel requested) -> wait for the answer
#   order resting or unknown, wanted as it is   -> leave it
#   order resting or unknown, not wanted, wanted at a price further than
#     the tolerance, or with more left than the
#     size now wanted                            -> cancel it (up to
#                                                  MAX_CANCEL_ATTEMPTS)
#   no order, or a final one, and a quote wanted -> place it, if risk agrees
#
# After a place is rejected (post-only would have crossed, say) or not sent,
# the slot waits for a book update newer than that news before placing
# again: the book it was priced on is the one that just failed, and the
# exchange's book has moved on. Without this it re-places at once, on the
# same stale book, and can be rejected again (and again: 3 in a row trip the
# kill switch). In a dry run, where every place is "not sent", it also
# keeps the slot from re-placing on every event.
#
# A slot gets a new order only once its old one is final, so a slot never
# has two orders on the exchange: a requote is a cancel, then a place on the
# event that confirms the cancel.
import actions
import orders
import venues

# A failed cancel is retried on a later event, up to this many in total.
MAX_CANCEL_ATTEMPTS = 3

CANCELLABLE = (orders.RESTING, orders.UNKNOWN)
# A place that ended like this makes its slot wait for a newer book.
FAILED_PLACE = (orders.REJECTED, orders.NOT_SENT)


class CloidSource:
    """Client order ids must be unique across sessions and identical in
    replay, so they come from the log, never from the clock or random: top
    64 bits = ts of the session's first event, bottom 64 = a counter."""

    def __init__(self):
        self.base = None
        self.next = 1

    def start(self, first_ts):
        if self.base is None:
            self.base = first_ts << 64

    def new(self):
        n = self.base | self.next
        self.next += 1
        return f"0x{n:032x}"


class Reconciler:
    def __init__(self, risk, venue):
        """venue: a venues.HyperliquidVenue or venues.LighterVenue. (A
        CloidSource, as before step 12, means Hyperliquid.)"""
        self.risk = risk
        self.venue = venue if hasattr(venue, "tracker") else venues.HyperliquidVenue(venue)
        self.slots = {}           # slot -> id of its current order (cloid, or Lighter client order index)
        self.last_refusal = None  # printed once, not on every event
        self.wait_for_book = {}   # slot -> mono_ns of a failed place: wait for a newer book

    @property
    def cloids(self):
        """Hyperliquid's id source (tests reach for it)."""
        return getattr(self.venue, "cloids", None)

    def on_changes(self, changes, now_ns):
        """Order state changes the latest event caused (MarketState.update)."""
        current = {cloid: key for key, cloid in self.slots.items()}
        for cloid, _old, new, _why in changes:
            if new in FAILED_PLACE and cloid in current:
                self.wait_for_book[current[cloid]] = now_ns

    def reconcile(self, desired, state, event):
        """The actions that move what's out there towards `desired`."""
        venue = self.venue
        tracker = venue.tracker(state)
        now_ns = state.now_ns
        if venue.paused(state):
            return []  # it sends nothing now: decide when it does
        # Slots with an order but no entry in desired count as wanting nothing.
        wanted = dict(desired.quotes)
        for key in self.slots:
            wanted.setdefault(key, None)

        decisions = []
        for key, quote in wanted.items():
            cloid = self.slots.get(key)
            order = tracker.orders.get(cloid) if cloid is not None else None
            if order is not None and order.state not in orders.FINAL:
                if order.state not in CANCELLABLE:
                    continue  # a request is in flight: wait for its answer
                if (quote is not None and abs(quote.price - order.price) <= desired.tolerance
                        and order.size - order.filled_size <= quote.size):
                    continue
                if order.cancel_attempts >= MAX_CANCEL_ATTEMPTS:
                    continue  # given up; the kill switch hears of it (risk.kill_reason)
                tracker.cancel_requested(order.cloid, now_ns)
                decisions.append(venue.cancel(order))
                continue
            if quote is None:
                continue
            failed_at = self.wait_for_book.get(key)
            if failed_at is not None:
                book_ns = venue.book(state)[3]
                if book_ns is None or book_ns <= failed_at:
                    continue  # still the book the failed place was priced on
                del self.wait_for_book[key]
            place = self._place(key, quote, state, event)
            if place is not None:
                decisions.append(place)
        return decisions

    def _place(self, key, quote, state, event):
        # The id is only taken once the order passes: refused ones use none.
        venue = self.venue
        candidate = actions.Place(coin=quote.coin, is_buy=quote.is_buy, price=quote.price,
                                  size=quote.size, cloid="", post_only=quote.post_only)
        mid, best_bid, best_ask, book_ns = venue.book(state)
        refusal = venue.refusal(state)
        if refusal is None:
            refusal = self.risk.check_place(candidate, now_ns=state.now_ns, mid=mid, best_bid=best_bid,
                                            best_ask=best_ask, book_ns=book_ns,
                                            position=venue.position(state, quote.coin),
                                            tracker=venue.tracker(state),
                                            min_order_value=venue.min_order_value(state, quote.coin))
        if refusal is not None:
            if refusal != self.last_refusal:
                where = "" if venue.name == venues.HYPERLIQUID else f" on {venue.name}"
                print(event["ts"], f"Risk: not placing {'bid' if quote.is_buy else 'ask'} "
                                   f"{quote.size} @ {quote.price}{where}: {refusal}")
                self.last_refusal = refusal
            return None
        self.last_refusal = None
        order_id = venue.new_id()
        place = venue.place(candidate, order_id)
        self.risk.placed(state.now_ns)
        venue.tracker(state).place_requested(place, state.now_ns)
        self.slots[key] = order_id
        return place

    def cancel_all(self, state):
        """Cancel every order the exchange may still hold (shutdown, kill
        switch). Orders with a request in flight are left until its answer
        arrives (or they time out into unknown), then cancelled."""
        cancels = []
        tracker = self.venue.tracker(state)
        if self.venue.paused(state):
            return cancels  # sent once it isn't
        for order in tracker.open_orders():
            if order.state in CANCELLABLE and order.cancel_attempts < MAX_CANCEL_ATTEMPTS:
                tracker.cancel_requested(order.cloid, state.now_ns)
                cancels.append(self.venue.cancel(order))
        return cancels
