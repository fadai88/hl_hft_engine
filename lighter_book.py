# Lighter's order book, rebuilt from its WebSocket feed (order_book/{market}):
# one snapshot on subscribe ("subscribed/order_book"), then a change every
# ~50 ms ("update/order_book"). Each level in a change carries the level's
# new total size; "0" removes it. Changes are chained: an update's
# begin_nonce must equal the nonce of the message before it, so a lost or
# reordered message shows up as a gap. After a gap the book can't be trusted
# until a fresh snapshot (the network thread resubscribes to get one).
#
# Used by the state machine (market_state.py), from logged messages only, so
# replay rebuilds exactly the same book; and, for the gap check alone, by
# the network thread (lighter_feed.py).
from bisect import bisect_left, insort
from decimal import Decimal

SNAPSHOT = "subscribed/order_book"
UPDATE = "update/order_book"


def continues(previous_nonce, message):
    """True if `message` (an update) follows directly from the message whose
    nonce was `previous_nonce`."""
    book = message.get("order_book", {})
    return previous_nonce is not None and book.get("begin_nonce") == previous_nonce


class Side:
    """One side of the book: price -> size, with prices kept sorted."""

    def __init__(self):
        self.sizes = {}
        self.prices = []  # ascending

    def clear(self):
        self.sizes.clear()
        self.prices.clear()

    def set(self, price, size):
        if size == 0:
            if price in self.sizes:
                del self.sizes[price]
                del self.prices[bisect_left(self.prices, price)]
        else:
            if price not in self.sizes:
                insort(self.prices, price)
            self.sizes[price] = size

    def __len__(self):
        return len(self.prices)


class LighterBook:
    def __init__(self):
        self.bids = Side()
        self.asks = Side()
        self.nonce = None   # of the last message applied; None = no valid book
        self.gaps = 0

    @property
    def valid(self):
        return self.nonce is not None

    def best_bid(self):
        return self.bids.prices[-1] if self.valid and self.bids.prices else None

    def best_ask(self):
        return self.asks.prices[0] if self.valid and self.asks.prices else None

    def mid(self):
        bid, ask = self.best_bid(), self.best_ask()
        if bid is None or ask is None or bid >= ask:
            return None  # one-sided, or crossed: no usable mid
        return (bid + ask) / 2

    def invalidate(self):
        """Nothing more can be trusted: the connection went, say."""
        self.nonce = None
        self.bids.clear()
        self.asks.clear()

    def apply(self, message):
        """Apply a parsed order_book message. Returns "snapshot", "update",
        "gap" (the book is now invalid until the next snapshot) or
        "ignored" (an update while waiting for a snapshot)."""
        kind = message.get("type")
        book = message["order_book"]
        if kind == SNAPSHOT:
            self.bids.clear()
            self.asks.clear()
        elif kind == UPDATE:
            if not self.valid:
                return "ignored"
            if not continues(self.nonce, message):
                self.gaps += 1
                self.invalidate()
                return "gap"
        else:
            raise ValueError(f"not an order book message: {kind!r}")
        for side, levels in ((self.bids, book.get("bids", [])), (self.asks, book.get("asks", []))):
            for level in levels:
                side.set(Decimal(level["price"]), Decimal(level["size"]))
        self.nonce = book["nonce"]
        return "snapshot" if kind == SNAPSHOT else "update"
