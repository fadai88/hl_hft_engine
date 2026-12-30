# The decision side of a session: three state machines in a row (step 11).
#
#   1. market_state.MarketState  inputs and state: book, connection, account,
#                                market rules, our orders
#   2. a quoter (quoting.py)     desired quotes, from that state
#   3. reconcile.Reconciler      desired vs actual, pending states included:
#                                the places and cancels, through risk.py
#
# This module feeds each logged event through them, and handles what's above
# any one strategy: shutdown and the kill switch, which both mean "cancel
# everything, place nothing". Everything is decided from logged events only,
# so replay decides exactly the same actions.
#
# Two exchanges (step 12): a quoter's slots say their venue
# (venues.venue_of), and each venue has its own reconciler and limits.
# Hyperliquid is decided first, exactly as before. The kill switch and
# shutdown cover both: either venue's kill reason stops all trading, and
# shutdown is complete only when both are.
import market_state
import orders
import quoting
import reconcile
import risk
import strategy_mm
import venues
from market_state import WS_CONN_ID, WS_CLOSE_EVENTS, SHUTDOWN_EVENT  # noqa: F401 (callers use them)
from quoting import CANCEL_AFTER_UPDATES  # noqa: F401
from reconcile import MAX_CANCEL_ATTEMPTS

# The network thread's echo of our own decisions. Ignored: replay must
# regenerate decisions, not read them back. (Everything else the network
# thread logs about orders, such as action_not_sent, order_sent and the
# exchange's replies, is input: it's how order states move on.)
ACTION_EVENTS = {"action"}


def build_strategy(name, cloids, lighter_ids):
    """The quoter, and the reconcilers (with their limits) for Hyperliquid
    and Lighter, for a strategy name."""
    if name == "lighter_mm":
        return (strategy_mm.LighterMarketMakerQuoter(), reconcile.Reconciler(risk.Risk(risk.Limits()), cloids),
                reconcile.Reconciler(risk.Risk(risk.LIGHTER_MM_LIMITS), venues.LighterVenue(lighter_ids)))
    if name == "lighter_test":
        return (quoting.LighterTestQuoter(), reconcile.Reconciler(risk.Risk(risk.TEST_LIMITS), cloids),
                reconcile.Reconciler(risk.Risk(risk.LIGHTER_TEST_LIMITS), venues.LighterVenue(lighter_ids)))
    lighter = reconcile.Reconciler(risk.Risk(risk.LIGHTER_LIMITS), venues.LighterVenue(lighter_ids))
    if name == "mm":
        return (strategy_mm.MarketMakerQuoter(),
                reconcile.Reconciler(risk.Risk(risk.Limits()), cloids), lighter)
    return quoting.TestQuoter(), reconcile.Reconciler(risk.Risk(risk.TEST_LIMITS), cloids), lighter


class StateMachine:
    def __init__(self):
        self.state = market_state.MarketState()
        self.cloids = reconcile.CloidSource()
        self.lighter_ids = venues.LighterIds()
        self.quoter, self.reconciler, self.lighter_reconciler = build_strategy(
            "test", self.cloids, self.lighter_ids)
        # Set by the kill switch, with the reason: from then on only cancels,
        # as at shutdown, for the rest of the session.
        self.halted = None

    def update(self, event):
        """Apply one logged event. Returns the actions decided on it: a list,
        usually empty, because one event can need several actions."""
        kind = event["event"]
        self.cloids.start(event["ts"])
        self.lighter_ids.start(event["ts"])
        if kind in ACTION_EVENTS:
            return []

        changes = self.state.update(event)
        if kind == "session_config":
            self.quoter, self.reconciler, self.lighter_reconciler = build_strategy(
                self.state.strategy, self.cloids, self.lighter_ids)
        for reconciler, venue_changes in ((self.reconciler, changes),
                                          (self.lighter_reconciler, self.state.lighter_changes)):
            for _id, old, new, _why in venue_changes:
                reconciler.risk.on_transition(old, new)
            reconciler.on_changes(venue_changes, self.state.now_ns)
        coin = self.quoter.coin
        if changes and self.state.strategy == "mm":
            print(event["ts"], f"Position {coin}: {self.state.position(coin)}")

        if self.state.shutting_down or self.halted:
            return self.cancel_all()
        # After a reconnect the book is stale until fresh messages arrive;
        # open orders at startup aren't ours to trade around.
        hyperliquid_ok = self.state.ws_open and not self.state.trading_blocked
        uses_lighter = venues.LIGHTER in getattr(self.quoter, "venues", ())
        if not hyperliquid_ok and not uses_lighter:
            return []
        reason = self.kill_reason(coin, uses_lighter)
        if reason is not None:
            self.halted = reason
            print(event["ts"], f"Kill switch: {reason}. Cancelling everything, placing nothing more")
            return self.cancel_all()

        desired = self.quoter.desired(self.state)
        if desired is None:
            return []
        by_venue = {venues.HYPERLIQUID: {}, venues.LIGHTER: {}}
        for key, quote in desired.quotes.items():
            by_venue[venues.venue_of(key)][key] = quote
        decided = []
        if hyperliquid_ok:
            decided += self.reconciler.reconcile(
                quoting.Desired(by_venue[venues.HYPERLIQUID], desired.tolerance), self.state, event)
        if by_venue[venues.LIGHTER] or self.lighter_reconciler.slots:
            decided += self.lighter_reconciler.reconcile(
                quoting.Desired(by_venue[venues.LIGHTER], desired.tolerance), self.state, event)
        return decided

    def kill_reason(self, coin, uses_lighter):
        reason = self.reconciler.risk.kill_reason(self.state.position(coin), self.state.orders)
        if reason is None and uses_lighter:
            venue = self.lighter_reconciler.venue
            lighter = self.lighter_reconciler.risk.kill_reason(venue.position(self.state, coin),
                                                               self.state.lighter_orders)
            reason = None if lighter is None else f"Lighter: {lighter}"
        return reason

    def cancel_all(self):
        """Every order either exchange may still hold: Hyperliquid's first."""
        return self.reconciler.cancel_all(self.state) + self.lighter_reconciler.cancel_all(self.state)

    def all_orders_final(self):
        """True if no order can still be open on either exchange."""
        return not self.state.orders.open_orders() and not self.state.lighter_orders.open_orders()

    def shutdown_complete(self):
        """True once shutdown has nothing left to wait for: every order is
        final, or has used all its cancel attempts and no request is in
        flight. What's left then is for the exchange's dead man's switch."""
        if not self.state.shutting_down:
            return False
        # Final orders have nothing left to wait for: only open ones count.
        return all(order.state not in orders.REQUESTED and order.cancel_attempts >= MAX_CANCEL_ATTEMPTS
                   for order in self.state.orders.open_orders() + self.state.lighter_orders.open_orders())
