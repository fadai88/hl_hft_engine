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
import market_state
import orders
import quoting
import reconcile
import risk
import strategy_mm
from market_state import WS_CONN_ID, WS_CLOSE_EVENTS, SHUTDOWN_EVENT  # noqa: F401 (callers use them)
from quoting import CANCEL_AFTER_UPDATES  # noqa: F401
from reconcile import MAX_CANCEL_ATTEMPTS

# The network thread's echo of our own decisions. Ignored: replay must
# regenerate decisions, not read them back. (Everything else the network
# thread logs about orders, such as action_not_sent, order_sent and the
# exchange's replies, is input: it's how order states move on.)
ACTION_EVENTS = {"action"}


def build_strategy(name, cloids):
    """The quoter and reconciler (with its limits) for a strategy name."""
    if name == "mm":
        return strategy_mm.MarketMakerQuoter(), reconcile.Reconciler(risk.Risk(risk.Limits()), cloids)
    return quoting.TestQuoter(), reconcile.Reconciler(risk.Risk(risk.TEST_LIMITS), cloids)


class StateMachine:
    def __init__(self):
        self.state = market_state.MarketState()
        self.cloids = reconcile.CloidSource()
        self.quoter, self.reconciler = build_strategy("test", self.cloids)
        # Set by the kill switch, with the reason: from then on only cancels,
        # as at shutdown, for the rest of the session.
        self.halted = None

    def update(self, event):
        """Apply one logged event. Returns the actions decided on it: a list,
        usually empty, because one event can need several actions."""
        kind = event["event"]
        self.cloids.start(event["ts"])
        if kind in ACTION_EVENTS:
            return []

        changes = self.state.update(event)
        if kind == "session_config":
            self.quoter, self.reconciler = build_strategy(self.state.strategy, self.cloids)
        for _cloid, old, new, _why in changes:
            self.reconciler.risk.on_transition(old, new)
        self.reconciler.on_changes(changes, self.state.now_ns)
        coin = self.quoter.coin
        if changes and self.state.strategy == "mm":
            print(event["ts"], f"Position {coin}: {self.state.position(coin)}")

        if self.state.shutting_down or self.halted:
            return self.reconciler.cancel_all(self.state)
        if not self.state.ws_open or self.state.trading_blocked:
            # After a reconnect the book is stale until fresh messages
            # arrive; open orders at startup aren't ours to trade around.
            return []
        reason = self.reconciler.risk.kill_reason(self.state.position(coin), self.state.orders)
        if reason is not None:
            self.halted = reason
            print(event["ts"], f"Kill switch: {reason}. Cancelling everything, placing nothing more")
            return self.reconciler.cancel_all(self.state)

        desired = self.quoter.desired(self.state)
        if desired is None:
            return []
        return self.reconciler.reconcile(desired, self.state, event)

    def all_orders_final(self):
        """True if no order can still be open on the exchange."""
        return not self.state.orders.open_orders()

    def shutdown_complete(self):
        """True once shutdown has nothing left to wait for: every order is
        final, or has used all its cancel attempts and no request is in
        flight. What's left then is for the exchange's dead man's switch."""
        if not self.state.shutting_down:
            return False
        # Final orders have nothing left to wait for: only open ones count.
        return all(order.state not in orders.REQUESTED and order.cancel_attempts >= MAX_CANCEL_ATTEMPTS
                   for order in self.state.orders.open_orders())
