# Turning the state machine's decisions into signed exchange requests, sent
# as WebSocket "post" messages on the market-data connection.
#
# Everything here runs on the network thread, at send time. Nothing in it
# feeds back into decisions except through the log (order_sent, and the
# exchange's replies, which the WebSocket reader logs as ws_receive like any other message), so
# replay stays exact even though nonces come from the clock.
import json
import time

from wsproto.connection import ConnectionState

import actions
import hl_sign
import hl_ws
import logger

# A Place that reaches the exchange later than this after signing is rejected
# instead of executed on a stale view of the market. Cancels get no expiry: a
# late cancel is still wanted.
PLACE_EXPIRES_AFTER_MS = 5000


class OrderSender:
    """Signs and sends actions; one per session.

    Each request gets a nonce (unix ms, strictly increasing, as the exchange
    requires per signer) and a post id (a counter, to match the reply on the
    "post" channel to its request). Both are logged in order_sent, before the
    request goes out.
    """

    def __init__(self, settings, asset_index):
        self.settings = settings
        self.asset_index = asset_index  # coin name -> asset number, from meta
        self.connection = None          # (sock, ssl_obj, outgoing, ws, conn_id)
        self.last_nonce = 0
        self.next_post_id = 1

    def attach(self, sock, ssl_obj, outgoing, ws, conn_id):
        """Use this WebSocket for orders, once it's open."""
        self.connection = (sock, ssl_obj, outgoing, ws, conn_id)

    def _connection_open(self):
        return self.connection is not None and self.connection[3].state is ConnectionState.OPEN

    def _next_nonce(self):
        # The clock in ms, but never equal to or below the previous nonce: the
        # exchange rejects reused nonces, and two orders can share a millisecond.
        self.last_nonce = max(time.time_ns() // 1_000_000, self.last_nonce + 1)
        return self.last_nonce

    def _wire_action(self, action):
        asset = self.asset_index[action.coin]
        if isinstance(action, actions.Place):
            return hl_sign.order_action(asset, action.is_buy, action.price, action.size,
                                        cloid=action.cloid)
        if isinstance(action, actions.Cancel):
            return hl_sign.cancel_by_cloid_action(asset, action.cloid)
        raise TypeError(f"unknown action {type(action).__name__}")

    def execute(self, trigger_ts, trigger_mono_ns, action):
        """Log the decision, then send it, or log why it wasn't sent.

        A failed send (timeout, reset) raises: the connection is lost, and the
        caller decides whether that ends the session.
        """
        kind = type(action).__name__
        logger.log("action", **actions.to_dict(action),
                   trigger_ts=trigger_ts, trigger_mono_ns=trigger_mono_ns)

        if self.settings.dry_run:
            logger.log("action_not_sent", kind=kind, cloid=action.cloid,
                       reason="dry_run", detail=self.settings.dry_run_reason)
            return
        if not self._connection_open():
            logger.log("action_not_sent", kind=kind, cloid=action.cloid, reason="connection_closed")
            return
        if action.coin not in self.asset_index:
            logger.log("action_not_sent", kind=kind, cloid=action.cloid, reason="unknown_coin")
            return

        wire_action = self._wire_action(action)
        expires_after = None
        if isinstance(action, actions.Place):
            expires_after = time.time_ns() // 1_000_000 + PLACE_EXPIRES_AFTER_MS
        # order_sent links post_id (in the reply) to cloid (in the decision).
        self._post(wire_action, expires_after, "order_sent", "order_send_failed",
                   kind=kind, cloid=action.cloid)

    def send_schedule_cancel(self, time_ms):
        """Set the exchange's dead man's switch to time_ms (unix ms), or clear
        it with None. Returns the post id, to match the exchange's reply."""
        if self.settings.dry_run or not self._connection_open():
            raise ConnectionError("no open connection to send scheduleCancel on")
        return self._post(hl_sign.schedule_cancel_action(time_ms), None,
                          "schedule_cancel_sent", "schedule_cancel_send_failed", time=time_ms)

    def _post(self, wire_action, expires_after, sent_event, failed_event, **fields):
        """Sign wire_action with a fresh nonce and send it as a WebSocket post.

        Logs sent_event (with `fields`, the post id and the nonce) before
        sending. The full request, signature included, is in the ws_send
        event right after; a signature is safe to log, it can't be used to
        sign anything else. A failed send logs failed_event and raises.
        """
        nonce = self._next_nonce()
        signature = hl_sign.sign_action(self.settings.api_wallet, wire_action, nonce,
                                        self.settings.is_mainnet, expires_after=expires_after)
        payload = {"action": wire_action, "nonce": nonce, "signature": signature}
        if expires_after is not None:
            payload["expiresAfter"] = expires_after
        post_id = self.next_post_id
        self.next_post_id += 1
        request = {"method": "post", "id": post_id, "request": {"type": "action", "payload": payload}}

        logger.log(sent_event, **fields, post_id=post_id, nonce=nonce, expires_after=expires_after)
        sock, ssl_obj, outgoing, ws, conn_id = self.connection
        try:
            hl_ws.ws_send_text(sock, ssl_obj, outgoing, ws, json.dumps(request), conn_id=conn_id)
        except OSError as e:
            # Timeout or reset: part of the request may be on the wire, so the
            # stream can't be used again. Later requests see connection_closed.
            # Whether this one reached the exchange is unknown until its
            # effect (an orderUpdates, say) arrives, or doesn't.
            self.connection = None
            logger.log(failed_event, **fields, post_id=post_id,
                       error_type=type(e).__name__, error=str(e))
            raise
        return post_id
