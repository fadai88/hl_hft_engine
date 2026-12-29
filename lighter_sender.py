# Turning the state machine's Lighter decisions into signed transactions,
# sent on the Lighter WebSocket (ws_2) as jsonapi/sendtx (step 12, stage 3).
# Runs on the network thread; like hl_exchange, nothing here feeds back into
# decisions except through the log:
#
#   lighter_tx_sent    before sending: tx id, kind, client order index, nonce
#   lighter_tx_result  Lighter's answer, matched to its tx by the id we sent:
#                      accepted, code, error, volume quota left. With no
#                      answer in REPLY_TIMEOUT, accepted is null.
#   lighter_nonce_*    a nonce resync (below)
#
# Nonces: one per transaction, counted here from the next_nonce read at
# startup. Lighter doesn't always use up the nonce of a refused transaction,
# and then every later one fails; an unanswered one leaves the count unsure
# too. So after either, nothing new is sent ("nonce_resync") until every
# transaction in flight has its answer, and then Lighter's nextNonce has
# been read again (a GET on its own connection, after RESYNC_DELAY for
# Lighter to catch up).
#
# An error message without our id (Lighter answers a bad subscription that
# way too) isn't guessed to be any transaction's: it's logged, and a
# transaction it may have been about times out instead.
import json
import time
from decimal import Decimal

import actions
import hl_conn
import hl_http
import lighter_feed
import lighter_orders
import lighter_sign
import logger

HOST = lighter_feed.HOST
REPLY_TIMEOUT = 10      # seconds; answers take ~0.3 s (the network round trip)
RESYNC_DELAY = 1.0      # seconds after the last answer, before asking for nextNonce
RESYNC_RETRY = 2.0      # seconds between attempts if the GET fails
# Every order's own expiry, enforced by Lighter whatever happens here: if
# the process dies, nothing it placed rests longer than this. It is the
# Lighter dead man's switch: a scheduled cancel-all can't be nearer than
# 5 minutes either, and every renewal would cost volume quota. Lighter's
# minimum is 5 minutes; 6 leaves room for clock differences. A quote that
# rests longer expires (canceled-expired) and is placed again.
ORDER_EXPIRY_MS = 6 * 60_000


def to_units(value, decimals):
    """value in Lighter's integer units, or None if it's not on the grid."""
    scaled = Decimal(value) * (10 ** decimals)
    return int(scaled) if scaled == scaled.to_integral_value() else None


class LighterSender:
    def __init__(self, settings, signer, loop, market_rules):
        """market_rules: market id -> {"size_decimals", "price_decimals"}."""
        self.settings = settings
        self.signer = signer          # None without a Lighter key
        self.loop = loop
        self.market_rules = market_rules
        self.ws = None
        self.next_nonce = None
        self.next_tx_id = 1
        self.in_flight = {}           # tx id -> its reply timer
        self.resync = None            # None, "waiting" (for answers) or "fetching"
        self.resyncs = 0

    def attach(self, ws, next_nonce):
        """Send on this WebSocket (open), counting nonces from next_nonce."""
        self.ws = ws
        self.next_nonce = next_nonce

    # --- sending ---

    def execute(self, trigger_ts, trigger_mono_ns, action):
        kind = type(action).__name__
        logger.log("action", **actions.to_dict(action), trigger_ts=trigger_ts, trigger_mono_ns=trigger_mono_ns)

        def not_sent(reason, **fields):
            logger.log("action_not_sent", kind=kind, client_order_index=action.client_order_index,
                       reason=reason, **fields)

        if self.settings.dry_run:
            return not_sent("dry_run", detail=self.settings.dry_run_reason)
        if self.signer is None:
            return not_sent("no_lighter_key")
        if self.ws is None or not self.ws.is_open():
            return not_sent("connection_closed")
        if self.resync is not None:
            return not_sent("nonce_resync")
        rules = self.market_rules.get(action.market_id)
        if rules is None:
            return not_sent("unknown_market")
        try:
            if isinstance(action, actions.LighterPlace):
                base = to_units(action.size, rules["size_decimals"])
                price = to_units(action.price, rules["price_decimals"])
                if base is None or price is None or base <= 0 or price <= 0:
                    return not_sent("off_grid", size=str(action.size), price=str(action.price))
                tx = self.signer.create_order(
                    market_index=action.market_id, client_order_index=action.client_order_index,
                    base_amount=base, price=price, is_ask=not action.is_buy,
                    time_in_force=lighter_sign.TIF_POST_ONLY if action.post_only else lighter_sign.TIF_GOOD_TILL_TIME,
                    order_expiry_ms=int(time.time() * 1000) + ORDER_EXPIRY_MS, nonce=self.next_nonce)
            elif isinstance(action, actions.LighterCancel):
                tx = self.signer.cancel_order(market_index=action.market_id,
                                              order_index=action.client_order_index, nonce=self.next_nonce)
            else:
                raise TypeError(f"not a Lighter action: {kind}")
        except lighter_sign.LighterSignError as e:
            return not_sent("sign_failed", error=str(e))
        self._send(tx, kind=kind, client_order_index=action.client_order_index)

    def _send(self, tx, **fields):
        tx_id = f"L{self.next_tx_id}"
        self.next_tx_id += 1
        logger.log(lighter_orders.TX_SENT_EVENT, tx_id=tx_id, **fields, nonce=self.next_nonce,
                   tx_type=tx.tx_type, tx_hash=tx.tx_hash)
        self.next_nonce += 1
        try:
            self.ws.send_text(json.dumps({"type": "jsonapi/sendtx",
                                          "data": {"id": tx_id, "tx_type": tx.tx_type, "tx_info": tx.tx_info}}))
        except OSError as e:
            # As in hl_exchange: whether it reached Lighter is unknown.
            logger.log("lighter_tx_send_failed", tx_id=tx_id, error_type=type(e).__name__, error=str(e))
            self.ws = None
            raise
        self.in_flight[tx_id] = self.loop.call_later(REPLY_TIMEOUT, lambda: self._no_answer(tx_id))
        return tx_id

    # --- answers (every ws_2 message, after it's logged) ---

    def on_message(self, text):
        if '"jsonapi/sendtx"' not in text and '"error"' not in text:
            return
        message = json.loads(text)
        tx_id = message.get("id")
        is_reply = message.get("type") == "jsonapi/sendtx" or (tx_id is not None and "error" in message)
        if not is_reply or tx_id not in self.in_flight:
            if is_reply or "error" in message:
                logger.log("lighter_unmatched_reply", tx_id=tx_id)
            return
        self.in_flight.pop(tx_id).cancel()
        accepted = message.get("code") == 200 and "error" not in message
        error = message.get("error") or (None if accepted else message.get("message"))
        quota = message.get("volume_quota_remaining")
        logger.log(lighter_orders.TX_RESULT_EVENT, tx_id=tx_id, accepted=accepted, code=message.get("code"),
                   error=error, volume_quota=int(quota) if quota is not None else None)
        if not accepted:
            self._start_resync(f"{tx_id} refused")
        self._maybe_fetch()

    def _no_answer(self, tx_id):
        if self.in_flight.pop(tx_id, None) is None:
            return
        logger.log(lighter_orders.TX_RESULT_EVENT, tx_id=tx_id, accepted=None, code=None,
                   error=f"no answer within {REPLY_TIMEOUT} s", volume_quota=None)
        self._start_resync(f"{tx_id} unanswered")
        self._maybe_fetch()

    # --- nonce resync ---

    def _start_resync(self, reason):
        if self.resync is None:
            self.resync = "waiting"
            self.resyncs += 1
            logger.log("lighter_nonce_resync_started", reason=reason, local_next_nonce=self.next_nonce)

    def _maybe_fetch(self):
        if self.resync == "waiting" and not self.in_flight:
            self.resync = "fetching"
            self.loop.call_later(RESYNC_DELAY, self._fetch)

    def _fetch(self):
        creds = self.settings.lighter
        path = (f"/api/v1/nextNonce?account_index={creds.account_index}"
                f"&api_key_index={creds.api_key_index}")
        http = hl_http.HttpProtocol(HOST, path, None)
        conn = hl_conn.TlsConnection(self.loop, HOST, 443, http, conn_id=f"lighter_nonce_{self.resyncs}")
        # Connect, handshake and response each have their own timeout
        # (hl_conn, hl_http), after which the connection is "broken".
        try:
            conn.start()
        except OSError as e:
            return self._fetch_failed(f"{type(e).__name__}: {e}")

        def poll():
            if http.response is not None:
                status, body = http.response
                try:
                    nonce = json.loads(body.decode())["nonce"] if status == 200 else None
                except (ValueError, KeyError):
                    nonce = None
                if nonce is None:
                    return self._fetch_failed(f"status {status}")
                logger.log("lighter_nonce_resynced", local_next_nonce=self.next_nonce, lighter_next_nonce=nonce)
                self.next_nonce = nonce
                self.resync = None
            elif conn.state in ("closed", "broken"):
                self._fetch_failed(f"connection {conn.state}")
            else:
                self.loop.call_later(0.1, poll)

        self.loop.call_later(0.1, poll)

    def _fetch_failed(self, why):
        logger.log("lighter_nonce_resync_failed", error=why, retry_in=RESYNC_RETRY)
        self.loop.call_later(RESYNC_RETRY, self._fetch)
