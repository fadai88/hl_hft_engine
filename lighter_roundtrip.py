# One order's life on Lighter, to see what Lighter actually sends (step 12,
# stage 3): a post-only BTC buy ~5% below the best bid, just over the
# minimum order value ($10), placed, left for a few seconds, cancelled.
# Everything sent and received is logged (logs/lighter_roundtrip_<ts>.jsonl),
# the auth token as "<token>".
#
# The transactions, each sent over the WebSocket and answered there:
#   1. the dead man's switch: cancel all orders in ~6 minutes, unless aborted;
#   2. the order (post-only, so it can only ever rest, never take; it also
#      expires on its own after 10 minutes);
#   3. its cancel, by our client order index;
#   4. the switch aborted.
# If something goes wrong after the order is accepted, the script cancels
# all orders at once and still aborts the switch; if even that can't be
# sent, the switch (~6 min) and the order's expiry (10 min) are left. It
# refuses to start unless the account has no open orders and no switch.
#
# Without --send it only checks the account, prices the order and signs
# the four transactions: nothing is sent.
#
# Usage: python3 lighter_roundtrip.py [--send]
import json
import math
import sys
import time
import urllib.request
from decimal import Decimal

import config
import event_loop
import hl_conn
import hl_ws
import lighter_account
import lighter_book
import lighter_feed
import lighter_sign
import logger

MARKET_ID = 1               # BTC
PRICE_BELOW_BID = Decimal("0.05")
ORDER_VALUE = Decimal("11")  # USD: the minimum is $10
MAX_ORDER_VALUE = Decimal("20")
REST_ORDER_FOR = 3          # seconds
SWITCH_AHEAD_MS = 6 * 60_000  # Lighter's minimum is 5 minutes
ORDER_EXPIRY_MS = 10 * 60_000  # Lighter's minimum is 5 minutes
REPLY_TIMEOUT = 10          # seconds
UPDATE_TIMEOUT = 5          # seconds, for the order to show on our channel
API = lighter_sign.MAINNET_URL + "/api/v1"


def mono():
    return time.monotonic_ns()


def rest(name, path, token=None):
    """A read-only GET; logged (status and body), the token never."""
    request = urllib.request.Request(API + path, headers={"Authorization": token} if token else {})
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            status, body = response.status, response.read().decode()
    except urllib.error.HTTPError as e:
        status, body = e.code, e.read().decode()
    logger.log("rest_get", name=name, path=path, status=status, body=body)
    if status != 200:
        raise RuntimeError(f"GET {name}: status {status}: {body[:200]}")
    return json.loads(body)


class Session:
    def __init__(self, creds):
        self.creds = creds
        self.signer = lighter_sign.LighterSigner(creds.private_key, creds.api_key_index, creds.account_index)
        self.token = lighter_account.auth_token(self.signer)
        self.loop = event_loop.EventLoop()
        self.messages = []  # (mono_ns, parsed), everything after the book is dropped
        self.book = lighter_book.LighterBook()
        self.ws = None
        self.conn = None
        self.nonce = None

    # ------------------------------------------------------------ REST

    def account(self):
        return rest("account", f"/account?by=index&value={self.creds.account_index}")["accounts"][0]

    def active_orders(self):
        return rest("active_orders", f"/accountActiveOrders?account_index={self.creds.account_index}"
                                     f"&market_id={MARKET_ID}", self.token)["orders"]

    def next_nonce(self):
        return rest("next_nonce", f"/nextNonce?account_index={self.creds.account_index}"
                                  f"&api_key_index={self.creds.api_key_index}")["nonce"]

    # ------------------------------------------------------------ WebSocket

    def on_message(self, text):
        message = json.loads(text)
        if message.get("type") in (lighter_book.SNAPSHOT, lighter_book.UPDATE):
            if self.book.apply(message) == "snapshot":
                self.ws.send_text(json.dumps({"type": "unsubscribe", "channel": lighter_feed.channel(MARKET_ID)}))
            return
        self.messages.append((mono(), message))

    def connect(self):
        self.ws = hl_ws.WsProtocol(lighter_feed.HOST, lighter_feed.PATH, on_message=self.on_message)
        self.conn = hl_conn.TlsConnection(self.loop, lighter_feed.HOST, 443, self.ws, conn_id="ws_lighter")
        self.conn.start()
        self.loop.run(10, lambda: self.ws.is_open() or None)
        if not self.ws.is_open():
            raise RuntimeError("the Lighter WebSocket didn't open")
        self.ws.send_text(json.dumps({"type": "subscribe", "channel": lighter_feed.channel(MARKET_ID)}))
        lighter_account.subscribe(self.ws, lighter_account.subscriptions(self.creds.account_index, MARKET_ID),
                                  self.token)
        self.loop.run(10, lambda: (self.book.valid and self.subscribed() >= 3) or None)
        if not self.book.valid or self.subscribed() < 3:
            raise RuntimeError(f"no book or private channels within 10 s ({self.subscribed()} of 3 channels)")

    def subscribed(self):
        return sum(1 for _, m in self.messages if str(m.get("type", "")).startswith("subscribed/account"))

    def alive(self):
        return self.ws is not None and self.ws.is_open()

    def wait(self, seconds, until=None):
        self.loop.run(seconds, (lambda: until() or None) if until else (lambda: None))

    def send(self, name, tx):
        """Send a signed transaction; Lighter's answer, or None if none came."""
        seen = len(self.messages)
        sent_ns = mono()
        self.ws.send_text(json.dumps({"type": "jsonapi/sendtx",
                                      "data": {"id": name, "tx_type": tx.tx_type, "tx_info": tx.tx_info}}))

        def reply():
            for at, m in self.messages[seen:]:
                kind = str(m.get("type", ""))
                if "sendtx" in kind or ("error" in m and not kind.startswith(("update/", "subscribed/"))):
                    return at, m
            return None

        self.wait(REPLY_TIMEOUT, reply)
        got = reply()
        logger.log("roundtrip_reply", tx=name, nonce=tx.tx_info.get("Nonce"),
                   ms=None if got is None else (got[0] - sent_ns) / 1e6, reply=None if got is None else got[1])
        if got is None:
            print(f"{name}: no answer within {REPLY_TIMEOUT} s")
            return None, sent_ns
        print(f"{name}: answered in {(got[0] - sent_ns) / 1e6:.0f} ms: {json.dumps(got[1])[:300]}")
        return got[1], sent_ns

    def order_updates(self, since_ns):
        """Updates on our orders channel after since_ns: all ours, as the
        account starts with no orders."""
        return [(at, m) for at, m in self.messages if at >= since_ns
                and str(m.get("type", "")).startswith("update/account_orders")]

    def close(self):
        if self.alive():
            self.ws.close()
            self.loop.run(5, lambda: self.conn.state in ("closed", "broken") or None)
        self.loop.close()


def accepted(reply):
    return reply is not None and reply.get("code") == 200 and "error" not in reply


def main():
    send = "--send" in sys.argv[1:]
    creds = config.load_settings().lighter
    if creds is None:
        print("No Lighter key in .env")
        return 1
    log_path = f"logs/lighter_roundtrip_{int(time.time() * 1000)}.jsonl"
    logger.open_log(log_path)
    s = Session(creds)
    switch_on = order_live = False
    try:
        rules = next(b for b in rest("order_books", "/orderBooks")["order_books"] if b["market_id"] == MARKET_ID)
        size_dec, price_dec = rules["supported_size_decimals"], rules["supported_price_decimals"]
        account = s.account()
        if account.get("total_order_count") or account.get("pending_order_count") or s.active_orders():
            print("Refusing: the account has open orders; cancel them first")
            return 1
        if account.get("cancel_all_time"):
            print(f"Refusing: a dead man's switch is already set (cancel_all_time {account['cancel_all_time']})")
            return 1
        s.nonce = s.next_nonce()
        s.connect()
        bid = s.book.best_bid()
        price = math.floor(bid * (1 - PRICE_BELOW_BID) * 10 ** price_dec) / Decimal(10 ** price_dec)
        size = max(Decimal(rules["min_base_amount"]), ORDER_VALUE / price)
        size = math.ceil(size * 10 ** size_dec) / Decimal(10 ** size_dec)
        value = price * size
        if not (Decimal(rules["min_quote_amount"]) <= value <= MAX_ORDER_VALUE):
            print(f"Refusing: order value ${value:.2f} is outside ${rules['min_quote_amount']}-{MAX_ORDER_VALUE}")
            return 1
        client_order_index = int(time.time()) % (1 << 40) + 1
        now_ms = int(time.time() * 1000)
        n = s.nonce
        txs = {
            "switch": s.signer.cancel_all(time_in_force=lighter_sign.CANCEL_ALL_SCHEDULED,
                                          time_ms=now_ms + SWITCH_AHEAD_MS, nonce=n),
            "place": s.signer.create_order(
                market_index=MARKET_ID, client_order_index=client_order_index,
                base_amount=int(size * 10 ** size_dec), price=int(price * 10 ** price_dec), is_ask=False,
                time_in_force=lighter_sign.TIF_POST_ONLY, order_expiry_ms=now_ms + ORDER_EXPIRY_MS, nonce=n + 1),
            "cancel": s.signer.cancel_order(market_index=MARKET_ID, order_index=client_order_index, nonce=n + 2),
            "abort": s.signer.cancel_all(time_in_force=lighter_sign.CANCEL_ALL_ABORT, time_ms=0, nonce=n + 3),
        }
        logger.log("roundtrip_plan", best_bid=str(bid), price=str(price), size=str(size), value=str(value),
                   client_order_index=client_order_index, first_nonce=n, send=send)
        print(f"Best bid {bid}; order: buy {size} BTC @ {price} post-only (${value:.2f}, "
              f"{PRICE_BELOW_BID:.0%} below the bid), client order index {client_order_index}; nonces {n}-{n + 3}")
        print("Signed: " + ", ".join(f"{k} (type {t.tx_type})" for k, t in txs.items()))
        if not send:
            print("Nothing sent (run with --send to do the round trip)")
            return 0

        reply, _ = s.send("switch", txs["switch"])
        if not accepted(reply):
            print("The dead man's switch wasn't accepted: stopping before any order")
            return 1
        switch_on = True
        reply, placed_ns = s.send("place", txs["place"])
        # Live unless clearly refused: with no answer it may be resting, and
        # cleanup then cancels all orders before it aborts the switch.
        order_live = reply is None or accepted(reply)
        if not accepted(reply):
            print("The order wasn't accepted")
            return 1
        s.wait(UPDATE_TIMEOUT, lambda: s.order_updates(placed_ns))
        for at, m in s.order_updates(placed_ns):
            print(f"  order update +{(at - placed_ns) / 1e6:.0f} ms: {json.dumps(m)[:400]}")
        s.wait(REST_ORDER_FOR)
        print(f"Open orders by REST while resting: {len(s.active_orders())}")
        reply, cancelled_ns = s.send("cancel", txs["cancel"])
        if accepted(reply):
            s.wait(UPDATE_TIMEOUT, lambda: s.order_updates(cancelled_ns))
            for at, m in s.order_updates(cancelled_ns):
                print(f"  order update +{(at - cancelled_ns) / 1e6:.0f} ms: {json.dumps(m)[:400]}")
            s.wait(1)
            order_live = len(s.active_orders()) > 0
        reply, _ = s.send("abort", txs["abort"])
        if accepted(reply):
            switch_on = False
        return 0 if not order_live and not switch_on else 1
    finally:
        try:
            if (order_live or switch_on) and s.alive():
                print("Cleaning up" + (": cancelling all orders" if order_live else "")
                      + (", aborting the dead man's switch" if switch_on else ""))
                # After a rejection the local count can be off (some don't use
                # their nonce): start again from Lighter's, once it has caught up.
                s.wait(1)
                n = s.next_nonce()
                if order_live:
                    reply, _ = s.send("cleanup_cancel_all", s.signer.cancel_all(
                        time_in_force=lighter_sign.CANCEL_ALL_NOW, time_ms=0, nonce=n))
                    if accepted(reply):
                        n += 1
                    else:
                        s.wait(1)
                        n = s.next_nonce()
                if switch_on:
                    s.send("cleanup_abort", s.signer.cancel_all(
                        time_in_force=lighter_sign.CANCEL_ALL_ABORT, time_ms=0, nonce=n))
            if send:
                s.wait(1)
                final = s.account()
                orders = s.active_orders()
                print(f"Final: {len(orders)} open order(s), cancel_all_time {final.get('cancel_all_time')}, "
                      f"next nonce {s.next_nonce()}")
                if orders or final.get("cancel_all_time"):
                    print("CHECK THE LIGHTER WEBSITE: something is still set (the order expires 10 min after "
                          "it was placed; the switch cancels all orders ~6 min after the start)")
        except Exception as e:
            print(f"Cleanup failed ({type(e).__name__}: {e}). CHECK THE LIGHTER WEBSITE: the switch cancels "
                  f"all orders ~6 min after the start, and the order expires after 10 min")
        s.close()
        logger.close_log()
        print(f"Log: {log_path}")


if __name__ == "__main__":
    sys.exit(main())
