# Tests for lighter_sender.LighterSender with a throwaway key and fakes for
# the loop, the WebSocket and the nonce GET: what it logs and sends, the
# nonce count, matching answers to transactions, and the nonce resync.
# Nothing reaches Lighter.
#
# Usage: python3 test_lighter_sender.py   (after sh fetch_lighter_signer.sh)
import json
import sys
import time
from decimal import Decimal as D
from types import SimpleNamespace

import actions
import lighter_sender as ls
import lighter_sign
import logger

failures = 0
logged = []
logger.log = lambda event_name, **fields: logged.append({"event": event_name, **fields})
RULES = {1: {"size_decimals": 5, "price_decimals": 1, "min_base_amount": "0.00007", "min_quote_amount": "10"}}


def check(name, condition, detail=""):
    global failures
    if not condition:
        failures += 1
    print(f"{'ok  ' if condition else 'FAIL'}  {name}" + ("" if condition else f": {detail}"))


class FakeLoop:
    def __init__(self):
        self.timers = []

    def call_later(self, delay, callback):
        timer = SimpleNamespace(delay=delay, callback=callback, cancelled=False)
        timer.cancel = lambda: setattr(timer, "cancelled", True)
        self.timers.append(timer)
        return timer

    def fire(self, matching=None):
        """Run the pending timers (once each), oldest first."""
        due, self.timers = self.timers, []
        for timer in due:
            if not timer.cancelled and (matching is None or matching(timer)):
                timer.callback()
            elif not timer.cancelled:
                self.timers.append(timer)


class FakeWs:
    def __init__(self):
        self.sent = []
        self.open = True

    def is_open(self):
        return self.open

    def send_text(self, text, logged_as=None):
        self.sent.append(json.loads(text))


def events(name):
    return [e for e in logged if e["event"] == name]


def sender(dry_run=False, signer=True):
    loop = FakeLoop()
    key, _ = lighter_sign.generate_api_key()
    creds = SimpleNamespace(account_index=900001, api_key_index=5)
    settings = SimpleNamespace(dry_run=dry_run, dry_run_reason="test", lighter=creds)
    s = ls.LighterSender(settings, lighter_sign.LighterSigner(key, 5, 900001) if signer else None, loop, RULES)
    ws = FakeWs()
    s.attach(ws, 7)
    return s, ws, loop


PLACE = actions.LighterPlace(1, True, D("46195.7"), D("0.00024"), 101)
CANCEL = actions.LighterCancel(1, 101)


def reply(tx_id, code=200, quota=None, **extra):
    m = {"code": code, "id": tx_id, "type": "jsonapi/sendtx", **extra}
    if quota is not None:
        m["volume_quota_remaining"] = quota
    return json.dumps(m)


# --- not sent
for name, kwargs, reason in (("dry run", {"dry_run": True}, "dry_run"),
                             ("no key", {"signer": False}, "no_lighter_key")):
    logged.clear()
    s, ws, _ = sender(**kwargs)
    s.execute(1, 2, PLACE)
    check(f"{name}: action logged, not sent ({reason})", events("action")[0]["kind"] == "LighterPlace"
          and events("action_not_sent")[0]["reason"] == reason and not ws.sent)
logged.clear()
s, ws, _ = sender()
ws.open = False
s.execute(1, 2, PLACE)
check("closed connection: not sent", events("action_not_sent")[0]["reason"] == "connection_closed")
logged.clear()
s, ws, _ = sender()
s.execute(1, 2, actions.LighterPlace(1, True, D("46195.75"), D("0.00024"), 102))
s.execute(1, 2, actions.LighterPlace(1, True, D("46195.7"), D("0.000245"), 103))
s.execute(1, 2, actions.LighterPlace(7, True, D("46195.7"), D("0.00024"), 104))
check("off the price grid, off the size grid, unknown market: not sent",
      [e["reason"] for e in events("action_not_sent")] == ["off_grid", "off_grid", "unknown_market"]
      and not ws.sent and s.next_nonce == 7)

# --- sent
logged.clear()
s, ws, loop = sender()
s.execute(1, 2, PLACE)
sent = events("lighter_tx_sent")[0]
frame = ws.sent[0]
info = frame["data"]["tx_info"]
check("place: logged before sending, with tx id, nonce, kind, client order index",
      (sent["tx_id"], sent["nonce"], sent["kind"], sent["client_order_index"], sent["tx_type"]) ==
      ("L1", 7, "LighterPlace", 101, 14), sent)
check("place: a jsonapi/sendtx frame with our id", frame["type"] == "jsonapi/sendtx"
      and frame["data"]["id"] == "L1" and frame["data"]["tx_type"] == 14)
check("place: Lighter units, post-only, buy, our nonce",
      (info["BaseAmount"], info["Price"], info["IsAsk"], info["TimeInForce"], info["Nonce"],
       info["ClientOrderIndex"]) == (24, 461957, 0, lighter_sign.TIF_POST_ONLY, 7, 101), info)
ahead = info["OrderExpiry"] - int(time.time() * 1000)
check("place: the order expires ~6 min ahead (Lighter's minimum is 5)",
      5.5 * 60_000 < ahead <= 6 * 60_000, ahead)
s.execute(1, 2, CANCEL)
cancel = ws.sent[1]["data"]
check("cancel: by client order index, next nonce", cancel["tx_type"] == 15
      and (cancel["tx_info"]["Index"], cancel["tx_info"]["Nonce"]) == (101, 8) and s.next_nonce == 9)

# --- answers
s.on_message(reply("L1", quota=998))
result = events("lighter_tx_result")[0]
check("answer: matched by id, accepted, quota", (result["tx_id"], result["accepted"], result["volume_quota"])
      == ("L1", True, 998), result)
s.on_message(json.dumps({"type": "update/account_orders", "orders": {}}))
s.on_message(json.dumps({"type": "update/order_book", "order_book": {}}))
check("other messages: no result", len(events("lighter_tx_result")) == 1)
s.on_message(json.dumps({"error": {"code": 20013, "message": "invalid auth"}}))
check("an error without our id: logged as unmatched, not a result",
      len(events("lighter_tx_result")) == 1 and len(events("lighter_unmatched_reply")) == 1)
s.on_message(reply("L2"))
check("both answered: nothing in flight, no resync", not s.in_flight and s.resync is None)
check("answered: reply timers cancelled", all(t.cancelled for t in loop.timers))

# --- a refusal: resync
logged.clear()
s, ws, loop = sender()
s.execute(1, 2, PLACE)                      # L1, nonce 7
s.execute(1, 2, actions.LighterPlace(1, False, D("50000"), D("0.00024"), 102))  # L2, nonce 8
s.on_message(reply("L1", code=21104, message="invalid nonce"))
result = events("lighter_tx_result")[0]
check("refused: result not accepted, with the error", result["accepted"] is False
      and result["error"] == "invalid nonce")
check("refused: resync waits for the answers still in flight", s.resync == "waiting")
s.execute(1, 2, CANCEL)
check("during a resync nothing new is sent", events("action_not_sent")[-1]["reason"] == "nonce_resync"
      and len(ws.sent) == 2)


class FakeHttp:
    made = []

    def __init__(self, host, path, body, secret_headers=()):
        self.path, self.response = path, None
        FakeHttp.made.append(self)


class FakeConn:
    made = []

    def __init__(self, loop, host, port, protocol, conn_id):
        self.state, self.conn_id = "connecting", conn_id
        FakeConn.made.append(self)

    def start(self):
        pass


ls.hl_http.HttpProtocol = FakeHttp
ls.hl_conn.TlsConnection = FakeConn
s.on_message(reply("L2", code=21104, message="invalid nonce"))
check("last answer in: the nonce GET is scheduled", s.resync == "fetching"
      and any(t.delay == ls.RESYNC_DELAY for t in loop.timers if not t.cancelled))
loop.fire(lambda t: t.delay == ls.RESYNC_DELAY)
check("the GET asks for this key's nextNonce", FakeHttp.made and "nextNonce?account_index=900001&api_key_index=5"
      in FakeHttp.made[-1].path, FakeHttp.made[-1].path if FakeHttp.made else None)
FakeConn.made[-1].state = "broken"
loop.fire(lambda t: t.delay == 0.1)
check("a failed GET is retried", events("lighter_nonce_resync_failed") and s.resync == "fetching")
loop.fire(lambda t: t.delay == ls.RESYNC_RETRY)
FakeHttp.made[-1].response = (200, b'{"code":200,"nonce":8}')
loop.fire(lambda t: t.delay == 0.1)
resynced = events("lighter_nonce_resynced")
check("resynced to Lighter's nonce (the refused one wasn't used)", resynced and s.next_nonce == 8
      and s.resync is None and resynced[0]["local_next_nonce"] == 9, resynced)
s.execute(1, 2, CANCEL)
check("after the resync: sending again, with Lighter's nonce", ws.sent[-1]["data"]["tx_info"]["Nonce"] == 8)

# --- no answer: resync too
logged.clear()
s, ws, loop = sender()
s.execute(1, 2, PLACE)
loop.fire(lambda t: t.delay == ls.REPLY_TIMEOUT)
result = events("lighter_tx_result")
check("unanswered: a result with accepted null", result and result[0]["accepted"] is None)
check("unanswered: the nonce is resynced", s.resync == "fetching")
s.on_message(reply("L1"))
check("a late answer after that: unmatched, not a second result",
      len(events("lighter_tx_result")) == 1 and events("lighter_unmatched_reply"))

# --- a failed send
logged.clear()
s, ws, loop = sender()


def broken(text, logged_as=None):
    raise ConnectionResetError("reset")


ws.send_text = broken
try:
    s.execute(1, 2, PLACE)
    check("a failed send raises", False)
except OSError:
    check("a failed send raises (the session ends), after logging it",
          events("lighter_tx_send_failed") and events("lighter_tx_sent"))
s.execute(1, 2, CANCEL)
check("after a failed send: connection treated as closed", events("action_not_sent")[-1]["reason"]
      == "connection_closed")

print("PASS: all Lighter sender cases" if failures == 0 else f"FAIL: {failures} cases")
sys.exit(1 if failures else 0)
