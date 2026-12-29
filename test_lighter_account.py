# Tests for the Lighter account at startup (lighter_account), the snapshot
# in the state machine (market_state), and that the auth token never reaches
# the log (hl_http secret headers, hl_ws logged_as).
#
# Usage: python3 test_lighter_account.py
import contextlib
import io
import json
import sys
from decimal import Decimal as D

import hl_http
import hl_ws
import lighter_account
import logger
import market_state

failures = 0


def check(name, condition, detail=""):
    global failures
    if not condition:
        failures += 1
    print(f"{'ok  ' if condition else 'FAIL'}  {name}" + ("" if condition else f": {detail}"))


# ------------------------------------------------------------ the snapshot event

responses = {
    "lighter_account": {"code": 200, "total": 1, "accounts": [{
        "index": 900001, "collateral": "231.000000", "cancel_all_time": 0, "positions": [
            {"market_id": 1, "symbol": "BTC", "sign": -1, "position": "0.00030"},
            {"market_id": 0, "symbol": "ETH", "sign": 1, "position": "0.0100"},
            {"market_id": 2, "symbol": "SOL", "sign": 1, "position": "0.000"}]}]},
    "lighter_orders": {"code": 200, "orders": []},
    "lighter_nonce": {"code": 200, "nonce": 7},
    "lighter_limits": {"code": 200, "user_tier": "advanced", "volume_quota_remaining": "998"},
    "lighter_market": {"code": 200, "order_books": [{
        "market_id": 1, "supported_size_decimals": 5, "supported_price_decimals": 1,
        "min_base_amount": "0.00007", "min_quote_amount": "10.000000"}]},
}
snap = lighter_account.snapshot(responses)
check("snapshot: signed positions by market, flat ones left out",
      snap["positions"] == {"1": "-0.00030", "0": "0.0100"}, snap["positions"])
check("snapshot: next nonce, collateral, orders", (snap["next_nonce"], snap["collateral"], snap["open_orders"])
      == (7, "231.000000", []), snap)
check("snapshot: JSON-safe for the log", json.loads(json.dumps(snap)) == snap)
check("snapshot: tier, volume quota, market rules", (snap["tier"], snap["volume_quota"],
      snap["market_rules"]["1"]["price_decimals"]) == ("advanced", 998, 1), snap)
reqs = lighter_account.startup_requests(900001, 5, 1)
check("requests: only open orders and limits need auth",
      {name: auth for name, (_, auth) in reqs.items()} == {"lighter_account": False, "lighter_orders": True,
                                                           "lighter_nonce": False, "lighter_limits": True,
                                                           "lighter_market": False})
check("subscriptions: orders on the market, trades, positions", lighter_account.subscriptions(900001, 1) ==
      ["account_orders/1/900001", "account_all_trades/900001", "account_all_positions/900001"])

# ------------------------------------------------------------ in the state machine


def feed(st, event):
    with contextlib.redirect_stdout(io.StringIO()) as out:
        st.update(event)
    return out.getvalue()


st = market_state.MarketState()
out = feed(st, {"ts": 1, "mono_ns": 1, "event": "lighter_account_snapshot", **snap})
check("state: Lighter positions by market id", st.lighter_positions == {1: D("-0.00030"), 0: D("0.0100")})
check("state: no open orders: Lighter trading allowed", st.lighter_trading_blocked is None)
check("state: printed", "Lighter account: positions" in out, out)
check("state: market rules and volume quota", st.lighter_rules[1]["size_decimals"] == 5
      and st.lighter_orders.volume_quota == 998)
check("state: Hyperliquid's own state untouched", st.positions == {} and st.trading_blocked is None)
st = market_state.MarketState()
feed(st, {"ts": 1, "mono_ns": 1, "event": "lighter_account_snapshot", **dict(snap, open_orders=[{"order_index": 1}])})
check("state: open Lighter orders block Lighter trading", st.lighter_trading_blocked is not None)
check("state: ...but not Hyperliquid's", st.trading_blocked is None)

# ------------------------------------------------------------ the token stays out of the log

logged = []
logger.log = lambda kind, **fields: logged.append({"event": kind, **fields})


class FakeConn:
    conn_id = "lighter_http_2"
    sent = b""

    class loop:
        @staticmethod
        def call_later(delay, callback):
            return None

    def send(self, data):
        FakeConn.sent += data

    def is_open(self):
        return True


TOKEN = "1798480000:900001:5:abcdef0123456789"
http = hl_http.HttpProtocol("mainnet.zklighter.elliot.ai", "/api/v1/accountActiveOrders?x=1", None,
                            secret_headers=[("Authorization", TOKEN)])
http.conn = FakeConn()
http.on_open()
check("http: GET sent, with the token", FakeConn.sent.startswith(b"GET /api/v1/accountActiveOrders?x=1 HTTP/1.1")
      and TOKEN.encode() in FakeConn.sent)
check("http: the token is logged as <redacted>", TOKEN not in json.dumps(logged)
      and ["Authorization", "<redacted>"] in json.loads(json.dumps(logged[-1]["headers"])), logged[-1])


class FakeWsConn(FakeConn):
    conn_id = "ws_2"


ws = hl_ws.WsProtocol("mainnet.zklighter.elliot.ai", "/stream")
ws.conn = FakeWsConn()
ws.is_open = lambda: True


class FakeFraming:
    """Stands in for wsproto: the frame is just the text, so we can see it."""

    def send(self, message):
        return message.data.encode()


ws.ws = FakeFraming()
FakeConn.sent = b""
lighter_account.subscribe(ws, ["account_orders/1/900001"], TOKEN)
check("ws: subscribe sent with the token", TOKEN.encode() in FakeConn.sent)
check("ws: logged as <token>", TOKEN not in json.dumps(logged)
      and json.loads(logged[-1]["payload"])["auth"] == "<token>", logged[-1])

print("PASS: all Lighter account cases" if failures == 0 else f"FAIL: {failures} cases")
sys.exit(1 if failures else 0)
