# The network thread's side of the Lighter account (step 12, stage 3): what
# the session asks for at startup, the snapshot event it logs from the
# answers, and the private channels it subscribes to. Like Hyperliquid's
# account_snapshot, the state machine starts from the logged snapshot, and
# so does replay.
#
# The auth token these need is a secret (it grants access for its
# lifetime): sent, never logged. A token is valid for at most 8 hours;
# Lighter checks it when a channel is subscribed, so it covers sessions
# shorter than that.
import json
import time
from decimal import Decimal

import lighter_feed

SNAPSHOT_EVENT = "lighter_account_snapshot"
TOKEN_LIFETIME = 3600  # seconds; at most 8 hours
API = "/api/v1"


def startup_requests(account_index, api_key_index, market_id):
    """name -> (path, needs auth). All GETs to lighter_feed.HOST."""
    return {
        "lighter_account": (f"{API}/account?by=index&value={account_index}", False),
        "lighter_orders": (f"{API}/accountActiveOrders?account_index={account_index}&market_id={market_id}", True),
        "lighter_nonce": (f"{API}/nextNonce?account_index={account_index}&api_key_index={api_key_index}", False),
    }


def auth_token(signer):
    return signer.auth_token(int(time.time()) + TOKEN_LIFETIME)


def snapshot(responses):
    """The lighter_account_snapshot fields, from the parsed startup answers.
    Positions are signed sizes per market id (as strings, for the log)."""
    account = responses["lighter_account"]["accounts"][0]
    positions = {}
    for p in account.get("positions", []):
        size = Decimal(p.get("position") or "0")
        if size != 0:
            sign = int(p.get("sign", 1))
            positions[str(p["market_id"])] = str(size if sign >= 0 else -size)
    return {
        "account_index": account.get("index"),
        "collateral": account.get("collateral"),
        "positions": positions,
        "open_orders": responses["lighter_orders"].get("orders", []),
        "next_nonce": responses["lighter_nonce"]["nonce"],
        "cancel_all_time": account.get("cancel_all_time"),
    }


def subscriptions(account_index, market_id):
    """The private channels: our orders on the market, our trades (fills),
    our positions."""
    return [f"account_orders/{market_id}/{account_index}",
            f"account_all_trades/{account_index}",
            f"account_all_positions/{account_index}"]


def subscribe(ws, channels, token):
    """Subscribe to each channel with the token; the log shows "<token>"."""
    for channel in channels:
        message = {"type": "subscribe", "channel": channel, "auth": token}
        ws.send_text(json.dumps(message), logged_as=json.dumps({**message, "auth": "<token>"}))


HOST = lighter_feed.HOST
