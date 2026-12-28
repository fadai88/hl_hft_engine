# Checks the Lighter API key in .env, without sending any transaction:
#   1. the signer library says it is the key Lighter has registered for
#      LIGHTER_API_KEY_INDEX on LIGHTER_ACCOUNT_INDEX (its CheckClient, a
#      read-only query it makes itself);
#   2. an auth token signed with it opens one of the account's private
#      channels;
#   3. and a token signed with a random key does not, so check 2 means
#      something (Lighter answers that one "invalid signature").
# Prints only indexes and verdicts: never the key or a token.
#
# Lighter lists an ECDSA API key (GET /api/v1/apikeys) under a 20-byte value
# that is not the key's plain Ethereum address, so comparing addresses
# proves nothing either way; the library's check is the authority.
#
# Usage: python3 check_lighter_key.py
import json
import sys
import time

import config
import event_loop
import hl_conn
import hl_ws
import lighter_feed
import lighter_sign
import logger

TOKEN_LIFETIME = 600  # seconds


def private_channel_answer(signer, account_index):
    """Subscribe to account_all_orders with a fresh auth token from `signer`:
    Lighter's first answer (parsed), or None if none came in time."""
    token = signer.auth_token(int(time.time()) + TOKEN_LIFETIME)
    loop = event_loop.EventLoop()
    answers = []
    ws = hl_ws.WsProtocol(lighter_feed.HOST, lighter_feed.PATH, on_message=answers.append)
    conn = hl_conn.TlsConnection(loop, lighter_feed.HOST, 443, ws, conn_id="ws_check")
    try:
        conn.start()
        loop.run(10, lambda: ws.is_open() or None)
        channel = f"account_all_orders/{account_index}"
        # The token grants access for its lifetime: sent, but logged as "<token>".
        logger.log("check_subscribe", channel=channel, auth="<token>")
        ws.conn.send(ws.ws.send(hl_ws.TextMessage(data=json.dumps(
            {"type": "subscribe", "channel": channel, "auth": token}))))
        loop.run(8, lambda: next((a for a in answers if '"connected"' not in a), None))
        ws.close()
        loop.run(5, lambda: conn.state in ("closed", "broken") or None)
    finally:
        loop.close()
    answer = next((a for a in answers if '"connected"' not in a), None)
    return json.loads(answer) if answer else None


def main():
    creds = config.load_settings().lighter
    if creds is None:
        print("No Lighter key in .env (LIGHTER_ACCOUNT_INDEX, LIGHTER_API_KEY_INDEX, LIGHTER_API_PRIVATE_KEY)")
        return 1
    results = []

    def report(ok, text):
        results.append(ok)
        print(f"{'ok  ' if ok else 'FAIL'}  {text}")

    signer = lighter_sign.LighterSigner(creds.private_key, creds.api_key_index, creds.account_index)
    err = signer.check_registered()
    report(err is None, f"key {creds.api_key_index} is the one registered on account "
                        f"{creds.account_index}" + ("" if err is None else f": {err}"))

    logger.open_log(f"logs/lighter_key_check_{int(time.time())}.jsonl")
    try:
        ours = private_channel_answer(signer, creds.account_index)
        random_key, _ = lighter_sign.generate_api_key()
        stranger = lighter_sign.LighterSigner(random_key, creds.api_key_index, creds.account_index)
        theirs = private_channel_answer(stranger, creds.account_index)
    finally:
        logger.close_log()
    kind = (ours or {}).get("type", "")
    report(kind.startswith("subscribed/"), f"our auth token opens the private channel: {kind or ours}")
    refused = theirs is not None and "error" in theirs
    report(refused, "a random key's token is refused: "
                    + (theirs["error"].get("message", "") if refused else str(theirs)))
    print("PASS: the Lighter key works" if all(results) else "FAIL: see above")
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
