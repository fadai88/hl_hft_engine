# Checks hl_sign against the official Hyperliquid Python SDK's test vectors
# (hyperliquid-python-sdk, tests/signing_test.py): same key, same actions,
# same expected hashes and signatures. If any of these fail, the exchange
# would reject our signatures, so run this after every change to hl_sign.py.
#
# Usage: python3 test_hl_sign.py
import sys
from decimal import Decimal

import hl_sign

# The SDK tests' well-known test key. Not a real wallet: never fund it.
TEST_KEY = "0x0123456789012345678901234567890123456789012345678901234567890123"
account = hl_sign.load_account(TEST_KEY)
failures = 0


def check(name, got, expected):
    global failures
    if got == expected:
        print(f"ok    {name}")
    else:
        failures += 1
        print(f"FAIL  {name}\n      got      {got}\n      expected {expected}")


def check_sig(name, action, nonce, is_mainnet, r, s, v, vault=None):
    sig = hl_sign.sign_action(account, action, nonce, is_mainnet, vault_address=vault)
    # Compare r and s as numbers: the SDK prints them without zero padding.
    check(name, (int(sig["r"], 16), int(sig["s"], 16), sig["v"]), (int(r, 16), int(s, 16), v))


# Wire numbers: the SDK's float_to_wire results for the same values.
check("wire 100", hl_sign.number_to_wire(Decimal("100")), "100")
check("wire 100.00", hl_sign.number_to_wire(Decimal("100.00")), "100")
check("wire 0.0147", hl_sign.number_to_wire(Decimal("0.0147")), "0.0147")
check("wire 1670.1", hl_sign.number_to_wire(Decimal("1670.1")), "1670.1")
check("wire -0", hl_sign.number_to_wire(Decimal("-0")), "0")
try:
    hl_sign.number_to_wire(Decimal("0.000000001"))
    check("wire rejects 9 decimals", "accepted", "ValueError")
except ValueError:
    check("wire rejects 9 decimals", "ValueError", "ValueError")
try:
    hl_sign.number_to_wire(100.0)
    check("wire rejects float", "accepted", "TypeError")
except TypeError:
    check("wire rejects float", "TypeError", "TypeError")

# test_phantom_agent_creation_matches_production: the hash alone.
action = hl_sign.order_action(4, True, Decimal("1670.1"), Decimal("0.0147"), tif="Ioc")
check("phantom agent hash",
      "0x" + hl_sign.action_hash(action, 1677777606040).hex(),
      "0x0fcbeda5ae3c4950a548021552a4fea2226858c4453571bf3f24ba017eac2908")

# test_l1_action_signing_matches: dummy action, float_to_int_for_hashing(1000) = 1000 * 10**8.
dummy = {"type": "dummy", "num": 100000000000}
check_sig("dummy mainnet", dummy, 0, True,
          "0x53749d5b30552aeb2fca34b530185976545bb22d0b3ce6f62e31be961a59298",
          "0x755c40ba9bf05223521753995abb2f73ab3229be8ec921f350cb447e384d8ed8", 27)
check_sig("dummy testnet", dummy, 0, False,
          "0x542af61ef1f429707e3c76c5293c80d01f74ef853e34b76efffcb57e574f9510",
          "0x17b8b32f086e8cdede991f1e2c529f5dd5297cbe8128500e00cbaf766204a613", 28)

# test_l1_action_signing_matches_with_vault.
vault = "0x1719884eb866cb12b2287399b15f7db5e7d775ea"
check_sig("dummy vault mainnet", dummy, 0, True,
          "0x3c548db75e479f8012acf3000ca3a6b05606bc2ec0c29c50c515066a326239",
          "0x4d402be7396ce74fbba3795769cda45aec00dc3125a984f2a9f23177b190da2c", 28, vault=vault)
check_sig("dummy vault testnet", dummy, 0, False,
          "0xe281d2fb5c6e25ca01601f878e4d69c965bb598b88fac58e475dd1f5e56c362b",
          "0x7ddad27e9a238d045c035bc606349d075d5c5cd00a6cd1da23ab5c39d4ef0f60", 27, vault=vault)

# test_l1_action_signing_order_matches: ETH (asset 1), buy 100 @ 100, Gtc, no cloid.
order = hl_sign.order_action(1, True, Decimal("100"), Decimal("100"))
check_sig("order mainnet", order, 0, True,
          "0xd65369825a9df5d80099e513cce430311d7d26ddf477f5b3a33d2806b100d78e",
          "0x2b54116ff64054968aa237c20ca9ff68000f977c93289157748a3162b6ea940e", 28)
check_sig("order testnet", order, 0, False,
          "0x82b2ba28e76b3d761093aaded1b1cdad4960b3af30212b343fb2e6cdfa4e3d54",
          "0x6b53878fc99d26047f4d7e8c90eb98955a109f44209163f52d8dc4278cbbd9f5", 27)

# test_l1_action_signing_order_with_cloid_matches.
order_c = hl_sign.order_action(1, True, Decimal("100"), Decimal("100"),
                               cloid="0x00000000000000000000000000000001")
check_sig("order+cloid mainnet", order_c, 0, True,
          "0x41ae18e8239a56cacbc5dad94d45d0b747e5da11ad564077fcac71277a946e3",
          "0x3c61f667e747404fe7eea8f90ab0e76cc12ce60270438b2058324681a00116da", 27)
check_sig("order+cloid testnet", order_c, 0, False,
          "0xeba0664bed2676fc4e5a743bf89e5c7501aa6d870bdb9446e122c9466c5cd16d",
          "0x7f3e74825c9114bc59086f1eebea2928c190fdfbfde144827cb02b85bbe90988", 28)

# test_schedule_cancel_action: without and with a time.
check_sig("scheduleCancel clear mainnet", hl_sign.schedule_cancel_action(), 0, True,
          "0x6cdfb286702f5917e76cd9b3b8bf678fcc49aec194c02a73e6d4f16891195df9",
          "0x6557ac307fa05d25b8d61f21fb8a938e703b3d9bf575f6717ba21ec61261b2a0", 27)
check_sig("scheduleCancel clear testnet", hl_sign.schedule_cancel_action(), 0, False,
          "0xc75bb195c3f6a4e06b7d395acc20bbb224f6d23ccff7c6a26d327304e6efaeed",
          "0x342f8ede109a29f2c0723bd5efb9e9100e3bbb493f8fb5164ee3d385908233df", 28)
check_sig("scheduleCancel time mainnet", hl_sign.schedule_cancel_action(123456789), 0, True,
          "0x609cb20c737945d070716dcc696ba030e9976fcf5edad87afa7d877493109d55",
          "0x16c685d63b5c7a04512d73f183b3d7a00da5406ff1f8aad33f8ae2163bab758b", 28)
check_sig("scheduleCancel time testnet", hl_sign.schedule_cancel_action(123456789), 0, False,
          "0x4e4f2dbd4107c69783e251b7e1057d9f2b9d11cee213441ccfa2be63516dc5bc",
          "0x706c656b23428c8ba356d68db207e11139ede1670481a9e01ae2dfcdb0e1a678", 27)

# Requests the exchange accepted, from your own session logs: every logged
# post with expiresAfter (each Place) and without (cancels, scheduleCancel).
# Recomputing the hash from the logged action, nonce and expiresAfter and
# recovering the signer from the logged signature must give the API wallet
# address in that session's session_config. An exchange that accepted the
# request computed the same hash, so this checks expires_after against the
# exchange itself, not against our own code. The logs stay on this machine
# (they're in .gitignore); without any, this part is skipped.
import glob
import json
from eth_account import Account
from eth_account.messages import encode_typed_data

checked = {"with expiresAfter": 0, "without": 0}
for log_path in sorted(glob.glob("logs/session_*.jsonl")):
    config = None
    accepted = set()  # post ids the exchange answered with status ok
    posts = {}
    for line in open(log_path, encoding="utf-8"):
        if not line.endswith("\n"):
            break
        event = json.loads(line)
        if event["event"] == "session_config":
            config = event
        elif event["event"] == "ws_send" and '"method": "post"' in event["payload"]:
            request = json.loads(event["payload"])
            posts[request["id"]] = request["request"]["payload"]
        elif event["event"] == "ws_receive" and event["payload"].startswith('{"channel":"post"'):
            data = json.loads(event["payload"])["data"]
            if data.get("response", {}).get("payload", {}).get("status") == "ok":
                accepted.add(data["id"])
    if config is None or config.get("dry_run"):
        continue
    for post_id in accepted & set(posts):
        body = posts[post_id]
        expires_after = body.get("expiresAfter")
        connection_id = hl_sign.action_hash(body["action"], body["nonce"], None, expires_after)
        message = encode_typed_data(full_message=hl_sign._typed_data(connection_id,
                                                                    config["network"] == "mainnet"))
        sig = body["signature"]
        signer = Account.recover_message(message, vrs=(sig["v"], int(sig["r"], 16), int(sig["s"], 16)))
        name = f"accepted request {log_path[-30:]}#{post_id}"
        if signer.lower() != config["api_wallet_address"].lower():
            failures += 1
            print(f"FAIL  {name}: recovers {signer}, not the session's API wallet")
        checked["with expiresAfter" if expires_after is not None else "without"] += 1
if sum(checked.values()):
    print(f"ok    {checked['with expiresAfter']} accepted requests with expiresAfter and "
          f"{checked['without']} without recover the session's API wallet")
    if not checked["with expiresAfter"]:
        failures += 1
        print("FAIL  no accepted request with expiresAfter found in the logs")
else:
    print("skip  no live session logs: accepted-request check not run")

print("PASS: all signing vectors match" if failures == 0 else f"FAIL: {failures} mismatches")
sys.exit(1 if failures else 0)
