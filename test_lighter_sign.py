# Tests for lighter_sign, Lighter's native signer through ctypes, with keys
# the library generates (never a real one): what it returns, and that its
# signatures are what the docs describe, checked independently here:
# secp256k1 ECDSA over keccak256("\x19Ethereum Signed Message:\n40" || the
# 40-byte tx hash), low-s, recovering to the signing key.
#
# Usage: python3 test_lighter_sign.py   (after sh fetch_lighter_signer.sh)
import base64
import sys
import time

from eth_keys import keys
from eth_utils import keccak

import lighter_sign

failures = 0
SECP256K1_N = 0xFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFEBAAEDCE6AF48A03BBFD25E8CD0364141


def check(name, condition, detail=""):
    global failures
    if not condition:
        failures += 1
    print(f"{'ok  ' if condition else 'FAIL'}  {name}" + ("" if condition else f": {detail}"))


def strip(h):
    return h[2:] if h.startswith("0x") else h


def recovered_keys(tx):
    """The public keys (compressed hex) the signature recovers to, for v = 0 and 1."""
    raw = base64.b64decode(tx.tx_info["Sig"])
    digest = keccak(b"\x19Ethereum Signed Message:\n40" + bytes.fromhex(tx.tx_hash))
    r, s = int.from_bytes(raw[:32], "big"), int.from_bytes(raw[32:], "big")
    return {keys.Signature(vrs=(v, r, s)).recover_public_key_from_msg_hash(digest).to_compressed_bytes().hex()
            for v in (0, 1)}, len(raw), s


private, public = lighter_sign.generate_api_key()
check("generated key: 32-byte private, 33-byte compressed public",
      len(strip(private)) == 64 and len(strip(public)) == 66)
check("the public key is the private key's (secp256k1)",
      keys.PrivateKey(bytes.fromhex(strip(private))).public_key.to_compressed_bytes().hex() == strip(public))

ACCOUNT = 900001  # made up: these keys belong to no account
signer = lighter_sign.LighterSigner(private, 5, ACCOUNT)
now_ms = int(time.time() * 1000)

order = signer.create_order(market_index=1, client_order_index=7, base_amount=30, price=485000, is_ask=False,
                            time_in_force=lighter_sign.TIF_POST_ONLY, order_expiry_ms=now_ms + 3_600_000, nonce=42)
info = order.tx_info
check("create order: tx type 14", order.tx_type == 14, order.tx_type)
check("create order: fields as given", (info["AccountIndex"], info["ApiKeyIndex"], info["MarketIndex"],
      info["ClientOrderIndex"], info["BaseAmount"], info["Price"], info["IsAsk"], info["TimeInForce"],
      info["OrderExpiry"], info["Nonce"]) == (ACCOUNT, 5, 1, 7, 30, 485000, 0, 2, now_ms + 3_600_000, 42), info)
# ExpiredAt (the transaction's deadline) is the library's own: about 10
# minutes from now; the signer API has no way to set it.
check("create order: deadline set by the library, ~10 min ahead",
      9 * 60_000 <= info["ExpiredAt"] - now_ms <= 11 * 60_000, info["ExpiredAt"] - now_ms)
recovered, length, s = recovered_keys(order)
check("signature: 64 bytes, EIP-191 over the 40-byte hash, recovers to our key",
      length == 64 and len(order.tx_hash) == 80 and strip(public) in recovered, recovered)
check("signature: low-s", s <= SECP256K1_N // 2)

cancel = signer.cancel_order(market_index=1, order_index=7, nonce=43)
check("cancel: tx type 15, fields, our signature", cancel.tx_type == 15
      and (cancel.tx_info["Index"], cancel.tx_info["Nonce"]) == (7, 43) and strip(public) in recovered_keys(cancel)[0],
      cancel.tx_info)
switch = signer.cancel_all(time_in_force=lighter_sign.CANCEL_ALL_SCHEDULED, time_ms=now_ms + 300_000, nonce=44)
check("cancel all (scheduled): tx type 16, fields, our signature", switch.tx_type == 16
      and (switch.tx_info["TimeInForce"], switch.tx_info["Time"]) == (1, now_ms + 300_000)
      and strip(public) in recovered_keys(switch)[0], switch.tx_info)
token = signer.auth_token(int(time.time()) + 600)
parts = token.split(":")
check("auth token: expiry:account:key index:...", parts[1:3] == [str(ACCOUNT), "5"] and len(parts) == 4, parts[:3])

for bad in (-1, -5):
    try:
        signer.cancel_order(market_index=1, order_index=7, nonce=bad)
        check(f"nonce {bad} refused", False)
    except ValueError:
        check(f"nonce {bad} refused (the library would fetch one itself)", True)

other_private, other_public = lighter_sign.generate_api_key()
newer = lighter_sign.LighterSigner(other_private, 5, ACCOUNT)
try:
    signer.cancel_order(market_index=1, order_index=7, nonce=45)
    check("replaced signer refuses to sign", False, "it signed")
except lighter_sign.LighterSignError:
    check("replaced signer refuses to sign (it would use the newer key)", True)
check("the newer signer signs with its own key",
      strip(other_public) in recovered_keys(newer.cancel_order(market_index=1, order_index=7, nonce=46))[0])
lighter_sign.LighterSigner(private, 6, ACCOUNT)
check("a signer for another key index doesn't replace it",
      strip(other_public) in recovered_keys(newer.cancel_order(market_index=1, order_index=7, nonce=47))[0])
try:
    lighter_sign.LighterSigner("zz" * 32, 7, ACCOUNT)
    check("a malformed key is rejected", False)
except lighter_sign.LighterSignError:
    check("a malformed key is rejected", True)

print("PASS: all Lighter signing cases" if failures == 0 else f"FAIL: {failures} cases")
sys.exit(1 if failures else 0)
