# Building and signing Hyperliquid exchange actions ("L1 actions").
#
# The exchange checks the signature against its own serialization of the
# action, so every detail here matters byte for byte: the order of dict keys,
# how numbers are written as strings, which optional fields are left out.
# Verified against the official Python SDK's test vectors: test_hl_sign.py.
#
# How a signature is made:
#   1. hash = keccak256(msgpack(action) + nonce as 8 bytes big-endian
#                       + vault marker [+ expiresAfter marker])
#   2. wrap the hash in a "phantom agent": {source: "a" mainnet / "b" testnet,
#      connectionId: hash}
#   3. sign that as EIP-712 typed data with the API wallet's key.
from decimal import Decimal

import msgpack
from eth_account import Account
from eth_account.messages import encode_typed_data
from eth_utils import keccak

# Hyperliquid accepts at most 8 decimal places in a wire number.
MAX_WIRE_DECIMALS = 8


def number_to_wire(x):
    """A Decimal as the exchange expects it: plain notation, no trailing
    zeros, no exponent ("100", "0.0147", "1670.1"). Taking a Decimal, not a
    float, means the value is exact and nothing is rounded silently."""
    if not isinstance(x, Decimal):
        raise TypeError(f"wire numbers must be Decimal, got {type(x).__name__}")
    if not x.is_finite():
        raise ValueError(f"not a finite number: {x}")
    normalized = x.normalize()  # drops trailing zeros, so the exponent is the real precision
    if -normalized.as_tuple().exponent > MAX_WIRE_DECIMALS:
        raise ValueError(f"more than {MAX_WIRE_DECIMALS} decimal places: {x}")
    text = f"{normalized:f}"
    return "0" if text == "-0" else text


def order_action(asset, is_buy, price, size, cloid=None, tif="Gtc", reduce_only=False):
    """A single limit order. Key order is part of the signature: a, b, p, s,
    r, t, then c only when there is a cloid."""
    order = {
        "a": asset,
        "b": is_buy,
        "p": number_to_wire(price),
        "s": number_to_wire(size),
        "r": reduce_only,
        "t": {"limit": {"tif": tif}},
    }
    if cloid is not None:
        order["c"] = cloid
    return {"type": "order", "orders": [order], "grouping": "na"}


def cancel_by_cloid_action(asset, cloid):
    """Cancel one order by its client order id. Note "asset", not "a", and no
    "f" field: the exchange rejects actions hashed with "f": false."""
    return {"type": "cancelByCloid", "cancels": [{"asset": asset, "cloid": cloid}]}


def schedule_cancel_action(time_ms=None):
    """Dead man's switch: cancel all open orders at time_ms (unix ms, at least
    5 s ahead). Without a time, it removes the scheduled cancel."""
    action = {"type": "scheduleCancel"}
    if time_ms is not None:
        action["time"] = time_ms
    return action


def _address_bytes(address):
    return bytes.fromhex(address[2:] if address.startswith("0x") else address)


def action_hash(action, nonce, vault_address=None, expires_after=None):
    data = msgpack.packb(action)
    data += nonce.to_bytes(8, "big")
    if vault_address is None:
        data += b"\x00"
    else:
        data += b"\x01" + _address_bytes(vault_address)
    if expires_after is not None:
        data += b"\x00" + expires_after.to_bytes(8, "big")
    return keccak(data)


def _typed_data(connection_id, is_mainnet):
    return {
        "domain": {
            "chainId": 1337,
            "name": "Exchange",
            "verifyingContract": "0x0000000000000000000000000000000000000000",
            "version": "1",
        },
        "types": {
            "Agent": [
                {"name": "source", "type": "string"},
                {"name": "connectionId", "type": "bytes32"},
            ],
            "EIP712Domain": [
                {"name": "name", "type": "string"},
                {"name": "version", "type": "string"},
                {"name": "chainId", "type": "uint256"},
                {"name": "verifyingContract", "type": "address"},
            ],
        },
        "primaryType": "Agent",
        "message": {"source": "a" if is_mainnet else "b", "connectionId": connection_id},
    }


def sign_action(account, action, nonce, is_mainnet, vault_address=None, expires_after=None):
    """Signature dict {"r", "s", "v"} for an exchange action.

    `account` is an eth_account LocalAccount (Account.from_key(...)). The same
    nonce, vault_address and expires_after must go into the request body,
    because the exchange recomputes this hash from them.
    """
    connection_id = action_hash(action, nonce, vault_address, expires_after)
    signed = account.sign_message(encode_typed_data(full_message=_typed_data(connection_id, is_mainnet)))
    # Same text form as the official SDK: hex without zero padding, v as int.
    return {"r": hex(signed.r), "s": hex(signed.s), "v": signed.v}


def load_account(private_key):
    """The API wallet as an eth_account LocalAccount. Its .address is public;
    the key itself must never be logged."""
    return Account.from_key(private_key)
