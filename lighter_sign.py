# Lighter transaction signing, through Lighter's own signer: a native library
# built from lighter-go and shipped in their Python SDK (fetched, pinned and
# checksummed by fetch_lighter_signer.sh into vendor/). Loaded with ctypes;
# the argument lists follow the library's C header for that commit.
#
# How it signs (as far as the docs say): every transaction has a 40-byte
# hash, and an ECDSA API key (secp256k1) signs it Ethereum-style:
# keccak256("\x19Ethereum Signed Message:\n40" || hash). test_lighter_sign.py
# checks exactly that against the library, so a silent change in the
# library would show.
#
# The nonce is always passed in. With the SDK's default (-1) the library
# would fetch it over the network itself; here the network thread keeps the
# nonce, like Hyperliquid's, and logs it.
import ctypes
import json
import os
from dataclasses import dataclass

LIBRARY = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                       "vendor", "lighter", "lighter-signer-linux-amd64.so")
MAINNET_URL = "https://mainnet.zklighter.elliot.ai"
MAINNET_CHAIN_ID = 304

# Order fields (Lighter's constants).
ORDER_TYPE_LIMIT = 0
TIF_IOC = 0                # immediate or cancel
TIF_GOOD_TILL_TIME = 1
TIF_POST_ONLY = 2
CANCEL_ALL_NOW = 0         # cancel every order now
CANCEL_ALL_SCHEDULED = 1   # the dead man's switch: cancel all at a time
CANCEL_ALL_ABORT = 2       # take the scheduled cancel back
ALL_MARKETS = 255
NIL_TRIGGER_PRICE = 0


class LighterSignError(Exception):
    pass


class _SignedTxResponse(ctypes.Structure):
    _fields_ = [("txType", ctypes.c_uint8), ("txInfo", ctypes.c_void_p), ("txHash", ctypes.c_void_p),
                ("messageToSign", ctypes.c_void_p), ("err", ctypes.c_void_p)]


class _StrOrErr(ctypes.Structure):
    _fields_ = [("str", ctypes.c_void_p), ("err", ctypes.c_void_p)]


class _ApiKeyResponse(ctypes.Structure):
    _fields_ = [("privateKey", ctypes.c_void_p), ("publicKey", ctypes.c_void_p), ("err", ctypes.c_void_p)]


_lib = None
# The library keeps one signing key per (API key index, account index), and
# creating a client for a pair replaces the key for it, under any older
# LighterSigner too (measured: the old one then signs with the new key). So
# only the newest signer for a pair may sign; an older one refuses.
_current = {}


def _library():
    global _lib
    if _lib is None:
        if not os.path.exists(LIBRARY):
            raise LighterSignError(f"{LIBRARY} not found: run sh fetch_lighter_signer.sh")
        lib = ctypes.CDLL(LIBRARY)
        c_ll, c_int, c_u8 = ctypes.c_longlong, ctypes.c_int, ctypes.c_uint8
        lib.CreateClient.argtypes = [ctypes.c_char_p, ctypes.c_char_p, c_int, c_int, c_ll]
        lib.CreateClient.restype = ctypes.c_void_p
        lib.SignCreateOrder.argtypes = [c_ll, c_ll, c_ll, c_int, c_int, c_int, c_int, c_int, c_int, c_ll,
                                        c_ll, c_int, c_int, c_u8, c_u8, c_u8, c_ll, c_int, c_ll]
        lib.SignCreateOrder.restype = _SignedTxResponse
        lib.SignCancelOrder.argtypes = [c_ll, c_ll, c_u8, c_ll, c_int, c_ll]
        lib.SignCancelOrder.restype = _SignedTxResponse
        lib.SignCancelAllOrders.argtypes = [c_int, c_ll, c_ll, c_u8, c_ll, c_int, c_ll]
        lib.SignCancelAllOrders.restype = _SignedTxResponse
        lib.CreateAuthToken.argtypes = [c_ll, c_int, c_ll]
        lib.CreateAuthToken.restype = _StrOrErr
        lib.CheckClient.argtypes = [c_int, c_ll]
        lib.CheckClient.restype = ctypes.c_void_p
        lib.GenerateAPIKey.argtypes = []
        lib.GenerateAPIKey.restype = _ApiKeyResponse
        lib.Free.argtypes = [ctypes.c_void_p]
        lib.Free.restype = None
        _lib = lib
    return _lib


def _take(ptr):
    """The C string at `ptr`, freed with the library's own Free."""
    if not ptr:
        return None
    try:
        return ctypes.cast(ptr, ctypes.c_char_p).value.decode("utf-8")
    finally:
        _library().Free(ptr)


@dataclass(frozen=True)
class SignedTx:
    tx_type: int
    tx_info: dict    # the JSON object sendtx takes, signature included
    tx_hash: str     # hex of the 40-byte hash that was signed


def _signed(response):
    err = _take(response.err)
    info = _take(response.txInfo)
    tx_hash = _take(response.txHash)
    _take(response.messageToSign)
    if err:
        raise LighterSignError(err)
    return SignedTx(response.txType, json.loads(info), tx_hash)


def generate_api_key():
    """A new (private, public) ECDSA key pair, as the library makes them.
    For tests: registering one with an account takes the L1 wallet."""
    r = _library().GenerateAPIKey()
    private, public, err = _take(r.privateKey), _take(r.publicKey), _take(r.err)
    if err:
        raise LighterSignError(err)
    return private, public


class LighterSigner:
    def __init__(self, private_key, api_key_index, account_index, *, url=MAINNET_URL,
                 chain_id=MAINNET_CHAIN_ID):
        self.api_key_index = api_key_index
        self.account_index = account_index
        key = private_key[2:] if private_key.startswith("0x") else private_key
        err = _take(_library().CreateClient(url.encode(), key.encode(), chain_id, api_key_index, account_index))
        if err:
            raise LighterSignError(f"signer rejected the key: {err}")
        _current[(api_key_index, account_index)] = self

    def _usable(self):
        if _current.get((self.api_key_index, self.account_index)) is not self:
            raise LighterSignError(f"a newer LighterSigner for key {self.api_key_index} on account "
                                   f"{self.account_index} replaced this one: it would sign with that key")

    def check_registered(self):
        """None if the key is the one Lighter has registered for this key
        index and account, otherwise the library's reason. Unlike signing,
        this makes the library itself query Lighter over the network (a
        read-only request): for check_lighter_key.py, not the trading path."""
        self._usable()
        return _take(_library().CheckClient(self.api_key_index, self.account_index))

    def _common(self, nonce):
        self._usable()
        if nonce < 0:
            raise ValueError("pass the nonce explicitly (a negative one makes the library fetch it)")
        return (0, nonce, self.api_key_index, self.account_index)  # skip_nonce off

    def create_order(self, *, market_index, client_order_index, base_amount, price, is_ask,
                     time_in_force, order_expiry_ms, nonce, reduce_only=False):
        """A limit order. base_amount and price are integers in the market's
        size and price decimals; order_expiry_ms is absolute unix ms (0 for IOC)."""
        return _signed(_library().SignCreateOrder(
            market_index, client_order_index, base_amount, price, int(is_ask), ORDER_TYPE_LIMIT,
            time_in_force, int(reduce_only), NIL_TRIGGER_PRICE, order_expiry_ms,
            0, 0, 0,    # no integrator, no integrator fees
            0, 0,       # self-trade behaviour: Lighter's defaults
            *self._common(nonce)))

    def cancel_order(self, *, market_index, order_index, nonce):
        """Cancel by the exchange's order index, or by our nonzero client order index."""
        return _signed(_library().SignCancelOrder(market_index, order_index, *self._common(nonce)))

    def cancel_all(self, *, time_in_force, time_ms, nonce, market_index=ALL_MARKETS):
        """CANCEL_ALL_NOW (time 0), CANCEL_ALL_SCHEDULED at time_ms (the dead
        man's switch, 4 min to 15 days ahead), or CANCEL_ALL_ABORT."""
        return _signed(_library().SignCancelAllOrders(time_in_force, time_ms, market_index,
                                                      *self._common(nonce)))

    def auth_token(self, deadline_s):
        """A token for authenticated channels and requests, valid until
        deadline_s (unix seconds, at most 8 hours ahead)."""
        self._usable()
        r = _library().CreateAuthToken(deadline_s, self.api_key_index, self.account_index)
        token, err = _take(r.str), _take(r.err)
        if err:
            raise LighterSignError(err)
        return token
