# Session settings: which network, whether orders are really sent, and the
# API wallet that signs them.
#
# Read from the environment, then from a .env file in this folder for names
# the environment doesn't set. .env is in .gitignore: the key must never be
# committed (the repository is public). See .env.example for the names.
import os
from dataclasses import dataclass, field
from typing import Optional

from eth_keys import keys

import hl_sign

NETWORKS = {
    "testnet": "api.hyperliquid-testnet.xyz",
    "mainnet": "api.hyperliquid.xyz",
}

# What the state machine runs. "test" places one far-away order and cancels it
# (steps 5-9); "mm" quotes both sides with inventory skew (step 10). Logged in
# session_config, and the state machine reads it from there, so a replay runs
# the strategy its session ran.
STRATEGIES = ("test", "mm", "lighter_test", "lighter_mm")
# Strategies that trade on Lighter: they need its feed and key.
LIGHTER_STRATEGIES = ("lighter_test", "lighter_mm")
DEFAULT_SESSION_SECONDS = 30
MAX_SESSION_SECONDS = 24 * 3600


class ConfigError(Exception):
    """The settings are missing, malformed or unsafe: the session must not start."""


# Lighter API key indexes 0-3 belong to Lighter's own apps, 255 means "all
# keys" in queries: ours must be one of 4-254.
LIGHTER_KEY_INDEXES = range(4, 255)


@dataclass(frozen=True)
class LighterCredentials:
    account_index: int
    api_key_index: int
    # The API key's private key: never logged, printed or part of repr().
    private_key: str = field(repr=False)


@dataclass(frozen=True)
class Settings:
    network: str
    host: str
    is_mainnet: bool
    dry_run: bool
    dry_run_reason: Optional[str]   # why orders aren't sent, if they aren't
    api_wallet: object              # eth_account LocalAccount, or None in a dry run
    account_address: Optional[str]  # main account: the one whose orders we follow
    strategy: str = "test"
    session_seconds: int = DEFAULT_SESSION_SECONDS
    lighter_feed: bool = False  # also follow Lighter's BTC book (market data only)
    lighter: Optional[LighterCredentials] = None

    def loggable(self):
        """Everything safe to write to the log. The key is never part of it."""
        return {
            "network": self.network,
            "host": self.host,
            "dry_run": self.dry_run,
            "dry_run_reason": self.dry_run_reason,
            "api_wallet_address": self.api_wallet.address if self.api_wallet else None,
            "account_address": self.account_address,
            "strategy": self.strategy,
            "session_seconds": self.session_seconds,
            "lighter_feed": self.lighter_feed,
            "lighter_account_index": self.lighter.account_index if self.lighter else None,
            "lighter_api_key_index": self.lighter.api_key_index if self.lighter else None,
        }


def read_env_file(path):
    """KEY=VALUE lines; blank lines and # comments ignored; optional quotes."""
    values = {}
    if not os.path.exists(path):
        return values
    with open(path, "r", encoding="utf-8") as f:
        for number, line in enumerate(f, 1):
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            if "=" not in line:
                # Don't echo the line: it might be a key pasted without a name.
                raise ConfigError(f"{path} line {number}: expected NAME=VALUE")
            name, value = line.split("=", 1)
            value = value.strip()
            if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
                value = value[1:-1]
            values[name.strip()] = value
    return values


def load_settings(env_path=".env"):
    file_values = read_env_file(env_path)

    def get(name):
        value = os.environ.get(name, file_values.get(name, ""))
        return value.strip() or None

    network = (get("HL_NETWORK") or "testnet").lower()
    if network not in NETWORKS:
        raise ConfigError(f"HL_NETWORK must be one of {sorted(NETWORKS)}, not {network!r}")
    is_mainnet = network == "mainnet"

    account_address = get("HL_ACCOUNT_ADDRESS")
    if account_address is not None and not (account_address.startswith("0x") and len(account_address) == 42):
        raise ConfigError("HL_ACCOUNT_ADDRESS must be a 0x-prefixed 40-hex-digit address")

    key = get("HL_API_PRIVATE_KEY")
    api_wallet = None
    if key is not None:
        try:
            api_wallet = hl_sign.load_account(key)
        except Exception:
            # Never include the key, or the library's message about it, in an error.
            raise ConfigError("HL_API_PRIVATE_KEY is not a valid private key") from None

    strategy = (get("HL_STRATEGY") or "test").lower()
    if strategy not in STRATEGIES:
        raise ConfigError(f"HL_STRATEGY must be one of {list(STRATEGIES)}, not {strategy!r}")
    seconds_text = get("HL_SESSION_SECONDS") or str(DEFAULT_SESSION_SECONDS)
    if not seconds_text.isdigit() or not 1 <= int(seconds_text) <= MAX_SESSION_SECONDS:
        raise ConfigError(f"HL_SESSION_SECONDS must be a whole number from 1 to {MAX_SESSION_SECONDS}")
    session_seconds = int(seconds_text)
    lighter_feed = (get("LIGHTER_FEED") or "") in ("1", "true", "yes")
    lighter = load_lighter(get)

    if get("HL_DRY_RUN") in ("1", "true", "yes"):
        dry_run_reason = "HL_DRY_RUN"
    elif api_wallet is None:
        dry_run_reason = "no_api_key"
    else:
        dry_run_reason = None
    dry_run = dry_run_reason is not None

    if not dry_run:
        if account_address is None:
            # The API wallet only signs; orders and fills belong to the main
            # account, and without its address we can't follow them.
            raise ConfigError("HL_ACCOUNT_ADDRESS (the main account) is required to send orders")
        if is_mainnet and get("HL_ALLOW_MAINNET") != "1":
            raise ConfigError(
                "sending orders on mainnet needs HL_ALLOW_MAINNET=1. Setting it means you "
                "accept that if the process is killed hard (kill -9, power loss), resting "
                "orders stay open unless the exchange's dead man's switch is available, "
                "which needs $1M of traded volume")

    if strategy in LIGHTER_STRATEGIES and (not lighter_feed or lighter is None):
        raise ConfigError(f"HL_STRATEGY={strategy} trades on Lighter: it needs LIGHTER_FEED=1 and the "
                          f"Lighter key (LIGHTER_ACCOUNT_INDEX, LIGHTER_API_KEY_INDEX, LIGHTER_API_PRIVATE_KEY)")

    return Settings(network=network, host=NETWORKS[network], is_mainnet=is_mainnet,
                    dry_run=dry_run, dry_run_reason=dry_run_reason,
                    api_wallet=api_wallet if not dry_run else None,
                    account_address=account_address, strategy=strategy,
                    session_seconds=session_seconds, lighter_feed=lighter_feed, lighter=lighter)


def load_lighter(get):
    """LIGHTER_ACCOUNT_INDEX, LIGHTER_API_KEY_INDEX and LIGHTER_API_PRIVATE_KEY:
    all three or none."""
    names = ("LIGHTER_ACCOUNT_INDEX", "LIGHTER_API_KEY_INDEX", "LIGHTER_API_PRIVATE_KEY")
    values = [get(name) for name in names]
    if all(v is None for v in values):
        return None
    if any(v is None for v in values):
        missing = [n for n, v in zip(names, values) if v is None]
        raise ConfigError(f"Lighter needs all of {', '.join(names)}; missing {', '.join(missing)}")
    account_text, index_text, key = values
    if not account_text.isdigit():
        raise ConfigError("LIGHTER_ACCOUNT_INDEX must be a whole number")
    if not index_text.isdigit() or int(index_text) not in LIGHTER_KEY_INDEXES:
        raise ConfigError("LIGHTER_API_KEY_INDEX must be from 4 to 254 (0-3 are Lighter's own)")
    hex_key = key[2:] if key.startswith("0x") else key
    try:
        keys.PrivateKey(bytes.fromhex(hex_key))
    except Exception:
        # Never include the key, or the library's message about it, in an error.
        raise ConfigError("LIGHTER_API_PRIVATE_KEY is not a valid 32-byte hex private key") from None
    return LighterCredentials(account_index=int(account_text), api_key_index=int(index_text),
                              private_key=hex_key)
