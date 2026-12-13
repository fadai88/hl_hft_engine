from dataclasses import dataclass, asdict
from decimal import Decimal

@dataclass(frozen=True)
class Place:
    coin: str
    is_buy: bool
    price: Decimal
    size: Decimal
    cloid: str  # "0x" + 32 hex digits, the format Hyperliquid expects

@dataclass(frozen=True)
class Cancel:
    coin: str
    cloid: str


def to_dict(action):
    """The logged form of an action: its kind plus every field, with Decimals
    as strings (JSON has no Decimal type). Both the network thread, which logs
    actions, and check_replay.py, which compares replayed actions with the
    logged ones, use this one function, so the two sides can't drift apart."""
    fields = {k: str(v) if isinstance(v, Decimal) else v
              for k, v in asdict(action).items()}
    return {"kind": type(action).__name__, **fields}
