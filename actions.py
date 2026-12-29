from dataclasses import dataclass, asdict
from decimal import Decimal

@dataclass(frozen=True)
class Place:
    coin: str
    is_buy: bool
    price: Decimal
    size: Decimal
    cloid: str  # "0x" + 32 hex digits, the format Hyperliquid expects
    # Post-only (Hyperliquid's "Alo", add liquidity only): the exchange
    # rejects the order instead of letting it cross the book and pay the
    # taker fee. Off for the test strategy's far-away order.
    post_only: bool = False

@dataclass(frozen=True)
class Cancel:
    coin: str
    cloid: str


# Lighter (step 12): the market by id, the order by our client order index
# (1 .. 2^48 - 1). Prices and sizes as decimals, on the market's grid; the
# sender turns them into Lighter's integer units.
@dataclass(frozen=True)
class LighterPlace:
    market_id: int
    is_buy: bool
    price: Decimal
    size: Decimal
    client_order_index: int
    post_only: bool = True

@dataclass(frozen=True)
class LighterCancel:
    market_id: int
    client_order_index: int


def to_dict(action):
    """The logged form of an action: its kind plus every field, with Decimals
    as strings (JSON has no Decimal type). Both the network thread, which logs
    actions, and check_replay.py, which compares replayed actions with the
    logged ones, use this one function, so the two sides can't drift apart."""
    fields = {k: str(v) if isinstance(v, Decimal) else v
              for k, v in asdict(action).items()}
    # Only logged when set, so actions logged before the field existed still
    # compare equal in replay.
    if fields.get("post_only") is False:
        del fields["post_only"]
    return {"kind": type(action).__name__, **fields}
