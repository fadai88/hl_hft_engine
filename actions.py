from dataclasses import dataclass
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