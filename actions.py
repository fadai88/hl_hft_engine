from dataclasses import dataclass
from decimal import Decimal

@dataclass(frozen=True)
class Place:
    coin: str
    is_buy: bool
    price: Decimal
    size: Decimal
    cloid: int

@dataclass(frozen=True)
class Cancel:
    coin: str
    cloid: int