# Tests for hl_rules: Hyperliquid's perp price and size precision.
#
# Usage: python3 test_hl_rules.py
import sys
from decimal import Decimal as D

import hl_rules

failures = 0


def check(name, got, expected):
    global failures
    ok = got == expected
    if not ok:
        failures += 1
    print(f"{'ok  ' if ok else 'FAIL'}  {name}: {got}" + ("" if ok else f" (expected {expected})"))


# BTC (szDecimals 5): 6 - 5 = 1 decimal allowed, but at ~49k the 5
# significant figures leave none: whole dollars.
check("BTC bid rounds down to the dollar", hl_rules.bid_price(D("49310.73"), 5), D("49310"))
check("BTC ask rounds up to the dollar", hl_rules.ask_price(D("49310.23"), 5), D("49311"))
check("BTC whole price unchanged", hl_rules.bid_price(D("49310"), 5), D("49310"))
check("BTC above 100k: whole numbers always allowed", hl_rules.bid_price(D("123456.7"), 5), D("123456"))
check("BTC tick at 49k", hl_rules.tick(D("49310"), 5), D("1"))
# A coin around $1 with szDecimals 0: 6 decimals allowed, 5 sig figs -> 4.
check("1.234567 szDec 0 bid", hl_rules.bid_price(D("1.234567"), 0), D("1.2345"))
check("1.234567 szDec 0 ask", hl_rules.ask_price(D("1.234567"), 0), D("1.2346"))
# A cheap coin: decimals limited by 6 - szDecimals before sig figs.
check("0.0012345678 szDec 2: 4 decimals", hl_rules.bid_price(D("0.0012345678"), 2), D("0.0012"))
check("0.0012345678 szDec 0: 6 decimals", hl_rules.ask_price(D("0.0012345678"), 0), D("0.001235"))
# ETH-like: szDecimals 4, 2 decimals allowed; at 3,456 sig figs allow 1.
check("ETH 3456.78 bid", hl_rules.bid_price(D("3456.78"), 4), D("3456.7"))
check("ETH 345.678 ask (2 decimals)", hl_rules.ask_price(D("345.678"), 4), D("345.68"))
# Rounding up across a power of ten re-checks the precision.
check("9.99999 szDec 0 ask -> 10", hl_rules.ask_price(D("9.99999"), 0), D("10.000"))
check("valid price recognised", hl_rules.is_valid_price(D("49310"), 5), True)
check("invalid price recognised", hl_rules.is_valid_price(D("49310.5"), 5), False)
# Sizes: down to the lot.
check("BTC size to 5 decimals, down", hl_rules.round_size(D("0.000349"), 5), D("0.00034"))
check("size already on the lot", hl_rules.round_size(D("0.0003"), 5), D("0.00030"))
for bad in (D("0"), D("-1"), D("0.0000001")):  # the last rounds down to 0
    try:
        hl_rules.bid_price(bad, 5)
        check(f"{bad} rejected", "accepted", "ValueError")
    except ValueError:
        check(f"{bad} rejected", "ValueError", "ValueError")

print("PASS: all rule cases" if failures == 0 else f"FAIL: {failures} cases")
sys.exit(1 if failures else 0)
