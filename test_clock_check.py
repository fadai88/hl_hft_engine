# Tests for clock_check: our clock against Hyperliquid's, from its l2Book
# answer's time.
#
# Usage: python3 test_clock_check.py
import sys

import clock_check as cc

failures = 0


def check(name, condition, detail=""):
    global failures
    if not condition:
        failures += 1
    print(f"{'ok  ' if condition else 'FAIL'}  {name}" + ("" if condition else f": {detail}"))


SERVER_MS = 1_798_554_313_000
answer = {"coin": "BTC", "time": SERVER_MS, "levels": [[], []]}
at = lambda ms: (SERVER_MS + ms) * 1_000_000  # our clock, ms after the server's  # noqa: E731

check("measure: our clock minus the server's, in ms", cc.measure(at(420), answer) == 420)
check("a right clock (only the delay, ~400 ms): fine", cc.verdict(cc.measure(at(420), answer)) is None)
check("just inside the bound: fine", cc.verdict(cc.MAX_AHEAD_MS) is None)
problem = cc.verdict(cc.measure(at(2600), answer))
check("2.6 s ahead (today's WSL clock): refused, saying so", problem is not None and "ahead" in problem
      and "2.6" in problem, problem)
check("5.8 s ahead (12-13's): refused", cc.verdict(5800) is not None)
problem = cc.verdict(cc.measure(at(-1500), answer))
check("1.5 s behind: refused, saying so", problem is not None and "behind" in problem, problem)
check("a little behind (within the bound): fine", cc.verdict(-800) is None)
check("no time in the answer: refused", cc.measure(at(0), {"levels": []}) is None
      and cc.verdict(None) is not None)
check("the request is Hyperliquid's l2Book", cc.REQUEST == {"type": "l2Book", "coin": "BTC"})

print("PASS: all clock cases" if failures == 0 else f"FAIL: {failures} cases")
sys.exit(1 if failures else 0)
