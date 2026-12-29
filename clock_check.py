# Is this machine's clock right? Checked once at startup, on the network
# thread, before any book is subscribed, so it can't change a decision (and
# replay of older sessions stays as it was).
#
# Why it matters: both exchanges' time limits are computed from our clock.
# A Hyperliquid order must arrive within 5 s of the time we sign into it
# (hl_exchange.PLACE_EXPIRES_AFTER_MS): a clock 5 s slow and every order is
# rejected as expired. A Lighter order's expiry must be at least 5 minutes
# ahead, and an auth token at most 8 hours ahead, by Lighter's clock. Under
# WSL the clock drifts: the logs show it between 0 and about 5.6 s fast.
#
# How: Hyperliquid's l2Book answer carries the server's time (ms). Our
# clock when the answer is complete, minus that, is the offset plus the
# time it took to reach us (about 350-500 ms with a right clock, measured).
# Beyond the bounds, a session that sends orders doesn't start; a dry run
# only warns.
REQUEST = {"type": "l2Book", "coin": "BTC"}
MAX_AHEAD_MS = 1500    # our clock minus the server's, delay included: ~1.1 s fast
MAX_BEHIND_MS = -1000  # ~1.3 s slow


def measure(local_ns, response):
    """Our clock minus the server's when the answer arrived, in ms (delay
    included), or None if the answer has no time."""
    server_ms = response.get("time") if isinstance(response, dict) else None
    if not isinstance(server_ms, int):
        return None
    return local_ns / 1_000_000 - server_ms


def verdict(difference_ms):
    """None if the clock is fine, otherwise what's wrong."""
    if difference_ms is None:
        return "no server time to compare with"
    if difference_ms > MAX_AHEAD_MS:
        return f"this clock is about {difference_ms / 1000:.1f} s ahead of Hyperliquid's (delay included)"
    if difference_ms < MAX_BEHIND_MS:
        return f"this clock is about {-difference_ms / 1000:.1f} s behind Hyperliquid's"
    return None


FIX = ("Fix the clock first: in WSL run `sudo hwclock -s`, or `wsl --shutdown` from Windows and "
       "reopen it")
