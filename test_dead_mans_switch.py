# Tests for dead_mans_switch.DeadMansSwitch with a fake sender and a fake
# clock: arming, renewing, the replies (including the real volume refusal
# testnet sent), timeouts and clearing.
#
# Usage: python3 test_dead_mans_switch.py
import json
import os
import sys
import tempfile
from types import SimpleNamespace

import dead_mans_switch as dms
import logger

failures = 0


class FakeClock:
    def __init__(self):
        self.now = 1000.0
    def monotonic(self):
        return self.now
    def time_ns(self):
        return int(1_797_000_000_000_000_000 + self.now * 1e9)


class FakeSender:
    def __init__(self, dry_run=False):
        self.settings = SimpleNamespace(dry_run=dry_run)
        self.sent = []  # (post_id, time_ms)
    def send_schedule_cancel(self, time_ms):
        post_id = len(self.sent) + 1
        self.sent.append((post_id, time_ms))
        return post_id


def reply(post_id, status="ok", response=None):
    inner = {"status": status, "response": response if response is not None else {"type": "default"}}
    return json.dumps({"channel": "post", "data": {"id": post_id, "response": {"type": "action", "payload": inner}}},
                      separators=(",", ":"))  # compact, like the exchange


def check(name, condition, detail=""):
    global failures
    if not condition:
        failures += 1
    print(f"{'ok  ' if condition else 'FAIL'}  {name}" + ("" if condition else f": {detail}"))


def raises(fn):
    try:
        fn()
        return False
    except dms.DeadMansSwitchError:
        return True


def new_switch(dry_run=False):
    clock = FakeClock()
    dms.time = clock
    sender = FakeSender(dry_run)
    return dms.DeadMansSwitch(sender), sender, clock


log_dir = tempfile.mkdtemp()
logger.open_log(os.path.join(log_dir, "test.jsonl"))

# Arming and confirmation.
sw, sender, clock = new_switch()
sw.arm()
check("arm sends one set, 60 s ahead", len(sender.sent) == 1 and sender.sent[0][1] == clock.time_ns() // 1_000_000 + 60_000,
      sender.sent)
check("may be armed while the set is in flight", sw.may_be_armed())
sw.on_message(reply(1))
check("confirmed: armed_until set", sw.armed_until == sender.sent[0][1])

# Renewal.
clock.now += 19.9; sw.tick()
check("no renewal before 20 s", len(sender.sent) == 1)
clock.now += 0.1; sw.tick()
check("renewal at 20 s", len(sender.sent) == 2)
sw.on_message(reply(2))
check("renewal confirmed moves armed_until", sw.armed_until == sender.sent[1][1])

# Other messages are ignored.
sw.on_message('{"channel":"l2Book","data":{}}')
sw.on_message(reply(99))
check("book updates and other replies are ignored", sw.failure is None and sw.unavailable is None)

# No reply in time ends the session.
sw, sender, clock = new_switch()
sw.arm()
clock.now += 5.0; sw.tick()
check("no failure at exactly 5 s", sw.failure is None)
clock.now += 0.1
check("no reply after 5 s: raises", raises(sw.tick))

# A refusal other than volume ends the session.
sw, sender, clock = new_switch()
sw.arm()
sw.on_message(reply(1, "err", "Invalid nonce: duplicate nonce"))
check("other refusal: raises", raises(sw.tick))

# The volume refusal (exact text from testnet): unavailable, the session goes on.
sw, sender, clock = new_switch()
sw.arm()
sw.on_message(reply(1, "err", "Cannot set scheduled cancel time until enough volume traded. "
                              "Required: $1000000. Traded: $0."))
check("volume refusal: no failure", sw.failure is None and sw.unavailable is not None)
check("volume refusal: tick doesn't raise", not raises(sw.tick))
clock.now += 60; sw.tick()
check("volume refusal: no renewals afterwards", len(sender.sent) == 1)
check("volume refusal: nothing to clear", not sw.may_be_armed())

# Clearing.
sw, sender, clock = new_switch()
sw.arm(); sw.on_message(reply(1))
answered = sw.clear()
check("clear sends a request without a time", sender.sent[-1][1] is None)
check("clear: not answered yet", not answered())
sw.on_message(reply(2))
check("clear: answered and cleared", answered() and sw.cleared and sw.armed_until is None)

sw, sender, clock = new_switch()
sw.arm(); sw.on_message(reply(1))
answered = sw.clear()
sw.on_message(reply(2, "err", "something went wrong"))
check("clear refused: answered, not cleared", answered() and not sw.cleared)

# Dry run: the switch does nothing at all.
sw, sender, clock = new_switch(dry_run=True)
sw.arm(); clock.now += 100; sw.tick()
check("dry run: nothing sent", sender.sent == [] and not sw.may_be_armed())

logger.close_log()
print("PASS: all dead man's switch cases" if failures == 0 else f"FAIL: {failures} cases")
sys.exit(1 if failures else 0)
