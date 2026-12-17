# The exchange-side dead man's switch: Hyperliquid's scheduleCancel.
#
# While the session is healthy, the network thread keeps a scheduled
# cancel-all HORIZON_MS in the future, renewing it every RENEW_S. If the
# process dies without a shutdown (kill -9, power loss, a second Ctrl+C
# during the handover), the renewals stop and the exchange cancels every
# open order within HORIZON_MS. A clean shutdown that left no order open
# clears it.
#
# It's infrastructure, like answering pings: the network thread runs it and
# logs it, the state machine never decides it. If the switch fires during a
# session, the cancels arrive as orderUpdates ("scheduledCancel") like any
# others.
#
# Exchange rules: the time must be at least 5 s ahead; each time it fires
# counts towards a limit of 10 per day (reset at 00:00 UTC). Setting and
# renewing don't count. It cancels orders; it does NOT close positions.
#
# Not every account may use it: the exchange refuses it until the account
# has traded enough volume ($1,000,000 when this was written). That refusal
# makes the switch "unavailable": logged once, and the session carries on
# without it (the user's decision, 2026-12-17). A hard kill can then leave a
# resting order open. Every session tries again, so the switch is used as
# soon as the account qualifies. Any other refusal, or no reply, still ends
# the session.
import json
import time

import logger

HORIZON_MS = 60_000     # how far ahead the cancel is scheduled
RENEW_S = 20            # renew this often: two renewals can fail before it fires
REPLY_TIMEOUT_S = 5     # a set the exchange hasn't confirmed by then is a failure

# The start of the exchange's refusal for accounts without enough volume, e.g.
# "Cannot set scheduled cancel time until enough volume traded. Required:
# $1000000. Traded: $0."
VOLUME_REFUSAL = "Cannot set scheduled cancel time until enough volume traded"


class DeadMansSwitchError(Exception):
    """The switch couldn't be set or renewed: trading without it isn't allowed."""


class DeadMansSwitch:
    def __init__(self, sender):
        self.sender = sender
        self.enabled = not sender.settings.dry_run  # nothing to protect in a dry run
        self.pending = {}         # post id -> (what, sent at monotonic, time_ms)
        self.last_set = None      # monotonic time of the last set
        self.armed_until = None   # time_ms the exchange last confirmed
        self.failure = None       # why a request failed, if one did
        self.unavailable = None   # the exchange's reason, if this account can't use it
        self.cleared = False

    def _send(self, what, time_ms):
        post_id = self.sender.send_schedule_cancel(time_ms)
        self.pending[post_id] = (what, time.monotonic(), time_ms)
        return post_id

    def arm(self):
        """Set (or renew) the scheduled cancel HORIZON_MS from now."""
        if not self.enabled:
            return
        self._send("set", time.time_ns() // 1_000_000 + HORIZON_MS)
        self.last_set = time.monotonic()

    def tick(self):
        """Called between reads while the session runs: renew when due, and
        end the session if a request failed or wasn't confirmed in time."""
        if not self.enabled:
            return
        if self.failure is not None:
            raise DeadMansSwitchError(self.failure)
        if self.unavailable is not None:
            return  # nothing to renew
        now = time.monotonic()
        for post_id, (what, sent_at, _) in self.pending.items():
            if now - sent_at > REPLY_TIMEOUT_S:
                logger.log("dead_mans_switch_no_reply", post_id=post_id, what=what, timeout=REPLY_TIMEOUT_S)
                raise DeadMansSwitchError(f"no reply to scheduleCancel {what} within {REPLY_TIMEOUT_S} s")
        if self.last_set is not None and now - self.last_set >= RENEW_S:
            self.arm()

    def on_message(self, text):
        """ws_receive's on_message: pick out the replies to our own requests."""
        if not self.pending or '"channel":"post"' not in text:
            return  # cheap filter: most messages are book updates
        message = json.loads(text)
        data = message.get("data", {})
        entry = self.pending.pop(data.get("id"), None)
        if entry is None:
            return  # a reply to an order, not to us
        what, sent_at, time_ms = entry
        response = data.get("response", {})
        payload = response.get("payload")
        ok = (response.get("type") == "action" and isinstance(payload, dict)
              and payload.get("status") == "ok")
        reply_ms = round((time.monotonic() - sent_at) * 1000)
        if ok:
            if what == "set":
                self.armed_until = time_ms
                logger.log("dead_mans_switch_armed", until=time_ms, reply_ms=reply_ms)
            else:
                self.cleared = True
                self.armed_until = None
                logger.log("dead_mans_switch_cleared", reply_ms=reply_ms)
        else:
            why = str(payload.get("response") if isinstance(payload, dict) else payload)
            if what == "set" and why.startswith(VOLUME_REFUSAL):
                self.unavailable = why
                self.last_set = None  # stop renewing
                logger.log("dead_mans_switch_unavailable", reason=why, reply_ms=reply_ms)
                return
            self.failure = f"scheduleCancel {what} rejected: {why}"
            logger.log("dead_mans_switch_rejected", what=what, reason=why, reply_ms=reply_ms)

    def may_be_armed(self):
        """True if the exchange may hold a scheduled cancel from this session:
        a set was confirmed, or one is still waiting for its reply."""
        return self.armed_until is not None or any(what == "set" for what, _, _ in self.pending.values())

    def clear(self):
        """Send the clear. Returns a function for ws_receive's on_idle that
        stops receiving once the exchange has answered this clear (whatever
        happened to earlier requests)."""
        post_id = self._send("clear", None)
        return lambda: post_id not in self.pending
