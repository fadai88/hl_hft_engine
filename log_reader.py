import json
import sys
import time
from queue import Queue
from typing import Optional

import state_machine

POLL_INTERVAL = 0.01  # seconds to wait when there is no new data yet

class HandoverDone:
    """Put on the queue once the state machine reports its shutdown complete:
    every order final, or out of cancel attempts (StateMachine.shutdown_complete).
    The queue is first-in first-out, so when the network thread takes this
    off, it has already taken every action decided before. It isn't an
    action: whoever drains the queue must recognise it and stop there.

    all_final tells the network thread whether any order may still be open,
    which decides whether the dead man's switch may be cleared.
    """

    def __init__(self, all_final):
        self.all_final = all_final


def follow_log(path, follow=True, q: Optional[Queue] = None):
    """Feed every event in a session log to a StateMachine.

    follow=True (live): wait for the file to appear and for new lines as the
    writer appends them, and return after session_end.
    follow=False (replay): the file is finished, so end of file also ends the
    session. This covers sessions that crashed before writing session_end.
    Live and replay share this one loop, so a replay exercises the same code.
    """
    while True:
        try:
            f = open(path, "r", encoding="utf-8")
            break
        except FileNotFoundError:
            if not follow:
                raise  # in replay the file must already exist
            time.sleep(POLL_INTERVAL)

    sm = state_machine.StateMachine()
    pending = ""  # start of a line the writer hasn't finished yet
    handover_sent = False

    with f:
        while True:
            chunk = f.readline()
            if not chunk:
                if not follow:
                    if pending:
                        # A crash cut the last line short: it can never complete.
                        print(f"replay: ignoring incomplete last line: {pending!r}", file=sys.stderr)
                    return
                # No new data yet.
                time.sleep(POLL_INTERVAL)
                continue

            pending += chunk
            if not pending.endswith("\n"):
                # We caught the writer halfway through a line: wait for the rest.
                continue

            line, pending = pending, ""
            event = json.loads(line)
            for decision in sm.update(event):
                if q is not None:
                    # .get: logs from before 12-06 have no mono_ns.
                    q.put((event["ts"], event.get("mono_ns"), decision))  # live: the network thread carries it out
                else:
                    print(event["ts"], decision)  # replay: no network thread
            if q is not None and not handover_sent and sm.shutdown_complete():
                q.put(HandoverDone(all_final=sm.all_orders_final()))
                handover_sent = True
            if event["event"] == "session_end":
                return
