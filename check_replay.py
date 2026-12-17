# Step 5 check: replay a session log and compare the actions the state machine
# decides now with the actions the live run logged. They must match exactly,
# in order. Run it after every live session, and on old logs after every
# change to the strategy.
#
# Usage: python3 check_replay.py logs/session_<...>.jsonl [more logs...]
# Exit code: 0 if no file failed (skips don't count), 1 otherwise.
#
# Only logs from before the current format (no session_start, no
# shutdown_requested) are skipped. Every newer log is compared, even if it has
# no action lines: "0 logged, 2 replayed" is exactly the kind of broken
# session this check exists to catch.
import contextlib
import io
import json
import queue
import sys

import actions
import log_reader

# Fields of an "action" line that say when the line was written, not what was
# decided. Everything else is compared, so a field added to actions later is
# checked automatically instead of silently ignored.
NOT_COMPARED = {"ts", "mono_ns", "event", "trigger_mono_ns"}

# Events that explain why a log can legitimately be missing actions. If a
# check fails, the message names them, so the strategy isn't blamed for it.
INCIDENT_EVENTS = {
    "reader_dead": "the reader thread crashed during the session",
    "reader_dead_at_handover": "the reader thread was dead at shutdown",
    "reader_handover_timeout": "the reader hadn't caught up when shutdown timed out",
}


def read_events(path):
    """Every complete event in the log, in file order."""
    events = []
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            if not line.endswith("\n"):
                break  # a crash cut the last line short; log_reader skips it too
            events.append(json.loads(line))
    return events


def is_old_format(events):
    """True for logs from before session_start existed. Logs written between
    the shutdown handover and session_start have shutdown_requested instead
    (unless they crashed before it), so they count as current too."""
    kinds = {e["event"] for e in events}
    return "session_start" not in kinds and "shutdown_requested" not in kinds


def logged_actions(events):
    """Every action the live run logged, in file order, without NOT_COMPARED."""
    return [{k: v for k, v in e.items() if k not in NOT_COMPARED}
            for e in events if e["event"] == "action"]


def incidents(events):
    """Why this log may be missing actions, as readable notes."""
    kinds = {e["event"] for e in events}
    notes = [why for kind, why in INCIDENT_EVENTS.items() if kind in kinds]
    if "session_end" not in kinds:
        notes.append("the log has no session_end: the process ended abruptly")
    return notes


def replayed_actions(path):
    """Every action the state machine decides when it reads the log again, in
    the same shape as logged_actions(). Uses the same follow_log as a live
    run, with a queue standing in for the network thread."""
    q = queue.Queue()
    # The state machine prints a line per book update; only the verdict matters here.
    with contextlib.redirect_stdout(io.StringIO()):
        log_reader.follow_log(path, follow=False, q=q)

    result = []
    while True:
        try:
            item = q.get_nowait()
        except queue.Empty:
            break
        if isinstance(item, log_reader.HandoverDone):
            continue  # the shutdown marker, not an action
        trigger_ts, _trigger_mono_ns, action = item
        result.append({**actions.to_dict(action), "trigger_ts": trigger_ts})
    return result


def compare(logged, replayed):
    """None if the lists match, otherwise a description of the first difference."""
    for i, (a, b) in enumerate(zip(logged, replayed)):
        if a != b:
            diffs = [f"{k}: logged {a.get(k, '<missing>')!r}, replayed {b.get(k, '<missing>')!r}"
                     for k in sorted(a.keys() | b.keys()) if a.get(k) != b.get(k)]
            return f"action {i} differs: " + "; ".join(diffs)
    if len(logged) != len(replayed):
        n = min(len(logged), len(replayed))
        if len(logged) > len(replayed):
            return (f"{len(logged)} logged, {len(replayed)} replayed: "
                    f"replay is missing action {n}: {logged[n]}")
        return (f"{len(logged)} logged, {len(replayed)} replayed: "
                f"replay has an extra action {n}: {replayed[n]}")
    return None


def check(path):
    """Returns "PASS", "FAIL" or "SKIP", after printing the result for path."""
    events = read_events(path)
    if is_old_format(events):
        # Written before the current log format: action lines are missing or
        # use the old integer order ids, so there's nothing valid to compare.
        print(f"SKIP {path}: log from before session_start (old format)")
        return "SKIP"
    logged = logged_actions(events)
    difference = compare(logged, replayed_actions(path))
    if difference is None:
        print(f"PASS {path}: {len(logged)} actions match")
        return "PASS"
    print(f"FAIL {path}: {difference}")
    for note in incidents(events):
        print(f"     note: {note}")
    return "FAIL"


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("usage: python3 check_replay.py LOG [LOG...]", file=sys.stderr)
        sys.exit(2)
    results = [check(path) for path in sys.argv[1:]]
    sys.exit(1 if "FAIL" in results else 0)
