# Step 5 check: replay a session log and compare the actions the state machine
# decides now with the actions the live run logged. They must match exactly,
# in order. Run it after every live session, and on old logs after every
# change to the strategy.
#
# Usage: python3 check_replay.py logs/session_<...>.jsonl [more logs...]
# Exit code: 0 if no file failed (skips don't count), 1 otherwise.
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


def logged_actions(path):
    """Every action the live run logged, in file order, without NOT_COMPARED."""
    result = []
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            if not line.endswith("\n"):
                break  # a crash cut the last line short; log_reader skips it too
            event = json.loads(line)
            if event["event"] == "action":
                result.append({k: v for k, v in event.items() if k not in NOT_COMPARED})
    return result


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
        if item is log_reader.HANDOVER_DONE:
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
    logged = logged_actions(path)
    if not logged:
        # Logs from before actions were logged have nothing to compare with.
        # Decided before replaying: the oldest logs also lack mono_ns, which
        # replaying them with a queue would need.
        print(f"SKIP {path}: no action lines in this log")
        return "SKIP"
    difference = compare(logged, replayed_actions(path))
    if difference is None:
        print(f"PASS {path}: {len(logged)} actions match")
        return "PASS"
    print(f"FAIL {path}: {difference}")
    return "FAIL"


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("usage: python3 check_replay.py LOG [LOG...]", file=sys.stderr)
        sys.exit(2)
    results = [check(path) for path in sys.argv[1:]]
    sys.exit(1 if "FAIL" in results else 0)
