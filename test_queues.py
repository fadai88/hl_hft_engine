# Tests for queues.py: the event log as a queue (written by one thread, read
# live by another, or replayed), and the action queue.
#
# Usage: python3 test_queues.py
import os
import statistics
import sys
import tempfile
import threading
import time

import queues

failures = 0


def check(name, condition, detail=""):
    global failures
    if not condition:
        failures += 1
    print(f"{'ok  ' if condition else 'FAIL'}  {name}" + ("" if condition else f": {detail}"))


tmp = tempfile.mkdtemp()

# 1. Round trip: what's appended is replayed, in order, unchanged.
path = os.path.join(tmp, "roundtrip.jsonl")
q = queues.EventQueue(path)
written = [{"event": "e", "n": i, "nested": {"x": [i, "y"]}} for i in range(5)]
for event in written:
    q.append(event)
q.close()
check("round trip", list(queues.read_events(path)) == written)

# 2. A session never appends to another one's log.
try:
    queues.EventQueue(path)
    check("existing file refused", False)
except FileExistsError:
    check("existing file refused", True)


def live_reader(path, source, until_n=None):
    """Read live in a thread; record (receive time, event)."""
    got = []
    def run():
        for event in queues.read_events(path, follow=True, source=source):
            got.append((time.perf_counter(), event))
            if until_n is not None and event["n"] == until_n:
                return
    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    return got, thread


# 3. A live reader in the same process is woken by each append: no polling.
path = os.path.join(tmp, "live.jsonl")
q = queues.EventQueue(path)
got, thread = live_reader(path, q, until_n=49)
time.sleep(0.05)
sent_at = []
for n in range(50):
    sent_at.append(time.perf_counter())
    q.append({"event": "e", "n": n})
    time.sleep(0.005)  # the reader is waiting again by the next one
thread.join(5)
delays = [(got_at - sent) * 1000 for (got_at, _), sent in zip(got, sent_at)]
check("live: every event, in order", [e["n"] for _, e in got] == list(range(50)), len(got))
check("live: woken at once (median under 2 ms; polling was up to 10)",
      statistics.median(delays) < 2, f"median {statistics.median(delays):.2f} ms, max {max(delays):.2f} ms")
print(f"      wake-up delay: median {statistics.median(delays):.3f} ms, max {max(delays):.3f} ms")
q.close()

# 4. A burst from the writer: nothing missed, nothing duplicated.
path = os.path.join(tmp, "burst.jsonl")
q = queues.EventQueue(path)
got, thread = live_reader(path, q, until_n=4999)
for n in range(5000):
    q.append({"event": "e", "n": n})
thread.join(10)
check("burst: all 5000, in order", [e["n"] for _, e in got] == list(range(5000)), len(got))
q.close()

# 5. When the writer closes, a live reader that has read everything stops,
#    instead of waiting forever.
path = os.path.join(tmp, "closed.jsonl")
q = queues.EventQueue(path)
got, thread = live_reader(path, q)
q.append({"event": "e", "n": 0})
time.sleep(0.05)
q.close()
thread.join(2)
check("closed: reader stops", not thread.is_alive() and len(got) == 1, len(got))

# 5b. The writer's last events and close() come right after the reader hit
#     end of file: the reader must still read them all before it stops.
#     (It used to see "closed" and stop without reading them.) A race, so
#     tried many times, with the reader waiting at end of file each time.
missed = 0
for attempt in range(300):
    path = os.path.join(tmp, f"race_{attempt}.jsonl")
    q = queues.EventQueue(path)
    q.append({"event": "e", "n": 0})
    got, thread = live_reader(path, q)
    while not got:
        time.sleep(0.0001)  # the reader has read event 0 and is at end of file
    q.append({"event": "e", "n": 1})
    q.append({"event": "session_end", "n": 2})
    q.close()
    thread.join(2)
    if [e["n"] for _, e in got] != [0, 1, 2]:
        missed += 1
check("close race: last events never missed (300 tries)", missed == 0, f"{missed} runs missed events")

# 6. A writer in another process (no EventQueue to wake us): the reader
#    polls, and waits for a line the writer is halfway through.
path = os.path.join(tmp, "other_process.jsonl")
with open(path, "w") as f:
    f.write('{"event": "e", "n": 0}\n{"event": "e", ')
    f.flush()
    got, thread = live_reader(path, None, until_n=1)
    time.sleep(0.1)
    check("other process: half a line isn't read", [e["n"] for _, e in got] == [0], got)
    f.write('"n": 1}\n')
    f.flush()
    thread.join(2)
check("other process: completed line read", [e["n"] for _, e in got] == [0, 1], got)

# 7. Replay of a log cut short by a crash: the partial last line is skipped.
path = os.path.join(tmp, "crashed.jsonl")
with open(path, "w") as f:
    f.write('{"event": "e", "n": 0}\n{"event": "e", "n"')
sys.stderr = open(os.devnull, "w")  # it prints a note about the skipped line
events = list(queues.read_events(path))
sys.stderr = sys.__stderr__
check("crashed log: partial line skipped", events == [{"event": "e", "n": 0}], events)


# 8. ActionQueue: FIFO, poll() never blocks, put() wakes the loop.
class CountingWakeup:
    def __init__(self):
        self.count = 0
    def notify(self):
        self.count += 1

wakeup = CountingWakeup()
actions = queues.ActionQueue(wakeup)
check("actions: empty poll is None", actions.poll() is None)
actions.put("a"); actions.put("b")
check("actions: first in, first out", [actions.poll(), actions.poll(), actions.poll()] == ["a", "b", None])
check("actions: each put wakes the loop", wakeup.count == 2, wakeup.count)
check("actions: without a wake-up (replay)", queues.ActionQueue().put("x") is None)

print("PASS: all queue cases" if failures == 0 else f"FAIL: {failures} cases")
sys.exit(1 if failures else 0)
