# Tests for the event loop: wake-ups from another thread, timeouts, stop
# reasons, removed readers, and the WebSocket reader's end-of-file handling.
#
# Usage: python3 test_event_loop.py
import os
import queue
import socket
import ssl
import sys
import tempfile
import threading
import time

from wsproto import WSConnection, ConnectionType

import event_loop
import hl_ws
import logger
import main

failures = 0


def check(name, condition, detail=""):
    global failures
    if not condition:
        failures += 1
    print(f"{'ok  ' if condition else 'FAIL'}  {name}" + ("" if condition else f": {detail}"))


def elapsed(func):
    start = time.monotonic()
    result = func()
    return result, time.monotonic() - start


tmp = tempfile.mkdtemp()
logger.open_log(os.path.join(tmp, "test.jsonl"))  # WsReader logs what it sees

# 1. Nothing happens: run returns "timeout" when its time is up.
loop = event_loop.EventLoop()
reason, took = elapsed(lambda: loop.run(0.2))
check("timeout: reason", reason == "timeout", reason)
check("timeout: on time", 0.19 <= took < 0.4, took)

# 2. after_events runs before the first wait, and its reason stops the loop.
calls = []
reason = loop.run(5, after_events=lambda: calls.append(1) or "stop")
check("after_events: runs first and stops", reason == "stop" and calls == [1], (reason, calls))

# 3. A put from another thread wakes a loop that would otherwise sleep 5 s.
wakeup = event_loop.Wakeup()
loop.add_reader(wakeup, wakeup.drain)
q = event_loop.NotifyingQueue(wakeup)
threading.Timer(0.1, q.put, args=("order",)).start()
taken = []
def take():
    try:
        taken.append(q.get_nowait())
        return "got it"
    except queue.Empty:
        return None
reason, took = elapsed(lambda: loop.run(5, after_events=take, max_wait=5))
check("wake-up: item taken", reason == "got it" and taken == ["order"], (reason, taken))
check("wake-up: within 50 ms of the put", took < 0.15, took)

# 4. Many notifies before the loop looks: one drain empties them all, and
#    the next run sleeps again instead of waking at once.
for _ in range(10000):
    wakeup.notify()  # fills the socket buffer: must not block or raise
reason, took = elapsed(lambda: loop.run(0.2, max_wait=5))
check("many notifies: then sleeps again", reason == "timeout" and took >= 0.19, (reason, took))

# 5. max_wait: after_events runs regularly even with nothing to read.
ticks = []
loop.run(0.35, after_events=lambda: ticks.append(1) and None, max_wait=0.1)
check("max_wait: about 4 ticks in 0.35 s", 3 <= len(ticks) <= 6, len(ticks))

# 6. A readable socket calls its callback; its reason stops the loop.
a, b = socket.socketpair()
loop.add_reader(a, lambda: a.recv(10).decode())
b.send(b"hello")
check("callback: its reason is returned", loop.run(1) == "hello")

# 7. A removed reader is never called again, though it stays readable.
loop.remove_reader(a)
b.send(b"again")
check("removed reader: not called", loop.run(0.1) == "timeout" and not loop.has_reader(a))
loop.remove_reader(a)  # removing twice is harmless

# 8. An exception in a callback leaves run().
c, d = socket.socketpair()
def boom():
    raise ConnectionError("broken")
loop.add_reader(c, boom)
d.send(b"x")
try:
    loop.run(1)
    check("callback exception: propagates", False)
except ConnectionError:
    check("callback exception: propagates", True)
loop.remove_reader(c)


class WantRead:
    """A TLS object with nothing decrypted yet."""
    def read(self, n):
        raise ssl.SSLWantReadError()


# 9. WsReader: woken without data is not an error.
e, f = socket.socketpair()
reader = hl_ws.WsReader(e, WantRead(), ssl.MemoryBIO(), ssl.MemoryBIO(),
                        WSConnection(ConnectionType.CLIENT), conn_id="ws_test")
check("ws reader: socket made non-blocking", e.gettimeout() == 0.0)
check("ws reader: spurious wake-up", reader.on_readable() is None and not reader.broken)

# 10. WsReader: the server closing the TCP connection raises and marks it broken.
f.close()
try:
    reader.on_readable()
    check("ws reader: end of file raises", False)
except ConnectionError:
    check("ws reader: end of file raises", True)
check("ws reader: marked broken", reader.broken)

# 11. A crashing reader thread wakes the loop at once and reports itself
#     dead, even though the thread may still be finishing.
bad_log = os.path.join(tmp, "bad.jsonl")
with open(bad_log, "w") as bad:
    bad.write("not json\n")
crash = main.Reader(bad_log, wakeup)
sys.stderr = open(os.devnull, "w")  # the thread prints its traceback
crash.start()
reason, took = elapsed(lambda: loop.run(5, max_wait=5,
                                        after_events=lambda: None if crash.is_alive() else "dead"))
crash.join()
sys.stderr = sys.__stderr__
check("dead reader: noticed", reason == "dead", reason)
check("dead reader: within 150 ms, thread start included", took < 0.15, took)
check("dead reader: reason kept", crash.error is not None and "JSONDecodeError" in crash.error, crash.error)

loop.close()
wakeup.close()
logger.close_log()

print("PASS: all event loop cases" if failures == 0 else f"FAIL: {failures} cases")
sys.exit(1 if failures else 0)
