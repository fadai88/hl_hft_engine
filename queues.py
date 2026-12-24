# The two queues between the network thread and the state machine.
#
#   network thread --EventQueue--> state machine    every event, persisted
#   state machine --ActionQueue--> network thread   decisions to carry out
#
# Nothing else crosses between them. Code on either side uses only these
# interfaces, so their insides can be replaced without touching it.
#
# TODO(Chronicle Queue): replace both with our own version of
# https://github.com/OpenHFT/Chronicle-Queue: an append-only queue in a
# memory-mapped file, one writer and any number of readers, each reader
# keeping its own index. Records are written in place, readers spin or wait
# on the next index instead of a lock and a syscall per message, and the file
# is the persistent record that replay reads. For EventQueue that replaces
# JSON lines, write()+flush() and the condition variable. For ActionQueue it
# would also persist the decisions themselves; today the network thread
# writes them to the event log as `action` events before carrying them out.
# The latency of both doesn't matter yet.
import json
import os
import queue
import sys
import threading
import time

# How often a reader of a log written by ANOTHER process checks for more. A
# reader in the same process as the writer is woken by append() instead.
POLL_INTERVAL = 0.01  # seconds
# How long a woken reader waits at most before looking at the file anyway: a
# safety net, never needed when every append notifies.
WAIT_LIMIT = 1.0  # seconds


class EventQueue:
    """The writer's end of the event log: append-only, one writer.

    Every event is written as one JSON line and flushed at once, so a crash
    loses at most the event being written, and readers in this process are
    woken as soon as it's there (no polling: this used to cost up to 10 ms
    per decision).
    """

    def __init__(self, path):
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        # Mode "x" fails if the file exists, so a session never appends to another one.
        self._file = open(path, "x", encoding="utf-8")
        self.path = path
        self._appended = 0  # events written so far; readers wait for it to change
        self._changed = threading.Condition()

    def append(self, event):
        line = json.dumps(event) + "\n"
        with self._changed:
            self._file.write(line)
            self._file.flush()
            self._appended += 1
            self._changed.notify_all()

    def close(self):
        with self._changed:
            self._file.close()
            self._changed.notify_all()

    def wait(self, seen, timeout):
        """Block until more than `seen` events are appended, the writer
        closes, or `timeout`. Counting, not just being notified, so an append
        between a reader's last read and its wait isn't missed.

        Returns True when the reader can stop: the writer has closed and
        nothing was appended after `seen`. Both are read under the same lock,
        so events appended just before close() are never skipped: the reader
        reads them first, then asks again."""
        with self._changed:
            self._changed.wait_for(lambda: self._appended != seen or self._file.closed, timeout)
            return self._file.closed and self._appended == seen

    @property
    def closed(self):
        return self._file.closed

    @property
    def appended(self):
        with self._changed:
            return self._appended


def read_events(path, follow=False, source=None):
    """The reader's end: yield every event in a log, in order.

    follow=False (replay): the file is finished; end of file ends it. A last
    line cut short by a crash is skipped with a note.
    follow=True (live): wait for the file to appear and for each new event,
    forever; the caller stops at session_end. `source`, the writer's
    EventQueue when it's in this process, wakes the reader at each append;
    without it (another process) the file is polled.
    """
    while True:
        try:
            f = open(path, "r", encoding="utf-8")
            break
        except FileNotFoundError:
            if not follow:
                raise  # in replay the file must already exist
            time.sleep(POLL_INTERVAL)

    pending = ""  # start of a line the writer hasn't finished yet
    with f:
        while True:
            seen = source.appended if source is not None else None
            chunk = f.readline()
            if not chunk:
                if not follow:
                    if pending:
                        # A crash cut the last line short: it can never complete.
                        print(f"replay: ignoring incomplete last line: {pending!r}", file=sys.stderr)
                    return
                if source is not None:
                    if source.wait(seen, WAIT_LIMIT) and not pending:
                        return  # the writer is done and everything is read
                else:
                    time.sleep(POLL_INTERVAL)
                continue
            pending += chunk
            if not pending.endswith("\n"):
                # We caught the writer halfway through a line: wait for the rest.
                continue
            line, pending = pending, ""
            yield json.loads(line)


class ActionQueue:
    """Decisions from the state machine (reader thread) to the network thread.

    put() wakes the network thread's event loop through `wakeup`, so an
    action is taken off as soon as it's decided. poll() never blocks: the
    network thread may only wait in its event loop.
    """

    def __init__(self, wakeup=None):
        self._queue = queue.Queue()
        self._wakeup = wakeup  # None in replay: nobody to wake

    def put(self, item):
        self._queue.put(item)
        if self._wakeup is not None:
            self._wakeup.notify()

    def poll(self):
        """The next item, or None if there is none right now."""
        try:
            return self._queue.get_nowait()
        except queue.Empty:
            return None
