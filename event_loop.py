# The network thread's reactor: one epoll that waits on every connection, on
# wake-ups from other threads, and on timers, and calls back whoever is ready.
#
# Nothing on the network thread may block: connections are non-blocking from
# the first connect() (hl_conn.py), DNS runs in a helper thread that hands its
# answer back through call_soon_threadsafe, and every wait (a connect, a
# handshake, a reply) is a timer, never a blocking call with a timeout.
#
# Linux only (epoll). Level-triggered: a socket with unread data is reported
# again on the next poll, so a callback may read just once per wake-up.
#
# Convention: a callback (readable, writable, timer, thread callback) returns
# None to carry on, or a true value to stop run(), which returns it. An
# exception in a callback leaves run() too.
import collections
import heapq
import itertools
import queue
import select
import socket
import threading
import time


class Wakeup:
    """Lets another thread interrupt EventLoop.run's wait.

    A connected socket pair: notify() writes a byte to one end, which makes
    the other end readable, which wakes epoll. (os.eventfd would do the same
    with one descriptor, but only exists from Python 3.10.)
    """

    def __init__(self):
        self._read_end, self._write_end = socket.socketpair()
        self._read_end.setblocking(False)
        self._write_end.setblocking(False)

    def fileno(self):
        return self._read_end.fileno()

    def notify(self):
        """Safe to call from any thread, any number of times."""
        try:
            self._write_end.send(b"\0")
        except (BlockingIOError, OSError):
            # Buffer full: a wake-up is already pending, which is all we need.
            # Closed: the loop is gone, nothing to wake.
            pass

    def drain(self):
        """Empty the pair so the next poll can block again."""
        try:
            while self._read_end.recv(4096):
                pass
        except BlockingIOError:
            pass

    def close(self):
        self._read_end.close()
        self._write_end.close()


class NotifyingQueue(queue.Queue):
    """A Queue whose put() also wakes the event loop, so the network thread
    takes an action off it as soon as the reader thread decides it."""

    def __init__(self, wakeup):
        super().__init__()
        self.wakeup = wakeup

    def put(self, item, block=True, timeout=None):
        super().put(item, block, timeout)
        self.wakeup.notify()


class Timer:
    """A handle from call_later / call_every; cancel() stops it."""

    def __init__(self, when, callback, interval):
        self.when = when
        self.callback = callback
        self.interval = interval  # None for one-shot
        self.cancelled = False

    def cancel(self):
        self.cancelled = True


class EventLoop:
    def __init__(self):
        self._epoll = select.epoll()
        self._handlers = {}  # fd -> [on_readable, on_writable, want_write]
        self._timers = []    # heap of (when, sequence number, Timer)
        self._sequence = itertools.count()  # orders timers due at the same time
        self._thread_callbacks = collections.deque()
        self._thread_lock = threading.Lock()
        self.wakeup = Wakeup()
        self.add_reader(self.wakeup, self._run_thread_callbacks)

    # --- descriptors ---

    def add_reader(self, fileobj, on_readable, on_writable=None):
        """Call on_readable() whenever fileobj is readable (or closed, or in
        error: epoll always reports those), and on_writable() when it's
        writable, while want_write(fileobj, True) is in effect."""
        fd = fileobj.fileno()
        self._handlers[fd] = [on_readable, on_writable, False]
        self._epoll.register(fd, select.EPOLLIN)

    def want_write(self, fileobj, wanted):
        """Turn writability reports on or off: on only while there is
        something to send (or a connect to finish), or epoll would report a
        writable socket on every poll."""
        fd = fileobj.fileno()
        handler = self._handlers[fd]
        if handler[2] != wanted:
            handler[2] = wanted
            self._epoll.modify(fd, select.EPOLLIN | (select.EPOLLOUT if wanted else 0))

    def remove_reader(self, fileobj):
        fd = fileobj.fileno()
        if self._handlers.pop(fd, None) is not None:
            self._epoll.unregister(fd)

    def has_reader(self, fileobj):
        return fileobj.fileno() in self._handlers

    # --- timers ---

    def call_later(self, delay, callback):
        """Run callback() once, `delay` seconds from now."""
        return self._add_timer(Timer(time.monotonic() + delay, callback, None))

    def call_every(self, interval, callback):
        """Run callback() every `interval` seconds, first one interval from
        now. A late tick doesn't make the next ones come faster to catch up:
        the schedule keeps its phase and skips the ticks it missed."""
        return self._add_timer(Timer(time.monotonic() + interval, callback, interval))

    def _add_timer(self, timer):
        heapq.heappush(self._timers, (timer.when, next(self._sequence), timer))
        return timer

    def _run_due_timers(self):
        now = time.monotonic()
        while self._timers and self._timers[0][0] <= now:
            _, _, timer = heapq.heappop(self._timers)
            if timer.cancelled:
                continue
            if timer.interval is not None:
                missed = int((now - timer.when) // timer.interval)
                timer.when += (missed + 1) * timer.interval
                self._add_timer(timer)
            reason = timer.callback()
            if reason:
                return reason
        return None

    def _next_timer_due(self):
        while self._timers and self._timers[0][2].cancelled:
            heapq.heappop(self._timers)
        return self._timers[0][0] if self._timers else None

    # --- other threads ---

    def call_soon_threadsafe(self, callback):
        """From any thread: run callback() on the loop's thread, soon."""
        with self._thread_lock:
            self._thread_callbacks.append(callback)
        self.wakeup.notify()

    def _run_thread_callbacks(self):
        self.wakeup.drain()
        while True:
            with self._thread_lock:
                if not self._thread_callbacks:
                    return None
                callback = self._thread_callbacks.popleft()
            reason = callback()
            if reason:
                return reason

    # --- running ---

    def run(self, timeout, after_events=None):
        """Dispatch descriptors and timers for up to `timeout` seconds.

        after_events() runs before the first wait and after every wake-up
        (descriptor, wake-up, timer): that's where queued work is done.

        Returns the first true value a callback or after_events() returns,
        or "timeout".
        """
        deadline = time.monotonic() + timeout
        while True:
            if after_events is not None:
                reason = after_events()
                if reason:
                    return reason
            now = time.monotonic()
            if now >= deadline:
                return "timeout"
            wait_until = deadline
            due = self._next_timer_due()
            if due is not None:
                wait_until = min(wait_until, due)
            # Python retries the poll itself after a signal (PEP 475), unless
            # the handler raises, as Ctrl+C's KeyboardInterrupt does.
            ready = self._epoll.poll(max(0.0, wait_until - now))
            for fd, mask in ready:
                handler = self._handlers.get(fd)
                if handler is None:
                    continue  # removed by an earlier callback in this batch
                reason = None
                if mask & select.EPOLLOUT and handler[1] is not None:
                    reason = handler[1]()
                # Error and hang-up are reported as readable too: the read is
                # what finds out what happened.
                if not reason and mask & (select.EPOLLIN | select.EPOLLERR | select.EPOLLHUP):
                    if fd in self._handlers:  # the writable callback may have removed it
                        reason = handler[0]()
                if reason:
                    return reason
            reason = self._run_due_timers()
            if reason:
                return reason

    def close(self):
        self._handlers.clear()
        self._timers.clear()
        self._epoll.close()
        self.wakeup.close()
