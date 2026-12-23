# The network thread's event loop: one epoll that waits on every connection
# and on the reader thread at the same time.
#
# Before this, the network thread blocked in recv() on the WebSocket and
# woke every 50 ms to look for queued orders, so an order decided just after
# a wake-up waited up to 50 ms before it was sent. Now the reader thread
# wakes the loop the moment it queues something (Wakeup below), and more
# connections (a second venue) are one add_reader() each.
#
# Linux only (epoll). Level-triggered: a socket with unread data is reported
# again on the next poll, so a callback may read just once per wake-up.
import queue
import select
import socket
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
        """EventLoop callback: empty the pair so the next poll can block again."""
        try:
            while self._read_end.recv(4096):
                pass
        except BlockingIOError:
            pass
        return None  # never a reason to stop: whoever woke us is handled in after_events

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


class EventLoop:
    def __init__(self):
        self._epoll = select.epoll()
        self._callbacks = {}  # fd -> callback

    def add_reader(self, fileobj, callback):
        """Call callback() whenever fileobj is readable (or closed, or in
        error: epoll always reports those). A true return value stops run()
        and becomes its result."""
        fd = fileobj.fileno()
        self._epoll.register(fd, select.EPOLLIN)
        self._callbacks[fd] = callback

    def remove_reader(self, fileobj):
        fd = fileobj.fileno()
        if self._callbacks.pop(fd, None) is not None:
            self._epoll.unregister(fd)

    def has_reader(self, fileobj):
        return fileobj.fileno() in self._callbacks

    def run(self, timeout, after_events=None, max_wait=None):
        """Wait for readable descriptors and call their callbacks, for up to
        `timeout` seconds.

        after_events() runs before the first wait and after every wake-up:
        that's where queued work is done. It also runs at least every
        `max_wait` seconds, for timers (renewals, liveness checks).

        Returns the first true value a callback or after_events() returns,
        or "timeout". Exceptions from callbacks propagate.
        """
        deadline = time.monotonic() + timeout
        while True:
            if after_events is not None:
                reason = after_events()
                if reason:
                    return reason
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return "timeout"
            wait = remaining if max_wait is None else min(remaining, max_wait)
            # Python retries the poll itself after a signal (PEP 475), unless
            # the handler raises, as Ctrl+C's KeyboardInterrupt does.
            for fd, _mask in self._epoll.poll(wait):
                callback = self._callbacks.get(fd)
                if callback is None:
                    continue  # removed by an earlier callback in this batch
                reason = callback()
                if reason:
                    return reason

    def close(self):
        self._callbacks.clear()
        self._epoll.close()
