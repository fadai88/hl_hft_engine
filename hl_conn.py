# One TCP + TLS connection, driven by the event loop, never blocking.
#
# A connection goes through these states:
#
#   resolving -> connecting -> handshaking -> open -> closing -> closed
#
# and can become `broken` from any of them (refused, timed out, reset, closed
# by the server). Every step is logged with the connection's id, as before,
# so the log shows which connection opened, failed or closed.
#
# Above it sits a protocol (hl_ws.WsProtocol, hl_http.HttpProtocol), which
# gets three calls:
#   on_open()          the TLS handshake finished: send the first request
#   on_data(data)      decrypted bytes arrived; may return a stop reason
#   on_closed(why)     the connection ended or broke (for logging)
# and uses conn.send(data) and conn.close().
#
# Errors: while the session runs, a broken connection raises from the loop
# callback that found out (ConnectionError, TimeoutError, ssl.SSLError), so
# main() logs fatal_error and shuts down, as it did before. Once closing has
# started, nothing raises: what went wrong is logged and the close carries on.
import errno
import socket
import ssl
import struct
import threading

import logger

CONNECT_TIMEOUT = 5     # seconds for connect(); a dropped SYN otherwise takes minutes
HANDSHAKE_TIMEOUT = 10  # seconds for the TLS handshake
SEND_TIMEOUT = 2        # seconds bytes may wait unsent: a healthy socket never fills up
TLS_CLOSE_TIMEOUT = 5   # seconds to wait for the server's close_notify
RECV_SIZE = 65536

# Kernel receive timestamps (step 8). With SO_TIMESTAMPNS on, every recvmsg()
# also returns the time the kernel received the data, as a struct timespec on
# CLOCK_REALTIME, the clock `ts` in the log uses, so the two compare directly.
# Linux's value; Python 3.8's socket module doesn't name it. For TCP, when
# one read takes in several packets, the time is the LAST packet's: the one
# that completed whatever the read completes.
SO_TIMESTAMPNS = getattr(socket, "SO_TIMESTAMPNS", 35)
TIMESPEC = struct.Struct("qq")  # tv_sec, tv_nsec
ANCILLARY_SIZE = socket.CMSG_SPACE(TIMESPEC.size)

RESOLVING, CONNECTING, HANDSHAKING, OPEN, CLOSING, CLOSED, BROKEN = (
    "resolving", "connecting", "handshaking", "open", "closing", "closed", "broken")


class TlsConnection:
    def __init__(self, loop, host, port, protocol, *, conn_id, ssl_context=None):
        self.loop = loop
        self.host, self.port = host, port
        self.conn_id = conn_id
        self.protocol = protocol
        protocol.conn = self
        self.ssl_context = ssl_context or ssl.create_default_context()
        self.state = None
        self.sock = None
        self.ssl_obj = self.incoming = self.outgoing = None
        self.unsent = bytearray()  # encrypted bytes the kernel hasn't taken yet
        self.timer = None          # the one step timeout running, if any
        self.send_timer = None
        self.closing = False       # close() was called: errors no longer raise
        self.kernel_timestamps = False

    # --- opening ---

    def start(self):
        """Start resolving; the rest follows from the loop."""
        self.state = RESOLVING
        logger.log("dns_resolving", conn_id=self.conn_id, host=self.host, port=self.port)
        # getaddrinfo can block for seconds, and nothing on the network thread
        # may: it runs in a helper thread that only hands its answer back. The
        # network thread logs it, as it logs everything.
        def resolve():
            try:
                result = socket.getaddrinfo(self.host, self.port, type=socket.SOCK_STREAM)
            except OSError as e:
                result = e
            self.loop.call_soon_threadsafe(lambda: self._resolved(result))
        threading.Thread(target=resolve, name=f"dns_{self.conn_id}", daemon=True).start()

    def _resolved(self, result):
        if self.state != RESOLVING:
            return None  # closed while resolving
        if isinstance(result, OSError):
            logger.log("dns_failed", conn_id=self.conn_id, error=str(result))
            return self.fail(result, "dns_failed")
        logger.log("dns_resolved", conn_id=self.conn_id, ips=[info[4][0] for info in result])
        family, addr = result[0][0], result[0][4]
        self.sock = socket.socket(family, socket.SOCK_STREAM)
        self.sock.setblocking(False)
        # Send small writes at once: Nagle's algorithm would hold an order
        # back until the previous packet is acknowledged.
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        try:
            self.sock.setsockopt(socket.SOL_SOCKET, SO_TIMESTAMPNS, 1)
            self.kernel_timestamps = True
        except OSError:
            self.kernel_timestamps = False  # events then just carry no kernel_ts
        self.state = CONNECTING
        logger.log("tcp_connecting", conn_id=self.conn_id, ip=addr[0], port=self.port)
        err = self.sock.connect_ex(addr)  # the full sockaddr, so IPv6 keeps its scope id
        self.loop.add_reader(self.sock, self._on_readable, self._on_writable)
        if err not in (0, errno.EINPROGRESS):
            return self._connect_failed(err)
        self.loop.want_write(self.sock, True)  # writable = connect finished
        self._set_timer(CONNECT_TIMEOUT, self._connect_timeout)
        return None

    def _connect_timeout(self):
        logger.log("tcp_connect_failed", conn_id=self.conn_id, error_type="timeout",
                   error="timed out", timeout=CONNECT_TIMEOUT)
        return self.fail(TimeoutError(f"TCP connect not finished within {CONNECT_TIMEOUT} s"),
                          "connect_timeout")

    def _connect_failed(self, err):
        logger.log("tcp_connect_failed", conn_id=self.conn_id, error_type="OSError",
                   error=errno.errorcode.get(err, str(err)), timeout=CONNECT_TIMEOUT)
        return self.fail(ConnectionError(err, f"TCP connect failed: {errno.errorcode.get(err, err)}"),
                          "connect_failed")

    def _finish_connect(self):
        err = self.sock.getsockopt(socket.SOL_SOCKET, socket.SO_ERROR)
        if err:
            return self._connect_failed(err)
        self._cancel_timer()
        self.loop.want_write(self.sock, False)
        logger.log("tcp_opened", conn_id=self.conn_id, kernel_timestamps=self.kernel_timestamps)
        self.incoming, self.outgoing = ssl.MemoryBIO(), ssl.MemoryBIO()
        self.ssl_obj = self.ssl_context.wrap_bio(self.incoming, self.outgoing, server_hostname=self.host)
        self.state = HANDSHAKING
        logger.log("tls_handshake_start", conn_id=self.conn_id)
        self._set_timer(HANDSHAKE_TIMEOUT, self._handshake_timeout)
        return self._handshake_step()

    def _handshake_timeout(self):
        logger.log("tls_handshake_timeout", conn_id=self.conn_id, timeout=HANDSHAKE_TIMEOUT)
        return self.fail(TimeoutError(f"TLS handshake not finished within {HANDSHAKE_TIMEOUT} s"),
                          "handshake_timeout")

    def _handshake_step(self):
        try:
            self.ssl_obj.do_handshake()
        except ssl.SSLWantReadError:
            return self._flush()  # e.g. the ClientHello; then wait for the answer
        except ssl.SSLError as e:
            logger.log("tls_handshake_error", conn_id=self.conn_id, error=str(e))
            return self.fail(e, "handshake_error")
        self._cancel_timer()
        self.state = OPEN
        logger.log("tls_handshake_done", conn_id=self.conn_id, tls_version=self.ssl_obj.version())
        reason = self._flush()
        return reason or self.protocol.on_open()

    # --- open ---

    def is_open(self):
        return self.state == OPEN and not self.closing

    def send(self, data):
        """Encrypt and send. Raises ConnectionError if the connection can't
        send any more; a send that fails later breaks the connection."""
        if self.state != OPEN:
            raise ConnectionError(f"connection {self.conn_id} is {self.state}")
        self.ssl_obj.write(data)
        reason = self._flush()
        if self.state == BROKEN and not self.closing:
            raise ConnectionError(f"send failed on {self.conn_id}")
        return reason

    def _flush(self):
        """Hand every encrypted byte to the kernel, or keep the rest for when
        the socket is writable again."""
        self.unsent += self.outgoing.read()
        while self.unsent:
            try:
                sent = self.sock.send(self.unsent)
            except BlockingIOError:
                break
            except OSError as e:
                return self.fail(e, "send_failed")
            del self.unsent[:sent]
        if self.unsent:
            self.loop.want_write(self.sock, True)
            if self.send_timer is None:
                self.send_timer = self.loop.call_later(SEND_TIMEOUT, self._send_timeout)
        else:
            if self.state not in (CONNECTING, CLOSED, BROKEN):
                self.loop.want_write(self.sock, False)
            if self.send_timer is not None:
                self.send_timer.cancel()
                self.send_timer = None
        return None

    def _flush_tls_output(self):
        if self.outgoing.pending and self.state in (OPEN, CLOSING, HANDSHAKING):
            return self._flush()
        return None

    def _send_timeout(self):
        self.send_timer = None
        logger.log("send_timeout", conn_id=self.conn_id, unsent_bytes=len(self.unsent), timeout=SEND_TIMEOUT)
        return self.fail(TimeoutError(f"send not finished within {SEND_TIMEOUT} s: connection lost"),
                          "send_timeout")

    def _on_writable(self):
        if self.state == CONNECTING:
            return self._finish_connect()
        return self._flush()

    def _on_readable(self):
        if self.state == CONNECTING:
            return self._finish_connect()  # an error is reported as readable too
        try:
            data, ancillary, _flags, _addr = self.sock.recvmsg(RECV_SIZE, ANCILLARY_SIZE)
        except BlockingIOError:
            return None
        except OSError as e:
            return self.fail(e, "connection_reset")
        # Everything logged while this read is handled was caused by it, and
        # carries its kernel time; cleared however the handling ends.
        logger.set_kernel_ts(_kernel_time(ancillary))
        try:
            return self._handle_read(data)
        finally:
            logger.set_kernel_ts(None)

    def _handle_read(self, data):
        if not data:
            if not self.closing:
                logger.log("tcp_closed_by_peer", conn_id=self.conn_id)
            return self.fail(ConnectionError("Connection closed by server"), "tcp_closed_by_peer")
        self.incoming.write(data)
        if self.state == HANDSHAKING:
            reason = self._handshake_step()
            if reason or self.state != OPEN:
                return reason
            # Application data can come in the same packets as the end of the
            # handshake: fall through and read it now, or epoll, which knows
            # only about the kernel's buffer, would never report it.
        if self.state == OPEN:
            return self._read_app_data()
        if self.state == CLOSING:
            return self._unwrap_step()
        return None

    def _read_app_data(self):
        """Pass everything TLS can decrypt to the protocol. Reads it all even
        after a stop reason, so nothing is left buffered where epoll can't see."""
        first_reason = None
        while self.state == OPEN:
            try:
                chunk = self.ssl_obj.read(RECV_SIZE)
            except ssl.SSLWantReadError:
                break
            except ssl.SSLError as e:
                logger.log("protocol_error", conn_id=self.conn_id, error=str(e))
                self._flush_tls_output()  # the alert OpenSSL wrote, telling the server why
                return first_reason or self.fail(e, "protocol_error")
            if not chunk:
                # The server's close_notify: TLS is over, though TCP isn't yet.
                logger.log("tls_closed_by_peer", conn_id=self.conn_id)
                if self.closing:
                    self.protocol.on_closed("tls_closed_by_peer")
                    return first_reason or self._start_tls_close()
                return first_reason or self.fail(ConnectionError("server closed the connection"),
                                                  "tls_closed_by_peer")
            reason = self.protocol.on_data(chunk)
            first_reason = first_reason or reason
        # Reading can make TLS write too (a TLS 1.3 key update needs an
        # answer): send it now, not whenever we next happen to send.
        return self._flush_tls_output() or first_reason

    # --- closing ---

    def close(self):
        """Close politely, from whatever state: the protocol's own close (a
        WebSocket close frame, say) should already be done. Never raises;
        state becomes `closed` when finished (on the loop, later)."""
        self.closing = True
        if self.state in (CLOSED, None):
            return None
        if self.state == RESOLVING:
            self.state = CLOSED  # no socket yet; the DNS answer will be ignored
            return None
        if self.state in (CONNECTING, HANDSHAKING, BROKEN):
            return self._tcp_close()
        if self.state == OPEN:
            return self._start_tls_close()
        return None  # already closing

    def mark_closing(self):
        """The protocol has started its own close: from now on errors are
        logged, not raised."""
        self.closing = True

    def _start_tls_close(self):
        self.state = CLOSING
        logger.log("tls_closing", conn_id=self.conn_id)
        self._set_timer(TLS_CLOSE_TIMEOUT, lambda: self._tls_closed("timeout"))
        return self._unwrap_step()

    def _unwrap_step(self):
        # Send our close_notify, then wait for the server's. Many servers just
        # drop the TCP connection instead, which is fine: it's only recorded.
        try:
            self.ssl_obj.unwrap()
        except ssl.SSLWantReadError:
            return self._flush()
        except ssl.SSLError as e:
            logger.log("tls_close_error", conn_id=self.conn_id, error=str(e))
            return self._tls_closed("error")
        # unwrap() succeeds at once if the server's close_notify had already
        # arrived; ours is still in `outgoing`.
        self._flush()
        return self._tls_closed("peer_replied")

    def _tls_closed(self, outcome):
        if self.state != CLOSING:
            return None
        logger.log("tls_closed", conn_id=self.conn_id, outcome=outcome)
        return self._tcp_close()

    def _tcp_close(self):
        self._cancel_timer()
        if self.send_timer is not None:
            self.send_timer.cancel()
            self.send_timer = None
        if self.sock is not None:
            self.loop.remove_reader(self.sock)
            logger.log("tcp_closing", conn_id=self.conn_id)
            self.sock.close()
            logger.log("tcp_closed", conn_id=self.conn_id)
        self.state = CLOSED
        return None

    def abort(self):
        """Close at once, without waiting for anything: when closing politely
        took too long."""
        self.closing = True
        if self.state != CLOSED:
            self._tcp_close()

    # --- failures ---

    def fail(self, exc, why):
        """The connection can't be used any more. Before closing has started:
        raise, which ends the session. During a close: finish it quietly."""
        self._cancel_timer()
        if self.closing:
            if self.state == CLOSING:
                return self._tls_closed(why)
            self.protocol.on_closed(why)
            if self.state in (OPEN, HANDSHAKING, CONNECTING, BROKEN, RESOLVING):
                return self._tcp_close()
            return None
        self.state = BROKEN
        if self.sock is not None and self.loop.has_reader(self.sock):
            # A socket at end of file is readable forever: stop listening.
            self.loop.remove_reader(self.sock)
        self.protocol.on_closed(why)
        raise exc

    def _set_timer(self, delay, callback):
        self._cancel_timer()
        self.timer = self.loop.call_later(delay, callback)

    def _cancel_timer(self):
        if self.timer is not None:
            self.timer.cancel()
            self.timer = None


def _kernel_time(ancillary):
    """The kernel's receive time in ns from recvmsg's ancillary data, or None."""
    for level, kind, data in ancillary:
        if level == socket.SOL_SOCKET and kind == SO_TIMESTAMPNS and len(data) >= TIMESPEC.size:
            seconds, nanoseconds = TIMESPEC.unpack_from(data)
            return seconds * 1_000_000_000 + nanoseconds
    return None
