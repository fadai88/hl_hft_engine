# The WebSocket protocol over an hl_conn.TlsConnection, driven by the event
# loop: the upgrade, text messages in and out, pings, and the close handshake.
# wsproto does the framing; nothing here touches a socket.
import time

from wsproto import WSConnection, ConnectionType
from wsproto.connection import ConnectionState
from wsproto.events import (Request, AcceptConnection, RejectConnection, CloseConnection,
                            TextMessage, Ping)
from wsproto.utilities import RemoteProtocolError

import logger

# How long the upgrade may take, from sending the request to the server's 101.
HANDSHAKE_TIMEOUT = 10  # seconds
# How long to wait for the server's reply to our close frame.
CLOSE_TIMEOUT = 5  # seconds
# How often keep_alive() checks for silence and whether a ping is due.
KEEPALIVE_CHECK = 1.0  # seconds


class WsProtocol:
    """One client WebSocket.

    Every complete text message is logged as ws_receive, then passed to
    on_message(text), for the network thread's own bookkeeping (the state
    machine reads messages from the log, never from here). A close from the
    server is answered and stops the loop with "ws_closed_by_peer".
    """

    def __init__(self, host, path, *, on_message=None):
        self.host, self.path = host, path
        self.on_message = on_message
        self.conn = None  # set by TlsConnection
        self.ws = WSConnection(ConnectionType.CLIENT)
        self.accepted = False
        self.closing = False  # we sent our close frame (or answered theirs)
        self.ended = False    # nothing more will happen on this WebSocket
        self.chunks = []      # parts of a text message still arriving
        self.timer = None
        self.keepalive_timer = None
        self.last_received = None  # monotonic time data last arrived
        self.last_ping = None

    @property
    def conn_id(self):
        return self.conn.conn_id

    def is_open(self):
        return (self.accepted and not self.ended and self.ws.state is ConnectionState.OPEN
                and self.conn.is_open())

    # --- called by the connection ---

    def on_open(self):
        payload = self.ws.send(Request(host=self.host, target=self.path))
        logger.log("ws_upgrade_request", conn_id=self.conn_id, payload=payload.decode())
        self.timer = self.conn.loop.call_later(HANDSHAKE_TIMEOUT, self._upgrade_timeout)
        return self.conn.send(payload)

    def _upgrade_timeout(self):
        logger.log("ws_upgrade_timeout", conn_id=self.conn_id, timeout=HANDSHAKE_TIMEOUT)
        return self.conn.fail(TimeoutError(f"no WebSocket upgrade answer within {HANDSHAKE_TIMEOUT} s"),
                               "ws_upgrade_timeout")

    def on_data(self, data):
        self.last_received = time.monotonic()
        try:
            self.ws.receive_data(data)
            for event in self.ws.events():
                reason = self._handle(event)
                if reason:
                    return reason
        except RemoteProtocolError as e:
            logger.log("protocol_error", conn_id=self.conn_id, error=str(e))
            return self.conn.fail(e, "protocol_error")
        return None

    def _handle(self, event):
        conn_id = self.conn_id
        if isinstance(event, AcceptConnection):
            self._cancel_timer()
            self.accepted = True
            logger.log("ws_accepted", conn_id=conn_id)
        elif isinstance(event, RejectConnection):
            self._cancel_timer()
            headers = [(name.decode(), value.decode()) for name, value in event.headers]
            logger.log("ws_upgrade_rejected", conn_id=conn_id, status_code=event.status_code, headers=headers)
            return self.conn.fail(ConnectionError(f"WebSocket upgrade rejected: {event.status_code}"),
                                   "ws_upgrade_rejected")
        elif self.closing:
            if isinstance(event, CloseConnection):
                # The server's answer to our close frame.
                self._cancel_timer()
                self.ended = True
                logger.log("ws_closed", conn_id=conn_id, initiator="client", code=event.code, reason=event.reason)
                return self.conn.close()
            # Messages still in flight before the server's close reply are
            # dropped, but recorded.
            _log_other_event(event, conn_id, during="close")
        elif isinstance(event, Ping):
            logger.log("ws_ping_received", conn_id=conn_id, payload=bytes(event.payload).hex())
            pong = event.response()
            logger.log("ws_pong", conn_id=conn_id, payload=bytes(pong.payload).hex())
            return self.conn.send(self.ws.send(pong))
        elif isinstance(event, TextMessage):
            self.chunks.append(event.data)
            if event.message_finished:
                text = "".join(self.chunks)
                self.chunks = []
                logger.log("ws_receive", conn_id=conn_id, payload=text)
                if self.on_message is not None:
                    self.on_message(text)
        elif isinstance(event, CloseConnection):
            self.ended = True
            self._stop_keepalive()
            logger.log("ws_closed_by_peer", conn_id=conn_id, code=event.code, reason=event.reason)
            reply = event.response()
            logger.log("ws_close_reply", conn_id=conn_id, code=reply.code, reason=reply.reason)
            self.conn.mark_closing()
            self.conn.send(self.ws.send(reply))
            return "ws_closed_by_peer"
        else:
            _log_other_event(event, conn_id, during="receive")
        return None

    def on_closed(self, why):
        self._cancel_timer()
        self._stop_keepalive()
        if self.closing and not self.ended:
            logger.log("ws_close_unacknowledged", conn_id=self.conn_id, why=why)
        self.ended = True

    # --- called by the session ---

    def send_text(self, text, *, logged_as=None):
        """Log, then send. Raises ConnectionError if it can't be sent: before
        logging if the WebSocket isn't open, after if the send itself fails.
        `logged_as` replaces the text in the log, for a message carrying a
        secret (an auth token)."""
        if not self.is_open():
            raise ConnectionError(f"WebSocket {self.conn_id} is not open")
        logger.log("ws_send", conn_id=self.conn_id, payload=text if logged_as is None else logged_as)
        self.conn.send(self.ws.send(TextMessage(data=text)))

    def keep_alive(self, ping_text, ping_interval, silence_timeout):
        """Send `ping_text` every `ping_interval` seconds, and treat the
        connection as dead if nothing at all arrives for `silence_timeout`.

        A dead network path often shows nothing: no FIN, no reset, no
        error, just no more data. TCP itself would wait many minutes; this
        notices within the timeout. The ping makes the server answer even
        when no subscription has news, so silence really means a problem.
        """
        self.last_received = self.last_ping = time.monotonic()

        def check():
            now = time.monotonic()
            silent = now - self.last_received
            if silent > silence_timeout:
                self._stop_keepalive()
                logger.log("ws_silent", conn_id=self.conn_id, seconds=round(silent, 3),
                           timeout=silence_timeout)
                return self.conn.fail(TimeoutError(f"nothing received for {silent:.1f} s"), "ws_silent")
            if now - self.last_ping >= ping_interval:
                self.last_ping = now
                self.send_text(ping_text)
            return None
        self.keepalive_timer = self.conn.loop.call_every(KEEPALIVE_CHECK, check)

    def _stop_keepalive(self):
        if self.keepalive_timer is not None:
            self.keepalive_timer.cancel()
            self.keepalive_timer = None

    def close(self, code=1000, reason="client closing"):
        """Start the close handshake, then close TLS and TCP. Never raises;
        the connection's state is `closed` once it's all done."""
        self._stop_keepalive()
        if self.closing or self.conn.state is None:
            return None  # already closing, or never started
        self.closing = True
        self.conn.mark_closing()
        if self.ended or not self.accepted or self.ws.state not in (ConnectionState.OPEN,
                                                                     ConnectionState.REMOTE_CLOSING):
            # Nothing to say at the WebSocket level (never upgraded, already
            # closed, or broken): close the connection under it.
            logger.log("ws_close_skipped", conn_id=self.conn_id, state=self.ws.state.name)
            self.ended = True
            return self.conn.close()
        # In REMOTE_CLOSING the server closed first and this frame is our
        # reply; in OPEN we start the close and wait for the server's reply.
        logger.log("ws_closing", conn_id=self.conn_id, code=code, reason=reason)
        try:
            self.conn.send(self.ws.send(CloseConnection(code=code, reason=reason)))
        except OSError:
            pass  # the connection is gone: closing it below just tidies up
        if self.ws.state is ConnectionState.CLOSED:
            self.ended = True
            logger.log("ws_closed", conn_id=self.conn_id, initiator="server")
            return self.conn.close()
        self.timer = self.conn.loop.call_later(CLOSE_TIMEOUT, self._close_timeout)
        return None

    def _close_timeout(self):
        self.timer = None
        logger.log("ws_close_unacknowledged", conn_id=self.conn_id, why="timeout")
        self.ended = True
        return self.conn.close()

    def _cancel_timer(self):
        if self.timer is not None:
            self.timer.cancel()
            self.timer = None


def _log_other_event(event, conn_id, during):
    # Anything we don't act on is still recorded, so nothing on the wire is silent.
    logger.log("ws_unhandled_event", conn_id=conn_id, during=during,
               ws_event=type(event).__name__, detail=repr(event))
