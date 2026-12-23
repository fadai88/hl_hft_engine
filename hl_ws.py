import ssl, time
from wsproto import WSConnection, ConnectionType
from wsproto.connection import ConnectionState
from wsproto.events import Request, AcceptConnection, RejectConnection, CloseConnection, TextMessage, Ping
from wsproto.utilities import RemoteProtocolError
import hl_tcp, hl_tls, logger

# How long the WebSocket upgrade may take, from sending the request to the
# server's answer. Without a limit, a silent server would block recv() forever.
HANDSHAKE_TIMEOUT = 10  # seconds

def ws_handshake(sock, ssl_obj, incoming, outgoing, hostname, path, timeout=HANDSHAKE_TIMEOUT, *, conn_id):
    ws = WSConnection(ConnectionType.CLIENT)
    payload = ws.send(Request(host=hostname, target=path))
    logger.log("ws_upgrade_request", conn_id=conn_id, payload=payload.decode())
    ssl_obj.write(payload)
    hl_tls.flush_outgoing(sock, outgoing)
    deadline = time.monotonic() + timeout
    while True:
        data = hl_tcp.recv_until(sock, deadline)
        if data is None:
            logger.log("ws_upgrade_timeout", conn_id=conn_id, timeout=timeout)
            raise TimeoutError(f"no WebSocket upgrade answer within {timeout} s")
        if not data:
            logger.log("tcp_closed_by_peer", conn_id=conn_id)
            raise ConnectionError("Connection closed by server")
        incoming.write(data)
        try:
            while True:
                try:
                    incoming_data = ssl_obj.read(65536)
                    if not incoming_data:
                        logger.log("tls_closed_by_peer", conn_id=conn_id)
                        raise ConnectionError("server closed the connection during WebSocket handshake")
                    ws.receive_data(incoming_data)
                except ssl.SSLWantReadError:
                    break
                for event in ws.events():
                    if isinstance(event, AcceptConnection):
                        # Bytes that arrived after the 101 may still be buffered in
                        # `incoming`, in OpenSSL, or inside `ws` itself. Every reader
                        # after this point must process those before calling recv().
                        logger.log("ws_accepted", conn_id=conn_id)
                        return ws
                    elif isinstance(event, RejectConnection):
                        headers = [(name.decode(), value.decode()) for name, value in event.headers]
                        logger.log("ws_upgrade_rejected", conn_id=conn_id, status_code=event.status_code, headers=headers)
                        raise ConnectionError(f"WebSocket upgrade rejected: {event.status_code}")
        except (ssl.SSLError, RemoteProtocolError) as e:
            logger.log("ws_upgrade_error", conn_id=conn_id, error=str(e))
            raise

def ws_send_event(sock, ssl_obj, outgoing, ws, event):
    payload = ws.send(event)
    ssl_obj.write(payload)
    hl_tls.flush_outgoing(sock, outgoing)

def ws_send_text(sock, ssl_obj, outgoing, ws, text, *, conn_id):
    logger.log("ws_send", conn_id=conn_id, payload=text)
    ws_send_event(sock, ssl_obj, outgoing, ws, TextMessage(data=text))

def _feed_ws(ssl_obj, ws):
    # Moves everything TLS can already decrypt into wsproto, without touching the
    # socket. Returns False once the server's close_notify has been read.
    while True:
        try:
            incoming_data = ssl_obj.read(65536)
        except ssl.SSLWantReadError:
            return True
        if not incoming_data:
            return False
        ws.receive_data(incoming_data)

def _log_other_event(event, conn_id, during):
    # Anything we don't act on is still recorded, so nothing on the wire is silent.
    logger.log("ws_unhandled_event", conn_id=conn_id, during=during,
               ws_event=type(event).__name__, detail=repr(event))

class WsReader:
    """Receives on one open WebSocket inside an EventLoop.

    Register on_readable for the socket. Every complete text message is
    logged as ws_receive, then passed to on_message(text), for the network
    thread's own bookkeeping (the state machine reads messages from the log,
    never from here). Pings are answered, and a close from the server is
    replied to and stops the loop.

    The socket is switched to non-blocking: the loop only calls on_readable
    when the kernel has data, and sends still wait (flush_outgoing sets its
    own timeout and restores this mode afterwards).
    """

    def __init__(self, sock, ssl_obj, incoming, outgoing, ws, *, conn_id, on_message=None):
        self.sock, self.ssl_obj, self.incoming, self.outgoing, self.ws = sock, ssl_obj, incoming, outgoing, ws
        self.conn_id = conn_id
        self.on_message = on_message
        self.chunks = []      # parts of a text message still arriving
        self.broken = False   # set once receiving failed or the server closed
        sock.setblocking(False)

    def on_readable(self):
        """EventLoop callback. Returns "ws_closed_by_peer" after a close from
        the server, else None; raises if the connection broke."""
        try:
            data = self.sock.recv(65536)
        except BlockingIOError:
            data = None  # woken without data: nothing new from the kernel
        except OSError:
            self.broken = True
            raise
        if data is not None:
            if not data:
                self.broken = True
                logger.log("tcp_closed_by_peer", conn_id=self.conn_id)
                raise ConnectionError("Connection closed by server")
            self.incoming.write(data)
        return self.process_buffered()

    def process_buffered(self):
        """Handle everything already buffered (MemoryBIO, OpenSSL, wsproto),
        without touching the socket. Call it once before the first wait too:
        bytes that arrived with the handshake's 101 may be buffered, and the
        kernel, so epoll, knows nothing about those."""
        conn_id = self.conn_id
        try:
            tls_open = _feed_ws(self.ssl_obj, self.ws)
            for event in self.ws.events():
                if isinstance(event, Ping):
                    logger.log("ws_ping_received", conn_id=conn_id, payload=bytes(event.payload).hex())
                    pong = event.response()
                    logger.log("ws_pong", conn_id=conn_id, payload=bytes(pong.payload).hex())
                    ws_send_event(self.sock, self.ssl_obj, self.outgoing, self.ws, event=pong)
                elif isinstance(event, TextMessage):
                    self.chunks.append(event.data)
                    if event.message_finished:
                        text = "".join(self.chunks)
                        self.chunks = []
                        logger.log("ws_receive", conn_id=conn_id, payload=text)
                        if self.on_message is not None:
                            self.on_message(text)
                elif isinstance(event, CloseConnection):
                    self.broken = True
                    logger.log("ws_closed_by_peer", conn_id=conn_id, code=event.code, reason=event.reason)
                    reply = event.response()
                    logger.log("ws_close_reply", conn_id=conn_id, code=reply.code, reason=reply.reason)
                    ws_send_event(self.sock, self.ssl_obj, self.outgoing, self.ws, event=reply)
                    return "ws_closed_by_peer"
                else:
                    _log_other_event(event, conn_id, during="receive")
        except (ssl.SSLError, RemoteProtocolError) as e:
            self.broken = True
            logger.log("protocol_error", conn_id=conn_id, error=str(e))
            raise
        except OSError:
            self.broken = True  # a pong or close reply couldn't be sent
            raise
        if not tls_open:
            self.broken = True
            logger.log("tls_closed_by_peer", conn_id=conn_id)
            raise ConnectionError("server closed the connection")
        return None


def ws_close(sock, ssl_obj, incoming, outgoing, ws, code=1000, reason="client closing", timeout=5, *, conn_id):
    if ws.state not in (ConnectionState.OPEN, ConnectionState.REMOTE_CLOSING):
        logger.log("ws_close_skipped", conn_id=conn_id, state=ws.state.name)
        return
    # In REMOTE_CLOSING the server closed first and this frame is our reply;
    # in OPEN we start the close and must wait for the server's reply.
    logger.log("ws_closing", conn_id=conn_id, code=code, reason=reason)
    ws_send_event(sock, ssl_obj, outgoing, ws, CloseConnection(code=code, reason=reason))

    if ws.state is ConnectionState.CLOSED:
        logger.log("ws_closed", conn_id=conn_id, initiator="server")
        return
    deadline = time.monotonic() + timeout
    try:
        while True:
            # Same rule as ws_receive: the server's close reply may already be
            # buffered, so look there before waiting on the socket.
            tls_open = _feed_ws(ssl_obj, ws)
            for event in ws.events():
                if isinstance(event, CloseConnection):
                    logger.log("ws_closed", conn_id=conn_id, initiator="client", code=event.code, reason=event.reason)
                    return
                # Messages still in flight before the server's close reply are
                # dropped, but recorded.
                _log_other_event(event, conn_id, during="close")
            if not tls_open:
                logger.log("ws_close_unacknowledged", conn_id=conn_id, why="tls_closed_by_peer")
                return

            data = hl_tcp.recv_until(sock, deadline)
            if data is None:
                logger.log("ws_close_unacknowledged", conn_id=conn_id, why="timeout")
                return
            if not data:
                logger.log("ws_close_unacknowledged", conn_id=conn_id, why="tcp_closed_by_peer")
                return
            incoming.write(data)
    except (ConnectionResetError, BrokenPipeError):
        logger.log("ws_close_unacknowledged", conn_id=conn_id, why="connection_reset")
    except (ssl.SSLError, RemoteProtocolError) as e:
        logger.log("ws_close_error", conn_id=conn_id, error=str(e))
        raise
