import ssl, time
from wsproto import WSConnection, ConnectionType
from wsproto.connection import ConnectionState
from wsproto.events import Request, AcceptConnection, RejectConnection, CloseConnection, TextMessage, Ping
from wsproto.utilities import RemoteProtocolError
import hl_tcp, hl_tls, logger

# How long ws_receive may wait for data before calling on_idle again. It bounds
# how long a queued order can wait to be sent while the market is quiet.
IDLE_INTERVAL = 0.05  # seconds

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

def ws_receive(sock, ssl_obj, incoming, outgoing, ws, duration, *, conn_id, on_idle=None, on_message=None):
    """Receive and log messages until `duration` passes or the server closes.

    on_idle() runs between reads, at least every IDLE_INTERVAL; a true return
    value stops receiving. on_message(text) runs for each complete text
    message, after it's logged: for the network thread's own bookkeeping
    (the state machine reads messages from the log, never from here).
    """
    chunks = []
    deadline = time.monotonic() + duration
    try:
        while True:
            # Process what is already buffered (MemoryBIO, OpenSSL, wsproto)
            # before blocking: the kernel socket knows nothing about those bytes.
            tls_open = _feed_ws(ssl_obj, ws)
            for event in ws.events():
                if isinstance(event, Ping):
                    logger.log("ws_ping_received", conn_id=conn_id, payload=bytes(event.payload).hex())
                    pong = event.response()
                    logger.log("ws_pong", conn_id=conn_id, payload=bytes(pong.payload).hex())
                    ws_send_event(sock, ssl_obj, outgoing, ws, event=pong)
                elif isinstance(event, TextMessage):
                    chunks.append(event.data)
                    if event.message_finished:
                        text = "".join(chunks)
                        chunks = []
                        logger.log("ws_receive", conn_id=conn_id, payload=text)
                        if on_message is not None:
                            on_message(text)
                elif isinstance(event, CloseConnection):
                    logger.log("ws_closed_by_peer", conn_id=conn_id, code=event.code, reason=event.reason)
                    reply = event.response()
                    logger.log("ws_close_reply", conn_id=conn_id, code=reply.code, reason=reply.reason)
                    ws_send_event(sock, ssl_obj, outgoing, ws, event=reply)
                    return
                else:
                    _log_other_event(event, conn_id, during="receive")
            if not tls_open:
                logger.log("tls_closed_by_peer", conn_id=conn_id)
                raise ConnectionError("server closed the connection")

            # Let the caller do its own work (e.g. send queued orders) between
            # reads. A true return value means it has what it was waiting for.
            if on_idle is not None and on_idle():
                logger.log("ws_receive_stopped", conn_id=conn_id, by="on_idle")
                return
            # With an on_idle callback, wake up at least every IDLE_INTERVAL
            # so it runs even when no data arrives.
            wait_until = deadline
            if on_idle is not None:
                wait_until = min(deadline, time.monotonic() + IDLE_INTERVAL)
            data = hl_tcp.recv_until(sock, wait_until)
            if data is None:
                if time.monotonic() < deadline:
                    continue  # only the short wait ran out: go round again
                logger.log("ws_receive_timeout", conn_id=conn_id, duration=duration)
                return
            if not data:
                logger.log("tcp_closed_by_peer", conn_id=conn_id)
                raise ConnectionError("Connection closed by server")
            incoming.write(data)
    except (ssl.SSLError, RemoteProtocolError) as e:
        logger.log("protocol_error", conn_id=conn_id, error=str(e))
        raise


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
