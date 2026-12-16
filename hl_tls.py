import ssl, socket, time
import hl_tcp, logger # type: ignore

# How long the whole TLS handshake may take. Without a limit, a server that
# accepts the TCP connection and then says nothing would block recv() forever.
HANDSHAKE_TIMEOUT = 10  # seconds


# How long one flush of outgoing bytes may take. A few hundred bytes never fill
# a healthy connection's send buffer, so running out means the connection is
# dead, not slow.
SEND_TIMEOUT = 2  # seconds


def flush_outgoing(sock, outgoing, timeout=SEND_TIMEOUT):
    # Restores the socket's previous timeout afterwards: tls_close relies on
    # its own 5 s timeout for the recv that follows a flush.
    previous = sock.gettimeout()
    sock.settimeout(timeout)
    try:
        while True:
            data = outgoing.read()
            if not data:
                break
            sock.sendall(data)
    except socket.timeout:
        # sendall may have sent part of the data: the stream is now unusable.
        raise TimeoutError(f"send not finished within {timeout} s: connection lost") from None
    finally:
        sock.settimeout(previous)

def tls_handshake(sock, hostname, timeout=HANDSHAKE_TIMEOUT, *, conn_id):
    context = ssl.create_default_context()
    incoming = ssl.MemoryBIO()
    outgoing = ssl.MemoryBIO()

    ssl_obj = context.wrap_bio(
        incoming,
        outgoing,
        server_hostname=hostname
    )
    logger.log("tls_handshake_start", conn_id=conn_id)
    deadline = time.monotonic() + timeout
    while True:
        try:
            ssl_obj.do_handshake()
            flush_outgoing(sock, outgoing)
            break
        except ssl.SSLWantReadError:
            # The SSL object needs more data to continue the handshake
            flush_outgoing(sock, outgoing)
            # Receive more data from the server
            received_data = hl_tcp.recv_until(sock, deadline)
            if received_data is None:
                logger.log("tls_handshake_timeout", conn_id=conn_id, timeout=timeout)
                raise TimeoutError(f"TLS handshake not finished within {timeout} s")
            if not received_data:
                logger.log("tcp_closed_by_peer", conn_id=conn_id)
                raise ConnectionError("Connection closed by server")
            incoming.write(received_data)
    logger.log("tls_handshake_done", conn_id=conn_id, tls_version=ssl_obj.version())
    return ssl_obj, incoming, outgoing

def tls_close(sock, ssl_obj, incoming, outgoing, timeout=5, *, conn_id):
    # Send our close_notify, then wait for the server's. Many servers just drop
    # the TCP connection instead of replying, which is fine: we only record it.
    logger.log("tls_closing", conn_id=conn_id)
    sock.settimeout(timeout)
    outcome = "peer_replied"
    try:
        while True:
            try:
                ssl_obj.unwrap()
                # If the server's close_notify had already arrived, unwrap()
                # succeeds on the first call without raising, and our own
                # close_notify is still sitting in `outgoing`: send it.
                flush_outgoing(sock, outgoing)
                break
            except ssl.SSLWantReadError:
                flush_outgoing(sock, outgoing)
                received_data = sock.recv(65536)
                if not received_data:
                    outcome = "tcp_closed_by_peer"
                    break
                incoming.write(received_data)
    except socket.timeout:
        outcome = "timeout"
    except (ConnectionResetError, BrokenPipeError):
        outcome = "connection_reset"
    logger.log("tls_closed", conn_id=conn_id, outcome=outcome)
