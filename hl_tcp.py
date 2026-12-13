import socket
import time
import logger # type: ignore

# How long connect() may take. Without a limit, an address that silently drops
# our packets would block it for the OS default, which can be minutes.
CONNECT_TIMEOUT = 5  # seconds


def tcp_open(hostname, port, timeout=CONNECT_TIMEOUT, *, conn_id):
    logger.log("dns_resolving", conn_id=conn_id, host=hostname, port=port)
    infos = socket.getaddrinfo(hostname, port, type=socket.SOCK_STREAM)
    family, addr = infos[0][0], infos[0][4]
    ip = addr[0]
    ips = [info[4][0] for info in infos]
    logger.log("dns_resolved", conn_id=conn_id, ips=ips)

    # Created after DNS so a DNS failure leaves nothing to close, and with the
    # address's family (IPv4 or IPv6) so the socket can actually reach it.
    sock = socket.socket(family, socket.SOCK_STREAM)
    logger.log("tcp_connecting", conn_id=conn_id, ip=ip, port=port)
    try:
        # The full sockaddr from getaddrinfo, so IPv6 keeps flowinfo/scope_id.
        sock.settimeout(timeout)
        sock.connect(addr)
        sock.settimeout(None)  # back to blocking: the timeout is for connect only
    except OSError as e:
        # The caller never receives this socket, so it must be closed here.
        # A timeout is an OSError too (socket.timeout), with error "timed out".
        logger.log("tcp_connect_failed", conn_id=conn_id, ip=ip, port=port,
                   error_type=type(e).__name__, error=str(e), timeout=timeout)
        sock.close()
        raise
    logger.log("tcp_opened", conn_id=conn_id)

    return sock

def recv_until(sock, deadline):
    """One recv() that gives up at `deadline` (a time.monotonic() value).
    Returns None on timeout, b"" if the peer closed, otherwise the data. The
    timeout is removed again afterwards so it never applies to sends."""
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        return None
    sock.settimeout(remaining)
    try:
        return sock.recv(65536)
    except socket.timeout:
        return None
    finally:
        sock.settimeout(None)

def tcp_close(sock_connected, *, conn_id):
    logger.log("tcp_closing", conn_id=conn_id)
    sock_connected.close()
    logger.log("tcp_closed", conn_id=conn_id)
