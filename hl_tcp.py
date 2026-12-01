import socket
import logger # type: ignore


def tcp_open(hostname, port, *, conn_id):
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
        sock.connect(addr)
    except OSError as e:
        # The caller never receives this socket, so it must be closed here.
        logger.log("tcp_connect_failed", conn_id=conn_id, ip=ip, port=port, error=str(e))
        sock.close()
        raise
    logger.log("tcp_opened", conn_id=conn_id)

    return sock

def tcp_close(sock_connected, *, conn_id):
    logger.log("tcp_closing", conn_id=conn_id)
    sock_connected.close()
    logger.log("tcp_closed", conn_id=conn_id)
