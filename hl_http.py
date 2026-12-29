# One HTTP/1.1 request and its response over an hl_conn.TlsConnection,
# driven by the event loop. h11 does the parsing; nothing here touches a socket.
import time

import h11

import logger

# How long the whole response may take, from the request to its last byte.
RESPONSE_TIMEOUT = 10  # seconds


class HTTPStatusError(Exception):
    """The server answered, but not with the status code we needed."""


class HttpProtocol:
    """Sends one request as soon as the connection is open (a POST of `body`,
    or a GET when body is None), collects the response (`response` is
    (status code, body bytes) once it's complete), then closes the
    connection. `secret_headers` are sent but logged as "<redacted>": an
    auth token, say."""

    def __init__(self, host, path, body, *, secret_headers=()):
        self.host, self.path, self.body = host, path, body
        self.secret_headers = list(secret_headers)
        self.conn = None  # set by TlsConnection
        self.h11 = h11.Connection(our_role=h11.CLIENT)
        self.status_code = None
        self.body_received = bytearray()
        self.response = None
        self.completed_ns = None  # time.time_ns() when the response was complete
        self.timer = None

    @property
    def conn_id(self):
        return self.conn.conn_id

    def on_open(self):
        if self.body is not None:
            headers = [("Host", self.host),
                       ("Content-Type", "application/json"),
                       ("Content-Length", str(len(self.body))),
                       # We close after the response anyway; tell the server.
                       ("Connection", "close")]
            request = h11.Request(method="POST", target=self.path, headers=headers + self.secret_headers)
            parts = (self.h11.send(request), self.h11.send(h11.Data(data=self.body)),
                     self.h11.send(h11.EndOfMessage()))
        else:
            headers = [("Host", self.host), ("Connection", "close")]
            request = h11.Request(method="GET", target=self.path, headers=headers + self.secret_headers)
            parts = (self.h11.send(request), self.h11.send(h11.EndOfMessage()))
        payload = b"".join(chunk for chunk in parts if chunk)
        secret = {name.lower() for name, _ in self.secret_headers}
        logged = [(name, "<redacted>" if name.lower() in secret else value) for name, value in headers]
        logged += [(name, "<redacted>") for name, _ in self.secret_headers]
        logger.log("http_request", conn_id=self.conn_id, method=request.method.decode(),
                   target=request.target.decode(), headers=logged,
                   body=self.body.decode("utf-8", errors="replace") if self.body is not None else None)
        self.timer = self.conn.loop.call_later(RESPONSE_TIMEOUT, self._timeout)
        return self.conn.send(payload)

    def _timeout(self):
        self.timer = None
        logger.log("http_response_timeout", conn_id=self.conn_id, timeout=RESPONSE_TIMEOUT,
                   status_code=self.status_code, body_bytes_received=len(self.body_received))
        return self.conn.fail(TimeoutError(f"no complete HTTP response within {RESPONSE_TIMEOUT} s"),
                               "http_response_timeout")

    def on_data(self, data):
        if self.response is not None:
            return None  # one request per connection: nothing more is expected
        try:
            self.h11.receive_data(data)
            while True:
                event = self.h11.next_event()
                if event is h11.NEED_DATA:
                    return None
                if isinstance(event, h11.Response):
                    headers = [(name.decode("latin-1"), value.decode("latin-1")) for name, value in event.headers]
                    logger.log("http_response_headers", conn_id=self.conn_id,
                               status_code=event.status_code, headers=headers)
                    self.status_code = event.status_code
                elif isinstance(event, h11.Data):
                    self.body_received += event.data
                elif isinstance(event, h11.EndOfMessage):
                    # errors="replace": a proxy's error page in another encoding
                    # must still be logged, not crash the logging.
                    logger.log("http_response_body", conn_id=self.conn_id,
                               body=self.body_received.decode("utf-8", errors="replace"))
                    if self.timer is not None:
                        self.timer.cancel()
                        self.timer = None
                    self.completed_ns = time.time_ns()
                    self.response = (self.status_code, bytes(self.body_received))
                    # One request per connection: close it now, or a server
                    # closing the idle connection later would look like a
                    # failure in the middle of the session.
                    return self.conn.close()
        except h11.RemoteProtocolError as e:
            logger.log("http_protocol_error", conn_id=self.conn_id, error=str(e))
            return self.conn.fail(e, "http_protocol_error")

    def on_closed(self, why):
        if self.timer is not None:
            self.timer.cancel()
            self.timer = None

    def close(self):
        return self.conn.close()
