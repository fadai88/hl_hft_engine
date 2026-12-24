# Tests for the reactor: the event loop itself (wake-ups, timers, stop
# reasons), and the non-blocking connections on it, end to end against a
# local TLS server with its own throwaway certificate: TCP connect, TLS,
# WebSocket upgrade, messages, pings, both close handshakes, HTTP, and the
# timeout and failure paths, and the kernel receive timestamps.
#
# Needs the openssl command (for the certificate). Usage: python3 test_event_loop.py
import json
import os
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time

import h11
from wsproto import WSConnection, ConnectionType
from wsproto.events import (Request, AcceptConnection, TextMessage, Ping, Pong,
                            CloseConnection)

import event_loop
import hl_conn
import hl_http
import hl_ws
import logger
import main
import queues

failures = 0


def check(name, condition, detail=""):
    global failures
    if not condition:
        failures += 1
    print(f"{'ok  ' if condition else 'FAIL'}  {name}" + ("" if condition else f": {detail}"))


def elapsed(func):
    start = time.monotonic()
    result = func()
    return result, time.monotonic() - start


tmp = tempfile.mkdtemp()
log_path = os.path.join(tmp, "test.jsonl")
logger.open_log(log_path)


def logged(conn_id=None):
    """Event names logged so far, for one connection or all."""
    with open(log_path) as f:
        events = [json.loads(line) for line in f]
    return [e["event"] for e in events if conn_id is None or e.get("conn_id") == conn_id]


# ---------------------------------------------------------------- the loop

loop = event_loop.EventLoop()

# 1. Nothing happens: run returns "timeout" when its time is up.
reason, took = elapsed(lambda: loop.run(0.2))
check("timeout: reason", reason == "timeout", reason)
check("timeout: on time", 0.19 <= took < 0.4, took)

# 2. after_events runs before the first wait, and its reason stops the loop.
calls = []
reason = loop.run(5, after_events=lambda: calls.append(1) or "stop")
check("after_events: runs first and stops", reason == "stop" and calls == [1], (reason, calls))

# 3. A put from another thread wakes a loop that would otherwise sleep 5 s.
q = queues.ActionQueue(loop.wakeup)
threading.Timer(0.1, q.put, args=("order",)).start()
taken = []
def take():
    item = q.poll()
    if item is None:
        return None
    taken.append(item)
    return "got it"
reason, took = elapsed(lambda: loop.run(5, after_events=take))
check("wake-up: item taken", reason == "got it" and taken == ["order"], (reason, taken))
check("wake-up: within 50 ms of the put", took < 0.15, took)

# 4. Many notifies before the loop looks: they're all drained, and the next
#    run sleeps again instead of waking at once.
for _ in range(10000):
    loop.wakeup.notify()  # fills the socket buffer: must not block or raise
loop.run(0.01)
reason, took = elapsed(lambda: loop.run(0.2))
check("many notifies: then sleeps again", reason == "timeout" and took >= 0.19, (reason, took))

# 5. call_later fires once, on time; a cancelled timer never fires.
fired = []
loop.call_later(0.1, lambda: fired.append("a") and None)
loop.call_later(0.1, lambda: fired.append("b") and None).cancel()
reason, took = elapsed(lambda: loop.run(1, after_events=lambda: "done" if fired else None))
check("call_later: fires once, on time", fired == ["a"] and 0.09 <= took < 0.2, (fired, took))
loop.run(0.2)
check("call_later: cancelled one never fires", fired == ["a"], fired)

# 6. call_every keeps its pace, and a timer's reason stops the loop.
ticks = []
every = loop.call_every(0.1, lambda: ticks.append(time.monotonic()) and None)
loop.run(0.55)
every.cancel()
check("call_every: 5 ticks in 0.55 s", len(ticks) == 5, len(ticks))
loop.call_later(0.05, lambda: "from timer")
check("timer reason is returned", loop.run(1) == "from timer")

# 7. call_soon_threadsafe runs on the loop's thread.
ran_on = []
threading.Thread(target=lambda: loop.call_soon_threadsafe(
    lambda: ran_on.append(threading.current_thread().name) or "ran")).start()
check("call_soon_threadsafe: runs on the loop thread",
      loop.run(1) == "ran" and ran_on == [threading.current_thread().name], ran_on)

# 7b. Two callbacks from other threads, and the first stops the loop: the
#     second must still run on the next run(), not wait for some unrelated
#     wake-up (the wake-up byte for both was drained before the first ran).
ran = []
loop.call_soon_threadsafe(lambda: ran.append(1) or "first stops")
loop.call_soon_threadsafe(lambda: ran.append(2) or None)
check("thread callbacks: first stops the loop", loop.run(1) == "first stops" and ran == [1], ran)
reason, took = elapsed(lambda: loop.run(1, after_events=lambda: "done" if 2 in ran else None))
check("thread callbacks: second runs at once afterwards", ran == [1, 2] and took < 0.1, (ran, took))

# 8. A readable socket calls its callback; a removed one never again.
a, b = socket.socketpair()
loop.add_reader(a, lambda: a.recv(10).decode())
b.send(b"hello")
check("callback: its reason is returned", loop.run(1) == "hello")
loop.remove_reader(a)
b.send(b"again")
check("removed reader: not called", loop.run(0.1) == "timeout" and not loop.has_reader(a))

# 9. want_write: writability reported only while asked for.
writes = []
c, d = socket.socketpair()
loop.add_reader(c, lambda: None, lambda: writes.append(1) or "writable")
check("want_write off: not reported", loop.run(0.1) == "timeout" and writes == [])
loop.want_write(c, True)
check("want_write on: reported", loop.run(0.1) == "writable" and writes == [1])
loop.remove_reader(c)

# 10. An exception in a callback leaves run().
e, f = socket.socketpair()
def boom():
    raise ConnectionError("broken")
loop.add_reader(e, boom)
f.send(b"x")
try:
    loop.run(1)
    check("callback exception: propagates", False)
except ConnectionError:
    check("callback exception: propagates", True)
loop.remove_reader(e)

# 11. A crashing reader thread wakes the loop at once and reports itself
#     dead, even though the thread may still be finishing.
bad_log = os.path.join(tmp, "bad.jsonl")
with open(bad_log, "w") as bad:
    bad.write("not json\n")
crash = main.Reader(bad_log, loop.wakeup)
sys.stderr = open(os.devnull, "w")  # the thread prints its traceback
crash.start()
reason, took = elapsed(lambda: loop.run(5, after_events=lambda: None if crash.is_alive() else "dead"))
crash.join()
sys.stderr = sys.__stderr__
check("dead reader: noticed", reason == "dead", reason)
check("dead reader: within 150 ms, thread start included", took < 0.15, took)
check("dead reader: reason kept", crash.error is not None and "JSONDecodeError" in crash.error, crash.error)

# ------------------------------------------------------ connections, end to end

cert, key = os.path.join(tmp, "cert.pem"), os.path.join(tmp, "key.pem")
subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                "-keyout", key, "-out", cert, "-subj", "/CN=localhost",
                "-addext", "subjectAltName=DNS:localhost"],
               check=True, capture_output=True)
client_context = ssl.create_default_context(cafile=cert)
server_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
server_context.load_cert_chain(cert, key)

# Listen where the client's DNS lookup of "localhost" will connect first.
family, _, _, _, addr = socket.getaddrinfo("localhost", 0, type=socket.SOCK_STREAM)[0]


def serve(handler):
    """Accept one connection on a fresh port and run handler(sock) in a
    thread. Returns (port, thread, result dict for the handler to fill)."""
    listener = socket.socket(family, socket.SOCK_STREAM)
    listener.bind(addr)
    listener.listen(1)
    result = {}
    def run():
        conn, _ = listener.accept()
        try:
            handler(conn, result)
        except Exception as e:
            result["error"] = repr(e)
        finally:
            conn.close()
            listener.close()
    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    return listener.getsockname()[1], thread, result


def server_ws(conn, result, script):
    """TLS + WebSocket server side: upgrade, then script(tls, ws, result)."""
    tls = server_context.wrap_socket(conn, server_side=True)
    ws = WSConnection(ConnectionType.SERVER)
    while True:
        ws.receive_data(tls.recv(65536))
        if any(isinstance(ev, Request) for ev in ws.events()):
            break
    script(tls, ws, result)


def receive_events(tls, ws, until):
    """Server side: read until an event of type `until` arrives."""
    while True:
        data = tls.recv(65536)
        if not data:
            return []
        ws.receive_data(data)
        events = list(ws.events())
        if any(isinstance(ev, until) for ev in events):
            return events


def client(port, protocol, conn_id):
    conn = hl_conn.TlsConnection(loop, "localhost", port, protocol, conn_id=conn_id,
                                 ssl_context=client_context)
    conn.start()
    return conn


def run_until(predicate, timeout=5):
    return loop.run(timeout, after_events=lambda: "yes" if predicate() else None)


# 12. WebSocket, the whole life: the first message arrives in the same packet
#     as the 101; a ping is answered; a message each way; we close first.
def script_full(tls, ws, result):
    tls.sendall(ws.send(AcceptConnection()) + ws.send(TextMessage(data="first")))
    tls.sendall(ws.send(Ping(payload=b"hb")))
    # The client answers the ping as soon as it reads it, before the test
    # sends its message.
    result["pong"] = bool(receive_events(tls, ws, Pong))
    events = receive_events(tls, ws, TextMessage)
    result["got"] = [ev.data for ev in events if isinstance(ev, TextMessage)]
    tls.sendall(ws.send(TextMessage(data="echo")))
    events = receive_events(tls, ws, CloseConnection)
    close = [ev for ev in events if isinstance(ev, CloseConnection)][0]
    tls.sendall(ws.send(close.response()))
    tls.unwrap()  # our close_notify, after reading the client's

port, thread, result = serve(lambda conn, res: server_ws(conn, res, script_full))
received = []
ws = hl_ws.WsProtocol("localhost", "/ws", on_message=received.append)
conn = client(port, ws, "ws_full")
check("ws: opens", run_until(ws.is_open) == "yes", logged("ws_full"))
check("ws: first message, sent with the 101, received",
      run_until(lambda: "first" in received) == "yes", received)
ws.send_text("hello")
run_until(lambda: "echo" in received)
check("ws: message each way", received == ["first", "echo"] and result.get("got") == ["hello"],
      (received, result))
check("ws: ping answered", "ws_pong" in logged("ws_full") and result.get("pong"), logged("ws_full"))
ws.close()
check("ws: closed politely", run_until(lambda: conn.state == hl_conn.CLOSED) == "yes", conn.state)
thread.join(2)
events = logged("ws_full")
check("ws: log order",
      events[:3] == ["dns_resolving", "dns_resolved", "tcp_connecting"]
      and events.index("tcp_opened") < events.index("tls_handshake_done") < events.index("ws_accepted")
      and events[-5:] == ["ws_closed", "tls_closing", "tls_closed", "tcp_closing", "tcp_closed"],
      events)
check("ws: server saw no error", "error" not in result, result)

# Kernel receive timestamps (step 8): every event a received packet caused
# carries the kernel's time for it, a little before the event's own ts;
# events nothing received caused carry none.
with open(log_path) as f:
    full = [json.loads(line) for line in f if '"ws_full"' in line]
received_events = [e for e in full if e["event"] == "ws_receive"]
check("kernel ts: timestamping on", any(e["event"] == "tcp_opened" and e.get("kernel_timestamps")
                                        for e in full), full[:5])
check("kernel ts: on every received message", received_events and all("kernel_ts" in e for e in received_events),
      received_events)
check("kernel ts: before the event, by under 1 s",
      all(0 <= e["ts"] - e["kernel_ts"] < 1_000_000_000 for e in received_events),
      [(e["ts"] - e["kernel_ts"]) for e in received_events])
check("kernel ts: also on the pong it caused", all("kernel_ts" in e for e in full if e["event"] == "ws_pong"))
sent = [e for e in full if e["event"] == "ws_send"]
check("kernel ts: not on our own send", sent and all("kernel_ts" not in e for e in sent), sent)

# 13. The server closes the WebSocket first: answered, and the loop stops.
def script_server_closes(tls, ws, result):
    tls.sendall(ws.send(AcceptConnection()))
    tls.sendall(ws.send(CloseConnection(code=1001, reason="going away")))
    receive_events(tls, ws, CloseConnection)
    result["reply"] = True

port, thread, result = serve(lambda conn, res: server_ws(conn, res, script_server_closes))
ws = hl_ws.WsProtocol("localhost", "/ws")
conn = client(port, ws, "ws_peer")
check("ws peer close: loop stops", loop.run(5) == "ws_closed_by_peer", logged("ws_peer"))
thread.join(2)
check("ws peer close: replied", result.get("reply") is True, result)
ws.close()
run_until(lambda: conn.state == hl_conn.CLOSED)
check("ws peer close: then closed without raising", conn.state == hl_conn.CLOSED, conn.state)

# 14. The server drops TCP in the middle of the session: raises, and the
#     connection leaves the loop (a socket at end of file would spin it).
def script_drop(tls, ws, result):
    tls.sendall(ws.send(AcceptConnection()))
    time.sleep(0.2)

port, thread, result = serve(lambda conn, res: server_ws(conn, res, script_drop))
ws = hl_ws.WsProtocol("localhost", "/ws")
conn = client(port, ws, "ws_drop")
run_until(ws.is_open)
try:
    loop.run(5)
    check("ws dropped: raises", False)
except (ConnectionError, ssl.SSLError):
    check("ws dropped: raises", True)
check("ws dropped: broken and out of the loop",
      conn.state == hl_conn.BROKEN and not ws.is_open() and not loop.has_reader(conn.sock), conn.state)
ws.close()
check("ws dropped: close tidies up", conn.state == hl_conn.CLOSED and logged("ws_drop")[-1] == "tcp_closed",
      logged("ws_drop"))

# 14b. Keep-alive: pings go out on schedule; a server that answers keeps
#      the connection alive, one that goes silent gets it declared dead.
hl_ws.KEEPALIVE_CHECK, saved_check = 0.05, hl_ws.KEEPALIVE_CHECK

def script_pong(tls, ws, result):
    tls.sendall(ws.send(AcceptConnection()))
    result["pings"] = 0
    tls.settimeout(2)
    try:
        while True:
            events = receive_events(tls, ws, TextMessage)
            if not events:
                return
            for ev in events:
                if isinstance(ev, TextMessage) and ev.data == '{"method": "ping"}':
                    result["pings"] += 1
                    if result.get("answer", True):
                        tls.sendall(ws.send(TextMessage(data='{"channel":"pong"}')))
    except (socket.timeout, ssl.SSLError, OSError):
        pass

port, thread, result = serve(lambda conn, res: server_ws(conn, res, script_pong))
ws = hl_ws.WsProtocol("localhost", "/ws")
conn = client(port, ws, "ws_alive")
run_until(ws.is_open)
ws.keep_alive('{"method": "ping"}', 0.2, 0.5)
check("keep-alive: answered pings keep it open", loop.run(1.2) == "timeout" and ws.is_open(), logged("ws_alive"))
check("keep-alive: a ping about every 0.2 s", 4 <= logged("ws_alive").count("ws_send") <= 7,
      logged("ws_alive").count("ws_send"))
ws.close()
run_until(lambda: conn.state == hl_conn.CLOSED)
thread.join(3)

def script_mute(tls, ws, result):
    result["answer"] = False
    script_pong(tls, ws, result)

port, thread, result = serve(lambda conn, res: server_ws(conn, res, script_mute))
ws = hl_ws.WsProtocol("localhost", "/ws")
conn = client(port, ws, "ws_mute")
run_until(ws.is_open)
ws.keep_alive('{"method": "ping"}', 0.2, 0.5)
start = time.monotonic()
try:
    loop.run(3)
    check("silence: declared dead", False)
except TimeoutError:
    took = time.monotonic() - start
    check("silence: declared dead after about 0.5 s", 0.45 <= took < 0.8 and "ws_silent" in logged("ws_mute"),
          (took, logged("ws_mute")))
check("silence: broken and out of the loop", conn.state == hl_conn.BROKEN and not loop.has_reader(conn.sock))
ws.close()
thread.join(3)
hl_ws.KEEPALIVE_CHECK = saved_check

# 15. HTTP: one request, the response, and the connection closes itself.
def server_http(conn, result):
    tls = server_context.wrap_socket(conn, server_side=True)
    h = h11.Connection(our_role=h11.SERVER)
    while True:
        h.receive_data(tls.recv(65536))
        event = h.next_event()
        while event is not h11.NEED_DATA and not isinstance(event, h11.EndOfMessage):
            if isinstance(event, h11.Request):
                result["target"] = event.target
            event = h.next_event()
        if isinstance(event, h11.EndOfMessage):
            break
    body = b'{"universe": []}'
    tls.sendall(h.send(h11.Response(status_code=200, headers=[("Content-Length", str(len(body)))]))
                + h.send(h11.Data(data=body)) + h.send(h11.EndOfMessage()))
    try:
        tls.recv(65536)  # the client's close_notify
        tls.unwrap()
    except (ssl.SSLError, OSError):
        pass

port, thread, result = serve(server_http)
http = hl_http.HttpProtocol("localhost", "/info", b'{"type": "meta"}')
conn = client(port, http, "http_t")
run_until(lambda: conn.state == hl_conn.CLOSED)
thread.join(2)
check("http: response", http.response == (200, b'{"universe": []}'), http.response)
check("http: request seen by server", result.get("target") == b"/info", result)
check("http: connection closed after the response", conn.state == hl_conn.CLOSED, logged("http_t"))

# 16. A server that accepts TCP and then says nothing: the TLS handshake
#     times out, instead of waiting forever.
hl_conn.HANDSHAKE_TIMEOUT, saved = 0.3, hl_conn.HANDSHAKE_TIMEOUT
port, thread, result = serve(lambda conn, res: time.sleep(1))
conn = client(port, hl_ws.WsProtocol("localhost", "/ws"), "tls_silent")
try:
    _, took = elapsed(lambda: loop.run(5))
    check("silent server: handshake times out", False)
except TimeoutError:
    check("silent server: handshake times out", "tls_handshake_timeout" in logged("tls_silent"),
          logged("tls_silent"))
hl_conn.HANDSHAKE_TIMEOUT = saved
conn.close()
check("silent server: closed", conn.state == hl_conn.CLOSED)

# 17. TLS works but the upgrade is never answered: times out too.
hl_ws.HANDSHAKE_TIMEOUT, saved = 0.3, hl_ws.HANDSHAKE_TIMEOUT
def server_tls_only(conn, result):
    tls = server_context.wrap_socket(conn, server_side=True)  # kept: dropping it closes the socket
    time.sleep(1)
    tls.close()
port, thread, result = serve(server_tls_only)
ws = hl_ws.WsProtocol("localhost", "/ws")
conn = client(port, ws, "ws_silent")
try:
    loop.run(5)
    check("no upgrade answer: times out", False)
except TimeoutError:
    check("no upgrade answer: times out", "ws_upgrade_timeout" in logged("ws_silent"), logged("ws_silent"))
hl_ws.HANDSHAKE_TIMEOUT = saved
ws.close()
check("no upgrade answer: closed", conn.state == hl_conn.CLOSED)

# 18. Nothing listening: the connect fails and says so.
closed_port_sock = socket.socket(family, socket.SOCK_STREAM)
closed_port_sock.bind(addr)
closed_port = closed_port_sock.getsockname()[1]
closed_port_sock.close()
conn = client(closed_port, hl_ws.WsProtocol("localhost", "/ws"), "refused")
try:
    loop.run(5)
    check("refused: raises", False)
except ConnectionError:
    check("refused: raises", "tcp_connect_failed" in logged("refused"), logged("refused"))
conn.close()

# 19. The timer event the session logs every second.
main.TIMER_INTERVAL, saved = 0.1, main.TIMER_INTERVAL
ticker = main.Ticker(loop)
loop.run(0.35)
main.TIMER_INTERVAL = saved
check("timer events logged", logged().count("timer") == 3 and ticker.count == 3, ticker.count)
with open(log_path) as f:
    timers = [json.loads(line) for line in f if '"timer"' in line]
check("kernel ts: not on timer events", all("kernel_ts" not in e for e in timers), timers)

loop.close()
logger.close_log()

print("PASS: all event loop cases" if failures == 0 else f"FAIL: {failures} cases")
sys.exit(1 if failures else 0)
