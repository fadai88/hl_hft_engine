import logger, hl_tcp, hl_tls, hl_http, hl_ws # type: ignore
import h11, json, time, threading
import log_reader
from wsproto.connection import ConnectionState
from wsproto.utilities import ProtocolError
import queue
import functools
import config
import dead_mans_switch
import event_loop
import hl_exchange

PORT = 443

def close_step(step, conn_id, func, *args):
    try:
        func(*args, conn_id=conn_id)
    except (OSError, ProtocolError) as e:
        logger.log("close_error", conn_id=conn_id, step=step, error_type=type(e).__name__, error=str(e))


class ReaderDiedError(Exception):
    """The reader thread stopped before session_end: nothing is deciding any more."""


class Reader:
    """The reader thread, the queue it puts actions on, and why it died if it did.

    One per session, created in main(), so two sessions in one process (in a
    test, say) can't share a queue.
    """

    def __init__(self, log_path, wakeup):
        # put() wakes the network thread's event loop, so an action is sent
        # as soon as it's decided.
        self.queue = event_loop.NotifyingQueue(wakeup)
        self.wakeup = wakeup
        self.error = None  # set if follow_log raised
        self.finished = False  # set as the thread ends, however it ends
        # daemon: if shutdown itself is interrupted (a second Ctrl+C) and never
        # writes session_end, the process can still exit instead of waiting
        # for this thread forever.
        self.thread = threading.Thread(target=self._run, args=(log_path,), name="log_reader",
                                       daemon=True)

    def _run(self, log_path):
        try:
            log_reader.follow_log(log_path, follow=True, q=self.queue)
        except BaseException as e:
            # Only the network thread writes the log, so the reason is kept
            # here for it to log once it notices this thread has gone.
            self.error = f"{type(e).__name__}: {e}"
            raise  # still prints the traceback on stderr
        finally:
            # However the thread ends, wake the event loop so it notices now,
            # not at its next timer. finished first: the thread itself is
            # still alive for a moment after this, and the loop may already
            # be asking.
            self.finished = True
            self.wakeup.notify()

    def start(self):
        self.thread.start()

    def is_alive(self):
        return self.thread.is_alive() and not self.finished

    def join(self):
        self.thread.join()


# How long the event loop may sleep with nothing happening: the dead man's
# switch renews and checks for unanswered requests at this resolution. The
# reader thread wakes the loop itself, so this isn't a polling delay.
TICK_INTERVAL = 0.5  # seconds


def drain_actions(reader, sender, switch):
    """The event loop's after_events while the session runs: carry out every
    action the reader thread has queued so far, without waiting for more.

    Then check the reader is still running. It only stops by itself at
    session_end, so if it's gone now it crashed, and nothing is deciding: with
    real orders, nothing would cancel them. End the session right away. The
    exception leaves the event loop, main() logs fatal_error and shuts down.
    Actions it queued before dying have been carried out above (or are by the
    handover, if it died a moment after that loop ended).
    """
    while True:
        try:
            item = reader.queue.get_nowait()
        except queue.Empty:
            break
        sender.execute(*item)  # a failed send raises: the session ends
    if not reader.is_alive():
        logger.log("reader_dead", error=reader.error)
        raise ReaderDiedError(reader.error)
    # Renew the dead man's switch when due; a failed or unconfirmed set
    # raises DeadMansSwitchError, which ends the session the same way.
    switch.tick()


# How long shutdown may take: long enough for an order still in flight to be
# answered (or time out into unknown after 10 s) and then cancelled, with the
# cancel's reply about 1 s later. If it runs out, orders may stay open: the
# exchange's dead man's switch is the fallback for that.
HANDOVER_TIMEOUT = 15.0  # seconds


def _execute_during_handover(sender, item):
    try:
        sender.execute(*item)
    except OSError:
        # Already logged as order_send_failed, and the sender now treats the
        # connection as closed. Keep going: every remaining action still gets
        # its action / action_not_sent lines, and the state machine sees those.
        pass


def ws_usable(ws_reader, sender):
    """True while the WebSocket can still carry requests and their replies."""
    return (ws_reader is not None and not ws_reader.broken
            and ws_reader.ws.state is ConnectionState.OPEN and sender.connection is not None)


def drop_ws(loop, ws_reader):
    """Stop waiting on a WebSocket that's broken or closed: a socket at end of
    file is readable forever, and would wake the loop in a busy loop."""
    if ws_reader is not None and loop.has_reader(ws_reader.sock):
        loop.remove_reader(ws_reader.sock)


def hand_over_actions(reader, sender, loop, ws_reader):
    """Shutdown handover, run before any connection is closed.

    Log shutdown_requested. From then on the state machine places nothing and
    cancels whatever is still open. Carry out its actions until the reader's
    HandoverDone marker says it's finished (every order final, or out of
    cancel attempts). The queue is FIFO, so by then every action it decided
    has been carried out and logged.

    While the WebSocket is usable, the event loop keeps receiving on it: the
    cancels' confirmations arrive there, and the state machine is waiting for
    them. Without it, the loop waits on the reader alone: cancels are then
    logged as not sent, which the state machine sees.

    `ws_reader` is the WsReader, or None if the WebSocket was never opened.

    Returns the HandoverDone marker, or None if the reader never sent it
    (timeout, dead reader).
    """
    logger.log("shutdown_requested")
    deadline = time.monotonic() + HANDOVER_TIMEOUT
    done = None

    def take_actions():
        """after_events for the loop: a reason to stop, or None."""
        nonlocal done
        while True:
            try:
                item = reader.queue.get_nowait()
            except queue.Empty:
                break
            if isinstance(item, log_reader.HandoverDone):
                done = item
                return "handover_done"
            _execute_during_handover(sender, item)
        # A dead reader will never send the marker; don't wait out the timeout.
        # Anything it queued before dying has been taken off above.
        return None if reader.is_alive() else "reader_dead"

    while True:
        if not ws_usable(ws_reader, sender):
            drop_ws(loop, ws_reader)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            logger.log("reader_handover_timeout", timeout=HANDOVER_TIMEOUT)
            return None
        try:
            reason = loop.run(remaining, after_events=take_actions, max_wait=TICK_INTERVAL)
        except (OSError, ProtocolError) as e:
            # The connection broke mid-handover (the reader is now marked
            # broken): carry on without it, until the same deadline.
            logger.log("handover_receive_error", error_type=type(e).__name__, error=str(e))
            continue
        if reason == "handover_done":
            logger.log("reader_handover_done", all_orders_final=done.all_final)
            return done
        if reason == "reader_dead":
            logger.log("reader_dead_at_handover", error=reader.error)
            return None
        if reason == "timeout":
            logger.log("reader_handover_timeout", timeout=HANDOVER_TIMEOUT)
            return None
        # "ws_closed_by_peer": go round again, without the WebSocket.


# How long to wait for the exchange to confirm clearing the dead man's switch.
CLEAR_TIMEOUT = 5.0  # seconds


def finish_dead_mans_switch(switch, sender, loop, ws_reader, handover):
    """After the handover: clear the switch if no order can still be open,
    otherwise leave it armed so the exchange cancels what's left."""
    if not switch.enabled:
        return
    def left_armed(reason):
        logger.log("dead_mans_switch_left_armed", reason=reason, until=switch.armed_until)
    if not switch.may_be_armed():
        logger.log("dead_mans_switch_not_armed")  # nothing to clear
        return
    if handover is None or not handover.all_final:
        left_armed("orders may still be open")
        return
    if not ws_usable(ws_reader, sender):
        left_armed("no connection to clear it on")
        return
    try:
        answered = switch.clear()
        loop.run(CLEAR_TIMEOUT, after_events=lambda: "clear_answered" if answered() else None,
                 max_wait=TICK_INTERVAL)
    except (OSError, ProtocolError) as e:
        left_armed(f"clear failed: {type(e).__name__}: {e}")
        return
    if not switch.cleared:
        left_armed("clear not confirmed")


# Every connection gets an id that appears in all of its events, so the log
# shows which connection opened, failed or closed.
HTTP_ID = "http_1"
WS_ID = "ws_1"

# How long a session trades before shutting down by itself.
SESSION_DURATION = 30  # seconds

def session_log_path():
    """One fresh file per run, so a single session can be replayed on its own.
    Milliseconds in the name, so two runs started in the same second don't
    collide (logger opens with mode "x", which would fail on an existing file).
    Names still sort in start order."""
    now_ns = time.time_ns()
    stamp = time.strftime("%Y%m%d_%H%M%S", time.localtime(now_ns // 1_000_000_000))
    return f"logs/session_{stamp}_{now_ns // 1_000_000 % 1000:03d}.jsonl"


def main():
    # Before the log exists: bad settings shouldn't leave a session behind.
    settings = config.load_settings()

    log_path = session_log_path()
    logger.open_log(log_path)
    logger.log("session_config", **settings.loggable())
    host = settings.host
    # Orders go over the market-data WebSocket once it's open; until then,
    # and after it closes, actions are logged as not sent.
    sender = hl_exchange.OrderSender(settings, asset_index={})
    switch = dead_mans_switch.DeadMansSwitch(sender)  # disabled in a dry run

    # One epoll for the whole session: the WebSocket, and the reader thread's
    # wake-ups. The HTTP connection is only used before the loop starts.
    loop = event_loop.EventLoop()
    wakeup = event_loop.Wakeup()
    loop.add_reader(wakeup, wakeup.drain)
    ws_reader = None

    # The reader follows the log file in its own thread and stops at session_end.
    # Started after open_log so the file it waits for is guaranteed to appear.
    reader = Reader(log_path, wakeup)
    reader.start()

    # Each name stays None until that object exists, so the finally block knows
    # exactly what has to be closed, however far we got.
    sock_http = ssl_obj_http = incoming_http = outgoing_http = None
    sock_ws = ssl_obj_ws = incoming_ws = outgoing_ws = ws = None

    try:
        sock_http = hl_tcp.tcp_open(host, PORT, conn_id=HTTP_ID)
        ssl_obj_http, incoming_http, outgoing_http = hl_tls.tls_handshake(sock_http, host, conn_id=HTTP_ID)
        conn_http = h11.Connection(our_role=h11.CLIENT)
        hl_http.send_request(sock_http, ssl_obj_http, outgoing_http, conn_http, "/info", b'{"type": "meta"}', host, conn_id=HTTP_ID)
        status_code, response_body_bytes = hl_http.read_response(sock_http, ssl_obj_http, incoming_http, conn_http, conn_id=HTTP_ID)
        if status_code != 200:
            raise hl_http.HTTPStatusError(f"HTTP request failed with status code {status_code}")
        meta = json.loads(response_body_bytes.decode("utf-8"))
        # A perp's asset number is its position in the universe. (szDecimals,
        # also in there, will set price and size precision for other coins.)
        sender.asset_index = {coin["name"]: i for i, coin in enumerate(meta["universe"])}

        sock_ws = hl_tcp.tcp_open(host, PORT, conn_id=WS_ID)
        ssl_obj_ws, incoming_ws, outgoing_ws = hl_tls.tls_handshake(sock_ws, host, conn_id=WS_ID)
        ws = hl_ws.ws_handshake(sock_ws, ssl_obj_ws, incoming_ws, outgoing_ws, host, path="/ws", conn_id=WS_ID)
        sender.attach(sock_ws, ssl_obj_ws, outgoing_ws, ws, WS_ID)

        subscriptions = [{"type": "l2Book", "coin": "BTC", "fast": True}]
        if settings.account_address is not None:
            # Our orders and fills, as the exchange sees them. Must be the main
            # account's address: the API wallet's would return nothing.
            subscriptions += [{"type": "orderUpdates", "user": settings.account_address},
                              {"type": "userFills", "user": settings.account_address}]
        for subscription in subscriptions:
            message = {"method": "subscribe", "subscription": subscription}
            hl_ws.ws_send_text(sock_ws, ssl_obj_ws, outgoing_ws, ws, json.dumps(message), conn_id=WS_ID)
        # Sent before any order. Its reply arrives in the receive loop below
        # (about 1 s later, so the first order may already be out): tick()
        # ends the session if it's refused or unanswered, except for the
        # exchange's volume requirement, which only makes it unavailable.
        switch.arm()

        ws_reader = hl_ws.WsReader(sock_ws, ssl_obj_ws, incoming_ws, outgoing_ws, ws,
                                   conn_id=WS_ID, on_message=switch.on_message)
        loop.add_reader(sock_ws, ws_reader.on_readable)
        # Anything that arrived together with the handshake is already
        # buffered, and epoll would never report it.
        reason = ws_reader.process_buffered()
        if reason is None:
            reason = loop.run(SESSION_DURATION, max_wait=TICK_INTERVAL,
                              after_events=functools.partial(drain_actions, reader, sender, switch))
        logger.log("event_loop_stopped", reason=reason)

    except BaseException as e:
        # Record why we're shutting down (including Ctrl+C), then let it propagate.
        logger.log("fatal_error", error_type=type(e).__name__, error=str(e))
        raise

    finally:
        # First, while the connections are still open: collect and log every action
        # decided so far. Runs on every exit path, including errors and Ctrl+C.
        try:
            handover = hand_over_actions(reader, sender, loop, ws_reader)
            finish_dead_mans_switch(switch, sender, loop, ws_reader, handover)
        except Exception as e:
            # Whatever went wrong, the connections below must still be closed.
            logger.log("handover_error", error_type=type(e).__name__, error=str(e))

        if ws is not None:
            close_step("ws_close", WS_ID, hl_ws.ws_close, sock_ws, ssl_obj_ws, incoming_ws, outgoing_ws, ws)
        if ssl_obj_ws is not None:
            close_step("tls_close_ws", WS_ID, hl_tls.tls_close, sock_ws, ssl_obj_ws, incoming_ws, outgoing_ws)
        if sock_ws is not None:
            close_step("tcp_close_ws", WS_ID, hl_tcp.tcp_close, sock_ws)

        if ssl_obj_http is not None:
            close_step("tls_close_http", HTTP_ID, hl_tls.tls_close, sock_http, ssl_obj_http, incoming_http, outgoing_http)
        if sock_http is not None:
            close_step("tcp_close_http", HTTP_ID, hl_tcp.tcp_close, sock_http)

        logger.close_log()  # writes session_end, which tells the reader to stop
        reader.join()
        loop.close()
        wakeup.close()


# Importing main.py (from a test, say) must not start a trading session.
if __name__ == "__main__":
    main()
