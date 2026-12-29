import functools
import json
import ssl
import threading
import time

from wsproto.utilities import ProtocolError

import actions
import clock_check
import config
import dead_mans_switch
import event_loop
import hl_conn
import hl_exchange
import hl_http
import hl_ws
import lighter_account
import lighter_feed
import lighter_sender
import lighter_sign
import log_reader
import logger
import queues

PORT = 443

# Every connection gets an id that appears in all of its events, so the log
# shows which connection opened, failed or closed.
WS_ID = "ws_1"
# One HTTP connection per /info request (http_1, http_2, ...), all at once.

# A timer event is logged this often, so the state machine sees time pass even
# when no message arrives (order reply timeouts, say). Being logged, it
# replays exactly like any other event.
TIMER_INTERVAL = 1.0  # seconds

# Hyperliquid's keep-alive: the server closes a WebSocket it hasn't sent
# anything on for 60 s, and answers this with {"channel":"pong"}. Sent every
# PING_INTERVAL; nothing at all received for SILENCE_TIMEOUT means the
# connection is dead even if TCP hasn't noticed, and ends the session.
PING_MESSAGE = '{"method": "ping"}'
PING_INTERVAL = 10    # seconds
SILENCE_TIMEOUT = 15  # seconds: a ping and its pong, with room to spare

# How long opening both connections may take altogether. Each step has its
# own, shorter timeout (connect 5 s, TLS 10 s, upgrade 10 s, response 10 s);
# this only catches a step that has none, such as DNS.
SETUP_TIMEOUT = 30  # seconds

# How long the polite close of every connection may take before the rest are
# simply dropped. The WebSocket's close handshake allows 5 s, then TLS 5 s.
CLOSE_TIMEOUT = 12  # seconds

# Errors a connection raises when it breaks.
CONNECTION_ERRORS = (OSError, ProtocolError, ssl.SSLError)


class ClockError(Exception):
    """This machine's clock is too far off to send orders (clock_check.py)."""


class ReaderDiedError(Exception):
    """The reader thread stopped before session_end: nothing is deciding any more."""


class Reader:
    """The reader thread, the queue it puts actions on, and why it died if it did.

    One per session, created in main(), so two sessions in one process (in a
    test, say) can't share a queue.
    """

    def __init__(self, log_path, wakeup, source=None):
        # put() wakes the network thread's event loop, so an action is sent
        # as soon as it's decided.
        self.queue = queues.ActionQueue(wakeup)
        self.wakeup = wakeup
        self.source = source  # the EventQueue being written: wakes the reader per event
        self.error = None  # set if follow_log raised
        self.finished = False  # set as the thread ends, however it ends
        # daemon: if shutdown itself is interrupted (a second Ctrl+C) and never
        # writes session_end, the process can still exit instead of waiting
        # for this thread forever.
        self.thread = threading.Thread(target=self._run, args=(log_path,), name="log_reader",
                                       daemon=True)

    def _run(self, log_path):
        try:
            log_reader.follow_log(log_path, follow=True, q=self.queue, source=self.source)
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


class Ticker:
    """Logs a timer event every TIMER_INTERVAL, for the state machine."""

    def __init__(self, loop):
        self.count = 0
        loop.call_every(TIMER_INTERVAL, self._tick)

    def _tick(self):
        self.count += 1
        logger.log("timer", n=self.count)
        return None


class ActionRouter:
    """Each action to its exchange's sender: Lighter's to the Lighter sender,
    the rest to Hyperliquid's, which is unchanged."""

    LIGHTER = (actions.LighterPlace, actions.LighterCancel)

    def __init__(self, hyperliquid, lighter):
        self.hyperliquid, self.lighter = hyperliquid, lighter

    def execute(self, trigger_ts, trigger_mono_ns, action):
        target = self.lighter if isinstance(action, self.LIGHTER) else self.hyperliquid
        return target.execute(trigger_ts, trigger_mono_ns, action)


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
        item = reader.queue.poll()
        if item is None:
            break
        sender.execute(*item)  # a failed send raises: the session ends
    if not reader.is_alive():
        logger.log("reader_dead", error=reader.error)
        raise ReaderDiedError(reader.error)
    # Renew the dead man's switch when due; a failed or unconfirmed set
    # raises DeadMansSwitchError, which ends the session the same way. The
    # timer event wakes the loop every second, so this runs at least that often.
    switch.tick()
    return None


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


def hand_over_actions(reader, sender, loop):
    """Shutdown handover, run before any connection is closed.

    Log shutdown_requested. From then on the state machine places nothing and
    cancels whatever is still open. Carry out its actions until the reader's
    HandoverDone marker says it's finished (every order final, or out of
    cancel attempts). The queue is FIFO, so by then every action it decided
    has been carried out and logged.

    The event loop keeps running meanwhile: the cancels' confirmations arrive
    on the WebSocket if it's still open, and timer events keep the state
    machine's clock moving (an order with no reply becomes unknown, and is
    cancelled, even if no message arrives). Without the WebSocket, cancels
    are logged as not sent, which the state machine sees.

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
            item = reader.queue.poll()
            if item is None:
                break
            if isinstance(item, log_reader.HandoverDone):
                done = item
                return "handover_done"
            _execute_during_handover(sender, item)
        # A dead reader will never send the marker; don't wait out the timeout.
        # Anything it queued before dying has been taken off above.
        return None if reader.is_alive() else "reader_dead"

    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            logger.log("reader_handover_timeout", timeout=HANDOVER_TIMEOUT)
            return None
        try:
            reason = loop.run(remaining, after_events=take_actions)
        except CONNECTION_ERRORS as e:
            # The connection broke mid-handover; it no longer takes part in
            # the loop. Carry on without it, until the same deadline.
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


def finish_dead_mans_switch(switch, sender, loop, ws, handover):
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
    if ws is None or not ws.is_open() or sender.connection is None:
        left_armed("no connection to clear it on")
        return
    try:
        answered = switch.clear()
        loop.run(CLEAR_TIMEOUT, after_events=lambda: "clear_answered" if answered() else None)
    except CONNECTION_ERRORS as e:
        left_armed(f"clear failed: {type(e).__name__}: {e}")
        return
    if not switch.cleared:
        left_armed("clear not confirmed")


def close_connections(loop, protocols):
    """Close every connection politely, all at once, on the event loop: the
    WebSocket's close handshake, then TLS close_notify, then TCP. Whatever
    hasn't finished within CLOSE_TIMEOUT is dropped."""
    for protocol in protocols:
        try:
            protocol.close()
        except CONNECTION_ERRORS as e:
            logger.log("close_error", conn_id=protocol.conn.conn_id,
                       error_type=type(e).__name__, error=str(e))
    conns = [protocol.conn for protocol in protocols]

    def all_closed():
        return "closed" if all(conn.state in (hl_conn.CLOSED, None) for conn in conns) else None

    deadline = time.monotonic() + CLOSE_TIMEOUT
    while True:
        remaining = deadline - time.monotonic()
        try:
            if remaining <= 0 or loop.run(remaining, after_events=all_closed) == "closed":
                break
        except CONNECTION_ERRORS as e:
            # Connections don't raise once closing has started; this is a
            # safety net so a surprise can't leave the others open.
            logger.log("close_error", error_type=type(e).__name__, error=str(e))
    for conn in conns:
        if conn.state not in (hl_conn.CLOSED, None):
            logger.log("close_timeout", conn_id=conn.conn_id, state=conn.state, timeout=CLOSE_TIMEOUT)
            conn.abort()


def account_snapshot(clearinghouse_state, open_orders):
    """The account's perp positions and open orders, from the /info answers,
    in the form the account_snapshot event logs. Numbers stay strings, as
    the exchange sent them, for the state machine to read as Decimal."""
    positions = []
    for entry in clearinghouse_state.get("assetPositions", []):
        position = entry.get("position", {})
        positions.append({"coin": position.get("coin"), "size": position.get("szi"),
                          "entry_px": position.get("entryPx")})
    orders = [{"coin": o.get("coin"), "oid": o.get("oid"), "cloid": o.get("cloid"),
               "is_buy": o.get("side") == "B", "price": o.get("limitPx"), "size": o.get("sz")}
              for o in open_orders]
    return {"positions": positions, "open_orders": orders}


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
    events = logger.open_log(log_path)
    logger.log("session_config", **settings.loggable())
    host = settings.host
    # Orders go over the market-data WebSocket once it's open; until then,
    # and after it closes, actions are logged as not sent.
    sender = hl_exchange.OrderSender(settings, asset_index={})
    switch = dead_mans_switch.DeadMansSwitch(sender)  # disabled in a dry run

    # One epoll for the whole session: both connections, the reader thread's
    # wake-ups, the timer event and every timeout.
    loop = event_loop.EventLoop()
    Ticker(loop)

    # The reader follows the log file in its own thread and stops at session_end.
    # Started after open_log so the file it waits for is guaranteed to appear.
    reader = Reader(log_path, loop.wakeup, source=events)
    reader.start()

    # The /info requests the session needs before it trades: the perp
    # universe, and with an account, its positions and open orders.
    info_requests = {"meta": {"type": "meta"}, "clock": clock_check.REQUEST}
    if settings.account_address is not None:
        info_requests["positions"] = {"type": "clearinghouseState", "user": settings.account_address}
        info_requests["open_orders"] = {"type": "openOrders", "user": settings.account_address}
    https = {name: hl_http.HttpProtocol(host, "/info", json.dumps(body).encode())
             for name, body in info_requests.items()}
    ws = hl_ws.WsProtocol(host, "/ws", on_message=switch.on_message)
    # Lighter's BTC book (market id 1), when LIGHTER_FEED is on: a second
    # WebSocket, to another exchange, on the same loop.
    feed = lighter_ws = None
    lighter_signer = None
    if settings.lighter_feed and settings.lighter is not None:
        creds = settings.lighter
        lighter_signer = lighter_sign.LighterSigner(creds.private_key, creds.api_key_index,
                                                    creds.account_index)
    # Lighter's transactions go out on ws_2 too; without a key or the feed,
    # Lighter actions are logged as not sent.
    lighter_tx = lighter_sender.LighterSender(settings, lighter_signer, loop, market_rules={})
    router = ActionRouter(sender, lighter_tx)
    if settings.lighter_feed:
        feed = lighter_feed.LighterFeed(market_id=1)

        def on_lighter_message(text):
            feed.on_message(text)
            lighter_tx.on_message(text)
        lighter_ws = hl_ws.WsProtocol(lighter_feed.HOST, lighter_feed.PATH, on_message=on_lighter_message)
    # With a Lighter key too: the account's state at startup, over HTTP like
    # Hyperliquid's /info, and later its private channels on ws_2.
    lighter_https = {}
    lighter_token = None
    if lighter_ws is not None and lighter_signer is not None:
        lighter_token = lighter_account.auth_token(lighter_signer)
        if settings.session_seconds > lighter_account.TOKEN_LIFETIME:
            logger.log("lighter_token_shorter_than_session", token_lifetime=lighter_account.TOKEN_LIFETIME,
                       session_seconds=settings.session_seconds)
            print(f"Warning: the Lighter auth token lasts {lighter_account.TOKEN_LIFETIME} s, less than the "
                  f"session; Lighter order updates may stop after that")
        for name, (path, auth) in lighter_account.startup_requests(
                creds.account_index, creds.api_key_index, feed.market_id).items():
            lighter_https[name] = hl_http.HttpProtocol(
                lighter_account.HOST, path, None,
                secret_headers=[("Authorization", lighter_token)] if auth else [])
    protocols = []

    try:
        # Every connection opens at the same time, each a state machine on the loop.
        conn_ids = [f"http_{i}" for i in range(1, len(https) + 1)] + [WS_ID]
        for protocol, conn_id in zip(list(https.values()) + [ws], conn_ids):
            hl_conn.TlsConnection(loop, host, PORT, protocol, conn_id=conn_id).start()
            protocols.append(protocol)
        if lighter_ws is not None:
            hl_conn.TlsConnection(loop, lighter_feed.HOST, PORT, lighter_ws,
                                  conn_id=lighter_feed.CONN_ID).start()
            protocols.append(lighter_ws)
        for i, http in enumerate(lighter_https.values(), 1):
            hl_conn.TlsConnection(loop, lighter_account.HOST, PORT, http, conn_id=f"lighter_http_{i}").start()
            protocols.append(http)

        def ready():
            drain_actions(reader, router, switch)
            done = (all(http.response is not None for http in [*https.values(), *lighter_https.values()])
                    and ws.is_open() and (lighter_ws is None or lighter_ws.is_open()))
            return "ready" if done else None
        reason = loop.run(SETUP_TIMEOUT, after_events=ready)
        if reason != "ready":
            logger.log("setup_failed", reason=reason, timeout=SETUP_TIMEOUT)
            raise TimeoutError(f"connections not ready within {SETUP_TIMEOUT} s: {reason}")

        responses = {}
        for name, http in https.items():
            status_code, body = http.response
            if status_code != 200:
                raise hl_http.HTTPStatusError(f"/info {name} failed with status code {status_code}")
            responses[name] = json.loads(body.decode("utf-8"))
        # Before any book is subscribed, so nothing has been decided yet.
        difference_ms = clock_check.measure(https["clock"].completed_ns, responses["clock"])
        problem = clock_check.verdict(difference_ms)
        logger.log("clock_check", difference_ms=difference_ms, problem=problem)
        if problem is not None:
            if not settings.dry_run:
                print(f"Not starting: {problem}. {clock_check.FIX}")
                raise ClockError(problem)
            print(f"Warning: {problem} (a dry run carries on). {clock_check.FIX}")
        # A perp's asset number is its position in the universe. (szDecimals,
        # also in there, will set price and size precision for other coins.)
        universe = responses["meta"]["universe"]
        sender.asset_index = {coin["name"]: i for i, coin in enumerate(universe)}
        # Each perp's size precision, which also sets its price precision:
        # the state machine rounds prices and sizes with it, so it's logged.
        logger.log("market_rules", sz_decimals={coin["name"]: coin["szDecimals"] for coin in universe})
        if settings.account_address is not None:
            # What the account holds before this session does anything, as an
            # event: the state machine starts from it, and so does replay.
            logger.log("account_snapshot", **account_snapshot(responses["positions"],
                                                              responses["open_orders"]))
        if lighter_https:
            lighter_responses = {}
            for name, http in lighter_https.items():
                status_code, body = http.response
                if status_code != 200:
                    raise hl_http.HTTPStatusError(f"Lighter {name} failed with status code {status_code}")
                lighter_responses[name] = json.loads(body.decode("utf-8"))
            lighter_snapshot = lighter_account.snapshot(lighter_responses)
            logger.log(lighter_account.SNAPSHOT_EVENT, **lighter_snapshot)
            lighter_tx.market_rules = lighter_account.market_rules(lighter_responses)
            lighter_tx.attach(lighter_ws, lighter_snapshot["next_nonce"])
        sender.attach(ws)

        subscriptions = [{"type": "l2Book", "coin": "BTC", "fast": True}]
        if settings.account_address is not None:
            # Our orders and fills, as the exchange sees them. Must be the main
            # account's address: the API wallet's would return nothing.
            subscriptions += [{"type": "orderUpdates", "user": settings.account_address},
                              {"type": "userFills", "user": settings.account_address}]
        for subscription in subscriptions:
            ws.send_text(json.dumps({"method": "subscribe", "subscription": subscription}))
        ws.keep_alive(PING_MESSAGE, PING_INTERVAL, SILENCE_TIMEOUT)
        if lighter_ws is not None:
            feed.start(lighter_ws)
            if lighter_token is not None:
                lighter_account.subscribe(lighter_ws, lighter_account.subscriptions(
                    settings.lighter.account_index, feed.market_id), lighter_token)
            lighter_ws.keep_alive(lighter_feed.PING_MESSAGE, lighter_feed.PING_INTERVAL,
                                  lighter_feed.SILENCE_TIMEOUT)
        # Sent before any order. Its reply arrives in the loop below (about
        # 1 s later, so the first order may already be out): tick() ends the
        # session if it's refused or unanswered, except for the exchange's
        # volume requirement, which only makes it unavailable.
        switch.arm()

        # How long it trades before shutting down by itself: HL_SESSION_SECONDS.
        reason = loop.run(settings.session_seconds,
                          after_events=functools.partial(drain_actions, reader, router, switch))
        logger.log("event_loop_stopped", reason=reason)

    except BaseException as e:
        # Record why we're shutting down (including Ctrl+C), then let it propagate.
        logger.log("fatal_error", error_type=type(e).__name__, error=str(e))
        raise

    finally:
        # First, while the connections are still open: collect and log every action
        # decided so far. Runs on every exit path, including errors and Ctrl+C.
        try:
            handover = hand_over_actions(reader, router, loop)
            finish_dead_mans_switch(switch, sender, loop, ws if ws in protocols else None, handover)
        except Exception as e:
            # Whatever went wrong, the connections below must still be closed.
            logger.log("handover_error", error_type=type(e).__name__, error=str(e))

        # WebSocket first, as before, so the log reads the same way; both
        # close at once on the loop.
        close_connections(loop, [p for p in [ws, lighter_ws, *https.values(), *lighter_https.values()]
                                 if p in protocols])

        logger.close_log()  # writes session_end, which tells the reader to stop
        reader.join()
        loop.close()


# Importing main.py (from a test, say) must not start a trading session.
if __name__ == "__main__":
    main()
