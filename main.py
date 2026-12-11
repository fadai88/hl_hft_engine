import logger, hl_tcp, hl_tls, hl_http, hl_ws # type: ignore
import h11, json, time, threading
import log_reader
from wsproto.utilities import ProtocolError
import queue
import dataclasses
from decimal import Decimal
import actions

HOST = "api.hyperliquid.xyz"
PORT = 443

action_queue = queue.Queue()

def close_step(step, conn_id, func, *args):
    try:
        func(*args, conn_id=conn_id)
    except (OSError, ProtocolError) as e:
        logger.log("close_error", conn_id=conn_id, step=step, error_type=type(e).__name__, error=str(e))


def drain_actions():
    """Called by ws_receive between reads: take every action the reader thread
    has queued and carry it out. Dry run for now: log it, send nothing.

    Runs on the network thread, so only this thread ever writes the log.
    """
    while True:
        try:
            trigger_ts, trigger_mono_ns, action = action_queue.get_nowait()
        except queue.Empty:
            break
        # Decimal isn't JSON-serialisable; prices and sizes are logged as strings.
        fields = {k: str(v) if isinstance(v, Decimal) else v
                  for k, v in dataclasses.asdict(action).items()}
        logger.log("action", kind=type(action).__name__, **fields,
                   trigger_ts=trigger_ts, trigger_mono_ns=trigger_mono_ns)
        logger.log("action_not_sent", kind=type(action).__name__, cloid=action.cloid,
                   reason="dry_run")


# Every connection gets an id that appears in all of its events, so the log
# shows which connection opened, failed or closed.
HTTP_ID = "http_1"
WS_ID = "ws_1"

# One fresh file per run, so a single session can be replayed on its own.
log_path = f"logs/session_{time.strftime('%Y%m%d_%H%M%S')}.jsonl"
logger.open_log(log_path)

# The reader follows the log file in its own thread and stops at session_end.
# Started after open_log so the file it waits for is guaranteed to appear.
reader = threading.Thread(target=log_reader.follow_log, args=(log_path,),
                          kwargs={"follow": True, "q": action_queue})
reader.start()


# Each name stays None until that object exists, so the finally block knows
# exactly what has to be closed, however far we got.
sock_http = ssl_obj_http = incoming_http = outgoing_http = None
sock_ws = ssl_obj_ws = incoming_ws = outgoing_ws = ws = None

try:
    sock_http = hl_tcp.tcp_open(HOST, PORT, conn_id=HTTP_ID)
    ssl_obj_http, incoming_http, outgoing_http = hl_tls.tls_handshake(sock_http, HOST, conn_id=HTTP_ID)
    conn_http = h11.Connection(our_role=h11.CLIENT)
    hl_http.send_request(sock_http, ssl_obj_http, outgoing_http, conn_http, "/info", b'{"type": "meta"}', HOST, conn_id=HTTP_ID)
    status_code, response_body_bytes = hl_http.read_response(sock_http, ssl_obj_http, incoming_http, conn_http, conn_id=HTTP_ID)

    if status_code != 200:
        raise Exception(f"HTTP request failed with status code {status_code}")
    else:
        universe = json.loads(response_body_bytes.decode("utf-8"))
        tokens = [token['name'] for token in universe['universe']]

    sock_ws = hl_tcp.tcp_open(HOST, PORT, conn_id=WS_ID)
    ssl_obj_ws, incoming_ws, outgoing_ws = hl_tls.tls_handshake(sock_ws, HOST, conn_id=WS_ID)
    ws = hl_ws.ws_handshake(sock_ws, ssl_obj_ws, incoming_ws, outgoing_ws, HOST, path="/ws", conn_id=WS_ID)

    subscription = {"method": "subscribe", "subscription": {"type": "l2Book", "coin": "BTC", "fast": True}}
    hl_ws.ws_send_text(sock_ws, ssl_obj_ws, outgoing_ws, ws, json.dumps(subscription), conn_id=WS_ID)
    hl_ws.ws_receive(sock_ws, ssl_obj_ws, incoming_ws, outgoing_ws, ws, 30, conn_id=WS_ID, on_idle=drain_actions)

except BaseException as e:
    # Record why we're shutting down (including Ctrl+C), then let it propagate.
    logger.log("fatal_error", error_type=type(e).__name__, error=str(e))
    raise

finally:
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
