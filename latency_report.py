# Latency report: how long each step of a session took, read from session logs.
#
# It only reads logs and changes nothing, so it can run on any past session.
# Durations come from mono_ns (the monotonic clock) except the book's age,
# which compares the exchange's timestamp with our wall clock and so includes
# the offset between the two clocks (WSL's clock was about 60 ms ahead of
# the exchange's when measured). kernel_wait and packet_to_send use the
# kernel's receive time of each packet (kernel_ts, log format 3 on), which is
# on the same clock as ts, so they have no such offset.
#
# Logs from before mono_ns existed (2026-12-06) are skipped. Sessions are
# grouped by the host they connected to, because testnet and mainnet differ.
#
# Usage:
#   python3 latency_report.py                 every log in logs/
#   python3 latency_report.py LOG [LOG ...]   only these
#   python3 latency_report.py --each ...      one report per log as well
import glob
import json
import sys

import queues

MS = 1_000_000  # ns in one millisecond

# Each metric: (name, what it measures). Printed in this order.
METRICS = [
    ("tcp_connect", "TCP connect: about one network round trip"),
    ("tls_handshake", "TLS handshake: about one round trip plus crypto"),
    ("ws_upgrade", "WebSocket upgrade request to 101 accepted"),
    ("http_meta", "HTTP /info meta request to response headers"),
    ("book_interval", "time between two l2Book messages"),
    ("book_age", "l2Book exchange time to our receive (includes clock offset)"),
    ("lighter_book_interval", "time between two Lighter order book messages"),
    ("lighter_book_age", "Lighter book message time to our receive (includes clock offset)"),
    ("kernel_wait", "packet received by the kernel to its message logged"),
    ("decide", "triggering message logged to network thread taking the action"),
    ("sign", "action taken to order_sent (signing)"),
    ("packet_to_send", "triggering packet in the kernel to order_sent: all of it inside this machine"),
    ("reply_Place", "Place sent to the exchange's post reply"),
    ("reply_Cancel", "Cancel sent to the exchange's post reply"),
    ("reply_scheduleCancel", "scheduleCancel sent to its post reply"),
    ("update_Place", "Place sent to the first orderUpdates for it"),
    ("update_Cancel", "Cancel sent to the orderUpdates saying canceled"),
    ("trigger_to_reply", "triggering message to the Place's post reply"),
]


def read_events(path):
    """Complete events only: a crash can leave the last line cut short."""
    return list(queues.read_events(path))


def session_host(events):
    for e in events:
        if e["event"] == "dns_resolving":
            return e["host"]
    return "unknown"


def measure(events):
    """Every duration in one session, in ms: metric name -> list of values."""
    out = {name: [] for name, _ in METRICS}

    def add(name, start_ns, end_ns):
        if start_ns is not None and end_ns is not None:
            out[name].append((end_ns - start_ns) / MS)

    # Connection setup, per connection id.
    starts = {}  # (conn_id, step) -> mono_ns
    pairs = {"tcp_opened": ("tcp_connecting", "tcp_connect"),
             "tls_handshake_done": ("tls_handshake_start", "tls_handshake"),
             "ws_accepted": ("ws_upgrade_request", "ws_upgrade"),
             "http_response_headers": ("http_request", "http_meta")}
    start_events = {start for start, _ in pairs.values()}

    sent = {}          # post id -> (kind, cloid, mono_ns)
    update_wait = {}   # (cloid, kind) -> mono_ns sent, until its orderUpdates arrives
    triggers = {}      # cloid of a Place -> trigger mono_ns
    last_action = None  # mono_ns of the action order_sent follows
    last_action_kernel = None  # kernel_ts of the packet that triggered it
    kernel_by_ts = {}   # ts of a received message -> its kernel_ts
    last_book = None
    last_lighter_book = None

    for e in events:
        kind = e["event"]
        mono = e.get("mono_ns")
        if mono is None:
            continue
        conn = e.get("conn_id")
        if kind in start_events:
            starts[(conn, kind)] = mono
        elif kind in pairs:
            start, name = pairs[kind]
            add(name, starts.pop((conn, start), None), mono)
        elif kind == "action":
            add("decide", e.get("trigger_mono_ns"), mono)
            last_action = mono
            last_action_kernel = kernel_by_ts.get(e.get("trigger_ts"))
            if e["kind"] == "Place":
                triggers[e["cloid"]] = e.get("trigger_mono_ns")
        elif kind == "order_sent":
            add("sign", last_action, mono)
            add("packet_to_send", last_action_kernel, e["ts"])
            last_action = last_action_kernel = None
            sent[e["post_id"]] = (e["kind"], e["cloid"], mono)
            update_wait[(e["cloid"], e["kind"])] = mono
        elif kind == "schedule_cancel_sent":
            sent[e["post_id"]] = ("scheduleCancel", None, mono)
        elif kind == "ws_receive":
            payload = e["payload"]
            kernel_ts = e.get("kernel_ts")
            if kernel_ts is not None:
                kernel_by_ts[e["ts"]] = kernel_ts
                add("kernel_wait", kernel_ts, e["ts"])
            # Cheap checks first: almost every message is a book update.
            if e.get("conn_id") == "ws_2":
                if '"order_book' in payload:
                    if last_lighter_book is not None:
                        add("lighter_book_interval", last_lighter_book, mono)
                    last_lighter_book = mono
                    sent_ms = json.loads(payload).get("timestamp")
                    if sent_ms is not None:
                        out["lighter_book_age"].append((e["ts"] - sent_ms * MS) / MS)
            elif payload.startswith('{"channel":"l2Book"'):
                if last_book is not None:
                    add("book_interval", last_book, mono)
                last_book = mono
                book_time = json.loads(payload)["data"].get("time")
                if book_time is not None:
                    out["book_age"].append((e["ts"] - book_time * MS) / MS)
            elif payload.startswith('{"channel":"post"'):
                data = json.loads(payload)["data"]
                entry = sent.pop(data.get("id"), None)
                if entry is not None:
                    what, cloid, sent_mono = entry
                    add("reply_" + what, sent_mono, mono)
                    if what == "Place":
                        add("trigger_to_reply", triggers.get(cloid), mono)
            elif payload.startswith('{"channel":"orderUpdates"'):
                for update in json.loads(payload)["data"]:
                    cloid = update.get("order", {}).get("cloid")
                    status = update.get("status", "")
                    if "cancel" in status:
                        add("update_Cancel", update_wait.pop((cloid, "Cancel"), None), mono)
                    else:
                        add("update_Place", update_wait.pop((cloid, "Place"), None), mono)
    return out


def percentile(sorted_values, p):
    """Nearest-rank percentile of an already sorted list."""
    index = max(0, min(len(sorted_values) - 1, round(p / 100 * len(sorted_values) + 0.5) - 1))
    return sorted_values[index]


def print_report(title, measured):
    print(f"\n== {title}")
    print(f"{'metric':<22}{'n':>6}{'min':>10}{'median':>10}{'p90':>10}{'max':>10}  (ms)")
    for name, description in METRICS:
        values = sorted(measured.get(name, []))
        if not values:
            continue
        # p90 of a handful of samples is just the maximum: show it only from 10.
        p90 = f"{percentile(values, 90):10.1f}" if len(values) >= 10 else f"{'-':>10}"
        print(f"{name:<22}{len(values):>6}{values[0]:10.1f}{percentile(values, 50):10.1f}"
              f"{p90}{values[-1]:10.1f}  {description}")


def main(argv):
    each = "--each" in argv
    paths = [a for a in argv if a != "--each"] or sorted(glob.glob("logs/session_*.jsonl"))
    by_host = {}  # host -> (session count, metric -> values)
    for path in paths:
        events = read_events(path)
        if not any("mono_ns" in e for e in events):
            print(f"skipped (no mono_ns): {path}")
            continue
        measured = measure(events)
        if each:
            print_report(path, measured)
        count, merged = by_host.setdefault(session_host(events), [0, {}])
        by_host[session_host(events)][0] = count + 1
        for name, values in measured.items():
            merged.setdefault(name, []).extend(values)
    for host, (count, merged) in sorted(by_host.items()):
        print_report(f"{host}: {count} session{'s' if count != 1 else ''}", merged)


if __name__ == "__main__":
    main(sys.argv[1:])
