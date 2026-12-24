import json
import os
import time

# Nothing is opened on import: importing a module must not create or append to
# a file. main.py opens one fresh file per session with open_log().
_log_file = None

# The kernel's receive time (CLOCK_REALTIME, ns) of the packet being processed
# right now, set by hl_conn around the handling of each read. Every event
# logged meanwhile was caused by that packet, so it carries the time as
# kernel_ts: `ts - kernel_ts` is how long the data waited between arriving
# and being logged (in the kernel's buffer, then decryption and parsing).
_kernel_ts = None


def set_kernel_ts(ns):
    """Set (or with None clear) the kernel_ts attached to events logged from now on."""
    global _kernel_ts
    _kernel_ts = ns

# Written in every log's first event (session_start). Lets tools tell a log
# from before this marker existed (no session_start) from a current one, even
# if the current one was cut off by a crash before writing anything else.
#   2: session_start, shutdown_requested handover, hex client order ids.
#   3: timer events; kernel_ts on events caused by a received packet.
LOG_FORMAT = 3


def open_log(path):
    global _log_file
    if _log_file is not None:
        raise RuntimeError("a log file is already open")
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    # Mode "x" fails if the file exists, so a session never appends to another one.
    _log_file = open(path, "x", encoding="utf-8")
    log("session_start", log_format=LOG_FORMAT)


def log(event_type, **details):
    if _log_file is None:
        raise RuntimeError("logger.open_log() must be called before logging")
    event_dict = {
        # ts: wall clock, comparable with exchange timestamps but can jump
        # (NTP adjustments). mono_ns: monotonic clock, never goes backwards;
        # use it for durations, timers and latency.
        'ts': time.time_ns(),
        'mono_ns': time.perf_counter_ns(),
        'event': event_type,
        **details
    }
    if _kernel_ts is not None:
        event_dict['kernel_ts'] = _kernel_ts
    json_string = json.dumps(event_dict) + "\n"
    _log_file.write(json_string)
    _log_file.flush()


def close_log():
    global _log_file
    if _log_file is not None:
        log("session_end")
        _log_file.close()
        _log_file = None

# The kernel's receive time (CLOCK_REALTIME, ns) of the packet being processed
# right now, set by hl_conn around the handling of each read. Every event
# logged meanwhile was caused by that packet, so it carries the time as
# kernel_ts: `ts - kernel_ts` is how long the data waited between arriving
# and being logged (in the kernel's buffer, then decryption and parsing).
_kernel_ts = None


def set_kernel_ts(ns):
    """Set (or with None clear) the kernel_ts attached to events logged from now on."""
    global _kernel_ts
    _kernel_ts = ns
