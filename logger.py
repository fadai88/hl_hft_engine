import time

import queues

# Nothing is opened on import: importing a module must not create or append to
# a file. main.py opens one fresh log per session with open_log(). The log is
# the EventQueue from the network thread to the state machine.
_events = None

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
    """Start a fresh log; returns its EventQueue, for a reader in this process."""
    global _events
    if _events is not None:
        raise RuntimeError("a log file is already open")
    _events = queues.EventQueue(path)
    log("session_start", log_format=LOG_FORMAT)
    return _events


def log(event_type, **details):
    if _events is None:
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
    _events.append(event_dict)


def close_log():
    global _events
    if _events is not None:
        log("session_end")
        _events.close()
        _events = None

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
