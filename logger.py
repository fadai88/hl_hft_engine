import json
import os
import time

# Nothing is opened on import: importing a module must not create or append to
# a file. main.py opens one fresh file per session with open_log().
_log_file = None


def open_log(path):
    global _log_file
    if _log_file is not None:
        raise RuntimeError("a log file is already open")
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    # Mode "x" fails if the file exists, so a session never appends to another one.
    _log_file = open(path, "x", encoding="utf-8")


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
    json_string = json.dumps(event_dict) + "\n"
    _log_file.write(json_string)
    _log_file.flush()


def close_log():
    global _log_file
    if _log_file is not None:
        log("session_end")
        _log_file.close()
        _log_file = None
