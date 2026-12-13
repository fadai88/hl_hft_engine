# hl_hft_engine

A low-level Hyperliquid trading client built from the ground up: raw TCP, TLS
through `ssl.MemoryBIO`, HTTP with `h11` and WebSocket with `wsproto`, with no
exchange SDK.

Every run writes one JSON-lines log, and the log is the single source of truth.
The strategy (a state machine) only ever reads the log. So any session can be
replayed offline, and replay reaches exactly the decisions the live run made.

**Status:** dry run. The strategy decides orders and they are logged, but
nothing is sent to the exchange yet.

## Setup

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
```

## Running

**Live session** (connects to the Hyperliquid mainnet API, subscribes to the
BTC order book for 30 seconds, sends no orders):

```bash
.venv/bin/python main.py
```

It writes `logs/session_<date>_<time>_<ms>.jsonl`.

**Replay** a session: the same reading code as a live run, without the network.
It prints the actions the strategy decides:

```bash
.venv/bin/python offline_test.py logs/session_<...>.jsonl
```

**Check** that a replay reaches the same actions the live run logged. Run it
after every live session, and over old logs after every strategy change:

```bash
.venv/bin/python check_replay.py logs/session_<...>.jsonl [more logs...]
```

For each log it prints `PASS` or `FAIL`. A `FAIL` names the first difference,
plus anything in the log that explains missing actions, such as a crashed
reader. Only logs from before the current format (no `session_start` event)
are `SKIP`ped. Every newer log is compared, even one with no action lines, so
a session that decided actions but never logged them fails. The exit code is 1
if any log failed.

## How it fits together

```
network thread (main.py)                       reader thread (log_reader.py)
  TCP/TLS/HTTP/WS events ──► log file ──► follows the file ──► StateMachine.update
          ▲                                                           │
          └──────────── action queue ◄────── Place / Cancel ──────────┘
```

- **Only the network thread writes the log.** It logs every connection event
  and every message received. It also logs each action it takes off the
  queue, before carrying it out.
- **The reader thread** follows the log and feeds each event to the state
  machine. The state machine uses only the event's contents: never the clock,
  never anything random. That's what makes replay exact.
- **If the reader thread crashes**, the network thread notices within 50 ms,
  logs `reader_dead` with the reason and ends the session: nothing would be
  deciding, or cancelling, any more.
- **At shutdown**, the network thread logs `shutdown_requested`, then carries
  out queued actions until the reader confirms it has caught up
  (`reader_handover_done`). Only then does it close the connections. So every
  action decided before shutdown is logged, and none can be decided after it.
- **Client order ids** are `0x` + 32 hex digits. The top 64 bits are the `ts`
  of the session's first event and the bottom 64 bits are a counter, so ids
  are unique across sessions and identical in replay.
- **Every log starts** with `session_start`, which carries the log format
  version (`log_format`).
- **Every log event** has `ts`, the wall clock in nanoseconds (comparable with
  exchange timestamps), and `mono_ns`, the monotonic clock (for durations and
  latency). Connection events also carry a `conn_id` (`http_1`, `ws_1`).

## Files

| File | What it does |
|---|---|
| `main.py` | Live session: opens the connections, runs the receive loop, carries out actions, runs the shutdown handover and closes every layer politely. |
| `hl_tcp.py` | TCP connect and close, with DNS resolution logged. |
| `hl_tls.py` | TLS over `MemoryBIO`: handshake, flushing outgoing bytes, close_notify. |
| `hl_http.py` | One HTTP/1.1 request and response with `h11`. |
| `hl_ws.py` | WebSocket handshake, send, receive loop (pings, server close, idle callback), polite close. |
| `logger.py` | Writes the session log: one JSON object per line, flushed immediately. |
| `log_reader.py` | Follows a log file (live) or reads a finished one (replay) and feeds it to the state machine. |
| `state_machine.py` | The strategy. For now, a test rule: one BTC buy 10% below the best bid, cancelled after 10 book updates. |
| `actions.py` | The `Place` and `Cancel` actions, and `to_dict`, their logged form. |
| `offline_test.py` | Replays a log and prints the decisions. |
| `check_replay.py` | Compares replayed actions with the logged ones. |

## Secrets

The repository is public. Private keys never go in a `.py` file or a commit:
load them from the environment or from a file that `.gitignore` covers
(`.env`, `*.key`, `secrets/`). Run `git status` before every commit. For
trading, use a Hyperliquid API wallet (it can trade but not withdraw), not the
main wallet's key.
