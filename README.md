# hl_hft_engine

A low-level Hyperliquid trading client built from the ground up: raw TCP, TLS
through `ssl.MemoryBIO`, HTTP with `h11` and WebSocket with `wsproto`, with no
exchange SDK.

Every run writes one JSON-lines log, and the log is the single source of truth.
The strategy (a state machine) only ever reads the log. So any session can be
replayed offline, and replay reaches exactly the decisions the live run made.

**Status:** orders are signed and sent on **testnet** when an API wallet key
is configured, and otherwise logged as a dry run. Order states follow the
exchange's replies, and shutdown cancels whatever is still open. The
exchange-side dead man's switch is used when the account qualifies for it
(see below). Sending on mainnet needs `HL_ALLOW_MAINNET=1`.

## Setup

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
```

## Configuration

Settings come from the environment, or from a `.env` file in this folder
(ignored by git). Copy `.env.example` to `.env` and fill it in:

| Name | Meaning |
|---|---|
| `HL_NETWORK` | `testnet` (default) or `mainnet` |
| `HL_ACCOUNT_ADDRESS` | your main account: the one whose orders and fills are followed |
| `HL_API_PRIVATE_KEY` | the API wallet's key; empty means a dry run |
| `HL_DRY_RUN` | `1` forces a dry run |
| `HL_ALLOW_MAINNET` | `1` is required to send on mainnet, and means you accept the risk described under "Dead man's switch" |
| `HL_STRATEGY` | `test` (default): one order far from the market, then cancelled. `mm`: market making (below); its orders can fill |
| `HL_SESSION_SECONDS` | how long a session runs, in seconds (default 30) |
| `LIGHTER_ACCOUNT_INDEX`, `LIGHTER_API_KEY_INDEX`, `LIGHTER_API_PRIVATE_KEY` | Lighter account and API key (index 4-254, ECDSA). All three or none; the key is never logged. Check it with `check_lighter_key.py` |
| `LIGHTER_FEED` | `1`: also follow Lighter's BTC order book (market data only; nothing is sent to Lighter but the subscription) |

Bad or unsafe settings stop the program before a session log is created.

## Running

**Live session** (connects to the configured network, subscribes to the BTC
order book and, if an account is set, reads its positions and open orders and
subscribes to its order updates and fills, for 30 seconds; sends orders only
with an API wallet key; places nothing if the account already has open
orders):

```bash
.venv/bin/python main.py
```

It writes `logs/session_<date>_<time>_<ms>.jsonl`.

**Replay** a session: the same reading code as a live run, without the network.
It prints the actions the strategy decides:

```bash
.venv/bin/python offline_test.py logs/session_<...>.jsonl
```

**Tests:** signing, against the official SDK's test vectors (run after any
change to `hl_sign.py`), and order states, over every message sequence that
matters (run after any change to `orders.py`):

```bash
.venv/bin/python test_hl_sign.py
.venv/bin/python test_orders.py
.venv/bin/python test_shutdown.py
.venv/bin/python test_dead_mans_switch.py
.venv/bin/python test_event_loop.py
.venv/bin/python test_queues.py
.venv/bin/python test_hl_rules.py
.venv/bin/python test_strategy_mm.py
.venv/bin/python test_reconcile.py
.venv/bin/python test_lighter_book.py
.venv/bin/python test_lighter_sign.py   # after: sh fetch_lighter_signer.sh
.venv/bin/python test_lighter_account.py
.venv/bin/python test_lighter_orders.py
.venv/bin/python test_lighter_sender.py   # after: sh fetch_lighter_signer.sh
.venv/bin/python test_venues.py
.venv/bin/python test_clock_check.py
```

**Check** that a replay reaches the same actions the live run logged. Run it
after every live session, and over old logs after every strategy change:

```bash
.venv/bin/python check_replay.py logs/session_<...>.jsonl [more logs...]
```

**Latency report**: how long each step took, from the logs (every log in
`logs/` by default, grouped by host, since testnet and mainnet differ). The
book's age compares the exchange's clock with ours, so it includes their
offset:

```bash
.venv/bin/python latency_report.py [--each] [logs...]
```

For each log it prints `PASS` or `FAIL`. A `FAIL` names the first difference,
plus anything in the log that explains missing actions, such as a crashed
reader. Only logs from before the current format (no `session_start` event)
are `SKIP`ped. Every newer log is compared, even one with no action lines, so
a session that decided actions but never logged them fails. The exit code is 1
if any log failed.

## How it fits together

```
network thread (main.py)                        reader thread (log_reader.py)
  TCP/TLS/HTTP/WS events ──► EventQueue (the log) ──► read_events ──► StateMachine.update
          ▲                                                                   │
          └──────────────── ActionQueue ◄────────── Place / Cancel ───────────┘
```

- **Only the network thread writes the log.** It logs every connection event
  and every message received. It also logs each action it takes off the
  queue, before carrying it out.
- **Sending an order** happens on the network thread: it picks a nonce (unix
  ms, strictly increasing), signs the action, logs `order_sent` (cloid, post
  id, nonce), then sends it as a WebSocket `post` message. The exchange's
  reply comes back on the `post` channel with the same id and is logged like
  any other message, so nothing waits for it. A Place carries `expiresAfter`
  (5 s), so a late one is rejected rather than executed on a stale book.
  None of this feeds back into decisions except through the log, so replay
  stays exact.
- **Order states** (`orders.py`) move only on logged events: our own
  request, then `action_not_sent`, `order_sent`, the `post` replies,
  `orderUpdates` and `userFills`. An order is `place_requested`, `resting`,
  `cancel_requested` or `unknown` (no reply within 10 s, by `mono_ns`) until
  it reaches a final state: `filled`, `cancelled`, `rejected` or `not_sent`.
  The same news can arrive twice and in either order: repeats change
  nothing, and nothing leaves a final state. The strategy decides from these
  states, never from what it merely asked for.
- **Fills** are counted from `userFills`, each once by its trade id. A total
  the exchange reports (a "filled" reply or update) is kept apart and never
  added to them: the filled size is whichever is further along. A fill that
  arrives before its order's id is known waits until the reply or update
  that gives the id. An `orderUpdates` message also counts as a report:
  `origSz` − `sz` is how much has filled, so a partial fill shows before its
  `userFills`. The tracker keeps the position and the set of open orders as
  running totals, so a long session doesn't rescan every order per event.
- **At startup**, with an account set, the session asks `/info` for its
  positions (`clearinghouseState`) and open orders (`openOrders`), alongside
  `meta`, and logs them as one `account_snapshot` event. The state machine
  starts from that, and so does replay. Open orders it didn't place block
  trading: cancel them by hand first.
- **Decisions are three state machines in a row** (`state_machine.py`
  wires them):

  ```
  logged event ──► 1. market_state   inputs and state: book, connection,
                                     account, market rules, our orders
                   2. quoter         desired quotes: per slot (coin + side),
                                     an order wanted resting, or none
                   3. reconcile      desired vs actual, pending states
                                     included ──► Place / Cancel, via risk.py
  ```

  The quoter knows nothing about requests in flight; the reconciler knows
  nothing about strategy. Per slot, the reconciler waits while a request
  is in flight, leaves a resting (or unknown) order alone while it's
  wanted within the quoter's tolerance (and has no more left than the size
  now wanted), cancels it otherwise, and places a new one only once the old
  one is final, so a slot never has two orders out. After a rejected or
  unsent place, the slot waits for a newer book before placing again: the
  book it priced on is the one that just failed. Shutdown and the kill switch, above any strategy, mean "cancel
  everything, place nothing". Both strategies run this way: the test
  strategy is a quoter that wants its one far-away bid for 10 book updates.
- **Market making** (`HL_STRATEGY=mm`, `strategy_mm.py`): one post-only
  bid and one post-only ask on BTC, 0.0003 BTC each, 5 bps from the mid
  with no inventory. Inventory is the startup position plus every fill
  since. With x = |position| / 0.0009 BTC, the side that was filled moves
  out by distance × x / (1 − x) and the other side in by distance × x; at
  x = 1 the filled side stops quoting. A resting quote is only moved when
  its target has moved more than 2 bps, and the new one goes out once the
  cancel is confirmed. Prices and sizes are rounded to the exchange's tick
  and lot (`hl_rules.py`, from `szDecimals`, logged as `market_rules`).
  A position left at the end of a session stays open; the next session
  reads it from the account snapshot and skews to unwind it.
- **Hard limits** (`risk.py`), checked whatever the strategy wants:
  - at most 0.0005 BTC and $30 per order (and at least the exchange's $10);
  - a position of at most 0.0012 BTC, counting open orders as filled;
  - at most 2 open orders;
  - within 2% of the mid, and never crossing the book;
  - at most 10 places in 10 s;
  - no quotes on a book more than 5 s old (quotes are pulled).

  **The kill switch** stops trading for the rest of the session (cancels
  everything, places nothing): 3 rejections in a row, a position beyond
  the cap, an order in an unknown state, or a cancel failing 3 times.
- **Lighter's order book** (`LIGHTER_FEED=1`; step 12, stage 1): a second
  WebSocket (`ws_2`, `wss://mainnet.zklighter.elliot.ai/stream`) on the same
  loop, subscribed to `order_book/1` (BTC). Lighter sends one snapshot
  (about 2,000 levels a side), then a change every ~50 ms, each chained to
  the one before by its nonce (`begin_nonce` = the previous `nonce`). The
  state machine rebuilds the book from the log (`lighter_book.py`); a break
  in the chain invalidates it until a new snapshot. The network thread
  (`lighter_feed.py`) sees the same break and resubscribes: unsubscribe,
  wait for Lighter's `unsubscribed`, subscribe again (a subscribe straight
  after an unsubscribe is ignored). No snapshot within 5 s fails the
  connection. Once a second, the session prints both mids and the
  difference in bps. The feed is heavy, about 90 KB/s of log.
- **Lighter signing** (`lighter_sign.py`; step 12, stage 2) uses Lighter's
  own signer, a native library from their Python SDK (Apache-2.0), loaded
  with ctypes. It isn't in this repo: `sh fetch_lighter_signer.sh` downloads
  it from a pinned commit (lighter-python v1.3.3) into `vendor/` and checks
  its SHA-256. It signs a 40-byte transaction hash with the ECDSA API key,
  Ethereum-style; `test_lighter_sign.py` checks that independently (the
  signature must recover to the key), so a changed library would show.
  Signing takes ~0.03 ms. Nonces are always passed in (a negative one would
  make the library fetch its own), and it opens no network connection while
  signing (checked with strace). Two things it decides itself: the
  transaction deadline (`ExpiredAt`, ~10 minutes ahead; Hyperliquid's is
  ours, 5 s) and, per key index and account, which key signs: a newer
  `LighterSigner` for the same pair replaces the older one's key, so the
  older one refuses to sign. `check_lighter_key.py` checks the key in
  `.env` without sending a transaction: the library's own check against
  the registered key, an auth token opening a private channel, and a random
  key's token being refused.
- **The Lighter account** (`lighter_account.py`; step 12, stage 3). With
  `LIGHTER_FEED=1` and a Lighter key, startup also fetches the account
  (positions, collateral), its open BTC orders and the API key's next nonce
  (GETs on `lighter_http_1..3`), and logs them as `lighter_account_snapshot`,
  which the state machine starts from, as with Hyperliquid's. Open Lighter
  orders at startup block trading on Lighter only. Once the book feed is up,
  ws_2 also subscribes to the account's orders on the market, its trades and
  its positions. Those need an auth token (signed by the API key, valid 1 h;
  Lighter checks it on subscribe): sent, but logged as `<token>` /
  `<redacted>` (`HttpProtocol(secret_headers=...)`,
  `WsProtocol.send_text(logged_as=...)`).
- **Lighter orders** (step 12, stage 3), not yet used by any strategy.
  `actions.LighterPlace` / `LighterCancel` name the market by id and the
  order by our client order index (1 .. 2^48 - 1), which Lighter echoes in
  every update and also accepts for cancels. `main.ActionRouter` gives them
  to `lighter_sender.LighterSender` (network thread), which turns prices and
  sizes into Lighter's integer units (refusing anything off the grid), signs
  with a nonce it counts from the startup snapshot, and sends a
  `jsonapi/sendtx` on ws_2 with its own tx id. Logged: `lighter_tx_sent`
  before sending, and `lighter_tx_result` with Lighter's answer (matched by
  that id; `accepted: null` if none within 10 s) and the volume quota left.
  After a refusal or a missing answer the nonce count can be wrong (a
  refused transaction may not use its nonce), so nothing new goes out
  (`nonce_resync`) until every answer is in and `nextNonce` has been read
  again. On the reader side, `lighter_orders.LighterOrderTracker` keeps the
  states, the same as Hyperliquid's: "code 200" only means accepted, an
  order is resting once `account_orders` says "open", and a `canceled-...`
  status on an order that never rested (post-only would have crossed, say)
  counts as a rejection. Fills come from the cumulative
  `filled_base_amount`. Startup also reads the account's tier and volume
  quota (`accountLimits`): on an Advanced account each new order costs one
  unit, cancels are free. The auth token lasts 7 h (Lighter refuses more
  than 8); a longer session gets a warning.
- **Deciding on two exchanges** (step 12, stage 4). Everything
  exchange-specific the reconciler and risk checks need (tracker, book,
  position, minimum order value, ids, actions, reasons not to place) is
  behind a venue (`venues.py`), so the same rules decide on both; each
  exchange has its own reconciler and limits (`risk.LIGHTER_LIMITS`). A
  quote says its venue: Hyperliquid's slots are still `(coin, is_buy)`,
  Lighter's `("lighter", coin, is_buy)`. Hyperliquid is decided first,
  exactly as before (replay of every session is unchanged). Either venue's
  kill reason halts both, and shutdown cancels on both and waits for both.
  On Lighter, nothing is decided while the sender resyncs its nonce (seen in
  the log), nothing is placed below a volume quota reserve
  (`LIGHTER_QUOTA_RESERVE`), without market rules or on a Lighter book older
  than 5 s, and client order indexes come from the session's first ts
  (unique across sessions, identical in replay, below 2^48). No strategy
  quotes on Lighter yet.
- **The Lighter test strategy** (`HL_STRATEGY=lighter_test`; step 12,
  stage 5; needs `LIGHTER_FEED=1` and the Lighter key). One post-only BTC
  buy 5% below Lighter's best bid, just over $11, wanted for 100 Lighter
  book updates (~5 s), then cancelled; once it's final, nothing more, and
  nothing on Hyperliquid. Lighter's dead man's switch is each order's own
  expiry, 6 minutes ahead (`lighter_sender.ORDER_EXPIRY_MS`), enforced by
  Lighter whatever happens here: a scheduled cancel-all can't be nearer
  than 5 minutes either, and each renewal would cost volume quota. A quote
  that rests longer is placed again.
- **Market making on Lighter** (`HL_STRATEGY=lighter_mm`;
  `strategy_mm.LighterMarketMakerQuoter`). Step 10's market maker on
  Lighter's book and Lighter's position only (no hedging yet): a bid and
  an ask 5 bps from Lighter's mid, 0.00025 BTC each (~$12; Lighter's
  minimum is $10), skewed up to 0.00075 BTC either way, on Lighter's grid
  ($0.1 ticks), post-only. Pulled when Lighter's book is older than 5 s.
  Placements are what cost volume quota (cancels are free, and one
  transaction every 15 s is), so a quote moves only when its target moved
  more than 3 bps, and `risk.LIGHTER_MM_LIMITS` allows at most 4 places a
  minute, both sides together. Nothing is placed below the quota reserve.
- **The clock check** (`clock_check.py`). Both exchanges' time limits come
  from this machine's clock (a Hyperliquid order must arrive within 5 s of
  its signed time; Lighter needs expiries at least 5 minutes ahead), and
  under WSL it drifts: the logs show it between 0 and ~5.6 s fast. At
  startup, before any book is subscribed, one more `/info` request
  (Hyperliquid's l2Book, which carries the server's time) measures it: a
  session that sends orders doesn't start if our clock is more than ~1.1 s
  fast or ~1.3 s slow (`clock_check` event, then `fatal_error`); a dry run
  only warns. To fix it: `sudo hwclock -s` in WSL, or `wsl --shutdown` from
  Windows.
- **Two queues** (`queues.py`) are all that crosses between the network
  thread and the state machine. `EventQueue` is the session log: the
  network thread appends every event, and `read_events` reads them back,
  live (woken by each append, no polling) or in replay. `ActionQueue`
  carries decisions back, and wakes the event loop on each one. Both are
  stand-ins for a Chronicle Queue-style memory-mapped queue later (see the
  TODO in `queues.py`).
- **The reader thread** follows the log and feeds each event to the state
  machine. The state machine uses only the event's contents: never the clock,
  never anything random. That's what makes replay exact.
- **The reactor** (`event_loop.py`): the network thread never blocks. It
  waits in one `epoll` on every connection, on a wake-up socket pair and on
  timers, and calls back whichever is ready:
  - **Connections** (`hl_conn.py`) are state machines, non-blocking from
    `connect()` on: resolving, connecting, TLS handshaking, open, closing,
    closed (or broken). Each wait (connect 5 s, TLS 10 s, WebSocket upgrade
    10 s, HTTP response 10 s, an unsent byte 2 s) is a timer, not a blocking
    call. DNS is the one call the standard library can only make blocking,
    so it runs in a helper thread that hands its answer back to the loop.
    The HTTP and WebSocket connections open at the same time. Above each
    connection sits a protocol, `hl_ws.WsProtocol` or `hl_http.HttpProtocol`.
  - **The action queue**: each `ActionQueue.put` writes to the wake-up
    pair, so an action is sent as soon as it's decided.
  - **Keep-alive**: Hyperliquid closes a WebSocket after 60 s without
    traffic, so the session sends its `{"method":"ping"}` every 10 s (it
    answers `{"channel":"pong"}`). Nothing at all received for 15 s means
    the connection is dead, even if TCP hasn't noticed, and ends the
    session (`ws_silent`). When the WebSocket closes, the state machine
    forgets the book, so nothing can act on stale prices.
  - **A timer event** is logged every second, so the state machine sees time
    pass even when nothing arrives: an order with no reply becomes `unknown`
    on time in a quiet market. Being logged, it replays like anything else.
  - **Closing** runs on the loop too: every connection's close handshake at
    once, dropped after 12 s if it hasn't finished.

  A second venue is one more connection on the same loop.
- **If the reader thread crashes**, it wakes the event loop as it ends; the
  network thread notices at once,
  logs `reader_dead` with the reason and ends the session: nothing would be
  deciding, or cancelling, any more.
- **At shutdown** (normal end, error or Ctrl+C), the network thread logs
  `shutdown_requested`. From then on the state machine places nothing and
  cancels every order that is still open: `resting` or `unknown` ones at
  once, ones with a request in flight once it's answered, a failed cancel up
  to 3 times in total. The network thread keeps receiving on the WebSocket,
  so the confirmations arrive, and carries out the cancels until the reader
  reports the state machine done (`reader_handover_done`): every order
  final, or out of attempts. Only then are the connections closed. Without a
  connection, cancels are logged as not sent and the attempts run out at
  once. The handover gives up after 15 s; what's left then is for the
  exchange's dead man's switch.
- **Dead man's switch** (`dead_mans_switch.py`): the network thread sets
  Hyperliquid's `scheduleCancel` to now + 60 s when the session starts and
  renews it every 20 s. If the process dies without a shutdown, the exchange
  cancels all open orders within 60 s. A shutdown that left every order
  final clears it; otherwise it stays armed. A refused or unanswered set ends
  the session. **But** the exchange only offers it to accounts that have
  traded $1M: below that it's logged as `dead_mans_switch_unavailable` and
  the session carries on without it. A hard kill (kill -9, power loss, a
  second Ctrl+C during shutdown) can then leave resting orders open, to be
  cancelled by hand. Every session tries again, so it's used as soon as the
  account qualifies. It cancels orders; it never closes positions.
- **Client order ids** are `0x` + 32 hex digits. The top 64 bits are the `ts`
  of the session's first event and the bottom 64 bits are a counter, so ids
  are unique across sessions and identical in replay.
- **Every log starts** with `session_start`, which carries the log format
  version (`log_format`).
- **Every log event** has `ts`, the wall clock in nanoseconds (comparable with
  exchange timestamps), and `mono_ns`, the monotonic clock (for durations and
  latency). Connection events also carry a `conn_id` (`http_1`, `http_2`, ... one per `/info` request; `ws_1`).
- **Kernel receive timestamps**: every connection turns on `SO_TIMESTAMPNS`
  and reads with `recvmsg`, which also returns when the kernel received the
  data. Every event a received packet caused (a message, a reply, the pong
  it triggered) carries that time as `kernel_ts`, on the same clock as `ts`.
  `ts - kernel_ts` is how long the data waited before the loop logged it.
  When one read takes in several packets, it's the last packet's time: the
  one that completed the event. The latency report shows it as
  `kernel_wait`, and `packet_to_send` measures from the triggering packet to
  the order going out.

## Files

| File | What it does |
|---|---|
| `main.py` | Live session: opens the connections, runs the event loop and the timer event, carries out actions, runs the shutdown handover and closes every layer politely. |
| `config.py` | Loads settings from the environment and `.env`; refuses unsafe ones. |
| `hl_exchange.py` | `OrderSender`: nonce, post id, signing and sending of each action, or the reason it isn't sent. |
| `hl_sign.py` | Builds exchange actions (order, cancel by cloid, schedule cancel) and signs them (msgpack, keccak, EIP-712). |
| `test_hl_sign.py` | Checks `hl_sign` against the official SDK's signing test vectors. |
| `event_loop.py` | The reactor: `epoll`, timers and the wake-up socket pair. |
| `queues.py` | The two queues between the threads: `EventQueue` (the log) with `read_events`, and `ActionQueue`. |
| `test_queues.py` | Queue cases: round trip, live wake-ups, bursts, a writer in another process, a log cut short. |
| `hl_conn.py` | One non-blocking TCP + TLS (`MemoryBIO`) connection: DNS, connect, handshake, send buffer, close_notify, every timeout, kernel receive timestamps. |
| `hl_ws.py` | `WsProtocol`: WebSocket upgrade, messages, pings, both close handshakes, with `wsproto`. |
| `hl_http.py` | `HttpProtocol`: one HTTP/1.1 request and response with `h11`, then close. |
| `test_event_loop.py` | Reactor cases, and connections end to end against a local TLS server: upgrade, messages, pings, closes, HTTP, timeouts, refused and dropped connections. |
| `logger.py` | `log()`: builds each event (`ts`, `mono_ns`, `kernel_ts`) and appends it to the session's `EventQueue`. |
| `log_reader.py` | Reads the log through `read_events` (live or replay), feeds the state machine, and puts its decisions on the `ActionQueue`. |
| `state_machine.py` | Feeds each logged event through the three machines below; shutdown and the kill switch. |
| `market_state.py` | Machine 1: the book, connection, account snapshot, market rules, our orders and the position, from logged events. Decides nothing. |
| `quoting.py` | Machine 2: `Quote` and `Desired`, the test strategy's quoter, and a TODO list of quoting helpers. |
| `strategy_mm.py` | Step 10's market maker as a quoter: target quotes with inventory skew. |
| `reconcile.py` | Machine 3: desired vs actual, pending states included, to places and cancels; client order ids. |
| `clock_check.py` | Is this machine's clock right? Checked at startup. |
| `test_clock_check.py` | Its bounds. |
| `venues.py` | Hyperliquid and Lighter as venues for the reconciler and risk checks. |
| `test_venues.py` | Deciding on Lighter through the whole state machine. |
| `lighter_sender.py` | Lighter transactions out on ws_2: units, nonces, answers, nonce resync. |
| `lighter_orders.py` | Lighter order states from the log. |
| `test_lighter_sender.py`, `test_lighter_orders.py` | Their tests (fakes and a throwaway key; nothing reaches Lighter). |
| `lighter_account.py` | The Lighter account at startup (snapshot event) and its private channels. |
| `test_lighter_account.py` | The snapshot, its effect on the state, and the auth token staying out of the log. |
| `lighter_sign.py` | Lighter transactions (create order, cancel, cancel all / dead man's switch) and auth tokens, through Lighter's native signer. |
| `fetch_lighter_signer.sh` | Downloads that signer, pinned and checksummed, into `vendor/`. |
| `lighter_roundtrip.py` | One post-only order's life on Lighter (dead man's switch, place, cancel, abort), logged; plans and signs only, unless `--send`. |
| `check_lighter_key.py` | Checks the Lighter key in `.env` without trading. |
| `test_lighter_sign.py` | The signer's output, its signature scheme checked independently, nonce and replacement guards. |
| `lighter_book.py` | Lighter's order book from its snapshot and chained updates; gap detection. |
| `lighter_feed.py` | The network thread's side of the Lighter feed: subscribing, and resubscribing after a gap. |
| `test_lighter_book.py` | The book, gaps, the resync steps and timeout, and the book in the state machine. |
| `risk.py` | Hard limits on every Place (one set per strategy), and the kill switch. |
| `hl_rules.py` | Hyperliquid's perp price and size precision, and the $10 minimum. |
| `test_hl_rules.py` | Rounding cases for BTC and coins with other precisions. |
| `test_strategy_mm.py` | Skew, quotes, every limit, and the market maker in the state machine: requotes, fills, a stale book, the kill switch, a dry run. |
| `test_reconcile.py` | Each machine on its own: state tracking, the test quoter, and the reconciler in every order state. |
| `orders.py` | Order states, driven by logged events only. |
| `test_orders.py` | Order-state cases: replies in either order, duplicates, rejections, failed cancels, fills, timeouts. |
| `test_shutdown.py` | Shutdown cases: which cancels are decided and when shutdown is complete. |
| `dead_mans_switch.py` | The exchange-side dead man's switch: set, renew, confirm, clear. |
| `test_dead_mans_switch.py` | Switch cases with a fake clock: renewals, refusals, timeouts, clearing. |
| `actions.py` | The `Place` and `Cancel` actions, and `to_dict`, their logged form. |
| `offline_test.py` | Replays a log and prints the decisions. |
| `check_replay.py` | Compares replayed actions with the logged ones. |
| `latency_report.py` | Reads session logs and reports how long each step took: connects, book updates, decisions, signing, the exchange's replies. |

## Secrets

The repository is public. Private keys never go in a `.py` file or a commit:
load them from the environment or from a file that `.gitignore` covers
(`.env`, `*.key`, `secrets/`). Run `git status` before every commit. For
trading, use a Hyperliquid API wallet (it can trade but not withdraw), not the
main wallet's key.
