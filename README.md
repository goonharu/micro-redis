# Micro-Redis

A small Redis-compatible server in Rust (tokio), speaking RESP2, with a
linearizable key-value and list store.

## 1. What it is

**Commands**

| Command | Notes |
|---|---|
| `PING` | Answered by the connection task; exempt from linearizability. |
| `SELECT db` | DB `0`–`15`; only at the start of a session (S1–S3). |
| `SET key value` | No options. |
| `GET key` | `WRONGTYPE` if the key holds a list. |
| `EXISTS key [key ...]` | Counts keys, repeats counted repeatedly (as Redis). |
| `LPUSH` / `RPUSH key value [value ...]` | Returns the list length after the push. |
| `BLPOP` / `BRPOP key [key ...] timeout` | At most 5 keys; `timeout` in seconds (fractions allowed), `0` = forever. |

16 databases (default 0), binary-safe keys and values, command names are
case-insensitive. Anything else is `-ERR unknown command ...`.

**Where we deliberately differ from Redis** (spec choices, see `DECISIONS.md`)

- **S1–S3 – SELECT only at session start.** A `SELECT` after the window has
  closed gets `-ERR SELECT is only allowed as the first command of a session`;
  the connection stays open and the DB is unchanged. The window closes at the
  first command that is not `PING`, or right after the first successful
  `SELECT`. A failed `SELECT` (e.g. `SELECT 99`) does not close it.
- **S4 – BLPOP/BRPOP accept at most 5 keys.** More gives
  `-ERR too many keys for 'blpop' command (max 5)`. Validation order is
  arity → key count → timeout.
- **S5 – Pipelining is supported.** Each connection's commands are processed
  strictly in order; a command pipelined behind a blocked `BLPOP` waits for it.
- `SET` takes no options; no inline commands (arrays of bulk strings only).

## 2. Quick start

Requires Rust 1.88 or newer (edition 2024; the core uses let-chains).
Check with `rustc --version`; `rustup update` if older.

```sh
cargo build --release
./target/release/micro-redis                # 127.0.0.1:6379
./target/release/micro-redis --port 7001    # another port
./target/release/micro-redis --bind 0.0.0.0 --port 7001   # reachable from other machines
```

(`cargo run --release -- --port 7001` works too.) Logging is quiet by default;
use `RUST_LOG=debug` for per-connection detail. Ctrl+C stops the server.

Flags: `--port` (default 6379), `--bind` (default `127.0.0.1`). If a real
Redis already uses port 6379, startup fails with "address already in use"
when another program listens on the same address and port. On macOS, a server
listening on all interfaces (e.g. a Redis started without a config file) does
not block binding 127.0.0.1 on the same port, so stop any other Redis before
running. Or pick another port with `--port`.

**redis-cli examples** (server on port 7001):

```sh
$ redis-cli -p 7001 PING
PONG
$ redis-cli -p 7001 SET greeting hello
OK
$ redis-cli -p 7001 GET greeting
"hello"
$ redis-cli -p 7001 RPUSH jobs a b c
(integer) 3
$ redis-cli -p 7001 BLPOP jobs 1
1) "jobs"
2) "a"
$ redis-cli -p 7001 -n 3 SET k v          # -n sends SELECT 3 first: allowed
OK
$ redis-cli -p 7001 BLPOP empty 0.3       # nothing arrives: times out
(nil)
```

(Output above is the interactive format; piped output is the raw format.)

**Two-terminal BLPOP demo**

```sh
# terminal 1: blocks until something is pushed (or 10 s pass)
redis-cli -p 7001 BLPOP queue 10

# terminal 2:
redis-cli -p 7001 RPUSH queue hello
```

Terminal 1 immediately prints `1) "queue"` / `2) "hello"`. Start several
blocked clients on the same key and push several elements to see FIFO service:
the client that blocked first is served first.

## 3. Architecture

```
  client ──TCP──▶ connection task ─┐                    ┌──▶ DB 0  actor  (data + waiters)
  client ──TCP──▶ connection task ─┤   mpsc (cap 1024)  ├──▶ DB 1  actor
  client ──TCP──▶ connection task ─┼──── per DB ───────▶├──▶ ...
      ...              │           │                    └──▶ DB 15 actor
                       │           │                         │
                       ◀── oneshot reply (per command) ──────┘
```

- One tokio task per connection: parses RESP, validates everything that needs
  no data (unknown command, arity, `SELECT` rules, BLPOP key count/timeout),
  answers `PING`, and forwards the rest to the current DB's actor.
- 16 actor tasks, spawned at startup. Each **exclusively owns** its database
  and its blocked clients ("waiters") and handles its mailbox one message at a
  time. No locks anywhere.
- A connection sends a command with a oneshot reply channel and awaits it, so
  it has at most one command in flight. `SELECT` just swaps which actor's
  `Sender` the connection holds.
- Each actor is a thin async shell around a synchronous `Db` core
  (`execute(command, now)`), which holds all the rules (WRONGTYPE, FIFO
  serving, timeouts, restore-on-failed-send) and is tested without a network
  or a clock.

## 4. Linearizability

### Non-blocking commands

Each DB actor executes one command at a time, so each DB behaves like a
sequential object. The **linearization point** of a command is the moment its
actor executes it. That moment lies after the client's request was sent
(the actor can only see it after the send) and before the reply is received
(the reply is produced by that execution), so it is inside the command's
interval and the order of execution is a legal sequential history.

No command touches more than one DB, so **by locality** (Herlihy & Wing) —
a history is linearizable iff each object's sub-history is — the whole service
is linearizable. `PING` is stateless and exempt. Pipelining does not change
this: a connection hands its next command to the actor only after the previous
reply, and each command is linearized individually.

### Blocking commands (BLPOP / BRPOP)

Waiters live inside the same actor as the data, so *serving*, *timing out* and
*cancelling* are all decided by one sequential authority and cannot race.

- **Immediate pop.** Keys are scanned in argument order; missing keys are
  skipped. The first key holding a list is popped right away (linearization
  point: that execution). If a key holding a string is reached first, the
  reply is `WRONGTYPE`.
- **Otherwise the client becomes a waiter**: it is added, in arrival order,
  to a FIFO queue for each of its keys.
- **FIFO.** Waiters on a key are served in the order they blocked.
- **Serve-after-push.** A push completes fully; its reply is the list length
  *after the push, before any waiter is served*. Then, in the same actor step,
  waiters on that key are served in FIFO order while the list is non-empty.
  Linearization within the step: the push, then each served BLPOP in FIFO order.
  Each served BLPOP was sent before the push executed and gets its reply after,
  so every point lies inside its own interval. Only pushes wake waiters.
- **Re-scan when serving (D2l).** A point inside the interval is not enough:
  the result must also be what a sequential BLPOP would return *at that
  point*. A waiter's earlier keys can change while it waits (`SET` over a
  missing key), so when the actor serves a waiter it re-runs the key scan in
  argument order, exactly like a fresh BLPOP. If an earlier key now holds a
  string, that waiter gets `WRONGTYPE` and is removed, the element stays, and
  the next waiter is tried. As in Redis 8 (checked against a live 8.10.2), the
  `SET` itself wakes nobody. The waiter's keys are re-scanned in argument order
  when a push would serve it: if a key *before* the pushed key now holds a
  non-list, it gets `WRONGTYPE`; a push to a key before the string key serves
  it normally.
- **Invariant: no key ever has both waiters and elements.** A waiter is only
  registered on keys that are empty or missing. After a push, the actor serves
  waiters until the list is empty or no waiters remain, so after every step a
  key has elements or waiters, never both. A restored element (D2d) goes back
  only after its dead waiter has been removed, and the next waiter is tried,
  so restoring keeps the invariant. Popping the last element deletes the key,
  so empty lists never exist. The invariant is what makes a timeout sound
  (below) and is what the FIFO argument rests on.
- **Timeouts.** The actor tracks deadlines (a `DelayQueue`); when one fires it
  removes the waiter and replies `nil` (`*-1`). The linearization point of
  that `nil` must be an instant, inside the call's interval, when all the
  waiter's keys were empty or missing. The moment the waiter registered is
  always one: its keys held no list then, and the call had started. (The
  timeout instant itself is one only if no key was overwritten meanwhile: after
  `BLPOP k 1` and then `SET k s`, `k` holds a string when the timer fires, and
  a BLPOP there would answer `WRONGTYPE`. Redis also replies `nil` here.)
  "Served" and "timed out" are decided by the same actor, so they can't both
  happen. Consequence tested over TCP: a BLPOP started after an acknowledged
  push can never time out while that element is still there.
- **Very long timeouts (D2k).** `DelayQueue` panics on deadlines more than
  ~795 days past its own clock. Timers are queued at most ~397 days ahead and
  re-armed until the real deadline, and the queue is renewed every ~397 days, so
  any timeout Redis accepts (up to ~9.2e15 s) blocks for that long without
  harming the database.
- **Eager cleanup.** A served, timed-out, or cancelled waiter is removed from
  all its (≤ 5) key queues and from the timer queue immediately, so nothing
  accumulates.

### Disconnects (D2d) and the D2j window

While blocked, the connection task also watches the socket. On EOF it cancels
its waiter (a late Cancel for an already-removed waiter is ignored). If a push
reaches the actor first and tries to hand an element to a dead waiter, the send
fails and the actor **puts the element back at the same end** of the list and
tries the next waiter. An immediate pop whose client is already gone is undone
the same way. So an element is never handed to a client already known to be
gone, and never lost on a failed send.

**The D2j window.** On disconnect the connection first *closes its reply
channel* (so any later send fails and the element is restored), then checks
whether a reply arrived just before. If so, it tries to write it (the client
may only have half-closed) and sends no Cancel; otherwise it sends Cancel.
One window remains: the element was handed over, and the client vanished
before the write succeeded. The element goes with that client. This is still
linearizable — an operation that never got a response may be treated as having
happened — and matches real Redis. Our concurrency tests account for it:
vanishing clients may lose at most one element each, and nothing else.

## 5. Robustness

- **Input limits (D3).** Bulk strings ≤ 512 MB, arrays ≤ 1,048,576 elements,
  header lines ≤ 64 bytes. Memory is never pre-allocated from a client-declared
  length; buffers grow only as bytes actually arrive.
- **Protocol errors** (malformed RESP, over-limit lengths, inline commands)
  get `-ERR Protocol error: ...` and the connection is closed, since the stream
  can't be resynchronised. Command-level errors (unknown command, arity,
  WRONGTYPE) keep the connection open.
- **No panics on input.** The parser and command paths return `Result`
  throughout; `unwrap`/`expect` are denied by Clippy outside tests.
- **Client cap (D4a).** 10,000 connections; beyond that the client gets
  `-ERR max number of clients reached` and is closed. A failed `accept` (e.g.
  out of file descriptors) is logged, waits 100 ms and the loop continues.
- **Input while blocked (D4c, D4f).** Actor mailboxes are bounded (1024).
  While a connection is blocked, commands that arrive are queued and processed
  in order afterwards. A blocked connection never stops watching its socket,
  so a disconnect is always noticed and the element stays in the list (D2d):
  - a client that queues more than 1024 commands while blocked is
    disconnected, like Redis dropping clients over its input-buffer limit;
  - a protocol error while blocked is queued in its position, so replies stay
    in order and the connection is closed only when it is reached. Until then
    the connection keeps reading and discards the bytes (they can't be
    parsed), only to see the EOF.

## 6. Testing

```sh
cargo test                  # everything below except ignored tests
cargo clippy                # lints (unwrap/expect denied outside tests)
cargo test -- --ignored     # reserved for the optional differential tests
cargo test --test histories # just the concurrency/history tests
```

Layers:

1. **Codec unit tests** – every RESP type, frames split at every byte, garbage,
   oversized lengths.
2. **Core unit tests** – every command rule and edge case in the synchronous
   `Db` (WRONGTYPE, FIFO, timeouts, restore-on-failed-send), with time as a
   parameter so no test really waits. Actor-level tests use paused tokio time.
3. **Integration tests** (`tests/`) – a real server on port 0, driven with raw
   bytes: SELECT rules, pipelining, BLPOP/BRPOP over TCP, disconnect while
   blocked, client cap; plus the binary itself (`--version`, port in use).
4. **Concurrency tests with recorded histories** (`tests/histories.rs`) – many
   clients run at once and each operation is recorded (client, invoke time,
   response time, arguments, result). Intervals are measured client-side, so
   they contain the server-side linearization point, which makes the checks
   sound: a violation means the server is not linearizable. The history checker
   verifies:
   - **conservation:** every pushed element is popped exactly once or still
     present (vanishing clients may lose at most one element each, D2j);
   - **real-time order:** a pop that started after a completed push cannot time
     out while that element is still in the list;
   - **FIFO fairness** among blocked clients on one key.

   The checker has its own tests (it must flag a lost element, a duplicated
   element, and a timeout after an acknowledged push).

**Mutation checks.** To confirm the tests catch real bugs, we deliberately broke
the code and checked that tests failed: (M6) removing the put-back of
undelivered elements, and serving the newest waiter first instead of the
oldest, were both caught by the randomized simulation, and the second also
failed 8 unit tests; (M7) applying timer `start` before `stop`, not removing a
cancelled client's timer, and keeping a fired timer's key were each caught by a
dedicated test. All mutations were reverted.

`cargo test -- --ignored` currently runs nothing: the differential tests
against real Redis (D5e) and a Stateright linearizability checker (D5c bonus)
are optional and not part of this version.

## 7. Known differences from Redis

Besides the spec choices in section 1:

- **BLPOP/BRPOP timeout parsing** follows Redis (seconds × 1000, rounded up to
  whole ms; anything rounding to 0 means forever; Redis's exact error strings)
  except at extremes:
  - hex floats (`0x10`) are rejected; Redis accepts them;
  - `1e5000` gives `timeout is out of range`; Redis says "not a float" (we
    parse an `f64`, Redis a C `long double`);
  - our upper limit (~9.2e15 s) is fixed; Redis's shrinks slightly with uptime.
- **Disconnect window (D2j):** an element handed to a client that vanishes
  before the write goes with that client (Redis behaves the same).
- No persistence, no pub/sub, no transactions, no inline commands, no
  `SET` options; Ctrl+C exits immediately.
- Fixed limits: 10,000 clients, 5 keys per BLPOP/BRPOP.

## 8. More

`DECISIONS.md` has the full rationale for every choice (S1–S5, D1–D7),
including the options considered and their trade-offs.
