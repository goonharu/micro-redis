# Design Decisions — Micro-Redis

## Spec Clarifications
The spec leaves these open; we are free to choose. Each is documented here
so behavior is predictable and testable.

## S1: SELECT after the start of a session
- **Status:** decided
- **Options considered:** A) reply with an error, keep the connection open
  B) close the connection
- **Chosen:** A — reply `-ERR SELECT is only allowed as the first command of a session`;
  the connection stays open and the current DB is unchanged.
- **Why:** Redis errors never kill connections; clients expect to receive an
  error and continue. The message states the reason explicitly.
- **Linearizability impact:** None. A rejected SELECT has no effect on state.

## S2: What ends the "start of session" window
- **Status:** decided
- **Options considered:** A) any first command closes the window
  B) PING and failed SELECTs don't close it
- **Chosen:** B — the window closes at the first command that is not PING,
  or right after the first successful SELECT.
- **Why:** The spec already treats PING as special (exempt from the history).
  Connection pools and health checks often PING a fresh connection first,
  and a failed SELECT (e.g. `SELECT 99`) should be retryable.
- **Linearizability impact:** None. PING and failed SELECTs don't change state.

## S3: A second SELECT
- **Status:** decided
- **Options considered:** A) reject B) allow consecutive SELECTs, last one wins
- **Chosen:** A — rejected with the S1 error (follows directly from S2).
- **Why:** "Only at the start" means once; a second SELECT has no legitimate use.
  One rule, one error, one test.
- **Linearizability impact:** None.

## S4: BLPOP/BRPOP with more than 5 keys
- **Status:** decided
- **Options considered:** any `-ERR` message is acceptable per the spec
- **Chosen:** `-ERR too many keys for 'blpop' command (max 5)`
  (`'brpop'` for BRPOP). Validation order: arity → key count → timeout.
- **Why:** Mirrors Redis's own error phrasing and states the limit.
  A fixed validation order makes the error for a multi-problem request predictable.
- **Linearizability impact:** None. Rejected before touching any state.

## S5: Clients that pipeline anyway
- **Status:** decided
- **Options considered:** A) support it, processing commands in order per connection
  B) reject it C) leave it undefined
- **Chosen:** A — each connection's commands are processed strictly in order.
- **Why:** The RESP parser must already loop over buffered bytes because of partial
  reads, so a second complete frame costs nothing extra. Rejecting pipelining
  would take more code, and supporting it prepares for the extra credit
  (the `redis` crate's MultiplexedConnection pipelines).
- **Linearizability impact:** Each command is still linearized individually.
  A pipelined command after a blocked BLPOP waits for it, matching real Redis.

## Architecture Decisions
## D1: State ownership — one actor per database
- **Status:** decided
- **Options considered:** A) one global lock B) one lock per DB
  C) single actor owning all DBs D) sharded per-key locks E) one actor per DB (B + C)
- **Chosen:** E — 16 actor tasks, one per DB, spawned at startup. Each actor exclusively
  owns its DB's data and blocked-client waiters and processes its mailbox sequentially.
  Connection tasks send commands over an mpsc channel with a oneshot channel for the reply.
  SELECT swaps which actor's Sender the connection holds.
- **Why:** Implements Lecture 4's "single sequential server via a queue" directly,
  sharded by DB, which Lecture 4 permits because DBs are independent. No locks anywhere.
  Parallelism across DBs. Performance differences vs B are negligible (network dominates).
- **Linearizability impact:** Each actor executes commands one at a time, so each DB is
  linearizable; the linearization point is when the actor executes the command, which lies
  between request and reply. No command spans DBs, so by locality (Herlihy & Wing)
  the whole service is linearizable.
- **Trade-off accepted:** More moving parts than B; BLPOP timeouts need care (see D2).
- **D1a — Mailbox:** bounded mpsc, capacity 1024. Idiomatic in tokio (backpressure).
  Each connection has at most one in-flight command (it awaits the reply before sending
  the next, even when pipelined), and blocked BLPOPs are stored in actor state, not the
  mailbox — so occupancy ≤ connected clients; the bound is a safety net.
- **D1b — PING:** answered by the connection task; never sent to an actor
  (stateless, exempt from linearizability).
- **D1c — Validation split:** connection task handles everything that needs no data
  (RESP errors, unknown command, arity, SELECT rules S1–S3, BLPOP key count/timeout S4);
  the actor handles state-dependent errors (e.g. WRONGTYPE).

## D2: Blocking commands (BLPOP / BRPOP)
- **Status:** decided
- **Summary:** Each DB actor owns its blocked clients ("waiters") alongside its data,
  so serving, timing out, and cleaning up waiters all happen inside one sequential actor.

- **D2a — Waiter storage:** a waiter table (WaiterId → keys, side, deadline, reply
  oneshot) plus a FIFO queue of WaiterIds per key. WaiterId = connection id (a connection
  has at most one waiter). **Eager removal:** when a waiter is served, times out, or
  cancels, its id is removed from all of its ≤ 5 key queues immediately.
  *Why:* no stale ids accumulate; the server must run indefinitely (Lecture 1).

- **D2b — Serving order:** a PUSH completes fully, its reply is the list length after the
  push (before serving), then in the same actor step waiters on that key are served in
  FIFO order while the list is non-empty. Popping the last element deletes the key
  (empty lists never exist). BLPOP on a key holding a string → WRONGTYPE immediately.
  Only pushes wake waiters. *Why:* matches real Redis.
  *Linearization:* within the step, PUSH then each served BLPOP in FIFO order; every
  served BLPOP was sent before and replied after, so each point lies in its interval.

- **D2c — Timeouts:** enforced by the actor. It tracks each waiter's deadline and wakes
  when the earliest passes, then removes the waiter and replies `*-1`. Timeout 0 = forever.
  *Why:* one authority decides both "served" and "timed out", so they cannot race;
  matches real Redis.
  *Linearization (corrected after the audit):* a timed-out call is linearized at the moment
  the waiter registered. At that instant all its keys were missing (otherwise it would have
  popped or answered WRONGTYPE), and the instant lies inside the call's interval. The timeout
  instant itself is not always valid: a key may have been SET to a string meanwhile, and a
  BLPOP there would answer WRONGTYPE (Redis also replies `*-1` in that case).

- **D2d — Disconnects:** while blocked, the connection task also watches the socket;
  on EOF it sends Cancel(conn id) and the actor removes the waiter. If a PUSH reaches the
  actor before the Cancel, the send to the dead waiter fails and returns the value; the
  actor restores it to the same end of the list and tries the next waiter. A late
  Cancel for an already-removed waiter is ignored.
  *Why:* an element is either delivered to a live client or stays in the list —
  never lost ("can't undo a revealed write", Lecture 4).

- **D2e — Timer structure:** `tokio_util::time::DelayQueue`. Supports removing a
  waiter's timer when it is served or cancelled, keeping removal eager (consistent with D2a).
- **D2f — Reply ownership (refines D5a):** the `Db` core sends replies itself over the
  oneshot channels, for immediate pops and served waiters alike, so that restoring an
  element after a failed send happens in the same step. `oneshot::Sender::send` is a
  plain synchronous call, so the core stays runtime-free and deterministic to test.
  An immediate pop whose client is already gone puts the element back at the same end:
  an operation whose caller never saw a reply may be treated as never having happened.
- **D2g — Key handling:** keys are checked in argument order: the first non-empty list
  is popped; the first existing non-list key → WRONGTYPE (so `BLPOP list str` pops,
  `BLPOP missing str` errors), as in Redis. Repeated keys (`BLPOP k k k`) register the
  waiter once and serve it once, as in Redis.
- **D2h — Timeout parsing:** BLPOP/BRPOP argument parsing (S4 order: arity → key count →
  timeout) is built in M7 together with the timers, so no client can block without a
  running timer. Negative, out-of-range, and non-numeric timeouts are rejected with real
  Redis's exact error strings (verify against Redis). `0` = forever. As an unreachable
  safety net, the core treats a timeout whose deadline would overflow as forever.
  *Addendum (M7):* parsed like Redis — seconds × 1000, rounded up to whole ms (0.0001 → 1 ms;
  anything rounding to 0, including Redis's `-0.0001` quirk, means forever; `1e-400` → 1 ms).
  Known differences, all at extremes, listed in the README: hex floats (`0x10`) are rejected
  (Redis accepts them); `1e5000` gives "out of range" where Redis says "not a float"
  (f64 vs C `long double`); our upper limit (~9.2e15 s) is fixed, while Redis's shrinks
  slightly with uptime.
- **D2i — Same client blocking twice:** the new wait replaces the old one (the old reply
  sender is dropped, nothing leaks). Not reachable through a connection; safety only.
- **D2j — Disconnect window:** on disconnect while blocked, the connection first closes its
  reply channel (any later send fails, so the actor restores the element, D2d), then checks
  whether a reply arrived just before: if so it tries to write it (the client may only have
  half-closed) and sends no Cancel; otherwise it sends Cancel. In the one remaining window —
  element handed over, then the client vanishes before the write — the element goes with
  that client. This is linearizable (an operation that never got a response may count as
  having happened) and matches real Redis. D2d's guarantee still holds: an element is never
  handed to a client already known to be gone.
- **D2k — Very long timeouts (BUG-001):** `DelayQueue` panics beyond its maximum (~795 days),
  which would kill the DB actor. The shell schedules `min(deadline, now + DelayQueue max)`;
  if the timer fires before the real deadline, the core's `time_out()` already returns
  "not yet", and the shell re-arms for the remainder. Exact Redis behavior, no panic.
  A test blocks with a timeout above the limit and checks the DB keeps working.
  *Amendment (audit fix):* DelayQueue's limit is measured from its own internal clock, which
  only advances when timers fire, so on a busy server even short timers could eventually
  exceed it. Timers are therefore capped at ~397 days ahead, and every ~397 days all live
  timers are moved into a fresh DelayQueue (`renew_timers`), so no timer is ever lost.
- **D2l — Re-scan keys when serving (BUG-002):** a waiter's earlier keys can change type
  while it waits. When serving a waiter, the core re-runs that waiter's key scan in argument
  order, exactly as a fresh BLPOP would (D2g): if an earlier key now holds a non-list, the
  waiter gets `WRONGTYPE` and is removed, the element stays, and the next waiter is tried.
  This restores linearizability (a sequential BLPOP after the SET must answer WRONGTYPE).
  *When* the WRONGTYPE is sent must match real Redis 8 exactly — at the SET that changes the
  type, or only at a later push — verified against a live Redis before implementing.
  *Verified against Redis 8.10.2:* the SET wakes nobody; the WRONGTYPE arrives at the later
  push, the element stays, and the next waiter is served in the same step; with no push, the
  waiter times out with `*-1`. So D2b's "only pushes wake waiters" stands unchanged.

## D3: RESP parsing and input safety
- **Status:** decided
- **D3a — Parser:** `tokio_util::codec` Decoder + Encoder (tokio-util already a dependency
  via D2e). The Decoder returns a frame when complete, or "need more bytes" otherwise.
- **D3b — Accepted input:** arrays of bulk strings only (no inline commands).
  Malformed RESP → reply `-ERR Protocol error: …` then close the connection, because the
  byte stream can no longer be resynchronized. Command-level errors (unknown command,
  arity, WRONGTYPE) keep the connection open.
- **D3c — Limits:** never pre-allocate from a client-declared length; bulk strings
  ≤ 512 MB and arrays ≤ 1,048,576 elements (Redis defaults). Over the limit → protocol error.
  *Addendum (M1):* a header line (`*<n>\r\n` / `$<n>\r\n`) may be at most 64 bytes; a
  longer line, with or without CRLF, is a protocol error. A real header never needs more,
  so this stops a client from growing the buffer with an endless header line.
- **D3d — No panics:** the parser returns `Result` everywhere; Clippy denies
  `unwrap`/`expect` outside tests (Lecture 1: must run indefinitely, the Internet is wild).
- **D3e — Binary safety:** keys and values are `Bytes`, not `String`; command names
  matched case-insensitively as ASCII.
- **D3f — Codec types:** Decoder `Item = Vec<Bytes>` (the command's arguments — the only
  shape clients may send, enforced by the type); Encoder `Item = Frame`, an enum of all
  RESP2 reply types (simple string, error, integer, bulk, null bulk `$-1`,
  null array `*-1`, array).
- **D3g — Errors:** error enum derived with `thiserror`, with two variants: `Protocol`
  (sent as `-ERR Protocol error: …`, then close) and `Io` (required by tokio-util's
  `Decoder`; just close). Protocol messages mirror real Redis: `invalid multibulk length`,
  `invalid bulk length`, `expected '$', got '…'`; for input not starting with `*`
  (inline commands, unsupported): `expected '*', got '…'`.
- **D3h — Lint setup:** `unwrap_used` and `expect_used` set to `deny` under
  `[lints.clippy]` in Cargo.toml; `clippy.toml` sets `allow-unwrap-in-tests` and
  `allow-expect-in-tests`. If helpers in `tests/` still trip them, allow at the top of
  those test files only.
- **D3i — Request edge cases:** `$-1` inside a request → `Protocol error: invalid bulk
  length` (as Redis). Empty arrays `*0` / `*-1` from a client are skipped silently —
  no reply, connection continues (as Redis).
- **D3j — No array pre-allocation:** never `Vec::with_capacity(declared_count)`; initial
  capacity is capped small (e.g. 16) and grows as bulk strings actually arrive (D3c).
- **D3k — Redis-exact integers and messages (BUG-004, BUG-005):** integers in RESP lengths
  (`*<n>`, `$<n>`) and in SELECT are parsed as strictly as Redis's `string2ll` (no leading
  zeros, no `-0`, no `+`), so `SELECT 007`, `*01`, `$04` are rejected like in Redis. The
  unknown-command error matches Redis 8's exact wording, with the name capped at 128 bytes.
- **Linearizability impact:** none. Parsing happens before a command reaches an actor.

## D4: Client handling
- **Status:** decided
- **D4a — Accepting connections:** one tokio task per connection. Each connection gets a
  unique id from a global `AtomicU64` counter (used as the waiter id in D2a/D2d).
  Connection cap of 10,000 (Redis's default `maxclients`); over the cap, reply
  `-ERR max number of clients reached` and close (Redis behavior, rather than silently
  pausing accepts as the tokio mini-redis tutorial does). Accept errors (e.g. too many open
  files; macOS often defaults to `ulimit -n` 256) are logged, the loop waits 100 ms, and
  continues — a failed accept never stops the server.
- **D4b — Per-connection state:** connection id; phase `Fresh` / `Active` (flips per S2);
  the current DB actor's `Sender` (DB 0 at start). SELECT is handled entirely in the
  connection task: check phase, validate 0–15, swap the `Sender`. No data lives in a
  connection, so a dying connection loses nothing but its waiter (cleaned up by D2d).
- **D4c — Input while blocked:** while waiting for a BLPOP/BRPOP reply, the connection
  task also reads the socket so it can detect EOF (→ `Cancel`, D2d). Frames that arrive
  meanwhile are queued (max 1024) and processed in order after the blocking reply (S5).
  When the queue is full, the task stops reading; TCP backpressure slows the client.
  *Corrected by D4f:* pausing is replaced, because a paused connection's reply channel
  stays open, so D2d's failed-send path does NOT catch its disconnect (BUG-003). A protocol error while blocked is queued as a marker in its position; when
  reached, the error is sent and the connection closed, preserving reply order (real Redis
  likewise ignores a blocked client's input until it is unblocked).
- **D4d — Flags:** parsed with `clap`. `--port` (default 6379, per spec) and `--bind`
  (default `127.0.0.1`, as real Redis; use `--bind 0.0.0.0` for multi-machine demos).
- **D4e — Shutdown:** Ctrl+C terminates the process immediately. The spec requires no
  persistence, so a graceful-shutdown path would protect nothing.
- **D4f — No unwatched blocked clients (BUG-003):** a blocked connection never stops
  watching its socket. After a protocol error while blocked, it keeps reading and discards
  the bytes (they are meaningless; the connection closes after the error reply), so EOF is
  still seen. If the queue of commands sent while blocked would exceed 1024, the client is
  disconnected (close-then-check, then Cancel, as D2j), like Redis dropping clients that
  exceed its input-buffer limit. So an element is never handed to an unwatched client.
- **D4g — Small fixes (audit nits):** the crate version is `1.0.0` (so `--version` matches
  the tag); "address already in use" gets a clear message naming the port and `--port`.
- **Linearizability impact:** none beyond D1/D2. Commands from one connection are still
  sent to the actor one at a time, in order; queued frames don't reach an actor until the
  blocking command has replied.

## D5: Testing strategy
- **Status:** decided
- **D5a — Core + shell split:** each DB's logic lives in a synchronous `Db` core
  (`execute(command, now) → outcome`) holding data, waiters, and all rules (WRONGTYPE,
  FIFO serving, empty-list deletion, timeouts, restore-on-failed-send). The async actor is
  a thin shell: receive message → call core → send replies → manage the `DelayQueue`.
  *Why:* the trickiest logic (D2) becomes testable instantly and deterministically,
  with no network, runtime, or real waiting.
- **D5b — Test layers:** (1) codec unit tests — every RESP type, frames split at every
  byte, garbage, oversized lengths (D3c); (2) core unit tests — every command rule and
  edge case; (3) integration tests in `tests/` — real server on port 0 (OS picks a free
  port, so tests run in parallel), driven by raw RESP bytes over TCP: SELECT rules
  (S1–S3), pipelining (S5), disconnect while blocked (D2d), client cap (D4a);
  (4) concurrency tests — many clients at once, checked via recorded histories (D5c).
- **D5c — Checking linearizability:** concurrent tests record Lecture 4–style histories
  (client, invoke time, response time, arguments, result).
  *Required:* invariant checks — conservation (every pushed element popped exactly once
  or still present), real-time order (a BLPOP started after a completed push cannot time
  out), FIFO fairness among waiters on a key.
  *Bonus (extra challenge):* Stateright's linearizability tester against a sequential
  model, on small randomized histories (checking is NP-complete), checked per DB
  (valid by locality, D1).
- **D5d — Time in tests:** time is a parameter of the core, so timeout tests take
  microseconds; actor-level tests (no sockets) use paused tokio time (`start_paused = true`);
  integration tests over real TCP use short real timeouts (0.1–0.5 s), since paused time
  can auto-advance while tasks wait on I/O and fire spurious timeouts.
- **D5e — Differential tests:** a few tests send identical commands to real Redis
  (port 6380) and ours and compare replies, skipping deliberate spec differences.
  Marked `#[ignore]` so plain `cargo test` needs no Redis install; run with
  `cargo test -- --ignored`.
- **Linearizability impact:** none directly; this is how linearizability is demonstrated.

## D6: Extra credit (crawler on Micro-Redis)
- **Status:** decided (lowest priority)
- **D6a — Priority:** optional and built last of all — only after the core passes its
  tests, the README is written, and 1.0.0 is tagged. Never allowed to put the core at risk.
- **D6b — Preparation (no extra work now):** the core is shaped so extra commands are
  cheap to add later: the value type is an enum (`String` | `List`) that new types
  (`Set`, `Hash`) can join; commands are dispatched from one table (name → arity →
  handler), so a new command is one entry plus its core logic. Pipelining for the
  `redis` crate's `MultiplexedConnection` is already supported (S5, D4c).
- **D6c — Command list:** deferred. When/if we start, read the Mini 1 crawler to list
  exactly which Redis commands it uses (and whether `crawl status -f` needs pub/sub or
  can switch to polling).
- **Linearizability impact:** any added command runs inside its DB's actor like the rest,
  so D1's argument covers it unchanged.

## D7: Workflow and tooling
- **Status:** decided
- **D7a — Branching:** managed by the Claude Code builder (each git command approved by
  Goon): one branch per milestone from an up-to-date `main`; small Conventional Commits;
  merge with `git merge --no-ff` once `cargo test` and `cargo clippy` pass; delete merged
  branches; no force-pushes; graded version tagged `1.0.0` on `main`.
- **D7b — Logging:** `tracing` + `tracing-subscriber` (tokio ecosystem standard; log levels,
  quiet by default, verbose with `RUST_LOG=debug`), over plain `eprintln!`.
- **D7c — Tester agent:** an independent tester (Opus, `tester/`, local-only) audits against
  the assignment and writes `BUGS.md` (untracked); it can edit nothing else and cannot use
  git write commands. The builder fixes bugs on `fix/` branches with bug IDs in commits.
  After the 2026-11-02 audit fixes pass the tester's re-check, tag `1.0.0` moves to the
  fixed commit (done by Goon, carefully, since the tag was already pushed).

<!-- Template:
## D#: [title]
- **Status:** decided / open
- **Options considered:**
- **Chosen:**
- **Why:**
- **Linearizability impact:**
-->
