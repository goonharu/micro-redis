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
- - **D1a — Mailbox:** bounded mpsc, capacity 1024. Idiomatic in tokio (backpressure).
  Each connection has at most one in-flight command (it awaits the reply before sending
  the next, even when pipelined), and blocked BLPOPs are stored in actor state, not the
  mailbox — so occupancy ≤ connected clients; the bound is a safety net.
- **D1b — PING:** answered by the connection task; never sent to an actor
  (stateless, exempt from linearizability).
- **D1c — Validation split:** connection task handles everything that needs no data
  (RESP errors, unknown command, arity, SELECT rules S1–S3, BLPOP key count/timeout S4);
  the actor handles state-dependent errors (e.g. WRONGTYPE).

<!-- Template:
## D#: [title]
- **Status:** decided / open
- **Options considered:**
- **Chosen:**
- **Why:**
- **Linearizability impact:**
-->
