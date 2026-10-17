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
_Added during Phase 1 (D1–D6)._

<!-- Template:
## D#: [title]
- **Status:** decided / open
- **Options considered:**
- **Chosen:**
- **Why:**
- **Linearizability impact:**
-->
