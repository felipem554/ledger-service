# ADR-005: Per-Account Write Gate

## Context
Every posting updates the `account_state` row of each account it touches and holds that row
lock until commit. Under load on a hot account, every pooled connection ended up inside
Postgres waiting on the same row. Requests for other accounts and idempotent replays then
waited for a connection, and the waiting transactions kept their snapshots open, so dead row
versions piled up and each update got slower. Load tests showed multi-second stalls from this
feedback loop. Separately, balance rows were locked in entry order, so transfers between the
same accounts in opposite directions could deadlock.

## Decision
- Writes go through `TransactionWriteService`, which is not transactional. It answers replays of
  completed idempotency keys without queueing, then waits in `AccountWriteGate` for a slot on
  each of the write's accounts **before** `TransactionService` opens the DB transaction.
- `AccountWriteGate` hashes `(tenant, account)` onto fixed stripes of fair semaphores
  (`permits-per-account`, default 8) and acquires them in ascending order (no deadlocks).
  Waiting longer than `acquire-timeout-ms` (default 10 s) fails with `503 ACCOUNT_BUSY` and
  `Retry-After: 1`; Kafka commands treat it as retryable.
- `TransactionService` updates balances in account-id order.
- Balances are split across `balance-shards` rows per account (default 8); see ADR-006.

## Consequences
+ A hot account can hold at most `permits-per-account` connections per instance, so the rest
  of the service keeps working and the lock queue in Postgres stays short
+ Replays of completed keys skip the queue
+ No deadlocks between opposite-direction transfers
- The limit is per instance: with N replicas up to N x permits writes per account reach the DB
- Accounts that share a stripe share its permits (1024 stripes keep this rare)
- Sustained demand above one row's capacity shows up as queueing latency, then `503`s, instead
  of unbounded database contention
