# Runbook: Hot Account Contention

## Symptom
- Posting p99 latency rises; under heavy load, multi-second stalls across all endpoints
- `ledger_write_gate_wait_seconds` p99 rises (writes queueing for a busy account)
- `ledger_write_gate_timeouts_total` increases and clients get `503 ACCOUNT_BUSY`
- Postgres: many backends in `Lock:transactionid` on `account_state` upserts

## Causes
- Many postings hitting the same small set of accounts (fee, settlement, omnibus accounts).
  Each posting holds its accounts' `account_state` row locks until commit, so writes to one
  account run one at a time in Postgres.

## How the service protects itself
- Each account's running balance is split across `BALANCE_SHARDS` rows (default 8), so up to
  that many postings on one account can commit concurrently and share WAL flushes.
- `AccountWriteGate` allows at most `WRITE_GATE_PERMITS` (default 8) concurrent writes per
  account per instance; the rest wait in the app **without** holding a DB connection. Reads,
  replays and writes to other accounts keep their connections.
- Balance rows are always locked in account-id order, so opposite-direction transfers between
  the same accounts cannot deadlock.

## Mitigations
- If `503 ACCOUNT_BUSY` appears: demand on that account exceeds what one row can absorb.
  Raising `WRITE_GATE_TIMEOUT_MS` only trades errors for latency.
- Raise `BALANCE_SHARDS` (and `WRITE_GATE_PERMITS` with it) for accounts that need more
  write throughput; no migration needed. Balance reads sum more rows.
- Lower `WRITE_GATE_PERMITS` if Postgres still shows long lock queues on `account_state`
  (remember the limit multiplies by the number of instances).
- Enable/adjust per-tenant rate limiting
- Route specific traffic to async ingestion (Kafka commands; `AccountBusyException` is retried)
- If business allows: use clearing accounts and periodic consolidation
