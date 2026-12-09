# ADR-006: Sharded Account Balances

## Context
`account_state` held one running-balance row per account, updated by every posting. A row lock
is held until COMMIT has been flushed to disk, so postings on one account ran strictly one after
another, each waiting for the previous one's WAL flush: at most about 1 / flush time postings per
second per account. Load tests concentrated on one account pair hit that limit whenever flushes
slowed (one COMMIT took 2 s; at 10 ms flushes the account was capped near 95 postings/s), and
the backlog grew into multi-second stalls. Queueing in the app (ADR-005) moved the wait but
could not raise the limit.

## Decision
- `account_state` is keyed by `(tenant_id, account_id, shard)`. A posting adds its delta to one
  randomly chosen shard of each account it touches (one shard per account per transaction).
- The balance is `SUM(posted_balance_minor)` over the account's shards, read in one statement;
  `version` is `SUM(version)`; `last_tx_id`/`updated_at` come from the latest-updated shard.
- `ledger.balance-shards` (default 8) sets how many shards writes use. Reads sum every shard
  present, so the value can change without a migration.
- Rows are still locked in account-id order (no deadlocks).

## Alternatives considered
- Derive balances from `entries` at read time: no hot row at all, but read cost grows with an
  account's history; needs snapshot tables and a background job. Kept as a future option.

## Consequences
+ Up to N postings per account commit concurrently and share WAL flushes (group commit), so an
  account's write capacity grows roughly N-fold and a slow flush no longer snowballs
+ Existing data needs no backfill (old rows become shard 0)
- A balance read touches up to N rows instead of one
- The migration rebuilds the `account_state` primary key (short exclusive lock on the table)
- A disk stall still delays every commit in flight; no durable design avoids that
