# ADR-002: Idempotency for Write Endpoints

## Context
Clients and gateways may retry requests. We must prevent duplicate postings.

## Decision
Require `Idempotency-Key` for all write endpoints. Store `(tenant_id, key)` unique in Postgres with `request_hash`.
- same key + same hash => replay response
- same key + different hash => 409 IDEMPOTENCY_CONFLICT

### Concurrent requests with the same key
The key is reserved with `INSERT ... ON CONFLICT (tenant_id, key) DO NOTHING`, inside
the same transaction as the posting. When requests race on one key, the unique index
makes the losers wait for the winner:
- winner commits => losers insert 0 rows, read the committed record (READ COMMITTED) and replay it
- winner rolls back => one waiting request reserves the key and posts normally

Do not reserve the key by catching a duplicate-key error instead: in Postgres a failed
statement aborts the whole transaction, so the replay lookup fails and the client gets a 500.

### Check order
The idempotency check runs before business-state checks that a successful first attempt
would change. Example: a reversal checks the key before "already reversed", so retrying
a successful reversal with the same key replays it instead of returning 409 ALREADY_REVERSED.

## Consequences
+ Safe retries
+ Gateway retries can be enabled safely (with Idempotency-Key)
- Slight DB overhead per write (acceptable)
