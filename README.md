# Ledger API

A high-throughput, multi-tenant **double-entry ledger** — Kotlin / Spring Boot
3.3.5 / JDK 21.

> **Status:** functional. The Postgres → Kafka → MongoDB pipeline works end to
> end, with both an HTTP write API and a Kafka command-ingestion path. Rate
> limiting and DLQ-replay tooling are on the roadmap (see [Status](#status--roadmap)).

Every transaction is a balanced set of debit/credit entries (debits must equal
credits), applied atomically to account balances. PostgreSQL is the source of
truth; committed transactions are fanned out through Kafka to a MongoDB read
model that serves queries. Writes are idempotent per tenant, so a retried or
redelivered request never double-posts.

## Key capabilities

- **Double-entry integrity** — a transaction is rejected unless its debits and
  credits balance; account balances update atomically in the same DB transaction.
- **Multi-tenant** — every request is scoped by an `X-Tenant-Id` header.
- **Idempotency** — writes carry an `Idempotency-Key`; replays return the original
  result instead of posting again.
- **Two write front doors** — the HTTP API and an optional **Kafka command
  consumer** that executes the same operations from a stream.
- **Transactional outbox** — events are written in the same DB transaction as the
  ledger rows, then published to Kafka, so "committed" and "published" can't diverge.
- **CQRS read model** — a Kafka consumer projects transactions into MongoDB for
  fast reads.
- **Batch & reversal** — post many transactions in one call (each item atomic) and
  reverse a posted transaction.
- **Observability** — Micrometer/Prometheus metrics with ready-made Grafana
  dashboards.

## Architecture

Writes enter through the HTTP API or the Kafka command consumer, are committed to
Postgres (the source of truth), and are fanned out via a transactional outbox and
Kafka into a MongoDB read model that serves queries.

- **Write path** — HTTP requests (and, when enabled, Kafka commands) go through
  `TransactionService`, which validates the double-entry balance, updates account
  state, and writes an outbox row — all in one transaction.
- **Eventing** — `OutboxPublisher` drains the outbox to `ledger.transactions.v1`;
  `ProjectionConsumer` upserts those events into MongoDB. Delivery is
  at-least-once and idempotent by upsert. See [`docs/kafka.md`](docs/kafka.md).
- **Command ingestion** — an inbound consumer turns Kafka messages into ledger
  operations. See [`docs/kafka-command-ingestion.md`](docs/kafka-command-ingestion.md).

## Tech stack

| Component | Role |
|-----------|------|
| PostgreSQL 16 | Source of truth — balances, entries, idempotency, outbox |
| Apache Kafka | Event backbone (at-least-once), command ingestion |
| MongoDB 7 | Read model / transaction projections |
| Flyway | Database migrations |
| Micrometer + Prometheus + Grafana | Metrics & dashboards |
| Kotlin 1.9.25 / Spring Boot 3.3.5 / JDK 21 | Application runtime |

## Getting started

**Prerequisites:** JDK 21 and Docker.

### Everything in Docker (app + infra + monitoring)

Runs the API as a container alongside Postgres, Mongo, Kafka, Prometheus, and
Grafana (Kafka command ingestion is enabled here):

```bash
docker compose -f docker/docker-compose.yml up -d --build
```

| Service | URL |
|---------|-----|
| API | http://localhost:8080 (`/healthz`, `/actuator/prometheus`) |
| Prometheus | http://localhost:9090 |
| Grafana | http://localhost:3000 (admin / admin) — *Ledger* dashboards pre-provisioned |

### App on the host, infra in Docker (fast dev loop)

```bash
docker compose -f docker-compose-test.yml up -d          # lightweight deps only
KAFKA_BOOTSTRAP=localhost:19092 ./gradlew bootRun         # API on :8080
```

### Example: post a balanced transfer

```bash
BASE=http://localhost:8080
H=(-H 'X-Tenant-Id: acme' -H 'Content-Type: application/json')

# Create two accounts, capture their ids
A=$(curl -s "${H[@]}" $BASE/v1/accounts -d '{"name":"cash","type":"ASSET","currency":"EUR"}'      | jq -r .id)
B=$(curl -s "${H[@]}" $BASE/v1/accounts -d '{"name":"revenue","type":"LIABILITY","currency":"EUR"}' | jq -r .id)

# Move 5.00 EUR from A to B (amounts are in minor units; debits == credits)
curl -s "${H[@]}" -H 'Idempotency-Key: order-123' $BASE/v1/transactions -d "{
  \"currency\":\"EUR\",
  \"entries\":[
    {\"accountId\":\"$A\",\"direction\":\"DEBIT\",\"amountMinor\":500},
    {\"accountId\":\"$B\",\"direction\":\"CREDIT\",\"amountMinor\":500}
  ]}"

curl -s -H 'X-Tenant-Id: acme' $BASE/v1/accounts/$A/balance   # → postedBalanceMinor: -500
```

## API

Tenant-scoped endpoints require `X-Tenant-Id`; writes also require `Idempotency-Key`.
Full spec: [`docs/openapi.yaml`](docs/openapi.yaml).

| Method & path | Description |
|---------------|-------------|
| `POST /v1/accounts` | Create an account |
| `GET /v1/accounts` | List accounts |
| `GET /v1/accounts/{id}` | Get an account |
| `POST /v1/accounts/{id}:close` | Close an account |
| `GET /v1/accounts/{id}/balance` | Current posted balance |
| `POST /v1/transactions` | Post a transaction (balanced entries) |
| `GET /v1/transactions` | List transactions (`externalRef`, `from`, `to`, `cursor`, `limit`) |
| `GET /v1/transactions/{txId}` | Get a transaction |
| `POST /v1/transactions/{txId}:reverse` | Reverse a posted transaction |
| `POST /v1/transactions:batch` | Post up to 500 transactions (each item atomic) |
| `GET /v1/idempotency/{key}` | Inspect an idempotency record |
| `GET /healthz`, `/readyz` | Liveness / readiness |

## Configuration

All settings have sensible defaults for local dev; override with environment
variables.

| Variable | Default | Purpose |
|----------|---------|---------|
| `POSTGRES_URL` / `POSTGRES_USER` / `POSTGRES_PASSWORD` | local Postgres | Source-of-truth DB |
| `MONGO_URI` | `mongodb://localhost:27017/ledger` | Read-model DB |
| `KAFKA_BOOTSTRAP` | `localhost:9092` | Kafka bootstrap servers |
| `DB_POOL_SIZE` | `20` | Hikari max pool size |
| `WRITE_GATE_ENABLED` | `true` | Queue writes per account in the app before they take a DB connection |
| `WRITE_GATE_PERMITS` | `8` | Concurrent writes allowed per account (per instance); keep close to `BALANCE_SHARDS` |
| `WRITE_GATE_TIMEOUT_MS` | `10000` | Max wait for a write slot before `503 ACCOUNT_BUSY` |
| `BALANCE_SHARDS` | `8` | Rows each account's running balance is split across; balance = their sum |
| `OUTBOX_POLL_MS` / `OUTBOX_BATCH_SIZE` | `200` / `100` | Outbox publisher cadence |
| `COMMAND_INGEST_ENABLED` | `false` | Enable the Kafka command consumer |
| `COMMAND_INGEST_CONCURRENCY` | `8` | Command consumer threads (≤ topic partitions) |
| `COMMAND_INGEST_MAX_RETRIES` / `COMMAND_INGEST_BACKOFF_MS` | `3` / `200` | Retry policy before DLQ |
| `LOG_LEVEL` | `INFO` | Root log level |

## Testing

```bash
./gradlew unitTest          # unit tests (~5s, no Docker)
./gradlew integrationTest   # integration tests (~30s, Testcontainers → Docker)
./gradlew test              # unit + integration
```

See [`TESTING.md`](TESTING.md) for the full pyramid (unit / integration / E2E).

## Load testing

Two suites under [`load-tests/`](load-tests/README.md):

- **Kafka command stream** (primary write-path test) — a JVM load generator using
  the Kafka client. With the stack up: `./gradlew kafkaLoadTest`.
- **k6 HTTP suite** — read paths, idempotency, batch, and HTTP writes.

## Observability

The app exposes Prometheus metrics at `/actuator/prometheus` (posting rate &
latency, idempotency hits, outbox lag, command-ingestion counters, JVM/HTTP). The
Docker stack ships Grafana with two dashboards pre-provisioned in the **Ledger**
folder: *Ledger — Overview* and *Ledger — JVM & HTTP*.

## Documentation

| Doc | Contents |
|-----|----------|
| [`docs/openapi.yaml`](docs/openapi.yaml) | OpenAPI spec |
| [`docs/kafka.md`](docs/kafka.md) | Outbound eventing & projections |
| [`docs/kafka-command-ingestion.md`](docs/kafka-command-ingestion.md) | Inbound Kafka command ingestion |
| [`docs/security-plan.md`](docs/security-plan.md) | Phased plan to secure the service (auth, isolation, TLS, audit) |
| [`docs/ci-architecture.md`](docs/ci-architecture.md) | Multi-repo CI/deploy design (app publishes, infra deploys and smoke-tests) |
| [`docs/adr/`](docs/adr) | Architecture decisions: write model, idempotency, partitioning, delivery semantics |
| [`docs/runbooks/`](docs/runbooks) | Runbooks: hot-account contention, outbox lag |
| [`docs/observability.md`](docs/observability.md) | Metrics, logging, tracing status |
| [`docs/capacity-planning.md`](docs/capacity-planning.md) | Sizing formulas |
| [`docs/footprint.md`](docs/footprint.md) | Measured CPU, memory and image size |
| [`docs/index-tuning.md`](docs/index-tuning.md) | PostgreSQL and MongoDB indexes |
| [`docs/nginx-ingress.md`](docs/nginx-ingress.md) | Ingress policies |
| [`docs/security-hardening.md`](docs/security-hardening.md) | Target-state security baseline |
| [`docs/dbdiagram.dbml`](docs/dbdiagram.dbml) | Data model |
| [`TESTING.md`](TESTING.md) | Testing guide |
| [`IMPLEMENTATION_GUIDE.md`](IMPLEMENTATION_GUIDE.md) | Component-by-component walkthrough |

## Status & roadmap

**Working:** double-entry posting, idempotency, transactional outbox + Kafka
eventing, MongoDB projections, Kafka command ingestion (flag-gated), batch,
reversal, Prometheus/Grafana.

**Known limitations / next up:**

- **No authentication or authorization yet** — the service is unauthenticated and
  `X-Tenant-Id` is a *trusted, client-supplied* header, so tenant isolation is
  assumed rather than enforced. This is the top pre-production gap; the phased plan
  to close it (OIDC auth, tenant-from-token, Kafka/transport security, audit) is in
  [`docs/security-plan.md`](docs/security-plan.md). Until then, run only in a
  trusted network behind a gateway that enforces tenancy.
- **Rate limiting** — planned; Kafka ingestion currently absorbs bursts via
  backpressure rather than rejecting.
- **DLQ replay** — poison messages are parked on a DLQ but reprocessing is a manual
  ops task today.
- **Command ingestion is off by default** — enable per environment with
  `COMMAND_INGEST_ENABLED=true`.
- **Grafana** ships base dashboards only; alerts and richer dashboards are next.
