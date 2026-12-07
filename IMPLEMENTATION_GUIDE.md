# Distributed Ledger System - Implementation Guide

## What Has Been Implemented

### Core Application (repo root)

| Component | Status | Description |
|-----------|--------|-------------|
| **Gradle Build** | Done | Kotlin DSL, Spring Boot 3.3.5, Java 21, Gradle wrapper |
| **Domain Models** | Done | Account, Transaction, Entry, AccountState, IdempotencyRecord, OutboxEvent |
| **PostgreSQL Schema** | Done | Flyway V1 migration: accounts, account_state, transactions_min, entries, idempotency, outbox |
| **PostgreSQL Repositories** | Done | JDBC-based: Account, AccountState, Transaction, Idempotency, Outbox |
| **MongoDB Projection** | Done | TransactionDocument, TransactionProjectionRepository (upsert/query) |
| **REST API** | Done | Account, Transaction, Batch, Idempotency, Health controllers (matches OpenAPI spec) |
| **Core Services** | Done | TransactionService (post, reverse, query), BatchTransactionService (atomic per item), AccountService, IdempotencyService |
| **Idempotency** | Done | SHA-256 request hashing, unique constraint on (tenant_id, key), replay + conflict detection |
| **Outbox Pattern** | Done | OutboxPublisher (scheduled poll + Kafka publish), mark-as-published |
| **Kafka Projection Consumer** | Done | ProjectionConsumer (TransactionPosted → MongoDB upsert, TransactionReversed → status update, DLQ on failure) |
| **Kafka Command Ingestion** | Done | Inbound consumer (`ingest/`) executing PostTransaction/ReverseTransaction/PostBatch commands via the write services; dedicated group, retry/backoff, DLQ, result topic; flag-gated (`COMMAND_INGEST_ENABLED`, off by default) |
| **Observability** | Done | Micrometer metrics (postings, latency, idempotency hits, outbox lag, command-ingestion counters), structured JSON logging, MDC tenant/trace/txId filter |
| **Dockerfile** | Done | Multi-stage build (JDK 21 builder → **glibc** JRE 21 runtime; Alpine breaks Snappy), non-root user, G1GC tuning, curl healthcheck |
| **Docker Compose** | Done | `docker/docker-compose.yml` runs the API + Postgres/Mongo/Kafka/Prometheus/Grafana with health-gated `depends_on`; `docker-compose-test.yml` is infra-only |
| **Grafana Dashboards** | Done | Two provisioned dashboards (`docker/grafana/dashboards/`): Ledger — Overview and Ledger — JVM & HTTP |
| **Unit Tests** | Done | 61 tests (`./gradlew unitTest`): service, ingest (CommandHandlerTest), eventing, observability, api |
| **Integration Tests** | Done | 34 tests via Testcontainers: AccountIT, LedgerPostingIT, IdempotencyIT, ReversalIT, HotAccountIT, BatchIT, CommandIngestIT |
| **Kafka Load Generator** | Done | `src/loadtest` — Kafka-client load tool, run via `./gradlew kafkaLoadTest` |
| **CI Workflows** | Done | `.github/workflows/pr-checks.yml` (PR quality gate) and `build-and-publish.yml` (test + push image to GHCR) |

### Documentation

| Document | Path |
|----------|------|
| OpenAPI Spec | `docs/openapi.yaml` |
| DB Diagram | `docs/dbdiagram.dbml` |
| Kafka eventing & projections | `docs/kafka.md` |
| Kafka command-ingestion plans | `docs/kafka-command-ingestion.md`, `docs/kafka-command-ingestion-production-plan.md` |
| Security plan | `docs/security-plan.md` |
| CI / deployment architecture | `docs/ci-architecture.md` |
| Testing guide | `TESTING.md` |

---

## How to Run

### Prerequisites
- Java 21
- Docker & Docker Compose

### Tests (run from the repo root)
```bash
./gradlew unitTest          # unit tests (~5s, no Docker)
./gradlew integrationTest   # integration tests (Testcontainers → Docker)
./gradlew test              # unit + integration
```

### Full stack in Docker (app + infra + monitoring)
```bash
docker compose -f docker/docker-compose.yml up -d --build

# API        http://localhost:8080  (/healthz, /actuator/prometheus)
# Prometheus http://localhost:9090
# Grafana    http://localhost:3000   (admin/admin) — Ledger dashboards pre-provisioned
```

### Kafka command-stream load test
```bash
# with the stack up and COMMAND_INGEST_ENABLED=true (the docker stack enables it)
RATE=200 DURATION_SECONDS=120 ./gradlew kafkaLoadTest
```

The k6 HTTP load scenarios live in `load-tests/k6` (see `load-tests/README.md`).

---

## What Requires Manual Setup / Further Implementation

### 1. Security (authentication & authorization)

The service is currently **unauthenticated** and `X-Tenant-Id` is a trusted
header — the top pre-production gap. The phased plan (OIDC auth with tenant
derived from the token, RBAC, Kafka SASL/SSL + ACLs, TLS, secrets, audit) is in
`docs/security-plan.md`.

### 2. Kubernetes Deployment (Helm)

Deployment (Helm chart + kube credentials) is owned by the separate
**ledger-infra** repo; this app only builds and publishes an image (see
`docs/ci-architecture.md`). Wiring the deploy pipeline (GitOps or a push-based
trigger from ledger-infra) is still to do.

### 3. Secrets Management

Replace hardcoded credentials (Postgres `ledger`/`ledger`, Grafana `admin`/`admin`)
with a secret store (Kubernetes Secrets/External Secrets, Vault, or a cloud
secret manager) and CI secrets.

### 4. OpenTelemetry Distributed Tracing

Add the OpenTelemetry Java agent to the Dockerfile and point it at a collector
(Jaeger/Tempo/OTLP backend).

### 5. Rate Limiting

Per-tenant rate limiting (a filter or an API gateway) — see `docs/security-plan.md`.

### 6. Production Monitoring Alerts

Add alerting rules on top of the base dashboards:
- `ledger_outbox_lag_seconds` > threshold
- `ledger_commands_total{result="dlq"}` > 0
- `ledger_posting_latency_seconds` / `ledger_command_ingest_latency_seconds` p99 > SLO
- JVM heap, GC pause, connection-pool exhaustion

### 7. Database Partitioning (for massive scale)

Partition `transactions_min`/`entries` by `tenant_id`, archive old outbox rows,
add read replicas for query-heavy workloads.

### 8. Consumer Group Scaling

The projection consumer runs at concurrency 3 and the command consumer at 8
(configurable). For production, match concurrency to partition count and monitor
consumer lag.

### 9. Richer Grafana Dashboards & Alerts

The two base dashboards can be extended with Kafka consumer-lag panels, DB
connection-pool metrics, and alert rules.

### 10. Contract Testing

Add API/Kafka contract tests (Spring Cloud Contract or Pact).

---

## Project Structure

```
ledger-api/                              # this repo (app at root)
├── build.gradle.kts                     # Gradle build (app + loadtest source set)
├── settings.gradle.kts
├── Dockerfile                           # multi-stage build (glibc JRE runtime)
├── .dockerignore
├── docker-compose-test.yml              # infra-only (tests / host dev loop)
├── gradlew / gradlew.bat
├── src/
│   ├── main/kotlin/com/ledger/
│   │   ├── LedgerApplication.kt
│   │   ├── config/                      # KafkaConfig, CommandKafkaConfig, MongoConfig
│   │   ├── domain/model/                # Account, Transaction, Entry, ...
│   │   ├── api/{controller,dto,exception}
│   │   ├── repository/{postgres,mongo}
│   │   ├── service/                      # TransactionService, BatchTransactionService, ...
│   │   ├── ingest/                       # Kafka command ingestion (consumer, handler, DTOs)
│   │   ├── eventing/                     # OutboxPublisher, ProjectionConsumer
│   │   └── observability/                # LedgerMetrics, TenantFilter
│   ├── main/resources/{application.yml, db/migration/V1__init_schema.sql}
│   ├── loadtest/kotlin/com/ledger/loadtest/   # Kafka load generator
│   └── test/kotlin/com/ledger/{unit,integration,e2e}
├── load-tests/                           # k6 HTTP scenarios + load-testing guide
├── docker/
│   ├── docker-compose.yml               # full stack (app + infra + monitoring)
│   ├── prometheus.yml
│   └── grafana/                          # provisioning + dashboards
├── docs/                                 # kafka.md, security-plan.md, ci-architecture.md, openapi.yaml, ...
├── .github/workflows/
│   ├── pr-checks.yml                     # PR quality gate
│   └── build-and-publish.yml            # main → test + push image to GHCR
├── README.md
├── TESTING.md
└── IMPLEMENTATION_GUIDE.md               # this file

Related repos: ledger-infra (Helm/deploy).
```
