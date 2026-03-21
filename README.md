# Ledger API

High-throughput distributed ledger API — **Kotlin / Spring Boot 3.3.5 / JDK 21**.

## Tech Stack

- **PostgreSQL 16** — Source of truth (balances, idempotency, transactional outbox)
- **Kafka** — Event backbone (at-least-once delivery)
- **MongoDB 7** — Read model / projections
- **Flyway** — Database migrations
- **Micrometer + Prometheus** — Observability

## Running Tests

```bash
# Unit tests (~5s, no Docker)
./gradlew unitTest

# Integration tests (~30s, needs Docker for Testcontainers)
./gradlew integrationTest

# All tests
./gradlew test
```

## Local Dev

```bash
docker compose -f docker-compose-test.yml up -d   # lightweight deps
./gradlew bootRun                                   # API on :8080
```

See `TESTING.md` for the full testing guide and `IMPLEMENTATION_GUIDE.md` for component details.
