# Application Footprint
Measured on 2026-10-01 against the local Docker stack (`ledger-service` image built
locally, command ingestion enabled; 12-core / 15 GiB Linux host, no container limits).
CPU 100% = one core.

**Artifact**

| Item | Size |
|------|------|
| Spring Boot fat jar | 61 MiB |
| Container image (`eclipse-temurin:21-jre-jammy` base) | 649 MB on disk, 216 MB compressed |
| Startup | ~4.3 s to application ready; container healthy ~5 s after start (with dependencies already up) |

**Runtime: `ledger-service` container**

| State | CPU | Memory (RSS) | Heap used | Non-heap | Threads |
|-------|-----|--------------|-----------|----------|---------|
| Idle (after startup) | ~9% | ~306 MiB | ~44 MiB | ~103 MiB | 62 |
| k6 `baseline`, ~343 req/s for 2 min | avg 131%, peak 180% | avg 430 MiB, peak 453 MiB | ~72 MiB | ~148 MiB | peak 80 |

During that run: p95 latency 8.2 ms, 0% errors, 197 young-GC pauses (max 10 ms), no
full GCs. JVM flags: G1, `MaxGCPauseMillis=100`, `MaxRAMPercentage=75`. So under the
Helm `2Gi` memory limit the heap caps at about 1.5 GiB, and the measured working
set stays well inside the `512Mi` request.

**Supporting stack under the same load** (local single-node dev configs, not
production sizing)

| Container | CPU avg / peak | Memory avg / peak |
|-----------|----------------|-------------------|
| Kafka (`apache/kafka:3.8.1`) | 67% / 268% | 619 / 759 MiB |
| MongoDB 7 | 31% / 75% | 286 / 440 MiB |
| PostgreSQL 16 | 24% / 41% | 154 / 208 MiB |
| Grafana | <1% | 184 MiB |
| Prometheus | <1% | 110 MiB |

The full local stack uses about **1.8 GiB RAM on average and 2.1 GiB at peak** under this load. Re-measure with
`docker stats` while running a `load-tests/k6/` scenario. Use the heavy scenarios for
capacity work.
