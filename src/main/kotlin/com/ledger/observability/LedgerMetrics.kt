package com.ledger.observability

import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import org.springframework.stereotype.Component
import java.time.Duration
import java.util.concurrent.atomic.AtomicLong

@Component
class LedgerMetrics(private val registry: MeterRegistry) {

    private val postingsCounter: Counter = Counter.builder("ledger_postings_total")
        .description("Total number of ledger postings")
        .register(registry)

    private val postingSuccessCounter: Counter = Counter.builder("ledger_postings_total")
        .tag("result", "success")
        .description("Successful postings")
        .register(registry)

    private val postingConflictCounter: Counter = Counter.builder("ledger_postings_total")
        .tag("result", "concurrency_conflict")
        .description("Concurrency conflict postings")
        .register(registry)

    private val idempotencyHitsCounter: Counter = Counter.builder("ledger_idempotency_hits_total")
        .description("Total idempotency cache hits")
        .register(registry)

    private val postingLatencyTimer: Timer = Timer.builder("ledger_posting_latency_seconds")
        .description("Posting latency")
        .publishPercentiles(0.5, 0.95, 0.99)
        .register(registry)

    // Kafka command-ingestion: end-to-end time from the producer's `issuedAt` to
    // the command reaching a terminal outcome (handled, replayed, or DLQ'd).
    private val commandIngestLatencyTimer: Timer = Timer.builder("ledger_command_ingest_latency_seconds")
        .description("Command ingest latency from issuedAt to terminal processing")
        .publishPercentiles(0.5, 0.95, 0.99)
        .register(registry)

    // Time a write waited in AccountWriteGate for its accounts' write slots.
    private val writeGateWaitTimer: Timer = Timer.builder("ledger_write_gate_wait_seconds")
        .description("Time a write waited for per-account write slots before taking a DB connection")
        .publishPercentiles(0.5, 0.95, 0.99)
        .register(registry)

    private val writeGateTimeoutCounter: Counter = Counter.builder("ledger_write_gate_timeouts_total")
        .description("Writes rejected because their accounts stayed busy past the acquire timeout")
        .register(registry)

    private val outboxLag = AtomicLong(0)

    init {
        registry.gauge("ledger_outbox_lag_seconds", outboxLag) { it.get().toDouble() }
    }

    fun recordPosting(result: String) {
        postingsCounter.increment()
        when (result) {
            "success" -> postingSuccessCounter.increment()
            "concurrency_conflict" -> postingConflictCounter.increment()
        }
    }

    fun recordPostingLatency(nanos: Long) {
        postingLatencyTimer.record(Duration.ofNanos(nanos))
    }

    fun recordWriteGateWait(nanos: Long) {
        writeGateWaitTimer.record(Duration.ofNanos(nanos))
    }

    fun recordWriteGateTimeout() {
        writeGateTimeoutCounter.increment()
    }

    fun recordIdempotencyHit() {
        idempotencyHitsCounter.increment()
    }

    fun recordOutboxLag(pendingCount: Int) {
        outboxLag.set(pendingCount.toLong())
    }

    /**
     * Count a command lifecycle event. `result` is one of
     * received/succeeded/replayed/failed/retried/dlq. Tags are low-cardinality
     * (commandType + result), so the series count stays bounded.
     */
    fun recordCommand(commandType: String, result: String) {
        registry.counter("ledger_commands_total", "type", commandType, "result", result).increment()
    }

    fun recordCommandIngestLatency(duration: Duration) {
        commandIngestLatencyTimer.record(duration)
    }
}
