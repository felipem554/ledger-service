package com.ledger.loadtest

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import com.google.common.hash.Hashing
import com.ledger.api.dto.EntryInput
import com.ledger.api.dto.TransactionRequest
import com.ledger.domain.model.Direction
import com.ledger.ingest.CommandEnvelope
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.serialization.StringSerializer
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.charset.StandardCharsets
import java.time.Duration
import java.time.Instant
import java.util.Properties
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong
import kotlin.system.exitProcess

/**
 * Kafka command-stream load generator.
 *
 * This is the Kafka-flow replacement for the HTTP write path in the k6 suite. It
 * drives the ledger the way a real upstream producer would: by publishing
 * transaction *commands* to the command topic with the Kafka Java client, rather
 * than calling `POST /v1/transactions` over HTTP.
 *
 * What it does, in order:
 *   1. Seeds a pool of accounts over HTTP (there is no "create account" command).
 *   2. Starts a background consumer on the results topic to tally every command's
 *      terminal outcome (CREATED / REPLAYED / FAILED) and its end-to-end latency.
 *   3. Produces balanced transfer commands at a target rate for a fixed duration.
 *   4. Waits for the results to drain, prints a summary, and exits non-zero if the
 *      run misses its SLA (success rate, zero DLQ/FAILED, results fully drained).
 *
 * Everything is configured with environment variables (see [Config]); defaults
 * target a local `docker compose -f docker-compose-test.yml` stack with the app
 * running with `COMMAND_INGEST_ENABLED=true`.
 */
fun main() {
    val cfg = Config.fromEnv()
    val mapper = ObjectMapper().registerKotlinModule().findAndRegisterModules()
    cfg.print()

    val accounts = seedAccounts(cfg, mapper)
    println("Seeded ${accounts.size} accounts. Starting Kafka load: rate=${cfg.rate}/s duration=${cfg.durationSeconds}s")

    val tally = ResultTally()
    val resultsConsumer = ResultsConsumerThread(cfg, mapper, tally)
    resultsConsumer.start()

    val produced = produceCommands(cfg, mapper, accounts, tally)

    // Give the listener time to drain the backlog: wait until every produced
    // command has a result, or the drain window elapses.
    val drained = tally.awaitDrain(produced, Duration.ofSeconds(cfg.drainSeconds))
    resultsConsumer.stop()

    val summary = tally.summary(produced)
    summary.print(cfg)
    exitProcess(if (summary.passed(cfg) && drained) 0 else 1)
}

// --- Producing -------------------------------------------------------------

private fun produceCommands(
    cfg: Config,
    mapper: ObjectMapper,
    accounts: List<String>,
    tally: ResultTally
): Long {
    val props = Properties().apply {
        put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, cfg.kafkaBootstrap)
        put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
        put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
        // Mirror the app's producer durability settings.
        put(ProducerConfig.ACKS_CONFIG, "all")
        put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true)
        put(ProducerConfig.LINGER_MS_CONFIG, 5)
        put(ProducerConfig.BATCH_SIZE_CONFIG, 65536)
        put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy")
    }

    var produced = 0L
    val start = System.nanoTime()
    val durationNanos = cfg.durationSeconds * 1_000_000_000L

    KafkaProducer<String, String>(props).use { producer ->
        while (System.nanoTime() - start < durationNanos) {
            // Pace to the target rate: catch up to how many we *should* have sent
            // by now, then idle briefly. Simple and robust across rates.
            val elapsedSec = (System.nanoTime() - start) / 1_000_000_000.0
            val target = (elapsedSec * cfg.rate).toLong()
            while (produced < target) {
                val built = buildCommandRecord(cfg, mapper, accounts)
                tally.onSent(built.commandId, built.issuedAtMillis)
                producer.send(built.record) { _, ex ->
                    if (ex != null) tally.onProduceError()
                }
                produced++
            }
            Thread.sleep(1)
        }
        producer.flush()
    }
    println("Produced $produced commands.")
    return produced
}

private data class BuiltCommand(
    val commandId: String,
    val issuedAtMillis: Long,
    val record: ProducerRecord<String, String>
)

private fun buildCommandRecord(cfg: Config, mapper: ObjectMapper, accounts: List<String>): BuiltCommand {
    val (a1, a2) = pickPair(accounts)
    val amount = (1..10_000L).random()
    val request = TransactionRequest(
        currency = cfg.currency,
        entries = listOf(
            EntryInput(accountId = a1, direction = Direction.DEBIT, amountMinor = amount),
            EntryInput(accountId = a2, direction = Direction.CREDIT, amountMinor = amount)
        ),
        metadata = mapOf("scenario" to "kafka_load")
    )
    val commandId = UUID.randomUUID().toString()
    val idempotencyKey = UUID.randomUUID().toString()
    val issuedAt = Instant.now()
    val envelope = CommandEnvelope(
        schemaVersion = 1,
        commandId = commandId,
        commandType = "PostTransaction",
        tenantId = cfg.tenant,
        idempotencyKey = idempotencyKey,
        issuedAt = issuedAt,
        payload = mapper.valueToTree(request)
    )
    // Spread across partitions (for throughput) while keeping per-bucket ordering,
    // exactly like the app's outbox partition key: {tenant}:{bucket}.
    val key = partitionKey(cfg, idempotencyKey)
    val record = ProducerRecord(cfg.commandsTopic, key, mapper.writeValueAsString(envelope))
    return BuiltCommand(commandId, issuedAt.toEpochMilli(), record)
}

private fun partitionKey(cfg: Config, routingValue: String): String {
    val bucket = Math.abs(
        Hashing.murmur3_32_fixed().hashString(routingValue, StandardCharsets.UTF_8).asInt()
    ) % cfg.partitionBuckets
    return "${cfg.tenant}:$bucket"
}

private fun pickPair(accounts: List<String>): Pair<String, String> {
    val a = accounts.random()
    var b = accounts.random()
    while (b == a && accounts.size > 1) b = accounts.random()
    return a to b
}

// --- Results tally ---------------------------------------------------------

/** Thread-safe tally of produced commands vs. the results that came back. */
private class ResultTally {
    // commandId -> issuedAt epoch millis. Latency is measured app-side as
    // (result.processedAt - issuedAt) so it is independent of how far behind the
    // results consumer is when it observes a result.
    private val issuedAtMillis = ConcurrentHashMap<String, Long>()
    private val created = AtomicLong()
    private val replayed = AtomicLong()
    private val failed = AtomicLong()
    private val produceErrors = AtomicLong()
    private val latenciesMs = java.util.Collections.synchronizedList(ArrayList<Long>())

    fun onSent(commandId: String, issuedAt: Long) {
        issuedAtMillis[commandId] = issuedAt
    }

    fun onProduceError() {
        produceErrors.incrementAndGet()
    }

    /** Returns true if this result belonged to a command we produced (so we count it). */
    fun onResult(commandId: String, status: String, processedAtMillis: Long): Boolean {
        val issuedAt = issuedAtMillis.remove(commandId) ?: return false
        latenciesMs.add((processedAtMillis - issuedAt).coerceAtLeast(0))
        when (status) {
            "CREATED" -> created.incrementAndGet()
            "REPLAYED" -> replayed.incrementAndGet()
            "FAILED" -> failed.incrementAndGet()
        }
        return true
    }

    fun resultCount(): Long = created.get() + replayed.get() + failed.get()

    fun awaitDrain(produced: Long, timeout: Duration): Boolean {
        val deadline = System.currentTimeMillis() + timeout.toMillis()
        while (System.currentTimeMillis() < deadline) {
            if (resultCount() >= produced) return true
            Thread.sleep(200)
        }
        return resultCount() >= produced
    }

    fun summary(produced: Long): Summary {
        val sorted = latenciesMs.toList().sorted()
        return Summary(
            produced = produced,
            created = created.get(),
            replayed = replayed.get(),
            failed = failed.get(),
            produceErrors = produceErrors.get(),
            p50Ms = percentile(sorted, 0.50),
            p95Ms = percentile(sorted, 0.95),
            maxMs = sorted.lastOrNull() ?: 0
        )
    }

    private fun percentile(sorted: List<Long>, p: Double): Long {
        if (sorted.isEmpty()) return 0
        val idx = Math.ceil(p * sorted.size).toInt().coerceIn(1, sorted.size) - 1
        return sorted[idx]
    }
}

private data class Summary(
    val produced: Long,
    val created: Long,
    val replayed: Long,
    val failed: Long,
    val produceErrors: Long,
    val p50Ms: Long,
    val p95Ms: Long,
    val maxMs: Long
) {
    private fun successRate(): Double =
        if (produced == 0L) 0.0 else (created + replayed).toDouble() / produced

    fun passed(cfg: Config): Boolean =
        failed == 0L && produceErrors == 0L && successRate() >= cfg.minSuccessRate

    fun print(cfg: Config) {
        val results = created + replayed + failed
        println(
            """
            |
            |================ Kafka load test summary ================
            |  produced commands : $produced
            |  results received  : $results
            |  CREATED           : $created
            |  REPLAYED          : $replayed
            |  FAILED (DLQ)      : $failed
            |  produce errors    : $produceErrors
            |  success rate      : ${"%.4f".format(successRate())} (threshold ${cfg.minSuccessRate})
            |  end-to-end latency: p50=${p50Ms}ms p95=${p95Ms}ms max=${maxMs}ms
            |  result            : ${if (passed(cfg)) "PASS" else "FAIL"}
            |========================================================
            """.trimMargin()
        )
    }
}

// --- Results consumer ------------------------------------------------------

/** Background thread draining the results topic into the [ResultTally]. */
private class ResultsConsumerThread(
    private val cfg: Config,
    private val mapper: ObjectMapper,
    private val tally: ResultTally
) {
    private val running = AtomicBoolean(true)
    private val thread = Thread(this::run, "results-consumer")

    fun start() = thread.start()

    fun stop() {
        running.set(false)
        thread.join(Duration.ofSeconds(5).toMillis())
    }

    private fun run() {
        val props = Properties().apply {
            put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, cfg.kafkaBootstrap)
            put(ConsumerConfig.GROUP_ID_CONFIG, "loadtest-results-${UUID.randomUUID()}")
            put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
            put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
            // Read from the beginning and ignore results we didn't produce (the
            // tally filters by commandId). This avoids a startup race where
            // results published before the consumer joins the group are missed —
            // the cost is re-scanning the results topic, fine for a load tool.
            put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
        }
        KafkaConsumer<String, String>(props).use { consumer ->
            consumer.subscribe(listOf(cfg.resultsTopic))
            while (running.get()) {
                val records = consumer.poll(Duration.ofMillis(300))
                for (record in records) {
                    val node = mapper.readTree(record.value())
                    val commandId = node.get("commandId")?.asText() ?: continue
                    val status = node.get("status")?.asText() ?: continue
                    val processedAt = node.get("processedAt")?.asText()?.let { Instant.parse(it).toEpochMilli() }
                        ?: System.currentTimeMillis()
                    tally.onResult(commandId, status, processedAt)
                }
            }
        }
    }
}

// --- Account seeding (HTTP) -------------------------------------------------

private fun seedAccounts(cfg: Config, mapper: ObjectMapper): List<String> {
    val client = HttpClient.newHttpClient()
    val ids = java.util.Collections.synchronizedList(ArrayList<String>())
    // Create accounts in parallel to keep setup fast.
    (0 until cfg.accounts).toList().parallelStream().forEach { i ->
        val body = mapper.writeValueAsString(
            mapOf("name" to "kafka-load-$i", "type" to "ASSET", "currency" to cfg.currency)
        )
        val request = HttpRequest.newBuilder(URI.create("${cfg.baseUrl}/v1/accounts"))
            .header("X-Tenant-Id", cfg.tenant)
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(body))
            .build()
        val response = client.send(request, HttpResponse.BodyHandlers.ofString())
        check(response.statusCode() == 201) { "Account create failed (${response.statusCode()}): ${response.body()}" }
        ids.add(mapper.readTree(response.body()).get("id").asText())
    }
    return ids.toList()
}

// --- Config ----------------------------------------------------------------

private data class Config(
    val baseUrl: String,
    val kafkaBootstrap: String,
    val tenant: String,
    val rate: Int,
    val durationSeconds: Long,
    val drainSeconds: Long,
    val accounts: Int,
    val currency: String,
    val commandsTopic: String,
    val resultsTopic: String,
    val partitionBuckets: Int,
    val minSuccessRate: Double
) {
    fun print() {
        println("Kafka load generator config: baseUrl=$baseUrl kafka=$kafkaBootstrap tenant=$tenant")
        println("  commandsTopic=$commandsTopic resultsTopic=$resultsTopic buckets=$partitionBuckets")
    }

    companion object {
        fun fromEnv(): Config {
            fun env(name: String, default: String) = System.getenv(name) ?: default
            return Config(
                baseUrl = env("BASE_URL", "http://localhost:8080"),
                kafkaBootstrap = env("KAFKA_BOOTSTRAP", "localhost:19092"),
                // A fresh tenant per run keeps idempotency keys and balances clean.
                tenant = env("TENANT", "kafka-load-${UUID.randomUUID().toString().take(8)}"),
                rate = env("RATE", "200").toInt(),
                durationSeconds = env("DURATION_SECONDS", "120").toLong(),
                drainSeconds = env("DRAIN_SECONDS", "30").toLong(),
                accounts = env("ACCOUNTS", "500").toInt(),
                currency = env("CURRENCY", "EUR"),
                commandsTopic = env("COMMANDS_TOPIC", "ledger.commands.transactions.v1"),
                resultsTopic = env("RESULTS_TOPIC", "ledger.commands.results.v1"),
                partitionBuckets = env("PARTITION_BUCKETS", "64").toInt(),
                minSuccessRate = env("MIN_SUCCESS_RATE", "0.99").toDouble()
            )
        }
    }
}
