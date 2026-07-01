package com.ledger.ingest

import com.fasterxml.jackson.annotation.JsonIgnoreProperties
import com.fasterxml.jackson.databind.JsonNode
import com.ledger.api.dto.BatchResponseItem
import com.ledger.api.dto.ErrorResponse
import java.time.Instant

/**
 * The three command types the ingestion path understands. Mirrors the HTTP write
 * surface: a single post, a reversal, and a batch post.
 */
enum class CommandType {
    PostTransaction,
    ReverseTransaction,
    PostBatch
}

/**
 * Terminal outcome of a command. CREATED/REPLAYED are successes (the second
 * meaning the command's idempotency key was already processed); FAILED means the
 * command was routed to the DLQ.
 */
enum class CommandStatus {
    CREATED,
    REPLAYED,
    FAILED
}

/**
 * Inbound command envelope, read from `ledger.kafka.topic.commands`.
 *
 * `tenantId` and `idempotencyKey` replace the `X-Tenant-Id` / `Idempotency-Key`
 * HTTP headers. `payload` is left as a raw [JsonNode] and decoded by the handler
 * based on `commandType` — this keeps the envelope agnostic and lets a malformed
 * payload be reported as a permanent failure rather than failing envelope parsing.
 *
 * `orderingKey` is optional: producers with cross-command ordering dependencies
 * set the same value so the messages share a partition. When absent, ordering is
 * only guaranteed per `idempotencyKey`.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
data class CommandEnvelope(
    val schemaVersion: Int = 1,
    val commandId: String,
    val commandType: String,
    val tenantId: String,
    val idempotencyKey: String? = null,
    val orderingKey: String? = null,
    val issuedAt: Instant? = null,
    val payload: JsonNode
)

/** Payload shape for [CommandType.ReverseTransaction]. */
@JsonIgnoreProperties(ignoreUnknown = true)
data class ReverseCommandPayload(
    val txId: String
)

/**
 * Published to `ledger.kafka.topic.commands-results` (keyed by `commandId`) for
 * every terminal command outcome, so an async producer can correlate the result
 * of a fire-and-forget command without reading the database.
 */
data class CommandResult(
    val schemaVersion: Int = 1,
    val commandId: String,
    val commandType: String,
    val tenantId: String,
    val status: CommandStatus,
    val txId: String? = null,
    val batchResults: List<BatchResponseItem>? = null,
    val error: ErrorResponse? = null,
    val processedAt: Instant = Instant.now()
)
