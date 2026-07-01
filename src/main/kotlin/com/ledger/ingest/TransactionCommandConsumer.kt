package com.ledger.ingest

import com.fasterxml.jackson.databind.ObjectMapper
import com.ledger.api.dto.ErrorResponse
import com.ledger.observability.LedgerMetrics
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.slf4j.LoggerFactory
import org.slf4j.MDC
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.support.Acknowledgment
import org.springframework.stereotype.Component
import java.time.Duration
import java.time.Instant

/**
 * Consumes transaction *commands* from `ledger.kafka.topic.commands` and executes
 * them as ledger writes via [CommandHandler]. This is an alternate front door to
 * the same write path the HTTP API uses — a command-driven post is identical to
 * an HTTP-driven post and emits the same outbound `TransactionPosted` event.
 *
 * Delivery is **at-least-once**: the offset is acknowledged only after the
 * command reaches a terminal outcome. Combined with the existing per-tenant
 * idempotency, that gives effectively-once ledger state.
 *
 * Error handling (manual, mirrors [com.ledger.eventing.ProjectionConsumer]):
 *  - [PermanentCommandException] → DLQ immediately, emit FAILED result, ack.
 *  - [RetryableCommandException] → retry up to `max-retries` with exponential
 *    backoff, then DLQ + FAILED result + ack.
 *  - success/replay → emit CREATED/REPLAYED result, ack.
 *
 * Only registered when `ledger.kafka.command-ingest.enabled=true`.
 */
@Component
@ConditionalOnProperty("ledger.kafka.command-ingest.enabled", havingValue = "true")
class TransactionCommandConsumer(
    private val handler: CommandHandler,
    private val objectMapper: ObjectMapper,
    private val kafkaTemplate: KafkaTemplate<String, String>,
    private val metrics: LedgerMetrics,
    @Value("\${ledger.kafka.topic.commands-dlq}") private val dlqTopic: String,
    @Value("\${ledger.kafka.topic.commands-results}") private val resultsTopic: String,
    @Value("\${ledger.kafka.command-ingest.max-retries}") private val maxRetries: Int,
    @Value("\${ledger.kafka.command-ingest.retry-backoff-ms}") private val backoffMs: Long
) {

    private val log = LoggerFactory.getLogger(javaClass)

    @KafkaListener(
        topics = ["\${ledger.kafka.topic.commands}"],
        groupId = "\${ledger.kafka.command-ingest.group-id}",
        containerFactory = "commandKafkaListenerContainerFactory"
    )
    fun consume(record: ConsumerRecord<String, String>, ack: Acknowledgment) {
        val startNanos = System.nanoTime()
        val envelope = try {
            objectMapper.readValue(record.value(), CommandEnvelope::class.java)
        } catch (e: Exception) {
            // Can't even parse the envelope: unprocessable, never retry.
            log.warn("Discarding unparseable command at offset {}: {}", record.offset(), e.message)
            metrics.recordCommand(commandType = "unknown", result = "received")
            sendToDlq(record, e)
            metrics.recordCommand(commandType = "unknown", result = "dlq")
            ack.acknowledge()
            return
        }

        MDC.put("tenantId", envelope.tenantId)
        MDC.put("commandId", envelope.commandId)
        metrics.recordCommand(envelope.commandType, "received")

        try {
            process(record, envelope, ack)
        } finally {
            envelope.issuedAt?.let {
                metrics.recordCommandIngestLatency(Duration.between(it, Instant.now()))
            }
            MDC.remove("tenantId")
            MDC.remove("commandId")
            MDC.remove("txId")
        }
    }

    private fun process(record: ConsumerRecord<String, String>, envelope: CommandEnvelope, ack: Acknowledgment) {
        var attempt = 0
        while (true) {
            try {
                val result = handler.handle(envelope)
                result.txId?.let { MDC.put("txId", it) }
                publishResult(result)
                val outcome = if (result.status == CommandStatus.REPLAYED) "replayed" else "succeeded"
                metrics.recordCommand(envelope.commandType, outcome)
                log.debug("Command {} -> {} (txId={})", envelope.commandId, result.status, result.txId)
                ack.acknowledge()
                return
            } catch (e: PermanentCommandException) {
                log.warn("Permanent failure for command {}: {}", envelope.commandId, e.message)
                deadLetter(record, envelope, e)
                ack.acknowledge()
                return
            } catch (e: RetryableCommandException) {
                attempt++
                if (attempt >= maxRetries) {
                    log.error("Command {} failed after {} attempts, routing to DLQ: {}", envelope.commandId, attempt, e.message)
                    deadLetter(record, envelope, e)
                    ack.acknowledge()
                    return
                }
                metrics.recordCommand(envelope.commandType, "retried")
                log.warn("Retryable failure for command {} (attempt {}/{}): {}", envelope.commandId, attempt, maxRetries, e.message)
                backoff(attempt)
            }
        }
    }

    /** DLQ the record and publish a FAILED result so the producer learns of the failure. */
    private fun deadLetter(record: ConsumerRecord<String, String>, envelope: CommandEnvelope, error: Exception) {
        sendToDlq(record, error)
        publishResult(
            CommandResult(
                commandId = envelope.commandId,
                commandType = envelope.commandType,
                tenantId = envelope.tenantId,
                status = CommandStatus.FAILED,
                error = ErrorResponse(code = error.javaClass.simpleName, message = error.message ?: "Command failed")
            )
        )
        metrics.recordCommand(envelope.commandType, "failed")
        metrics.recordCommand(envelope.commandType, "dlq")
    }

    private fun publishResult(result: CommandResult) {
        try {
            kafkaTemplate.send(resultsTopic, result.commandId, objectMapper.writeValueAsString(result))
        } catch (e: Exception) {
            // Result publishing is best-effort observability; never fail the
            // command (and risk reprocessing) because a result couldn't be sent.
            log.error("Failed to publish command result for {}: {}", result.commandId, e.message)
        }
    }

    private fun sendToDlq(record: ConsumerRecord<String, String>, error: Exception) {
        try {
            val dlqPayload = objectMapper.writeValueAsString(
                mapOf(
                    "originalTopic" to record.topic(),
                    "originalPartition" to record.partition(),
                    "originalOffset" to record.offset(),
                    "originalKey" to record.key(),
                    "payload" to record.value(),
                    "errorClass" to error.javaClass.simpleName,
                    "error" to error.message,
                    "failedAt" to Instant.now().toString()
                )
            )
            kafkaTemplate.send(dlqTopic, record.key(), dlqPayload)
            log.error("Sent command to DLQ: partition={} offset={}", record.partition(), record.offset())
        } catch (e: Exception) {
            log.error("Failed to send command to DLQ: {}", e.message, e)
        }
    }

    /** Exponential backoff capped at ~2s so a retry storm cannot stall the partition for long. */
    private fun backoff(attempt: Int) {
        val delay = (backoffMs * (1L shl (attempt - 1))).coerceAtMost(2000L)
        try {
            Thread.sleep(delay)
        } catch (e: InterruptedException) {
            Thread.currentThread().interrupt()
        }
    }
}
