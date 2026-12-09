package com.ledger.ingest

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.ledger.api.dto.BatchRequest
import com.ledger.api.dto.TransactionRequest
import com.ledger.api.exception.*
import com.ledger.service.BatchTransactionService
import com.ledger.service.TransactionService
import com.ledger.service.TransactionWriteService
import jakarta.validation.Validator
import org.springframework.stereotype.Component

/**
 * Translates a [CommandEnvelope] into a call on the existing write services and
 * maps the outcome to a [CommandResult].
 *
 * This class adds **no** ledger rules of its own — balance, account, currency and
 * idempotency checks all live in [TransactionService] / [BatchTransactionService]
 * exactly as the HTTP controllers use them. It only does transport concerns:
 * payload decoding, bean-validation (the same `@Valid` constraints the HTTP path
 * enforces), and classifying failures as permanent vs retryable so the consumer
 * knows whether to DLQ immediately or retry.
 */
@Component
class CommandHandler(
    private val txService: TransactionWriteService,
    private val batchService: BatchTransactionService,
    private val objectMapper: ObjectMapper,
    private val validator: Validator
) {

    /**
     * Execute a command. Returns a successful [CommandResult] (CREATED/REPLAYED),
     * or throws [PermanentCommandException] / [RetryableCommandException] for the
     * consumer to route to the DLQ.
     */
    fun handle(envelope: CommandEnvelope): CommandResult {
        val type = parseType(envelope.commandType)
        return try {
            when (type) {
                CommandType.PostTransaction -> handlePost(envelope)
                CommandType.ReverseTransaction -> handleReverse(envelope)
                CommandType.PostBatch -> handleBatch(envelope)
            }
        } catch (replay: IdempotencyReplayException) {
            // Not a failure: the command's idempotency key was already processed.
            success(envelope, CommandStatus.REPLAYED, txId = replay.txId)
        } catch (e: Exception) {
            throw classify(e)
        }
    }

    private fun handlePost(envelope: CommandEnvelope): CommandResult {
        val idempotencyKey = requireIdempotencyKey(envelope)
        val request = decodeAndValidate(envelope.payload, TransactionRequest::class.java)
        // Serialize the exact request the service receives, so the idempotency
        // hash is computed over the same canonical body as the HTTP path.
        val rawBody = objectMapper.writeValueAsString(request)
        val response = txService.postTransaction(envelope.tenantId, idempotencyKey, request, rawBody)
        return success(envelope, CommandStatus.CREATED, txId = response.txId)
    }

    private fun handleReverse(envelope: CommandEnvelope): CommandResult {
        val idempotencyKey = requireIdempotencyKey(envelope)
        val payload = decode(envelope.payload, ReverseCommandPayload::class.java)
        val response = txService.reverseTransaction(envelope.tenantId, payload.txId, idempotencyKey)
        return success(envelope, CommandStatus.CREATED, txId = response.txId)
    }

    private fun handleBatch(envelope: CommandEnvelope): CommandResult {
        // PostBatch carries no envelope-level idempotency key: each item uses its
        // own BatchTransactionItem.idempotencyKey, and the per-item results are
        // returned on the result topic.
        val request = decodeAndValidate(envelope.payload, BatchRequest::class.java)
        val response = batchService.postBatch(envelope.tenantId, request)
        return success(envelope, CommandStatus.CREATED, batchResults = response.items)
    }

    private fun parseType(raw: String): CommandType =
        try {
            CommandType.valueOf(raw)
        } catch (e: IllegalArgumentException) {
            throw PermanentCommandException("Unknown commandType '$raw'", e)
        }

    private fun requireIdempotencyKey(envelope: CommandEnvelope): String =
        envelope.idempotencyKey?.takeIf { it.isNotBlank() }
            ?: throw PermanentCommandException("idempotencyKey is required for ${envelope.commandType}")

    private fun <T> decode(node: JsonNode, type: Class<T>): T =
        try {
            objectMapper.treeToValue(node, type)
        } catch (e: Exception) {
            throw PermanentCommandException("Malformed payload for ${type.simpleName}: ${e.message}", e)
        }

    /** Decode the payload, then apply the same Jakarta constraints `@Valid` uses on the HTTP path. */
    private fun <T> decodeAndValidate(node: JsonNode, type: Class<T>): T {
        val value = decode(node, type)
        val violations = validator.validate(value)
        if (violations.isNotEmpty()) {
            val detail = violations.joinToString(", ") { "${it.propertyPath}: ${it.message}" }
            throw PermanentCommandException("Payload validation failed: $detail")
        }
        return value
    }

    /**
     * Decide whether a failure is permanent (DLQ now) or retryable (retry then
     * DLQ). Business/validation errors are permanent; infrastructure and
     * optimistic-lock conflicts are retryable; anything unrecognised is treated as
     * retryable on the assumption it is a transient infra fault.
     */
    private fun classify(e: Exception): RuntimeException = when (e) {
        is PermanentCommandException, is RetryableCommandException -> e as RuntimeException
        is UnbalancedTransactionException,
        is AccountNotFoundException,
        is AccountClosedException,
        is BalanceValidationException,
        is TransactionNotFoundException,
        is TransactionAlreadyReversedException,
        is IdempotencyConflictException ->
            PermanentCommandException(e.message ?: e.javaClass.simpleName, e)
        is ConcurrencyConflictException ->
            RetryableCommandException(e.message ?: "Concurrency conflict", e)
        is AccountBusyException ->
            RetryableCommandException(e.message ?: "Account busy", e)
        else ->
            RetryableCommandException(e.message ?: e.javaClass.simpleName, e)
    }

    private fun success(
        envelope: CommandEnvelope,
        status: CommandStatus,
        txId: String? = null,
        batchResults: List<com.ledger.api.dto.BatchResponseItem>? = null
    ) = CommandResult(
        commandId = envelope.commandId,
        commandType = envelope.commandType,
        tenantId = envelope.tenantId,
        status = status,
        txId = txId,
        batchResults = batchResults
    )
}
