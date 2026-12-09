package com.ledger.service

import com.fasterxml.jackson.databind.ObjectMapper
import com.ledger.api.dto.*
import com.ledger.api.exception.IdempotencyReplayException
import org.springframework.stereotype.Service

/**
 * Orchestrates batch posting.
 *
 * Each item is delegated to [TransactionWriteService.postTransaction], which
 * waits for the item's account write slots and then calls the `@Transactional`
 * [TransactionService.postTransaction]. Both are *separate* beans, so the call
 * crosses the Spring AOP proxy boundary and every item runs in its own transaction: a
 * failing item rolls back cleanly without affecting the others, giving true
 * per-item atomicity and idempotency.
 *
 * This must NOT live on (or be `@Transactional` within) TransactionService:
 * calling `postTransaction` from a sibling method on the same bean is a
 * self-invocation that bypasses the proxy, leaving each item non-transactional
 * and able to leave partial writes behind on failure.
 */
@Service
class BatchTransactionService(
    private val txService: TransactionWriteService,
    private val objectMapper: ObjectMapper
) {

    fun postBatch(tenantId: String, request: BatchRequest): BatchResponse {
        val results = request.items.map { item ->
            try {
                val rawBody = objectMapper.writeValueAsString(item.transaction)
                val result = txService.postTransaction(tenantId, item.idempotencyKey, item.transaction, rawBody)
                BatchResponseItem(item.idempotencyKey, BatchItemStatus.CREATED, result.txId)
            } catch (e: IdempotencyReplayException) {
                BatchResponseItem(item.idempotencyKey, BatchItemStatus.REPLAYED, e.txId)
            } catch (e: Exception) {
                BatchResponseItem(
                    item.idempotencyKey, BatchItemStatus.FAILED,
                    error = ErrorResponse(
                        code = e.javaClass.simpleName,
                        message = e.message ?: "Unknown error"
                    )
                )
            }
        }
        return BatchResponse(results)
    }
}
