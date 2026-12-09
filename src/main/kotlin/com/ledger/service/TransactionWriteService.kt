package com.ledger.service

import com.ledger.api.dto.TransactionCreatedResponse
import com.ledger.api.dto.TransactionRequest
import com.ledger.api.exception.IdempotencyReplayException
import com.ledger.observability.LedgerMetrics
import com.ledger.repository.postgres.TransactionRepository
import org.springframework.stereotype.Service

/**
 * Entry point for ledger writes (HTTP, batch items and Kafka commands).
 *
 * Deliberately **not** `@Transactional`: it runs before a database connection is taken, so it
 * can (1) answer replays of completed idempotency keys straight away, and (2) queue writes to
 * busy accounts in [AccountWriteGate] instead of inside Postgres. The actual write then runs in
 * [TransactionService]'s transaction, which repeats the idempotency check under the unique
 * constraint, so correctness never depends on the checks made here.
 */
@Service
class TransactionWriteService(
    private val txService: TransactionService,
    private val idempotencyService: IdempotencyService,
    private val txRepo: TransactionRepository,
    private val gate: AccountWriteGate,
    private val metrics: LedgerMetrics
) {

    fun postTransaction(
        tenantId: String,
        idempotencyKey: String,
        request: TransactionRequest,
        requestBodyRaw: String
    ): TransactionCreatedResponse {
        try {
            idempotencyService.checkExisting(tenantId, idempotencyKey, requestBodyRaw)
        } catch (e: IdempotencyReplayException) {
            metrics.recordIdempotencyHit()
            throw e
        }
        val accountIds = request.entries.map { it.accountId }.distinct()
        return gate.withAccounts(tenantId, accountIds) {
            txService.postTransaction(tenantId, idempotencyKey, request, requestBodyRaw)
        }
    }

    fun reverseTransaction(tenantId: String, txId: String, idempotencyKey: String): TransactionCreatedResponse {
        idempotencyService.checkExisting(tenantId, idempotencyKey, TransactionService.reversalRequestBody(txId))
        // Unknown txId: no accounts to gate; TransactionService reports the 404.
        val accountIds = txRepo.findById(tenantId, txId)?.entries?.map { it.accountId }?.distinct().orEmpty()
        return gate.withAccounts(tenantId, accountIds) {
            txService.reverseTransaction(tenantId, txId, idempotencyKey)
        }
    }
}
