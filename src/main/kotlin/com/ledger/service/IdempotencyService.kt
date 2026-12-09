package com.ledger.service

import com.ledger.api.exception.IdempotencyConflictException
import com.ledger.api.exception.IdempotencyReplayException
import com.ledger.domain.model.IdempotencyRecord
import com.ledger.domain.model.IdempotencyStatus
import com.ledger.repository.postgres.IdempotencyRepository
import org.springframework.stereotype.Service
import java.security.MessageDigest

@Service
class IdempotencyService(private val repo: IdempotencyRepository) {

    /**
     * Throws [IdempotencyReplayException] or [IdempotencyConflictException] if [key] was already
     * used. Read-only, so it can run outside a transaction as a fast path for replays;
     * [checkAndReserve] remains the authoritative check.
     */
    fun checkExisting(tenantId: String, key: String, requestBody: String) {
        val existing = repo.findByKey(tenantId, key) ?: return
        if (existing.requestHash == sha256(requestBody)) {
            throw IdempotencyReplayException(existing.txId, existing.responseCode, existing.responseBody)
        } else {
            throw IdempotencyConflictException(
                "Idempotency key '$key' already used with different request payload"
            )
        }
    }

    fun checkAndReserve(tenantId: String, key: String, requestBody: String): IdempotencyRecord? {
        val requestHash = sha256(requestBody)

        checkExisting(tenantId, key, requestBody)

        val record = IdempotencyRecord(
            tenantId = tenantId,
            key = key,
            requestHash = requestHash,
            status = IdempotencyStatus.CREATED
        )

        val inserted = repo.insert(record)
        if (!inserted) {
            // Race condition: another request inserted first
            val raceCheck = repo.findByKey(tenantId, key)
                ?: throw IllegalStateException("Idempotency key '$key' conflicted on insert but was not found")
            if (raceCheck.requestHash == requestHash) {
                throw IdempotencyReplayException(raceCheck.txId, raceCheck.responseCode, raceCheck.responseBody)
            } else {
                throw IdempotencyConflictException(
                    "Idempotency key '$key' already used with different request payload"
                )
            }
        }
        return record
    }

    fun recordSuccess(tenantId: String, key: String, txId: String, responseCode: Int, responseBody: String?) {
        repo.updateResponse(tenantId, key, txId, responseCode, responseBody)
    }

    fun findByKey(tenantId: String, key: String): IdempotencyRecord? {
        return repo.findByKey(tenantId, key)
    }

    private fun sha256(input: String): String {
        val digest = MessageDigest.getInstance("SHA-256")
        return digest.digest(input.toByteArray()).joinToString("") { "%02x".format(it) }
    }
}
