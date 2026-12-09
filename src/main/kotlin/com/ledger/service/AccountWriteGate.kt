package com.ledger.service

import com.ledger.api.exception.AccountBusyException
import com.ledger.observability.LedgerMetrics
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Component
import java.util.concurrent.Semaphore
import java.util.concurrent.TimeUnit

/**
 * Limits how many writes to the same account run at once, queueing the rest in the app
 * **before** they take a database connection.
 *
 * Every posting updates its accounts' `account_state` rows and holds those row locks until
 * commit. Without this gate, a burst on a hot account puts every pooled connection inside
 * Postgres waiting on the same row: other requests then starve for connections, and the
 * waiting transactions keep their snapshots open so dead row versions pile up and each update
 * gets slower. That feedback loop produced multi-second stalls under load.
 *
 * Accounts are hashed onto a fixed number of stripes, each a fair semaphore with
 * [permitsPerAccount] permits. A write acquires the stripes of all its accounts in ascending
 * order, which rules out deadlocks between multi-account writes. Two accounts may share a
 * stripe; that only lowers their combined concurrency.
 *
 * The limit is per application instance: with N replicas, up to N x [permitsPerAccount]
 * writes per account can still reach the database at once.
 */
@Component
class AccountWriteGate(
    @Value("\${ledger.write-gate.enabled:true}") private val enabled: Boolean,
    @Value("\${ledger.write-gate.permits-per-account:8}") private val permitsPerAccount: Int,
    @Value("\${ledger.write-gate.stripes:1024}") private val stripes: Int,
    @Value("\${ledger.write-gate.acquire-timeout-ms:10000}") private val acquireTimeoutMs: Long,
    private val metrics: LedgerMetrics
) {

    init {
        require(permitsPerAccount >= 1) { "ledger.write-gate.permits-per-account must be >= 1" }
        require(stripes >= 1) { "ledger.write-gate.stripes must be >= 1" }
    }

    private val semaphores = Array(stripes) { Semaphore(permitsPerAccount, true) }

    /**
     * Runs [block] while holding a permit for every account in [accountIds].
     *
     * @throws AccountBusyException if the permits are not available within the acquire timeout.
     */
    fun <T> withAccounts(tenantId: String, accountIds: Collection<String>, block: () -> T): T {
        if (!enabled || accountIds.isEmpty()) return block()

        val stripeIds = accountIds.map { stripeOf(tenantId, it) }.distinct().sorted()
        val acquired = ArrayList<Int>(stripeIds.size)
        val start = System.nanoTime()
        val deadline = start + TimeUnit.MILLISECONDS.toNanos(acquireTimeoutMs)
        try {
            for (stripe in stripeIds) {
                val remaining = deadline - System.nanoTime()
                val ok = try {
                    remaining > 0 && semaphores[stripe].tryAcquire(remaining, TimeUnit.NANOSECONDS)
                } catch (e: InterruptedException) {
                    Thread.currentThread().interrupt()
                    false
                }
                if (!ok) {
                    metrics.recordWriteGateTimeout()
                    throw AccountBusyException(
                        "Accounts busy, retry later: waited ${acquireTimeoutMs}ms for a write slot"
                    )
                }
                acquired.add(stripe)
            }
            metrics.recordWriteGateWait(System.nanoTime() - start)
            return block()
        } finally {
            for (i in acquired.indices.reversed()) semaphores[acquired[i]].release()
        }
    }

    internal fun stripeOf(tenantId: String, accountId: String): Int =
        Math.floorMod(31 * tenantId.hashCode() + accountId.hashCode(), stripes)
}
