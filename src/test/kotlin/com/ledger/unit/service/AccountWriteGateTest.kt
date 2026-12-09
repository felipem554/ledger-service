package com.ledger.unit.service

import com.ledger.api.exception.AccountBusyException
import com.ledger.observability.LedgerMetrics
import com.ledger.service.AccountWriteGate
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

class AccountWriteGateTest {

    private val tenant = "t1"

    private fun gate(permits: Int = 1, timeoutMs: Long = 5_000, enabled: Boolean = true) =
        AccountWriteGate(enabled, permits, 1024, timeoutMs, LedgerMetrics(SimpleMeterRegistry()))

    /** Two account ids that land on different stripes, so they never share a semaphore. */
    private fun distinctAccounts(gate: AccountWriteGate): Pair<String, String> {
        val a = "acc-a"
        val b = (0..1000).map { "acc-b-$it" }.first { gate.stripeOf(tenant, it) != gate.stripeOf(tenant, a) }
        return a to b
    }

    @Test
    fun `limits concurrent writes on one account to the permit count`() {
        val gate = gate(permits = 2)
        val inside = AtomicInteger()
        val maxInside = AtomicInteger()
        val pool = Executors.newFixedThreadPool(8)
        try {
            val futures = (1..16).map {
                pool.submit {
                    gate.withAccounts(tenant, listOf("hot")) {
                        val now = inside.incrementAndGet()
                        maxInside.accumulateAndGet(now, ::maxOf)
                        Thread.sleep(20)
                        inside.decrementAndGet()
                    }
                }
            }
            futures.forEach { it.get(10, TimeUnit.SECONDS) }
        } finally {
            pool.shutdownNow()
        }
        assert(maxInside.get() == 2) { "expected at most 2 concurrent writes, saw ${maxInside.get()}" }
    }

    @Test
    fun `a busy account does not block writes to other accounts`() {
        val gate = gate(permits = 1, timeoutMs = 200)
        val (a, b) = distinctAccounts(gate)
        val holding = CountDownLatch(1)
        val release = CountDownLatch(1)
        val holder = Thread { gate.withAccounts(tenant, listOf(a)) { holding.countDown(); release.await() } }
        holder.start()
        try {
            holding.await()
            assert(gate.withAccounts(tenant, listOf(b)) { "ok" } == "ok")
        } finally {
            release.countDown()
            holder.join()
        }
    }

    @Test
    fun `times out with AccountBusyException and frees the slot afterwards`() {
        val gate = gate(permits = 1, timeoutMs = 100)
        val holding = CountDownLatch(1)
        val release = CountDownLatch(1)
        val holder = Thread { gate.withAccounts(tenant, listOf("hot")) { holding.countDown(); release.await() } }
        holder.start()
        holding.await()

        assertThrows<AccountBusyException> { gate.withAccounts(tenant, listOf("hot")) { } }

        release.countDown()
        holder.join()
        assert(gate.withAccounts(tenant, listOf("hot")) { "ok" } == "ok")
    }

    @Test
    fun `releases the slot when the write throws`() {
        val gate = gate(permits = 1, timeoutMs = 100)
        assertThrows<IllegalStateException> { gate.withAccounts(tenant, listOf("hot")) { error("boom") } }
        assert(gate.withAccounts(tenant, listOf("hot")) { "ok" } == "ok")
    }

    @Test
    fun `multi-account writes in opposite order do not deadlock`() {
        val gate = gate(permits = 1, timeoutMs = 5_000)
        val (a, b) = distinctAccounts(gate)
        val pool = Executors.newFixedThreadPool(4)
        try {
            val futures = (1..400).map { i ->
                val accounts = if (i % 2 == 0) listOf(a, b) else listOf(b, a)
                pool.submit { gate.withAccounts(tenant, accounts) { } }
            }
            futures.forEach { it.get(10, TimeUnit.SECONDS) }
        } finally {
            pool.shutdownNow()
        }
    }

    @Test
    fun `disabled gate runs the write without limiting`() {
        val gate = gate(permits = 1, enabled = false)
        val nested = gate.withAccounts(tenant, listOf("hot")) {
            gate.withAccounts(tenant, listOf("hot")) { "ran" }
        }
        assert(nested == "ran")
    }
}
