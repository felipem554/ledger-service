package com.ledger.integration

import com.fasterxml.jackson.databind.ObjectMapper
import com.ledger.api.dto.CreateAccountRequest
import com.ledger.api.dto.EntryInput
import com.ledger.api.dto.TransactionRequest
import com.ledger.domain.model.AccountType
import com.ledger.domain.model.Direction
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.http.MediaType
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.*
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/**
 * Many concurrent writes to the same accounts, in both directions, with more requests than the
 * test connection pool (5) holds. All must post exactly once, without deadlocks or lost updates.
 */
class HotAccountIT : BaseIntegrationTest() {

    @Autowired lateinit var mockMvc: MockMvc
    @Autowired lateinit var objectMapper: ObjectMapper
    @Autowired lateinit var jdbc: JdbcTemplate

    private val tenant = "test-tenant-hot-${UUID.randomUUID()}"

    @Test
    fun `concurrent postings on the same account pair all succeed with exact balances`() {
        val a = createAccount("Hot A")
        val b = createAccount("Hot B")
        val requests = 60
        val pool = Executors.newFixedThreadPool(12)
        val start = CountDownLatch(1)
        try {
            val futures = (1..requests).map { i ->
                // Alternate direction so writes take the two accounts in both orders.
                val (debit, credit) = if (i % 2 == 0) a to b else b to a
                val body = objectMapper.writeValueAsString(
                    TransactionRequest(
                        currency = "EUR",
                        entries = listOf(
                            EntryInput(accountId = debit, direction = Direction.DEBIT, amountMinor = i.toLong()),
                            EntryInput(accountId = credit, direction = Direction.CREDIT, amountMinor = i.toLong())
                        )
                    )
                )
                pool.submit<Int> {
                    start.await()
                    mockMvc.perform(
                        post("/v1/transactions")
                            .header("X-Tenant-Id", tenant)
                            .header("Idempotency-Key", UUID.randomUUID().toString())
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(body)
                    ).andReturn().response.status
                }
            }
            start.countDown()
            val statuses = futures.map { it.get(60, TimeUnit.SECONDS) }
            assert(statuses.all { it == 201 }) { "expected all 201, got ${statuses.groupingBy { it }.eachCount()}" }
        } finally {
            pool.shutdownNow()
        }

        // Even i: a debited by i; odd i: a credited by i. Net for a = sum(odd) - sum(even).
        val expectedA = (1..requests).sumOf { if (it % 2 == 0) -it else it }
        mockMvc.perform(get("/v1/accounts/$a/balance").header("X-Tenant-Id", tenant))
            .andExpect(status().isOk)
            .andExpect(jsonPath("$.postedBalanceMinor").value(expectedA))
            .andExpect(jsonPath("$.version").value(requests))
        mockMvc.perform(get("/v1/accounts/$b/balance").header("X-Tenant-Id", tenant))
            .andExpect(status().isOk)
            .andExpect(jsonPath("$.postedBalanceMinor").value(-expectedA))
            .andExpect(jsonPath("$.version").value(requests))

        // The balance is a sum over shards; 60 postings should have spread over several of them.
        val shardsUsed = jdbc.queryForObject(
            "SELECT COUNT(DISTINCT shard) FROM account_state WHERE tenant_id = ? AND account_id = ?",
            Int::class.java, tenant, a
        )!!
        assert(shardsUsed > 1) { "expected postings on several balance shards, got $shardsUsed" }
    }

    private fun createAccount(name: String): String {
        val request = CreateAccountRequest(name = name, type = AccountType.ASSET, currency = "EUR")
        val result = mockMvc.perform(
            post("/v1/accounts")
                .header("X-Tenant-Id", tenant)
                .contentType(MediaType.APPLICATION_JSON)
                .content(objectMapper.writeValueAsString(request))
        ).andExpect(status().isCreated).andReturn()
        return objectMapper.readTree(result.response.contentAsString).get("id").asText()
    }
}
