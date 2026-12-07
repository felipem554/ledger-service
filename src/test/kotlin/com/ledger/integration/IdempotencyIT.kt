package com.ledger.integration

import com.fasterxml.jackson.databind.ObjectMapper
import com.ledger.api.dto.CreateAccountRequest
import com.ledger.api.dto.EntryInput
import com.ledger.api.dto.TransactionRequest
import com.ledger.domain.model.AccountType
import com.ledger.domain.model.Direction
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.http.MediaType
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.*
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

class IdempotencyIT : BaseIntegrationTest() {

    @Autowired lateinit var mockMvc: MockMvc
    @Autowired lateinit var objectMapper: ObjectMapper

    private val tenant = "test-tenant-idempotency-${UUID.randomUUID()}"
    private var accountA = ""
    private var accountB = ""

    @BeforeEach
    fun setup() {
        accountA = createAccount("Idemp Account A", AccountType.ASSET)
        accountB = createAccount("Idemp Account B", AccountType.LIABILITY)
    }

    @Test
    fun `same idempotency key with same payload should replay response`() {
        val key = UUID.randomUUID().toString()
        val request = TransactionRequest(
            currency = "EUR",
            entries = listOf(
                EntryInput(accountId = accountA, direction = Direction.DEBIT, amountMinor = 200),
                EntryInput(accountId = accountB, direction = Direction.CREDIT, amountMinor = 200)
            )
        )
        val body = objectMapper.writeValueAsString(request)

        val first = mockMvc.perform(
            post("/v1/transactions")
                .header("X-Tenant-Id", tenant)
                .header("Idempotency-Key", key)
                .contentType(MediaType.APPLICATION_JSON)
                .content(body)
        )
            .andExpect(status().isCreated)
            .andReturn()

        val firstTxId = objectMapper.readTree(first.response.contentAsString).get("txId").asText()

        val second = mockMvc.perform(
            post("/v1/transactions")
                .header("X-Tenant-Id", tenant)
                .header("Idempotency-Key", key)
                .contentType(MediaType.APPLICATION_JSON)
                .content(body)
        )
            .andExpect(status().isCreated)
            .andReturn()

        val secondTxId = objectMapper.readTree(second.response.contentAsString).get("txId").asText()

        assert(firstTxId == secondTxId) { "Replay should return same txId" }
    }

    @Test
    fun `same idempotency key with different payload should return 409`() {
        val key = UUID.randomUUID().toString()

        val request1 = TransactionRequest(
            currency = "EUR",
            entries = listOf(
                EntryInput(accountId = accountA, direction = Direction.DEBIT, amountMinor = 100),
                EntryInput(accountId = accountB, direction = Direction.CREDIT, amountMinor = 100)
            )
        )

        mockMvc.perform(
            post("/v1/transactions")
                .header("X-Tenant-Id", tenant)
                .header("Idempotency-Key", key)
                .contentType(MediaType.APPLICATION_JSON)
                .content(objectMapper.writeValueAsString(request1))
        ).andExpect(status().isCreated)

        val request2 = TransactionRequest(
            currency = "EUR",
            entries = listOf(
                EntryInput(accountId = accountA, direction = Direction.DEBIT, amountMinor = 999),
                EntryInput(accountId = accountB, direction = Direction.CREDIT, amountMinor = 999)
            )
        )

        mockMvc.perform(
            post("/v1/transactions")
                .header("X-Tenant-Id", tenant)
                .header("Idempotency-Key", key)
                .contentType(MediaType.APPLICATION_JSON)
                .content(objectMapper.writeValueAsString(request2))
        )
            .andExpect(status().isConflict)
            .andExpect(jsonPath("$.code").value("IDEMPOTENCY_CONFLICT"))
    }

    @Test
    fun `should not double-count balance on idempotent replay`() {
        val key = UUID.randomUUID().toString()
        val request = TransactionRequest(
            currency = "EUR",
            entries = listOf(
                EntryInput(accountId = accountA, direction = Direction.DEBIT, amountMinor = 500),
                EntryInput(accountId = accountB, direction = Direction.CREDIT, amountMinor = 500)
            )
        )
        val body = objectMapper.writeValueAsString(request)

        repeat(3) {
            mockMvc.perform(
                post("/v1/transactions")
                    .header("X-Tenant-Id", tenant)
                    .header("Idempotency-Key", key)
                    .contentType(MediaType.APPLICATION_JSON)
                    .content(body)
            )
        }

        mockMvc.perform(
            get("/v1/accounts/$accountA/balance")
                .header("X-Tenant-Id", tenant)
        )
            .andExpect(status().isOk)
            .andExpect(jsonPath("$.postedBalanceMinor").value(-500))
            .andExpect(jsonPath("$.version").value(1))
    }

    @Test
    fun `should check idempotency key status`() {
        val key = UUID.randomUUID().toString()
        val request = TransactionRequest(
            currency = "EUR",
            entries = listOf(
                EntryInput(accountId = accountA, direction = Direction.DEBIT, amountMinor = 100),
                EntryInput(accountId = accountB, direction = Direction.CREDIT, amountMinor = 100)
            )
        )

        mockMvc.perform(
            post("/v1/transactions")
                .header("X-Tenant-Id", tenant)
                .header("Idempotency-Key", key)
                .contentType(MediaType.APPLICATION_JSON)
                .content(objectMapper.writeValueAsString(request))
        ).andExpect(status().isCreated)

        mockMvc.perform(
            get("/v1/idempotency/$key")
                .header("X-Tenant-Id", tenant)
        )
            .andExpect(status().isOk)
            .andExpect(jsonPath("$.key").value(key))
            .andExpect(jsonPath("$.status").value("CREATED"))
            .andExpect(jsonPath("$.txId").exists())
    }

    @Test
    fun `high volume concurrent idempotency keys should all succeed without duplicates`() {
        val keys = (1..20).map { UUID.randomUUID().toString() }

        for (key in keys) {
            val request = TransactionRequest(
                currency = "EUR",
                entries = listOf(
                    EntryInput(accountId = accountA, direction = Direction.DEBIT, amountMinor = 10),
                    EntryInput(accountId = accountB, direction = Direction.CREDIT, amountMinor = 10)
                )
            )
            mockMvc.perform(
                post("/v1/transactions")
                    .header("X-Tenant-Id", tenant)
                    .header("Idempotency-Key", key)
                    .contentType(MediaType.APPLICATION_JSON)
                    .content(objectMapper.writeValueAsString(request))
            ).andExpect(status().isCreated)
        }

        mockMvc.perform(
            get("/v1/accounts/$accountA/balance")
                .header("X-Tenant-Id", tenant)
        )
            .andExpect(status().isOk)
            .andExpect(jsonPath("$.postedBalanceMinor").value(-200))
            .andExpect(jsonPath("$.version").value(20))
    }

    @Test
    fun `parallel requests with the same key and payload should post once and replay the rest`() {
        // Each round fires PARALLEL requests that share one key and body, released together by a latch,
        // so they race on the idempotency insert. Several rounds make the race reliable to hit.
        val rounds = 3
        val parallel = 5 // matches the test Hikari pool size, so all requests hold a connection at once
        val amount = 70L
        val body = objectMapper.writeValueAsString(
            TransactionRequest(
                currency = "EUR",
                entries = listOf(
                    EntryInput(accountId = accountA, direction = Direction.DEBIT, amountMinor = amount),
                    EntryInput(accountId = accountB, direction = Direction.CREDIT, amountMinor = amount)
                )
            )
        )

        val pool = Executors.newFixedThreadPool(parallel)
        try {
            repeat(rounds) { round ->
                val key = UUID.randomUUID().toString()
                val start = CountDownLatch(1)
                val futures = (1..parallel).map {
                    pool.submit<Pair<Int, String>> {
                        start.await()
                        val response = mockMvc.perform(
                            post("/v1/transactions")
                                .header("X-Tenant-Id", tenant)
                                .header("Idempotency-Key", key)
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(body)
                        ).andReturn().response
                        response.status to response.contentAsString
                    }
                }
                start.countDown()
                val results = futures.map { it.get(30, TimeUnit.SECONDS) }

                val statuses = results.map { it.first }
                assert(statuses.all { it == 201 }) {
                    "Round $round: expected every request to get 201 (one post + replays), got $statuses\n" +
                        results.filter { it.first != 201 }.joinToString("\n") { "${it.first}: ${it.second}" }
                }
                val txIds = results.map { objectMapper.readTree(it.second).get("txId").asText() }.toSet()
                assert(txIds.size == 1) { "Round $round: replays should share one txId, got $txIds" }
            }
        } finally {
            pool.shutdownNow()
        }

        // Exactly one posting per key: no double-count and no lost posting.
        mockMvc.perform(
            get("/v1/accounts/$accountA/balance")
                .header("X-Tenant-Id", tenant)
        )
            .andExpect(status().isOk)
            .andExpect(jsonPath("$.postedBalanceMinor").value((-amount * rounds).toInt()))
            .andExpect(jsonPath("$.version").value(rounds))
    }

    private fun createAccount(name: String, type: AccountType): String {
        val request = CreateAccountRequest(name = name, type = type, currency = "EUR")
        val result = mockMvc.perform(
            post("/v1/accounts")
                .header("X-Tenant-Id", tenant)
                .contentType(MediaType.APPLICATION_JSON)
                .content(objectMapper.writeValueAsString(request))
        ).andExpect(status().isCreated).andReturn()
        return objectMapper.readTree(result.response.contentAsString).get("id").asText()
    }
}
