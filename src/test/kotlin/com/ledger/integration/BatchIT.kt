package com.ledger.integration

import com.fasterxml.jackson.databind.ObjectMapper
import com.ledger.api.dto.*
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

class BatchIT : BaseIntegrationTest() {

    @Autowired lateinit var mockMvc: MockMvc
    @Autowired lateinit var objectMapper: ObjectMapper

    private val tenant = "test-tenant-batch-${UUID.randomUUID()}"
    private var accountA = ""
    private var accountB = ""

    @BeforeEach
    fun setup() {
        accountA = createAccount("Batch Account A", AccountType.ASSET)
        accountB = createAccount("Batch Account B", AccountType.LIABILITY)
    }

    @Test
    fun `should process batch of transactions`() {
        val items = (1..10).map {
            BatchTransactionItem(
                idempotencyKey = UUID.randomUUID().toString(),
                transaction = TransactionRequest(
                    currency = "EUR",
                    entries = listOf(
                        EntryInput(accountId = accountA, direction = Direction.DEBIT, amountMinor = 100),
                        EntryInput(accountId = accountB, direction = Direction.CREDIT, amountMinor = 100)
                    )
                )
            )
        }

        mockMvc.perform(
            post("/v1/transactions:batch")
                .header("X-Tenant-Id", tenant)
                .contentType(MediaType.APPLICATION_JSON)
                .content(objectMapper.writeValueAsString(BatchRequest(items)))
        )
            .andExpect(status().isOk)
            .andExpect(jsonPath("$.items.length()").value(10))
            .andExpect(jsonPath("$.items[0].status").value("CREATED"))
    }

    @Test
    fun `batch should handle idempotency replays`() {
        val key = UUID.randomUUID().toString()
        val item = BatchTransactionItem(
            idempotencyKey = key,
            transaction = TransactionRequest(
                currency = "EUR",
                entries = listOf(
                    EntryInput(accountId = accountA, direction = Direction.DEBIT, amountMinor = 50),
                    EntryInput(accountId = accountB, direction = Direction.CREDIT, amountMinor = 50)
                )
            )
        )

        mockMvc.perform(
            post("/v1/transactions:batch")
                .header("X-Tenant-Id", tenant)
                .contentType(MediaType.APPLICATION_JSON)
                .content(objectMapper.writeValueAsString(BatchRequest(listOf(item))))
        )
            .andExpect(status().isOk)
            .andExpect(jsonPath("$.items[0].status").value("CREATED"))

        mockMvc.perform(
            post("/v1/transactions:batch")
                .header("X-Tenant-Id", tenant)
                .contentType(MediaType.APPLICATION_JSON)
                .content(objectMapper.writeValueAsString(BatchRequest(listOf(item))))
        )
            .andExpect(status().isOk)
            .andExpect(jsonPath("$.items[0].status").value("REPLAYED"))
    }

    @Test
    fun `batch should accumulate balance correctly`() {
        val items = (1..50).map {
            BatchTransactionItem(
                idempotencyKey = UUID.randomUUID().toString(),
                transaction = TransactionRequest(
                    currency = "EUR",
                    entries = listOf(
                        EntryInput(accountId = accountA, direction = Direction.DEBIT, amountMinor = 10),
                        EntryInput(accountId = accountB, direction = Direction.CREDIT, amountMinor = 10)
                    )
                )
            )
        }

        mockMvc.perform(
            post("/v1/transactions:batch")
                .header("X-Tenant-Id", tenant)
                .contentType(MediaType.APPLICATION_JSON)
                .content(objectMapper.writeValueAsString(BatchRequest(items)))
        ).andExpect(status().isOk)

        mockMvc.perform(
            get("/v1/accounts/$accountA/balance")
                .header("X-Tenant-Id", tenant)
        )
            .andExpect(status().isOk)
            .andExpect(jsonPath("$.postedBalanceMinor").value(-500))
            .andExpect(jsonPath("$.version").value(50))
    }

    @Test
    fun `failed batch item rolls back without leaving partial state`() {
        val goodKey = UUID.randomUUID().toString()
        val badKey = UUID.randomUUID().toString()
        // external_ref is VARCHAR(255); an over-long value passes request validation
        // but fails on INSERT, mid-transaction, after the idempotency key is reserved.
        val tooLongRef = "x".repeat(300)

        val items = listOf(
            BatchTransactionItem(
                idempotencyKey = goodKey,
                transaction = TransactionRequest(
                    currency = "EUR",
                    entries = listOf(
                        EntryInput(accountA, Direction.DEBIT, 100),
                        EntryInput(accountB, Direction.CREDIT, 100)
                    )
                )
            ),
            BatchTransactionItem(
                idempotencyKey = badKey,
                transaction = TransactionRequest(
                    currency = "EUR",
                    externalRef = tooLongRef,
                    entries = listOf(
                        EntryInput(accountA, Direction.DEBIT, 100),
                        EntryInput(accountB, Direction.CREDIT, 100)
                    )
                )
            )
        )

        mockMvc.perform(
            post("/v1/transactions:batch")
                .header("X-Tenant-Id", tenant)
                .contentType(MediaType.APPLICATION_JSON)
                .content(objectMapper.writeValueAsString(BatchRequest(items)))
        )
            .andExpect(status().isOk)
            .andExpect(jsonPath("$.items[0].status").value("CREATED"))
            .andExpect(jsonPath("$.items[1].status").value("FAILED"))

        // The good item committed and reserved its idempotency key.
        mockMvc.perform(get("/v1/idempotency/$goodKey").header("X-Tenant-Id", tenant))
            .andExpect(status().isOk)

        // The failed item ran in its own transaction, which rolled back entirely:
        // its idempotency reservation must NOT survive. (Before the fix, postBatch's
        // self-invocation bypassed @Transactional and this key would leak as CREATED.)
        mockMvc.perform(get("/v1/idempotency/$badKey").header("X-Tenant-Id", tenant))
            .andExpect(status().isNotFound)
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
