package com.ledger.integration

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.ledger.api.dto.CreateAccountRequest
import com.ledger.domain.model.AccountType
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.serialization.StringDeserializer
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.beans.factory.annotation.Value
import org.springframework.http.MediaType
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.status
import java.time.Duration
import java.time.Instant
import java.util.Properties
import java.util.UUID

/**
 * End-to-end test of the inbound command path: produce a command to the command
 * topic and assert the same effects the HTTP write path would produce, plus the
 * terminal result published to the results topic.
 *
 * The command listener is enabled in the `test` profile (see application-test.yml).
 */
class CommandIngestIT : BaseIntegrationTest() {

    @Autowired lateinit var mockMvc: MockMvc
    @Autowired lateinit var objectMapper: ObjectMapper
    @Autowired lateinit var kafkaTemplate: KafkaTemplate<String, String>

    @Value("\${spring.kafka.bootstrap-servers}") lateinit var bootstrapServers: String
    @Value("\${ledger.kafka.topic.commands}") lateinit var commandsTopic: String
    @Value("\${ledger.kafka.topic.commands-results}") lateinit var resultsTopic: String
    @Value("\${ledger.kafka.topic.commands-dlq}") lateinit var dlqTopic: String

    private val tenant = "cmd-tenant-${UUID.randomUUID()}"
    private var accountA = ""
    private var accountB = ""

    @BeforeEach
    fun setup() {
        accountA = createAccount("Cmd Account A", AccountType.ASSET)
        accountB = createAccount("Cmd Account B", AccountType.LIABILITY)
    }

    @Test
    fun `post command creates a transaction and emits CREATED result`() {
        val commandId = UUID.randomUUID().toString()
        produceCommand(
            postTransactionEnvelope(commandId, idempotencyKey = UUID.randomUUID().toString(), amount = 250)
        )

        val result = awaitResult(commandId)
        assertNotNull(result, "expected a result for command $commandId")
        assertEquals("CREATED", result!!.get("status").asText())
        assertTrue(result.get("txId").asText().isNotBlank())

        // Result is only published after the DB transaction committed, so the
        // balance must already reflect the posting.
        assertBalance(accountA, -250)
        assertBalance(accountB, 250)
    }

    @Test
    fun `duplicate command is REPLAYED and does not double-post`() {
        val idempotencyKey = UUID.randomUUID().toString()

        val firstId = UUID.randomUUID().toString()
        produceCommand(postTransactionEnvelope(firstId, idempotencyKey, amount = 100))
        assertEquals("CREATED", awaitResult(firstId)!!.get("status").asText())

        val secondId = UUID.randomUUID().toString()
        produceCommand(postTransactionEnvelope(secondId, idempotencyKey, amount = 100))
        assertEquals("REPLAYED", awaitResult(secondId)!!.get("status").asText())

        // Only the first command posted; the replay changed nothing.
        assertBalance(accountA, -100)
    }

    @Test
    fun `unbalanced command is routed to DLQ and emits FAILED result`() {
        val commandId = UUID.randomUUID().toString()
        // debit 100 but credit 90 — fails the balance check inside the service.
        val payload = mapOf(
            "currency" to "EUR",
            "entries" to listOf(
                mapOf("accountId" to accountA, "direction" to "DEBIT", "amountMinor" to 100),
                mapOf("accountId" to accountB, "direction" to "CREDIT", "amountMinor" to 90)
            )
        )
        produceCommand(envelope(commandId, "PostTransaction", UUID.randomUUID().toString(), payload))

        val result = awaitResult(commandId)
        assertNotNull(result, "expected a FAILED result for command $commandId")
        assertEquals("FAILED", result!!.get("status").asText())

        // The poison command landed on the DLQ...
        assertTrue(dlqContains(commandId), "expected command $commandId on the DLQ")
        // ...and nothing was posted: the account state stays untouched.
        assertBalance(accountA, 0)
    }

    @Test
    fun `batch command returns per-item results`() {
        val commandId = UUID.randomUUID().toString()
        val goodItem = mapOf(
            "idempotencyKey" to UUID.randomUUID().toString(),
            "transaction" to transferPayload(amount = 10)
        )
        val badItem = mapOf(
            "idempotencyKey" to UUID.randomUUID().toString(),
            "transaction" to mapOf(
                "currency" to "EUR",
                "entries" to listOf(
                    mapOf("accountId" to accountA, "direction" to "DEBIT", "amountMinor" to 10),
                    mapOf("accountId" to accountB, "direction" to "CREDIT", "amountMinor" to 5)
                )
            )
        )
        // PostBatch carries no envelope idempotency key.
        produceCommand(
            envelope(commandId, "PostBatch", idempotencyKey = null, payload = mapOf("items" to listOf(goodItem, badItem)))
        )

        val result = awaitResult(commandId)
        assertNotNull(result, "expected a result for batch command $commandId")
        assertEquals("CREATED", result!!.get("status").asText())
        val items = result.get("batchResults")
        assertEquals(2, items.size())
        assertEquals("CREATED", items.get(0).get("status").asText())
        assertEquals("FAILED", items.get(1).get("status").asText())

        // Only the good item posted.
        assertBalance(accountA, -10)
    }

    // --- helpers -----------------------------------------------------------

    private fun transferPayload(amount: Long) = mapOf(
        "currency" to "EUR",
        "entries" to listOf(
            mapOf("accountId" to accountA, "direction" to "DEBIT", "amountMinor" to amount),
            mapOf("accountId" to accountB, "direction" to "CREDIT", "amountMinor" to amount)
        )
    )

    private fun postTransactionEnvelope(commandId: String, idempotencyKey: String, amount: Long): String =
        envelope(commandId, "PostTransaction", idempotencyKey, transferPayload(amount))

    private fun envelope(commandId: String, type: String, idempotencyKey: String?, payload: Map<String, Any?>): String {
        val env = mutableMapOf<String, Any?>(
            "schemaVersion" to 1,
            "commandId" to commandId,
            "commandType" to type,
            "tenantId" to tenant,
            "issuedAt" to Instant.now().toString(),
            "payload" to payload
        )
        if (idempotencyKey != null) env["idempotencyKey"] = idempotencyKey
        return objectMapper.writeValueAsString(env)
    }

    private fun produceCommand(envelopeJson: String) {
        // Key by tenant so all of a tenant's commands keep partition ordering.
        kafkaTemplate.send(commandsTopic, tenant, envelopeJson).get()
    }

    private fun awaitResult(commandId: String, timeout: Duration = Duration.ofSeconds(30)): JsonNode? =
        pollTopic(resultsTopic, timeout) { node -> node.get("commandId")?.asText() == commandId }

    private fun dlqContains(commandId: String, timeout: Duration = Duration.ofSeconds(15)): Boolean =
        pollTopic(dlqTopic, timeout) { node -> node.get("payload")?.asText()?.contains(commandId) == true } != null

    /** Drain [topic] from the beginning until [match] is satisfied or the timeout elapses. */
    private fun pollTopic(topic: String, timeout: Duration, match: (JsonNode) -> Boolean): JsonNode? {
        newConsumer(topic).use { consumer ->
            val deadline = System.currentTimeMillis() + timeout.toMillis()
            while (System.currentTimeMillis() < deadline) {
                val records = consumer.poll(Duration.ofMillis(500))
                for (record in records) {
                    val node = objectMapper.readTree(record.value())
                    if (match(node)) return node
                }
            }
        }
        return null
    }

    private fun newConsumer(topic: String): KafkaConsumer<String, String> {
        val props = Properties()
        props[ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG] = bootstrapServers
        props[ConsumerConfig.GROUP_ID_CONFIG] = "it-verifier-${UUID.randomUUID()}"
        props[ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG] = StringDeserializer::class.java
        props[ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG] = StringDeserializer::class.java
        props[ConsumerConfig.AUTO_OFFSET_RESET_CONFIG] = "earliest"
        val consumer = KafkaConsumer<String, String>(props)
        consumer.subscribe(listOf(topic))
        return consumer
    }

    private fun assertBalance(accountId: String, expectedMinor: Long) {
        mockMvc.perform(get("/v1/accounts/$accountId/balance").header("X-Tenant-Id", tenant))
            .andExpect(status().isOk)
            .andExpect(
                org.springframework.test.web.servlet.result.MockMvcResultMatchers
                    .jsonPath("$.postedBalanceMinor").value(expectedMinor)
            )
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
