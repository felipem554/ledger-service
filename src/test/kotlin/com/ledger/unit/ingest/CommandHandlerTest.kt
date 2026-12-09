package com.ledger.unit.ingest

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.ledger.api.dto.BatchResponse
import com.ledger.api.dto.BatchResponseItem
import com.ledger.api.dto.BatchItemStatus
import com.ledger.api.dto.TransactionCreatedResponse
import com.ledger.api.exception.AccountBusyException
import com.ledger.api.exception.ConcurrencyConflictException
import com.ledger.api.exception.IdempotencyReplayException
import com.ledger.api.exception.UnbalancedTransactionException
import com.ledger.domain.model.TransactionStatus
import com.ledger.ingest.*
import com.ledger.service.BatchTransactionService
import com.ledger.service.TransactionWriteService
import jakarta.validation.Validation
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.mockito.kotlin.*
import java.time.Instant

class CommandHandlerTest {

    private lateinit var txService: TransactionWriteService
    private lateinit var batchService: BatchTransactionService
    private lateinit var handler: CommandHandler

    private val objectMapper = ObjectMapper().findAndRegisterModules()
    private val validator = Validation.buildDefaultValidatorFactory().validator

    private val tenantId = "t-unit"

    @BeforeEach
    fun setup() {
        txService = mock()
        batchService = mock()
        handler = CommandHandler(txService, batchService, objectMapper, validator)
    }

    private fun envelope(
        type: String,
        payload: Map<String, Any?>,
        idempotencyKey: String? = "idem-1"
    ): CommandEnvelope = CommandEnvelope(
        commandId = "cmd-1",
        commandType = type,
        tenantId = tenantId,
        idempotencyKey = idempotencyKey,
        issuedAt = Instant.now(),
        payload = objectMapper.valueToTree(payload) as JsonNode
    )

    private fun validTransferPayload() = mapOf(
        "currency" to "EUR",
        "entries" to listOf(
            mapOf("accountId" to "acc-1", "direction" to "DEBIT", "amountMinor" to 100),
            mapOf("accountId" to "acc-2", "direction" to "CREDIT", "amountMinor" to 100)
        )
    )

    @Test
    fun `PostTransaction success returns CREATED with txId`() {
        whenever(txService.postTransaction(any(), any(), any(), any()))
            .thenReturn(TransactionCreatedResponse("tx-1", tenantId, TransactionStatus.POSTED, Instant.now()))

        val result = handler.handle(envelope("PostTransaction", validTransferPayload()))

        assertEquals(CommandStatus.CREATED, result.status)
        assertEquals("tx-1", result.txId)
        // The handler must serialize the request before calling the service, so
        // the idempotency hash matches the HTTP path's canonical body.
        verify(txService).postTransaction(eq(tenantId), eq("idem-1"), any(), any())
    }

    @Test
    fun `PostTransaction idempotent replay returns REPLAYED`() {
        whenever(txService.postTransaction(any(), any(), any(), any()))
            .thenThrow(IdempotencyReplayException("tx-existing", 201, null))

        val result = handler.handle(envelope("PostTransaction", validTransferPayload()))

        assertEquals(CommandStatus.REPLAYED, result.status)
        assertEquals("tx-existing", result.txId)
    }

    @Test
    fun `business exception is classified as permanent`() {
        whenever(txService.postTransaction(any(), any(), any(), any()))
            .thenThrow(UnbalancedTransactionException(100, 50))

        assertThrows(PermanentCommandException::class.java) {
            handler.handle(envelope("PostTransaction", validTransferPayload()))
        }
    }

    @Test
    fun `concurrency conflict is classified as retryable`() {
        whenever(txService.postTransaction(any(), any(), any(), any()))
            .thenThrow(ConcurrencyConflictException("lock"))

        assertThrows(RetryableCommandException::class.java) {
            handler.handle(envelope("PostTransaction", validTransferPayload()))
        }
    }

    @Test
    fun `account busy is classified as retryable`() {
        whenever(txService.postTransaction(any(), any(), any(), any()))
            .thenThrow(AccountBusyException("busy"))

        assertThrows(RetryableCommandException::class.java) {
            handler.handle(envelope("PostTransaction", validTransferPayload()))
        }
    }

    @Test
    fun `missing idempotency key is a permanent failure`() {
        assertThrows(PermanentCommandException::class.java) {
            handler.handle(envelope("PostTransaction", validTransferPayload(), idempotencyKey = null))
        }
        verifyNoInteractions(txService)
    }

    @Test
    fun `payload failing bean validation is a permanent failure`() {
        // Only one entry — violates @Size(min = 2) on TransactionRequest.entries.
        val badPayload = mapOf(
            "currency" to "EUR",
            "entries" to listOf(mapOf("accountId" to "acc-1", "direction" to "DEBIT", "amountMinor" to 100))
        )

        assertThrows(PermanentCommandException::class.java) {
            handler.handle(envelope("PostTransaction", badPayload))
        }
        verifyNoInteractions(txService)
    }

    @Test
    fun `unknown command type is a permanent failure`() {
        assertThrows(PermanentCommandException::class.java) {
            handler.handle(envelope("DeleteEverything", validTransferPayload()))
        }
    }

    @Test
    fun `ReverseTransaction delegates to reverseTransaction`() {
        whenever(txService.reverseTransaction(eq(tenantId), eq("tx-orig"), eq("idem-1")))
            .thenReturn(TransactionCreatedResponse("tx-rev", tenantId, TransactionStatus.POSTED, Instant.now()))

        val result = handler.handle(envelope("ReverseTransaction", mapOf("txId" to "tx-orig")))

        assertEquals(CommandStatus.CREATED, result.status)
        assertEquals("tx-rev", result.txId)
    }

    @Test
    fun `PostBatch returns per-item results`() {
        whenever(batchService.postBatch(eq(tenantId), any())).thenReturn(
            BatchResponse(
                listOf(
                    BatchResponseItem("k1", BatchItemStatus.CREATED, "tx-a"),
                    BatchResponseItem("k2", BatchItemStatus.FAILED, error = null)
                )
            )
        )

        val payload = mapOf(
            "items" to listOf(
                mapOf("idempotencyKey" to "k1", "transaction" to validTransferPayload()),
                mapOf("idempotencyKey" to "k2", "transaction" to validTransferPayload())
            )
        )
        val result = handler.handle(envelope("PostBatch", payload, idempotencyKey = null))

        assertEquals(CommandStatus.CREATED, result.status)
        assertEquals(2, result.batchResults?.size)
        assertEquals(BatchItemStatus.CREATED, result.batchResults?.get(0)?.status)
        assertEquals(BatchItemStatus.FAILED, result.batchResults?.get(1)?.status)
    }
}
