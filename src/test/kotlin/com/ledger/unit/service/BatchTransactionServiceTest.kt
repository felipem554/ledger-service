package com.ledger.unit.service

import com.fasterxml.jackson.databind.ObjectMapper
import com.ledger.api.dto.*
import com.ledger.api.exception.AccountNotFoundException
import com.ledger.api.exception.IdempotencyReplayException
import com.ledger.domain.model.Direction
import com.ledger.domain.model.TransactionStatus
import com.ledger.service.BatchTransactionService
import com.ledger.service.TransactionWriteService
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.mockito.kotlin.*
import java.time.Instant

class BatchTransactionServiceTest {

    private lateinit var txService: TransactionWriteService
    private lateinit var service: BatchTransactionService

    private val tenantId = "unit-tenant"

    @BeforeEach
    fun setup() {
        txService = mock()
        service = BatchTransactionService(txService, ObjectMapper().findAndRegisterModules())
    }

    private fun item(key: String) = BatchTransactionItem(
        idempotencyKey = key,
        transaction = TransactionRequest(
            currency = "EUR",
            entries = listOf(
                EntryInput("acc-1", Direction.DEBIT, 100),
                EntryInput("acc-2", Direction.CREDIT, 100)
            )
        )
    )

    private fun posted(txId: String) =
        TransactionCreatedResponse(txId, tenantId, TransactionStatus.POSTED, Instant.now())

    @Test
    fun `delegates each item to a proxied postTransaction call`() {
        whenever(txService.postTransaction(any(), any(), any(), any())).thenReturn(posted("tx-1"))

        val result = service.postBatch(tenantId, BatchRequest(listOf(item("k1"))))

        assert(result.items.size == 1)
        assert(result.items[0].status == BatchItemStatus.CREATED)
        assert(result.items[0].txId == "tx-1")
        // Crucially, the orchestrator calls postTransaction on a *different* bean
        // so the @Transactional proxy applies per item.
        verify(txService).postTransaction(eq(tenantId), eq("k1"), any(), any())
    }

    @Test
    fun `returns REPLAYED for idempotent replay`() {
        whenever(txService.postTransaction(any(), any(), any(), any()))
            .thenThrow(IdempotencyReplayException("tx-existing", 201, null))

        val result = service.postBatch(tenantId, BatchRequest(listOf(item("dup"))))

        assert(result.items[0].status == BatchItemStatus.REPLAYED)
        assert(result.items[0].txId == "tx-existing")
    }

    @Test
    fun `a failed item is reported FAILED without stopping the rest`() {
        whenever(txService.postTransaction(eq(tenantId), eq("bad"), any(), any()))
            .thenThrow(AccountNotFoundException("nope"))
        whenever(txService.postTransaction(eq(tenantId), eq("good"), any(), any()))
            .thenReturn(posted("tx-2"))

        val result = service.postBatch(tenantId, BatchRequest(listOf(item("bad"), item("good"))))

        assert(result.items[0].status == BatchItemStatus.FAILED)
        assert(result.items[0].error != null)
        assert(result.items[1].status == BatchItemStatus.CREATED)
        assert(result.items[1].txId == "tx-2")
    }
}
