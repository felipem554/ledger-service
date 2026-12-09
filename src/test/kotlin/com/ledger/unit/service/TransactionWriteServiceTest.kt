package com.ledger.unit.service

import com.ledger.api.dto.EntryInput
import com.ledger.api.dto.TransactionCreatedResponse
import com.ledger.api.dto.TransactionRequest
import com.ledger.api.exception.IdempotencyReplayException
import com.ledger.domain.model.Direction
import com.ledger.domain.model.TransactionStatus
import com.ledger.observability.LedgerMetrics
import com.ledger.repository.postgres.TransactionRepository
import com.ledger.service.AccountWriteGate
import com.ledger.service.IdempotencyService
import com.ledger.service.TransactionService
import com.ledger.service.TransactionWriteService
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.mockito.kotlin.*
import java.time.Instant

class TransactionWriteServiceTest {

    private lateinit var txService: TransactionService
    private lateinit var idempotencyService: IdempotencyService
    private lateinit var txRepo: TransactionRepository
    private lateinit var registry: SimpleMeterRegistry
    private lateinit var service: TransactionWriteService

    private val tenant = "t1"
    private val request = TransactionRequest(
        currency = "EUR",
        entries = listOf(EntryInput("acc-1", Direction.DEBIT, 100), EntryInput("acc-2", Direction.CREDIT, 100))
    )

    @BeforeEach
    fun setup() {
        txService = mock()
        idempotencyService = mock()
        txRepo = mock()
        registry = SimpleMeterRegistry()
        val metrics = LedgerMetrics(registry)
        val gate = AccountWriteGate(true, 1, 1024, 1_000, metrics)
        service = TransactionWriteService(txService, idempotencyService, txRepo, gate, metrics)
    }

    @Test
    fun `replay of a completed key returns before the gate and the transaction`() {
        whenever(idempotencyService.checkExisting(any(), any(), any()))
            .thenThrow(IdempotencyReplayException("tx-1", 201, null))

        assertThrows<IdempotencyReplayException> { service.postTransaction(tenant, "k1", request, "{}") }

        verifyNoInteractions(txService)
        assert(registry.find("ledger_write_gate_wait_seconds").timer()!!.count() == 0L)
        assert(registry.find("ledger_idempotency_hits_total").counter()!!.count() == 1.0)
    }

    @Test
    fun `new key goes through the gate to the transactional service`() {
        val created = TransactionCreatedResponse("tx-2", tenant, TransactionStatus.POSTED, Instant.now())
        whenever(txService.postTransaction(tenant, "k2", request, "{}")).thenReturn(created)

        assert(service.postTransaction(tenant, "k2", request, "{}") == created)

        assert(registry.find("ledger_write_gate_wait_seconds").timer()!!.count() == 1L)
    }

    @Test
    fun `reversal of an unknown transaction still reaches the service for the 404`() {
        whenever(txRepo.findById(tenant, "missing")).thenReturn(null)
        whenever(txService.reverseTransaction(tenant, "missing", "k3"))
            .thenReturn(TransactionCreatedResponse("tx-r", tenant, TransactionStatus.POSTED, Instant.now()))

        service.reverseTransaction(tenant, "missing", "k3")

        verify(txService).reverseTransaction(tenant, "missing", "k3")
    }
}
