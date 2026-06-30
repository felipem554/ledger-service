package com.ledger.api.controller

import com.ledger.api.dto.BatchRequest
import com.ledger.api.dto.BatchResponse
import com.ledger.service.BatchTransactionService
import jakarta.validation.Valid
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestHeader
import org.springframework.web.bind.annotation.RestController

/**
 * The batch endpoint path `/v1/transactions:batch` uses an AIP-style colon verb
 * attached directly to the collection (no path separator). A class-level
 * `@RequestMapping("/v1/transactions")` prefix combines method paths with a `/`,
 * which would yield `/v1/transactions/:batch` and never match a request to
 * `/v1/transactions:batch`. Mapping the full literal path on a dedicated
 * controller keeps the spec path intact.
 */
@RestController
class BatchTransactionController(private val batchService: BatchTransactionService) {

    @PostMapping("/v1/transactions:batch")
    fun batchPost(
        @RequestHeader("X-Tenant-Id") tenantId: String,
        @Valid @RequestBody request: BatchRequest
    ): ResponseEntity<BatchResponse> {
        return ResponseEntity.ok(batchService.postBatch(tenantId, request))
    }
}
