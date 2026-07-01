package com.ledger.ingest

/**
 * A command can never succeed no matter how many times it is retried: malformed
 * JSON, unknown command type/schema, failed validation, or a business rule
 * violation (unbalanced, account missing/closed, currency mismatch, ...).
 *
 * The consumer routes these straight to the DLQ without retrying.
 */
class PermanentCommandException(message: String, cause: Throwable? = null) :
    RuntimeException(message, cause)

/**
 * A command failed for a reason that may clear on its own: a DB outage, a
 * timeout, or an optimistic-lock conflict under contention.
 *
 * The consumer retries these with capped backoff before giving up to the DLQ.
 */
class RetryableCommandException(message: String, cause: Throwable? = null) :
    RuntimeException(message, cause)
