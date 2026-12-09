package com.ledger.repository.postgres

import com.ledger.domain.model.AccountState
import org.springframework.beans.factory.annotation.Value
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.jdbc.core.RowMapper
import org.springframework.stereotype.Repository
import java.sql.ResultSet
import java.util.concurrent.ThreadLocalRandom

/**
 * Running balances, split across up to [shards] rows per account (see V2__shard_account_state.sql).
 *
 * A posting adds its delta to one shard; the balance is the sum of all shards. Spreading writes
 * over several rows lets postings on a hot account commit concurrently instead of queueing on
 * one row lock for a WAL flush each.
 */
@Repository
class AccountStateRepository(
    private val jdbc: JdbcTemplate,
    @Value("\${ledger.balance-shards:8}") private val shards: Int
) {

    init {
        require(shards in 1..Short.MAX_VALUE) { "ledger.balance-shards must be between 1 and ${Short.MAX_VALUE}" }
    }

    private val rowMapper = RowMapper { rs: ResultSet, _ ->
        AccountState(
            tenantId = rs.getString("tenant_id"),
            accountId = rs.getString("account_id"),
            postedBalanceMinor = rs.getLong("posted_balance_minor"),
            version = rs.getLong("version"),
            lastTxId = rs.getString("last_tx_id"),
            updatedAt = rs.getTimestamp("updated_at").toInstant()
        )
    }

    /**
     * The account's balance summed over all its shards, read in one statement so the shards are
     * a consistent snapshot. `version` is the total number of balance updates; `lastTxId` and
     * `updatedAt` come from the most recently updated shard.
     */
    fun findByAccountId(tenantId: String, accountId: String): AccountState? {
        return jdbc.query(
            """SELECT tenant_id, account_id,
                      SUM(posted_balance_minor) AS posted_balance_minor,
                      SUM(version) AS version,
                      (ARRAY_AGG(last_tx_id ORDER BY updated_at DESC, shard))[1] AS last_tx_id,
                      MAX(updated_at) AS updated_at
               FROM account_state
               WHERE tenant_id = ? AND account_id = ?
               GROUP BY tenant_id, account_id""",
            rowMapper, tenantId, accountId
        ).firstOrNull()
    }

    /** A random shard for the next update; callers use one shard per account per transaction. */
    fun pickShard(): Int = if (shards == 1) 0 else ThreadLocalRandom.current().nextInt(shards)

    fun updateBalance(tenantId: String, accountId: String, shard: Int, delta: Long, txId: String) {
        jdbc.update(
            """INSERT INTO account_state (tenant_id, account_id, shard, posted_balance_minor, version, last_tx_id, updated_at)
               VALUES (?, ?, ?, ?, 1, ?, now())
               ON CONFLICT (tenant_id, account_id, shard) DO UPDATE SET
                 posted_balance_minor = account_state.posted_balance_minor + EXCLUDED.posted_balance_minor,
                 version = account_state.version + 1,
                 last_tx_id = EXCLUDED.last_tx_id,
                 updated_at = now()""",
            tenantId, accountId, shard, delta, txId
        )
    }
}
