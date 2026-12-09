-- Split each account's running balance across several rows ("shards").
--
-- Every posting adds to its accounts' account_state rows and holds those row locks until
-- COMMIT has been flushed to disk, so a single row per account allows at most one posting
-- per WAL flush on that account. With N shards, postings on a hot account spread over N
-- rows, their commits overlap and share WAL flushes (group commit).
--
-- The balance is the SUM over an account's shards. Existing rows become shard 0, so no data
-- moves. Reads sum every shard present, so the shard count can change later without a
-- migration.
ALTER TABLE account_state ADD COLUMN shard SMALLINT NOT NULL DEFAULT 0;
ALTER TABLE account_state DROP CONSTRAINT account_state_pkey;
ALTER TABLE account_state ADD PRIMARY KEY (tenant_id, account_id, shard);
