use crate::config::AppConfig;
use anyhow::Result;
use sqlx::{PgPool, Row, postgres::PgPoolOptions};
use tracing::{error, info, warn};

pub type DbPool = PgPool;

// Schema version management
const SCHEMA_VERSION: i32 = 3;

/// Address timeouts (docs/ADDRESS_TIMEOUTS.md). kachat-admin creates the same table.
pub const ADDRESS_TIMEOUTS_TABLE: &str = "CREATE TABLE IF NOT EXISTS kachat_address_timeouts (\
     address TEXT PRIMARY KEY, note TEXT NOT NULL DEFAULT '', started_at BIGINT NOT NULL, \
     expires_at BIGINT NOT NULL, purged BIGINT NOT NULL DEFAULT 0)";

/// Every address nothing is stored from right now: the blocklist and the timeouts not yet over.
pub const BLOCKED_ADDRESSES_SQL: &str = "SELECT address FROM kachat_address_blocklist UNION \
     SELECT address FROM kachat_address_timeouts \
     WHERE expires_at > (extract(epoch FROM clock_timestamp()) * 1000)::BIGINT";

/// kachat-transaction-processor Database Client
/// Similar to KaspaDbClient in Simply Kaspa Indexer
pub struct KDbClient {
    pool: DbPool,
    /// The NOTIFY channel the trigger fires on: the listener's `--channel`.
    channel: String,
}

impl KDbClient {
    pub fn new(pool: DbPool) -> Self {
        Self { pool, channel: "transaction_channel".to_string() }
    }

    /// The trigger notifies `channel` (the `--channel` the listener LISTENs on).
    pub fn with_channel(mut self, channel: &str) -> Self {
        self.channel = channel.to_string();
        self
    }

    pub fn pool(&self) -> &DbPool {
        &self.pool
    }

    /// Verify that transactions table exists (required for trigger)
    /// Loops with warning and 10-second wait if not found
    async fn verify_transactions_table_exists(&self) -> Result<()> {
        loop {
            let table_exists = sqlx::query(
                "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_name = 'transactions')"
            )
            .fetch_one(&self.pool)
            .await?
            .get::<bool, _>(0);

            if table_exists {
                info!(
                    "✓ Transactions table found - proceeding with kachat-transaction-processor schema setup"
                );
                return Ok(());
            } else {
                warn!(
                    "⚠️  Transactions table not found - kachat-transaction-processor requires the main Kaspa indexer to be running first"
                );
                warn!("   Waiting 10 seconds before checking again...");
                tokio::time::sleep(tokio::time::Duration::from_secs(10)).await;
            }
        }
    }

    /// Drop existing schema (equivalent to KaspaDbClient::drop_schema)
    pub async fn drop_schema(&self) -> Result<()> {
        info!("Dropping existing schema");
        execute_ddl(SCHEMA_DOWN_SQL, &self.pool).await?;
        info!("Schema dropped successfully");
        Ok(())
    }

    /// Set or verify network type in k_vars table
    pub async fn set_and_verify_network(&self, network: &str) -> Result<()> {
        info!("Setting and verifying network type: {}", network);

        // Check if network is already set in k_vars
        let existing_network = sqlx::query("SELECT value FROM k_vars WHERE key = 'network'")
            .fetch_optional(&self.pool)
            .await?;

        match existing_network {
            Some(row) => {
                let stored_network: String = row.get("value");
                if stored_network != network {
                    return Err(anyhow::anyhow!(
                        "Network mismatch! Database is configured for '{}' but kachat-transaction-processor is set to '{}'. \
                        This could lead to data corruption. Please use the correct network parameter or initialize a new database.",
                        stored_network,
                        network
                    ));
                } else {
                    info!("✓ Network type verified: {}", network);
                }
            }
            None => {
                // Insert network type for the first time
                info!("Setting network type in database: {}", network);
                sqlx::query("INSERT INTO k_vars (key, value) VALUES ('network', $1)")
                    .bind(network)
                    .execute(&self.pool)
                    .await?;
                info!("✓ Network type set to: {}", network);
            }
        }

        Ok(())
    }

    /// Create or upgrade schema (equivalent to KaspaDbClient::create_schema)
    pub async fn create_schema(&self, upgrade_db: bool) -> Result<()> {
        info!("Starting schema creation/upgrade process");

        // Verify transactions table exists (required for trigger)
        self.verify_transactions_table_exists().await?;

        // Check current schema version
        let current_version = get_schema_version(&self.pool).await?;

        match current_version {
            Some(version) => {
                info!("Found existing schema version: {}", version);

                if version < SCHEMA_VERSION {
                    if upgrade_db {
                        warn!("Upgrading schema from v{} to v{}", version, SCHEMA_VERSION);

                        // Perform sequential upgrades
                        let mut current_version = version;

                        // v0 -> v1: Add all indexes, constraints, and extensions
                        if current_version == 0 {
                            info!("Applying migration v0 -> v1 (indexes, constraints, extensions)");
                            execute_ddl(MIGRATION_V0_TO_V1_SQL, &self.pool).await?;
                            current_version = 1;
                            info!("Migration v0 -> v1 completed successfully");
                        }

                        // v1 -> v2: Add hashtags table and indexes
                        if current_version == 1 {
                            info!("Applying migration v1 -> v2 (hashtags support)");
                            execute_ddl(MIGRATION_V1_TO_V2_SQL, &self.pool).await?;
                            current_version = 2;
                            info!("Migration v1 -> v2 completed successfully");
                        }

                        // v2 -> v3: one person per x-only key (profiles/follows/blocks; IDX-031/032)
                        if current_version == 2 {
                            info!("Applying migration v2 -> v3 (x-only identity for profiles, follows, blocks)");
                            execute_ddl(MIGRATION_V2_TO_V3_SQL, &self.pool).await?;
                            current_version = 3;
                            info!("Migration v2 -> v3 completed successfully");
                        }

                        info!(
                            "Schema upgrade completed successfully (final version: {})",
                            current_version
                        );
                    } else {
                        return Err(anyhow::anyhow!(
                            "Found outdated schema v{}. Set flag '--upgrade-db' to upgrade",
                            version
                        ));
                    }
                } else if version > SCHEMA_VERSION {
                    return Err(anyhow::anyhow!(
                        "Found newer & unsupported schema version {}. Current supported version is {}",
                        version,
                        SCHEMA_VERSION
                    ));
                } else {
                    info!("Schema version {} is up to date", version);
                }
            }
            None => {
                info!(
                    "No existing schema found, creating fresh schema v{}",
                    SCHEMA_VERSION
                );
                execute_ddl(SCHEMA_UP_SQL, &self.pool).await?;

                info!("Fresh schema creation completed successfully");
            }
        }

        // Step 1b: idempotently ensure the KaChat broadcast table exists (fork addition).
        self.create_broadcast_schema().await?;

        // Step 1c: idempotently ensure the KaPosts personal-mode block/mute denylist exists.
        self.create_denylist_schema().await?;
        self.create_address_blocklist_schema().await?;
        self.create_address_timeouts_schema().await?;
        self.create_word_filter_schema().await?;

        // Step 1c': safe nickname decode + one-off cleanup of undecodable nicknames (IDX-005).
        self.create_safe_nickname_decode().await?;

        // Step 1c'': decoded search text columns + backfill + trigram indexes (IDX-022).
        self.create_search_text_columns().await?;

        // Step 1d: idempotently ensure the post-translation cache table exists (fork addition).
        self.create_translations_schema().await?;

        // Step 1e: idempotently ensure the edit support (fork addition, §5.7) exists — the
        // `edited_at` column on k_contents and the k_edits audit table.
        self.create_edits_schema().await?;

        // Step 1f: idempotently ensure the delete audit table (fork addition, §5.8) exists.
        self.create_deletes_schema().await?;

        // Step 1g: idempotently ensure the poll tables (fork addition, §5.9) exist.
        self.create_polls_schema().await?;

        // Step 1h: idempotently ensure the scheduled-posts table (fork addition, §5.10) exists.
        self.create_scheduled_posts_schema().await?;

        // Step 1i: idempotently ensure the tips table (fork addition, §5.11) exists.
        self.create_tips_schema().await?;

        // Step 1j: the K broadcast signature ledger (kachat-audits IDX-031).
        self.create_broadcast_signature_ledger().await?;

        // Step 1k: recovered transactions (kachat-audits IDX-036) and the newest follow/block
        // action per pair (IDX-035), both for reindex.rs.
        self.create_recovery_schema().await?;

        // Step 1l: transactions parked for a later retry (tx_retry.rs), and one profile per key.
        self.create_retry_schema().await?;
        self.dedupe_profiles().await?;

        // Step 2: idempotently (re)assert the notification function + trigger on EVERY startup,
        // regardless of fresh/upgrade/up-to-date branch and regardless of `upgrade_db`.
        // This self-heals a trigger dropped by a simply-kaspa-indexer schema migration
        // (e.g. the v10 -> v20 denormalization recreates the `transactions` table).
        self.create_notification_system().await?;

        // Verify schema setup
        verify_schema_setup(&self.pool).await?;

        info!("Schema creation/upgrade process completed");
        Ok(())
    }

    /// kachat-audits IDX-031: every K `broadcast` (profile) signature ever accepted, with the
    /// transaction that carried it. A profile update DELETES the person's previous k_broadcasts
    /// row, so that table can't refuse a replay of an older broadcast under a fresh txid (same or
    /// flipped parity byte - the signature is x-only either way); this ledger can, and the
    /// processor checks it before replacing a profile. Backfilled from the live rows on every
    /// start (idempotent); a broadcast already replaced before the ledger existed can still be
    /// replayed once, after which its signature is here too. Its primary-key index is named
    /// `..._pkey`, clear of the schema verifier's `idx_k_%` pattern.
    async fn create_broadcast_signature_ledger(&self) -> Result<()> {
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS kachat_broadcast_signatures (
                sender_signature BYTEA PRIMARY KEY,
                transaction_id BYTEA NOT NULL
            )
            "#,
        )
        .execute(&self.pool)
        .await?;
        sqlx::query(
            "INSERT INTO kachat_broadcast_signatures (sender_signature, transaction_id) \
             SELECT sender_signature, transaction_id FROM k_broadcasts \
             ON CONFLICT (sender_signature) DO NOTHING",
        )
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// kachat-audits IDX-036 / IDX-035. `kachat_recovered_transactions` holds what a reindex
    /// recovers from the node's blocks: the ingester's `transactions` table is pruned hourly by
    /// block time, so an old recovered row would be gone before a worker read it. Workers read
    /// from here when `transactions` has no row; the processor prunes it by `inserted_at`.
    /// `kachat_relation_last` is the newest follow/unfollow (kind follow) or block/unblock (kind
    /// block) seen per sender and x-only target, so a replayed older action never undoes a newer
    /// one: last write by block time wins, whatever order transactions are processed in.
    /// IDX-038: `consumed_at` marks a recovered row a worker has processed; at start every row
    /// without it is queued again, and the prune only drops consumed rows (or very old ones).
    /// IDX-039: `kachat_delete_tombstones` holds every signed delete by (post id, signer), written
    /// whether or not the post is indexed yet, so a post and its delete can be processed in either
    /// order: a post whose own author left a tombstone for it is never kept. Keyed by the signer,
    /// a forged delete only ever matches the forger's own posts.
    async fn create_recovery_schema(&self) -> Result<()> {
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS kachat_recovered_transactions (
                transaction_id BYTEA PRIMARY KEY,
                payload BYTEA,
                block_time BIGINT,
                block_hash BYTEA,
                inserted_at BIGINT NOT NULL
            )
            "#,
        )
        .execute(&self.pool)
        .await?;
        add_column_if_missing(&self.pool, "kachat_recovered_transactions", "consumed_at", "BIGINT").await?;
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS kachat_delete_tombstones (
                post_id BYTEA NOT NULL,
                sender_pubkey BYTEA NOT NULL,
                transaction_id BYTEA NOT NULL,
                block_time BIGINT NOT NULL,
                PRIMARY KEY (post_id, sender_pubkey)
            )
            "#,
        )
        .execute(&self.pool)
        .await?;
        create_index_if_missing(
            &self.pool,
            "CREATE INDEX IF NOT EXISTS kachat_delete_tombstones_tx ON kachat_delete_tombstones(transaction_id)",
        )
        .await?;
        // Deletes applied before the tombstones existed.
        sqlx::query(
            "INSERT INTO kachat_delete_tombstones (post_id, sender_pubkey, transaction_id, block_time) \
             SELECT post_id, sender_pubkey, transaction_id, block_time FROM k_deletes \
             ON CONFLICT DO NOTHING",
        )
        .execute(&self.pool)
        .await?;
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS kachat_relation_last (
                kind TEXT NOT NULL,
                sender_pubkey BYTEA NOT NULL,
                target_xonly BYTEA NOT NULL,
                action TEXT NOT NULL,
                block_time BIGINT NOT NULL,
                PRIMARY KEY (kind, sender_pubkey, target_xonly)
            )
            "#,
        )
        .execute(&self.pool)
        .await?;
        // One vote per key per post (the x-only key, so the 02 and 03 forms of one key are the
        // same voter). Only the signature was unique, so one key could like a post any number
        // of times. Duplicates from before keep the newest.
        // NOTE: not `idx_k_%` (where `_` matches any character), which the schema verifier
        // counts. The first build named it idx_kachat_votes_one_per_sender, and the processor
        // refused to start: rename that one.
        sqlx::query("ALTER INDEX IF EXISTS idx_kachat_votes_one_per_sender RENAME TO kachat_votes_one_per_sender")
            .execute(&self.pool)
            .await?;
        let has_one_vote_index: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM pg_indexes WHERE indexname = 'kachat_votes_one_per_sender')",
        )
        .fetch_one(&self.pool)
        .await?;
        if !has_one_vote_index {
            let removed = sqlx::query(
                "WITH dup AS ( \
                    DELETE FROM k_votes a USING k_votes b \
                    WHERE a.post_id = b.post_id \
                      AND substring(a.sender_pubkey from octet_length(a.sender_pubkey) - 31) \
                        = substring(b.sender_pubkey from octet_length(b.sender_pubkey) - 31) \
                      AND (a.block_time, a.id) < (b.block_time, b.id) \
                    RETURNING a.transaction_id) \
                 DELETE FROM k_mentions WHERE content_type = 'vote' \
                   AND content_id IN (SELECT transaction_id FROM dup)",
            )
            .execute(&self.pool)
            .await?;
            sqlx::query(
                "CREATE UNIQUE INDEX IF NOT EXISTS kachat_votes_one_per_sender ON k_votes \
                 (post_id, substring(sender_pubkey from octet_length(sender_pubkey) - 31))",
            )
            .execute(&self.pool)
            .await?;
            info!("One vote per key per post: index created, {} duplicate vote mention(s) removed", removed.rows_affected());
        }
        // Moderation tombstones: every transaction whose post or room message the operator
        // removed (the admin API writes a row as it deletes). The processor never stores one of
        // these again, and a reindex treats it as done, so a restart's catch-up or a reindex
        // does not bring removed content back.
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS kachat_removed_txs (\
                transaction_id BYTEA PRIMARY KEY, \
                removed_at BIGINT NOT NULL DEFAULT 0)",
        )
        .execute(&self.pool)
        .await?;
        // Every KaPosts signature, with the tx that first carried it. A K action signs only its
        // text, so the same signed action copied into a later tx would apply again: an old block
        // after an unblock, an old unblock after a block, a vote counted twice.
        let had_used_signatures: bool =
            sqlx::query_scalar("SELECT to_regclass('kachat_used_signatures') IS NOT NULL")
                .fetch_one(&self.pool)
                .await?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS kachat_used_signatures (\
                sender_signature BYTEA PRIMARY KEY, \
                transaction_id BYTEA NOT NULL)",
        )
        .execute(&self.pool)
        .await?;
        if !had_used_signatures {
            // Seed it with every signature still on record, so those can't be replayed either.
            // Actions whose rows are gone (an undone block or follow) can't be recovered.
            for table in [
                "k_contents", "k_votes", "k_blocks", "k_follows", "k_broadcasts", "k_edits",
                "k_poll_votes", "k_tips",
            ] {
                let exists: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
                    .bind(table)
                    .fetch_one(&self.pool)
                    .await?;
                if exists {
                    sqlx::query(&format!(
                        "INSERT INTO kachat_used_signatures (sender_signature, transaction_id) \
                         SELECT sender_signature, transaction_id FROM {table} \
                         ON CONFLICT (sender_signature) DO NOTHING"
                    ))
                    .execute(&self.pool)
                    .await?;
                }
            }
        }
        Ok(())
    }

    /// The K-network signature ledger (see `notify_function_body`): every signature of a `k:1:`
    /// action KaChat would also verify, with the earliest block time it was seen at. The
    /// trigger fills it as the ingester inserts; at start the last hour still in `transactions`
    /// (read by its block-time index) is added, for what came while the trigger was older, and
    /// a reindex walk adds what the node still holds (reindex.rs). Signatures older than all of
    /// that were never seen and are not here. The primary key is `..._pkey`, clear of the schema
    /// verifier's `idx_k_%` pattern.
    async fn create_k_signature_ledger(&self) -> Result<()> {
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS kachat_k_signatures (\
                sender_signature BYTEA PRIMARY KEY, \
                block_time BIGINT NOT NULL)",
        )
        .execute(&self.pool)
        .await?;
        sqlx::query(K_SIG_FUNCTION).execute(&self.pool).await?;
        let since = chrono::Utc::now().timestamp_millis() - 3_600_000;
        let added = sqlx::query(
            "INSERT INTO kachat_k_signatures (sender_signature, block_time) \
             SELECT sig, MIN(block_time) FROM ( \
                 SELECT kachat_k_sig(t.payload) AS sig, t.block_time FROM transactions t \
                 WHERE t.block_time > $1 AND substring(t.payload FROM 1 FOR 4) = 'k:1:'::bytea) k \
             WHERE sig IS NOT NULL GROUP BY sig \
             ON CONFLICT (sender_signature) DO UPDATE \
                 SET block_time = LEAST(kachat_k_signatures.block_time, EXCLUDED.block_time) \
                 WHERE EXCLUDED.block_time < kachat_k_signatures.block_time",
        )
        .bind(since)
        .execute(&self.pool)
        .await?
        .rows_affected();
        if added > 0 {
            info!("K-network signatures: {} from the last hour recorded", added);
        }
        Ok(())
    }

    /// Transactions parked for a later try (tx_retry.rs): one whose processing failed on the
    /// database (a deadlock, a dropped connection, a pool timeout), and a vote, edit, poll vote
    /// or tip that came before its target was indexed. Payload, block time and hash are kept, so
    /// a retry does not depend on the ingester's one-hour retention. Index names are clear of the
    /// verifier's `idx_k_%` pattern.
    async fn create_retry_schema(&self) -> Result<()> {
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS kachat_tx_retry (
                transaction_id BYTEA PRIMARY KEY,
                payload BYTEA NOT NULL,
                block_time BIGINT,
                block_hash BYTEA,
                recovered BOOLEAN NOT NULL DEFAULT false,
                quiet BOOLEAN NOT NULL DEFAULT false,
                reason TEXT NOT NULL,
                target_id BYTEA,
                first_seen BIGINT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                next_at BIGINT NOT NULL,
                last_error TEXT
            )
            "#,
        )
        .execute(&self.pool)
        .await?;
        create_index_if_missing(&self.pool, "CREATE INDEX IF NOT EXISTS tx_retry_next_at ON kachat_tx_retry(next_at)").await?;
        create_index_if_missing(
            &self.pool,
            "CREATE INDEX IF NOT EXISTS tx_retry_target ON kachat_tx_retry(target_id) WHERE target_id IS NOT NULL",
        )
        .await?;
        Ok(())
    }

    /// One profile row per x-only key. Two updates by one key on different workers could both
    /// insert (k_protocol.rs now takes a per-key lock); the rows that left are cleaned up once:
    /// the newest by block time (then id) is kept. `k_broadcasts` holds one row per person, a
    /// small table, and a `k_vars` key makes later starts skip it.
    async fn dedupe_profiles(&self) -> Result<()> {
        let done: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM k_vars WHERE key = 'profiles_deduped')")
            .fetch_one(&self.pool)
            .await?;
        if done {
            return Ok(());
        }
        let removed = sqlx::query(
            "DELETE FROM k_broadcasts a USING k_broadcasts b \
             WHERE substring(a.sender_pubkey from 2) = substring(b.sender_pubkey from 2) \
               AND (a.block_time, a.id) < (b.block_time, b.id)",
        )
        .execute(&self.pool)
        .await?
        .rows_affected();
        sqlx::query("INSERT INTO k_vars (key, value) VALUES ('profiles_deduped', '1') ON CONFLICT (key) DO NOTHING")
            .execute(&self.pool)
            .await?;
        if removed > 0 {
            info!("Profiles: removed {} older duplicate row(s) of one key", removed);
        }
        Ok(())
    }

    /// Create the KaChat broadcast table (fork addition). Durable store for `ciph_msg:1:bcast:`
    /// channel messages; separate from the K `broadcast` action's `k_broadcasts` table.
    async fn create_broadcast_schema(&self) -> Result<()> {
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS kachat_broadcasts (
                id BIGSERIAL PRIMARY KEY,
                transaction_id BYTEA UNIQUE NOT NULL,
                block_time BIGINT NOT NULL,
                channel VARCHAR(36) NOT NULL,
                sender_address TEXT NOT NULL,
                content TEXT NOT NULL
            )
            "#,
        )
        .execute(&self.pool)
        .await?;
        // Drop the earlier index name that collided with the schema verifier's `idx_k_%`
        // pattern (self-heals any DB created by a pre-fix build).
        sqlx::query("DROP INDEX IF EXISTS idx_kachat_broadcasts_channel_time")
            .execute(&self.pool)
            .await?;
        // NOTE: index name must NOT match the schema verifier's `idx_k_%` pattern (where `_`
        // is a SQL single-char wildcard), so it is not miscounted as a K protocol index.
        create_index_if_missing(
            &self.pool,
            "CREATE INDEX IF NOT EXISTS idx_bcast_channel_time \
             ON kachat_broadcasts(channel, block_time DESC, id DESC)",
        )
        .await?;
        // A reaction's or edit's target (ROOM_MESSAGE_DELETES.md), so a delete finds what hangs
        // off its message by index: it scanned the whole room, and rooms are kept for good.
        add_column_if_missing(&self.pool, "kachat_broadcasts", "target_tx", "BYTEA").await?;
        create_index_if_missing(
            &self.pool,
            "CREATE INDEX IF NOT EXISTS idx_bcast_target ON kachat_broadcasts(target_tx) WHERE target_tx IS NOT NULL",
        )
        .await?;
        // Rows stored before the column, once.
        let filled: bool =
            sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM k_vars WHERE key = 'room_targets_filled')")
                .fetch_one(&self.pool)
                .await
                .unwrap_or(true);
        if !filled {
            let n = sqlx::query(
                "UPDATE kachat_broadcasts SET target_tx = decode(lower(content::jsonb->>'targetTxId'), 'hex') \
                 WHERE target_tx IS NULL AND CASE WHEN pg_input_is_valid(content, 'jsonb') \
                     THEN content::jsonb->>'type' IN ('reaction', 'edit') \
                          AND coalesce(content::jsonb->>'targetTxId', '') ~ '^[0-9a-fA-F]{64}$' \
                     ELSE false END",
            )
            .execute(&self.pool)
            .await?
            .rows_affected();
            sqlx::query("INSERT INTO k_vars (key, value) VALUES ('room_targets_filled', '1') ON CONFLICT (key) DO NOTHING")
                .execute(&self.pool)
                .await?;
            info!("Room reactions and edits: filled in the target of {} stored row(s)", n);
        }
        // ROOM_MESSAGE_DELETES.md: every sender delete seen (`{"type":"delete","targetTxId":…}`),
        // so one that arrives before its target still removes it. `applied` = the target, from
        // the same sender in the same room, was found and removed.
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS kachat_room_deletes (
                transaction_id BYTEA PRIMARY KEY,
                target_tx BYTEA NOT NULL,
                channel VARCHAR(36) NOT NULL,
                sender_address TEXT NOT NULL,
                block_time BIGINT NOT NULL,
                applied BOOLEAN NOT NULL DEFAULT false
            )
            "#,
        )
        .execute(&self.pool)
        .await?;
        create_index_if_missing(
            &self.pool,
            "CREATE INDEX IF NOT EXISTS idx_room_deletes_target ON kachat_room_deletes(target_tx)",
        )
        .await?;
        // kachat-audits IDX-020: broadcasts whose sender could not be resolved yet (node down,
        // tx not accepted yet), retried by bcast_pending.rs. Carries the payload and block hash
        // so a retry does not depend on the 1 h `transactions` retention. Times in ms.
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS kachat_bcast_pending (
                transaction_id BYTEA PRIMARY KEY,
                payload BYTEA NOT NULL,
                block_hash BYTEA NOT NULL,
                block_time BIGINT NOT NULL,
                first_seen BIGINT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                next_at BIGINT NOT NULL
            )
            "#,
        )
        .execute(&self.pool)
        .await?;
        create_index_if_missing(
            &self.pool,
            "CREATE INDEX IF NOT EXISTS bcast_pending_next_at ON kachat_bcast_pending(next_at)",
        )
        .await?;
        Ok(())
    }

    /// Post-translation cache (fork addition). A KaPost is immutable, so a translation of
    /// (transaction_id, target_lang) is correct permanently — no TTL, no invalidation. Only the
    /// server's own verified copy of a post is ever cached here (see the /translate handler); text
    /// supplied in a request is never written under a txid. `post_id` is BYTEA to match
    /// `k_contents.transaction_id`.
    async fn create_translations_schema(&self) -> Result<()> {
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS post_translations (
                post_id BYTEA NOT NULL,
                target_lang TEXT NOT NULL,
                source_lang TEXT NOT NULL,
                text TEXT NOT NULL,
                created_at BIGINT NOT NULL,
                PRIMARY KEY (post_id, target_lang)
            )
            "#,
        )
        .execute(&self.pool)
        .await?;
        // The hash of the text a translation was made from, so an edited post is translated
        // again (KAPOSTS_AUDIT_SERVER_SIDE.md §4). Rows from before it are NULL.
        add_column_if_missing(&self.pool, "post_translations", "source_hash", "BYTEA").await?;
        Ok(())
    }

    /// Edit support (fork addition, §5.7). A post/reply/quote can be edited by its author within
    /// 2h of posting; the chain keeps every version but the indexer's interpretation is the latest
    /// accepted edit. We apply edits in place: `k_contents.base64_encoded_message` is overwritten
    /// and `edited_at` (edit's chain time, ms) is stamped, so ALL read paths (feeds, replies,
    /// threads, search, and quote embeds) serve the edited text with no query changes. `k_edits`
    /// keeps an audit row per accepted edit and dedupes re-processing via a UNIQUE signature.
    /// Index name is intentionally NOT `idx_k_%` so the schema verifier's K-index count is unaffected.
    async fn create_edits_schema(&self) -> Result<()> {
        add_column_if_missing(&self.pool, "k_contents", "edited_at", "BIGINT").await?;
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS k_edits (
                id BIGSERIAL PRIMARY KEY,
                transaction_id BYTEA UNIQUE NOT NULL,
                block_time BIGINT NOT NULL,
                sender_pubkey BYTEA NOT NULL,
                sender_signature BYTEA UNIQUE NOT NULL,
                post_id BYTEA NOT NULL,
                base64_encoded_message TEXT NOT NULL
            )
            "#,
        )
        .execute(&self.pool)
        .await?;
        create_index_if_missing(
            &self.pool,
            "CREATE INDEX IF NOT EXISTS idx_edits_post_time \
             ON k_edits(post_id, block_time DESC, id DESC)",
        )
        .await?;
        Ok(())
    }

    /// Delete audit tombstone (fork addition, §5.8). An author can delete their own
    /// post/reply/quote at any time; the processor hard-deletes the k_contents row (and its votes
    /// and mentions — hashtags cascade), so it vanishes from every read path and live counts drop
    /// on their own. This table records each accepted deletion (one row per deleted content id) for
    /// audit; hard-delete is naturally idempotent (a re-seen delete tx removes 0 rows). Index name
    /// is intentionally NOT `idx_k_%` so the schema verifier's K-index count is unaffected.
    async fn create_deletes_schema(&self) -> Result<()> {
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS k_deletes (
                id BIGSERIAL PRIMARY KEY,
                transaction_id BYTEA UNIQUE NOT NULL,
                block_time BIGINT NOT NULL,
                sender_pubkey BYTEA NOT NULL,
                post_id BYTEA UNIQUE NOT NULL
            )
            "#,
        )
        .execute(&self.pool)
        .await?;
        create_index_if_missing(&self.pool, "CREATE INDEX IF NOT EXISTS idx_deletes_post ON k_deletes(post_id)").await?;
        Ok(())
    }

    /// §5.9 Polls. A poll's question lives in `k_contents` (content_type `poll`); this stores its
    /// options (raw base64 CSV, decoded client-side) and close time, and one row per cast vote.
    /// The current vote per pubkey is the latest by chain time, resolved at read time — so replay
    /// order never matters. Index names are intentionally NOT `idx_k_%` so the schema verifier's
    /// K-index count is unaffected.
    async fn create_polls_schema(&self) -> Result<()> {
        // A poll is stored in k_contents with content_type 'poll', but the table's CHECK constraint
        // predates polls and rejects it. Widen it, only when it doesn't take polls yet.
        widen_content_type_check(&self.pool).await?;
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS k_polls (
                post_id BYTEA PRIMARY KEY,
                options TEXT NOT NULL,
                closes_at BIGINT NOT NULL,
                block_time BIGINT NOT NULL
            )
            "#,
        )
        .execute(&self.pool)
        .await?;
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS k_poll_votes (
                transaction_id BYTEA PRIMARY KEY,
                poll_id BYTEA NOT NULL,
                voter_pubkey BYTEA NOT NULL,
                option_index INT NOT NULL,
                block_time BIGINT NOT NULL,
                sender_signature BYTEA UNIQUE NOT NULL
            )
            "#,
        )
        .execute(&self.pool)
        .await?;
        // Read path resolves current-vote-per-voter with DISTINCT ON (voter) ORDER BY block_time.
        create_index_if_missing(
            &self.pool,
            "CREATE INDEX IF NOT EXISTS idx_pollvotes_poll_voter_time \
             ON k_poll_votes(poll_id, voter_pubkey, block_time DESC)",
        )
        .await?;
        Ok(())
    }

    /// §5.11 Tips. One row per accepted tip (deduped on the signature): who tipped which content
    /// of which author, how much (sompi, from the outputs paying the author) and when. `id` backs
    /// the compound cursor of `get-post-tippers`. Not a k_contents row (its content_type CHECK
    /// knows no tips). Index names are intentionally NOT `idx_k_%` so the schema verifier's
    /// K-index count is unaffected.
    async fn create_tips_schema(&self) -> Result<()> {
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS k_tips (
                id BIGSERIAL NOT NULL,
                transaction_id BYTEA PRIMARY KEY,
                block_time BIGINT NOT NULL,
                sender_pubkey BYTEA NOT NULL,
                sender_signature BYTEA UNIQUE NOT NULL,
                post_id BYTEA NOT NULL,
                author_pubkey BYTEA NOT NULL,
                amount BIGINT NOT NULL
            )
            "#,
        )
        .execute(&self.pool)
        .await?;
        // tipsCount per post and the newest-first tippers list.
        create_index_if_missing(
            &self.pool,
            "CREATE INDEX IF NOT EXISTS idx_tips_post_time ON k_tips(post_id, block_time DESC, id DESC)",
        )
        .await?;
        create_index_if_missing(&self.pool, "CREATE INDEX IF NOT EXISTS idx_tips_sender ON k_tips(sender_pubkey)").await?;
        // Tips indexed before they were notifications get their k_mentions row once (cheap: a
        // tip is matched by its own tx id, and the NOT EXISTS makes this a no-op afterwards).
        sqlx::query(
            r#"
            INSERT INTO k_mentions (content_id, content_type, mentioned_pubkey, block_time, sender_pubkey)
            SELECT t.transaction_id, 'tip', t.author_pubkey, t.block_time, t.sender_pubkey
            FROM k_tips t
            WHERE NOT EXISTS (
                SELECT 1 FROM k_mentions km WHERE km.content_id = t.transaction_id AND km.content_type = 'tip'
            )
            "#,
        )
        .execute(&self.pool)
        .await?;
        // Same for follows indexed before they were notifications (KAPOSTS_FOLLOW_NOTIFICATIONS.md).
        sqlx::query(
            r#"
            INSERT INTO k_mentions (content_id, content_type, mentioned_pubkey, block_time, sender_pubkey)
            SELECT f.transaction_id, 'follow', f.followed_user_pubkey, f.block_time, f.sender_pubkey
            FROM k_follows f
            WHERE NOT EXISTS (
                SELECT 1 FROM k_mentions km WHERE km.content_id = f.transaction_id AND km.content_type = 'follow'
            )
            "#,
        )
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// §5.10 Scheduled posts. The indexer holds a phone-signed transaction (bytes only — never a
    /// key, never funds) and broadcasts it at `not_before`. `transaction_json` is the Kaspa REST
    /// `/transactions` shape the phone submitted; the scheduler hands it to the node verbatim.
    /// Status: scheduled → submitted | failed | cancelled. Index names are intentionally NOT
    /// `idx_k_%` so the schema verifier's K-index count is unaffected.
    async fn create_scheduled_posts_schema(&self) -> Result<()> {
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS k_scheduled_posts (
                tx_id BYTEA PRIMARY KEY,
                pubkey BYTEA NOT NULL,
                not_before BIGINT NOT NULL,
                transaction_json TEXT NOT NULL,
                post_content TEXT,
                status VARCHAR(16) NOT NULL DEFAULT 'scheduled',
                submitted_at BIGINT,
                error TEXT,
                created_at BIGINT NOT NULL
            )
            "#,
        )
        .execute(&self.pool)
        .await?;
        // The scheduler polls (status='scheduled' AND not_before <= now).
        create_index_if_missing(
            &self.pool,
            "CREATE INDEX IF NOT EXISTS idx_scheduled_due ON k_scheduled_posts(status, not_before)",
        )
        .await?;
        create_index_if_missing(
            &self.pool,
            "CREATE INDEX IF NOT EXISTS idx_scheduled_pubkey ON k_scheduled_posts(pubkey)",
        )
        .await?;
        Ok(())
    }

    /// KaPosts personal-mode denylist: authors (compressed pubkeys) the operator has blocked or
    /// muted. The processor skips storing any content from these pubkeys, and the admin dashboard
    /// purges their existing rows when they are added. Empty table = index everyone (default).
    /// With it, `kachat_denylist_archive`: what an add purged, put back when the author is
    /// removed (author_purge.rs).
    async fn create_denylist_schema(&self) -> Result<()> {
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS kachat_kaposts_denylist (
                pubkey BYTEA PRIMARY KEY,
                kind VARCHAR(8) NOT NULL DEFAULT 'block',
                added_at BIGINT NOT NULL DEFAULT 0
            )
            "#,
        )
        .execute(&self.pool)
        .await?;
        crate::author_purge::ensure_archive(&self.pool).await?;
        Ok(())
    }

    /// Address timeouts (docs/ADDRESS_TIMEOUTS.md): addresses nothing is stored from until
    /// `expires_at` (ms). Read with the blocklist; the admin API adds them and deletes expired rows.
    async fn create_address_timeouts_schema(&self) -> Result<()> {
        sqlx::query(ADDRESS_TIMEOUTS_TABLE).execute(&self.pool).await?;
        Ok(())
    }

    /// Address blocklist (the panel's Indexer > Manage > Block): addresses nothing is stored
    /// from. The admin API adds and purges; the processor, the chat indexer and the profiles
    /// follower each reload it. `purged` = rows removed when the address was added.
    async fn create_address_blocklist_schema(&self) -> Result<()> {
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS kachat_address_blocklist (
                address TEXT PRIMARY KEY,
                note TEXT NOT NULL DEFAULT '',
                added_at BIGINT NOT NULL DEFAULT 0,
                purged BIGINT NOT NULL DEFAULT 0
            )
            "#,
        )
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Word filter (docs/WORD_FILTER.md): words that keep a public-chat message or KaPost from
    /// being stored. Seeded once from `word_filter_default.txt`, on the first start that finds no
    /// `word_filter_seeded` key; from then on the panel's list is the one used, even when empty.
    async fn create_word_filter_schema(&self) -> Result<()> {
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS kachat_word_filter (
                word TEXT PRIMARY KEY,
                added_at BIGINT NOT NULL DEFAULT 0
            )
            "#,
        )
        .execute(&self.pool)
        .await?;
        let mut tx = self.pool.begin().await?;
        let first = sqlx::query(
            "INSERT INTO k_vars (key, value) VALUES ('word_filter_seeded', '1') ON CONFLICT (key) DO NOTHING",
        )
        .execute(&mut *tx)
        .await?
        .rows_affected()
            == 1;
        if first {
            let words: Vec<String> = include_str!("word_filter_default.txt")
                .lines()
                .filter(|l| !l.trim_start().starts_with('#'))
                .filter_map(crate::word_filter::clean_entry)
                .collect();
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as i64)
                .unwrap_or(0);
            sqlx::query(
                "INSERT INTO kachat_word_filter (word, added_at) SELECT unnest($1::TEXT[]), $2 \
                 ON CONFLICT (word) DO NOTHING",
            )
            .bind(&words)
            .bind(now)
            .execute(&mut *tx)
            .await?;
            info!("Word filter seeded with {} default words", words.len());
        }
        tx.commit().await?;
        Ok(())
    }

    /// kachat-audits IDX-005: `kachat_b64_utf8(text)` decodes base64 to UTF-8 text and returns
    /// NULL instead of raising, so SQL that decodes stored nicknames can use it without one bad
    /// row failing the whole query. Then blank out (`''`, the column's NOT NULL default) every
    /// stored K-profile nickname that does not decode — rows written before the processor
    /// validated nicknames. Idempotent: a clean table updates nothing.
    async fn create_safe_nickname_decode(&self) -> Result<()> {
        sqlx::query(
            r#"
            CREATE OR REPLACE FUNCTION kachat_b64_utf8(value TEXT) RETURNS TEXT AS $$
            BEGIN
                RETURN convert_from(decode(value, 'base64'), 'UTF8');
            EXCEPTION WHEN others THEN
                RETURN NULL;
            END;
            $$ LANGUAGE plpgsql IMMUTABLE
            "#,
        )
        .execute(&self.pool)
        .await?;
        let cleaned = sqlx::query(
            "UPDATE k_broadcasts SET base64_encoded_nickname = '' \
             WHERE base64_encoded_nickname <> '' AND kachat_b64_utf8(base64_encoded_nickname) IS NULL",
        )
        .execute(&self.pool)
        .await?
        .rows_affected();
        if cleaned > 0 {
            warn!("Blanked {} undecodable K-profile nickname(s)", cleaned);
        }
        Ok(())
    }

    /// kachat-audits IDX-022: `/search` matched `kachat_b64_utf8(<base64>) ILIKE '%q%'`, which
    /// decodes every row through a PL/pgSQL exception block on every request. The decoded text
    /// is now stored at ingest (`k_contents.message_text`, `k_broadcasts.nickname_text`; the
    /// processor validates both as base64 UTF-8 without NUL first) and searched directly.
    /// Here: add the columns, backfill rows written before this build once (in batches, with
    /// the safe decode; an undecodable value becomes '' so it is not retried), and add
    /// `pg_trgm` GIN indexes so a `%q%` ILIKE can use an index. Without permission to create
    /// the extension the search still works, just as a plain scan of the text columns. The
    /// partial indexes keep the webserver's NULL fallback (rows not filled yet) cheap.
    /// Index names must not match the verifier's `idx_k_%` pattern.
    async fn create_search_text_columns(&self) -> Result<()> {
        add_column_if_missing(&self.pool, "k_contents", "message_text", "TEXT").await?;
        add_column_if_missing(&self.pool, "k_broadcasts", "nickname_text", "TEXT").await?;
        for ddl in [
            "CREATE INDEX IF NOT EXISTS kcontents_message_text_null ON k_contents (id) WHERE message_text IS NULL",
            "CREATE INDEX IF NOT EXISTS kbroadcasts_nickname_text_null ON k_broadcasts (id) WHERE nickname_text IS NULL",
        ] {
            create_index_if_missing(&self.pool, ddl).await?;
        }

        for (table, column, source) in [
            ("k_contents", "message_text", "base64_encoded_message"),
            ("k_broadcasts", "nickname_text", "base64_encoded_nickname"),
        ] {
            let sql = format!(
                "UPDATE {table} SET {column} = COALESCE(kachat_b64_utf8({source}), '') \
                 WHERE id IN (SELECT id FROM {table} WHERE {column} IS NULL LIMIT 5000)"
            );
            let mut filled = 0u64;
            loop {
                let n = sqlx::query(&sql).execute(&self.pool).await?.rows_affected();
                if n == 0 {
                    break;
                }
                filled += n;
            }
            if filled > 0 {
                info!("Backfilled {table}.{column} for {filled} row(s)");
            }
        }

        match sqlx::query("CREATE EXTENSION IF NOT EXISTS pg_trgm").execute(&self.pool).await {
            Ok(_) => {
                for ddl in [
                    "CREATE INDEX IF NOT EXISTS trgm_contents_message_text ON k_contents USING gin (message_text gin_trgm_ops)",
                    "CREATE INDEX IF NOT EXISTS trgm_broadcasts_nickname_text ON k_broadcasts USING gin (nickname_text gin_trgm_ops)",
                ] {
                    if let Err(e) = create_index_if_missing(&self.pool, ddl).await {
                        warn!("Search trigram index not created ({e}); /search scans the text columns");
                    }
                }
            }
            Err(e) => warn!("pg_trgm unavailable ({e}); /search scans the text columns without an index"),
        }
        Ok(())
    }

    /// Create the notification function and trigger separately to avoid DDL parsing issues
    async fn create_notification_system(&self) -> Result<()> {
        info!("Creating notification function and trigger");

        // Every KaChat transaction, counted per minute and per kind (the word after `kchat:1:`:
        // comm, dm, bcast, name, profile, a KaPosts action, ...) as the ingester inserts it, for
        // the admin's "KaChat transactions in the last 24 hours" (kachat-audits IDX-026: no more
        // inferring chats from store sizes). The ingester keeps transactions for an hour only, so
        // this is the durable record; the admin prunes it to a few days.
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS kachat_tx_minutes (
                minute BIGINT NOT NULL,
                kind TEXT NOT NULL,
                n BIGINT NOT NULL DEFAULT 0,
                PRIMARY KEY (minute, kind)
            )",
        )
        .execute(&self.pool)
        .await?;

        // K-network signatures the trigger records (see `notify_function_body`), and the
        // function that reads one from a payload. `CREATE OR REPLACE FUNCTION` takes no lock on
        // any table.
        self.create_k_signature_ledger().await?;

        // The function (`notify_function_body`) and the trigger are (re)created only when they
        // differ from what is wanted: each start dropped and re-created the trigger, under an
        // ACCESS EXCLUSIVE lock on `transactions`, the busiest table, waiting behind every read
        // of it. Replacing the function alone takes no lock on the table.
        let wanted = notify_function_body(&self.channel);
        let body: Option<String> =
            sqlx::query_scalar("SELECT prosrc FROM pg_proc WHERE oid = to_regprocedure('notify_transaction()')")
                .fetch_optional(&self.pool)
                .await?;
        if body.as_deref() != Some(wanted.as_str()) {
            sqlx::query(&format!(
                "CREATE OR REPLACE FUNCTION notify_transaction() RETURNS TRIGGER AS $${wanted}$$ LANGUAGE plpgsql"
            ))
            .execute(&self.pool)
            .await?;
            info!("Notification function (re)created");
        }

        let trigger: Option<(String, String)> = sqlx::query_as(
            "SELECT pg_get_triggerdef(oid), tgenabled::text FROM pg_trigger \
             WHERE tgrelid = 'transactions'::regclass AND tgname = 'transaction_notify_trigger'",
        )
        .fetch_optional(&self.pool)
        .await?;
        if !trigger.as_ref().is_some_and(|(definition, enabled)| notify_trigger_is_current(definition, enabled)) {
            // Dropped and created in one transaction: no moment without the trigger.
            let mut tx = self.pool.begin().await?;
            sqlx::query("DROP TRIGGER IF EXISTS transaction_notify_trigger ON transactions")
                .execute(&mut *tx)
                .await?;
            sqlx::query(
                "CREATE TRIGGER transaction_notify_trigger AFTER INSERT ON transactions \
                 FOR EACH ROW EXECUTE FUNCTION notify_transaction()",
            )
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            info!("Notification trigger (re)created");
        }

        info!("Notification system created successfully");
        Ok(())
    }
}

/// `notify_transaction()`'s body (`pg_proc.prosrc`) for `channel`: what
/// `create_notification_system` checks. `channel` is the `--channel` the listener LISTENs on
/// (it was always `transaction_channel` here, so another `--channel` heard nothing); config.rs
/// allows only letters, digits and `_`, so it goes into the SQL string as it is.
/// Fire on KaChat payloads only:
///   - canonical KaChat payloads ('kchat:1:' = hex 6b636861743a313a): both KaChat posts and
///     KaChat broadcasts start with `kchat:1:`;
///   - pre-rebrand KaChat broadcast payloads ('ciph_msg:1:bcast:' =
///     hex 636970685f6d73673a313a62636173743a).
/// Legacy K-social 'k:1:' (hex 6b3a313a) is deliberately NOT notified: it is a separate network,
/// not KaChat, and indexing it would pollute KaChat stats. Its signatures are recorded though
/// (`kachat_k_signatures`, via `kachat_k_sig`): K signs the same strings KaChat verifies for
/// follows, blocks, profiles, votes and quotes, so an old K action copied into a `kchat:1:`
/// transaction would verify; the processor refuses such a copy (k_protocol.rs `begin_claimed`).
/// The payload's first bytes are compared as bytes: hex-encoding the whole payload (a voice note
/// is up to 1 MB) on every insert of the ingester's busiest table only to read 17 bytes of it
/// cost for nothing.
pub fn notify_function_body(channel: &str) -> String {
    NOTIFY_FUNCTION_TEMPLATE.replace("{channel}", channel)
}

const NOTIFY_FUNCTION_TEMPLATE: &str = r#"
            DECLARE
                head BYTEA := substring(NEW.payload FROM 1 FOR 17);
                k_sig BYTEA;
            BEGIN
                IF substring(head FROM 1 FOR 8) = '\x6b636861743a313a'::bytea
                   OR head = '\x636970685f6d73673a313a62636173743a'::bytea THEN
                    PERFORM pg_notify('{channel}', encode(NEW.transaction_id, 'hex'));
                END IF;
                -- Count every kchat:1: transaction (what KaChat writes), by minute and kind. Never
                -- allowed to fail the ingester's insert: a counting error only loses that count.
                IF substring(head FROM 1 FOR 8) = '\x6b636861743a313a'::bytea THEN
                    BEGIN
                        INSERT INTO kachat_tx_minutes (minute, kind, n)
                        VALUES (
                            COALESCE(NEW.block_time, (extract(epoch from now()) * 1000)::BIGINT) / 60000,
                            COALESCE(NULLIF(left(split_part(encode(substring(NEW.payload from 9 for 24), 'escape'), ':', 1), 16), ''), 'other'),
                            1
                        )
                        ON CONFLICT (minute, kind) DO UPDATE SET n = kachat_tx_minutes.n + 1;
                    EXCEPTION WHEN OTHERS THEN
                        NULL;
                    END;
                END IF;
                -- A K-network action's signature, with the earliest block time it was seen at.
                -- Never allowed to fail the insert either.
                IF substring(head FROM 1 FOR 4) = '\x6b3a313a'::bytea THEN
                    BEGIN
                        k_sig := kachat_k_sig(NEW.payload);
                        IF k_sig IS NOT NULL THEN
                            INSERT INTO kachat_k_signatures (sender_signature, block_time)
                            VALUES (k_sig, COALESCE(NEW.block_time, (extract(epoch from now()) * 1000)::BIGINT))
                            ON CONFLICT (sender_signature) DO UPDATE
                                SET block_time = LEAST(kachat_k_signatures.block_time, EXCLUDED.block_time)
                                WHERE EXCLUDED.block_time < kachat_k_signatures.block_time;
                        END IF;
                    EXCEPTION WHEN OTHERS THEN
                        NULL;
                    END;
                END IF;
                RETURN NEW;
            END;
            "#;

/// `kachat_k_sig(payload)`: the signature (64 bytes) of a K-network action KaChat would also
/// verify (`k:1:<action>:<pubkey>:<signature>:…`, action `broadcast`, `follow`, `block`, `vote`
/// or `quote`), else NULL. The same rule as k_protocol.rs `k_network_signature`, which the
/// reindex walk uses. Posts and replies are left out: KaChat refuses a post without its marker,
/// which K posts don't carry, so their signatures can't be replayed here.
const K_SIG_FUNCTION: &str = r#"
            CREATE OR REPLACE FUNCTION kachat_k_sig(payload BYTEA) RETURNS BYTEA AS $$
            DECLARE
                head TEXT;
                sig TEXT;
            BEGIN
                IF substring(payload FROM 1 FOR 4) IS DISTINCT FROM '\x6b3a313a'::bytea THEN
                    RETURN NULL;
                END IF;
                head := encode(substring(payload FROM 1 FOR 400), 'escape');
                IF split_part(head, ':', 3) NOT IN ('broadcast', 'follow', 'block', 'vote', 'quote') THEN
                    RETURN NULL;
                END IF;
                sig := split_part(head, ':', 5);
                IF sig !~ '^[0-9a-fA-F]{128}$' THEN
                    RETURN NULL;
                END IF;
                RETURN decode(sig, 'hex');
            EXCEPTION WHEN OTHERS THEN
                RETURN NULL;
            END;
            $$ LANGUAGE plpgsql IMMUTABLE
            "#;

/// Whether `transaction_notify_trigger`, as `pg_get_triggerdef` and `tgenabled` give it, is the
/// one `create_notification_system` creates and fires: after each insert, for each row, calling
/// `notify_transaction()`.
fn notify_trigger_is_current(definition: &str, enabled: &str) -> bool {
    let (Some(head), Some(tail)) = (
        definition.strip_prefix("CREATE TRIGGER transaction_notify_trigger AFTER INSERT ON "),
        definition.split_once(" FOR EACH ROW EXECUTE ").map(|(_, tail)| tail),
    ) else {
        return false;
    };
    let table = head.split_whitespace().next().unwrap_or_default();
    (table == "transactions" || table.ends_with(".transactions"))
        && matches!(tail, "FUNCTION notify_transaction()" | "PROCEDURE notify_transaction()")
        && enabled != "D"
}

/// `CREATE [UNIQUE] INDEX IF NOT EXISTS <name> …`, only when nothing is named `<name>` yet. The
/// statement takes a SHARE lock on its table even when the index exists, waiting behind any
/// write and blocking every write queued behind it, on each start. `ddl` is a constant.
async fn create_index_if_missing(pool: &DbPool, ddl: &str) -> Result<()> {
    let Some(name) = index_name(ddl) else {
        return Err(anyhow::anyhow!("no index name in: {ddl}"));
    };
    let exists: bool = sqlx::query_scalar("SELECT to_regclass($1::text) IS NOT NULL").bind(name).fetch_one(pool).await?;
    if !exists {
        sqlx::query(ddl).execute(pool).await?;
        info!("Created index {name}");
    }
    Ok(())
}

/// The index a `CREATE … INDEX IF NOT EXISTS <name> …` statement names.
fn index_name(ddl: &str) -> Option<&str> {
    ddl.split_once(" IF NOT EXISTS ")?.1.split_whitespace().next()
}

// Embedded SQL migration files
const SCHEMA_UP_SQL: &str = include_str!("migrations/schema/up.sql");
const SCHEMA_DOWN_SQL: &str = include_str!("migrations/schema/down.sql");
const MIGRATION_V0_TO_V1_SQL: &str = include_str!("migrations/schema/v0_to_v1.sql");
const MIGRATION_V2_TO_V3_SQL: &str = include_str!("migrations/schema/v2_to_v3.sql");
const MIGRATION_V1_TO_V2_SQL: &str = include_str!("migrations/schema/v1_to_v2.sql");

pub async fn create_pool(config: &AppConfig) -> Result<DbPool> {
    let connection_string = config.connection_string();

    loop {
        match PgPoolOptions::new()
            .max_connections(config.database.max_connections as u32)
            .connect(&connection_string)
            .await
        {
            Ok(pool) => {
                // Test the pool connection
                match sqlx::query("SELECT 1").fetch_one(&pool).await {
                    Ok(_) => {
                        info!("Database connection pool created and tested successfully");
                        return Ok(pool);
                    }
                    Err(e) => {
                        warn!(
                            "Database connection pool created but test query failed: {}",
                            e
                        );
                        warn!("Retrying in 10 seconds...");
                        tokio::time::sleep(tokio::time::Duration::from_secs(10)).await;
                    }
                }
            }
            Err(e) => {
                warn!("Failed to create database connection pool: {}", e);
                warn!("Retrying in 10 seconds...");
                tokio::time::sleep(tokio::time::Duration::from_secs(10)).await;
            }
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct Transaction {
    pub transaction_id: String,
    pub payload: Option<String>,
    pub block_time: Option<i64>,
    /// The block that holds it, as the ingester (or a reindex, or the retry table) has it: the
    /// node is asked about the tx from there (public-chat senders, tip outputs).
    pub block_hash: Option<Vec<u8>>,
    /// Read from `kachat_recovered_transactions` (a reindex put it there), not the live
    /// ingester table: history, so its pushes stay quiet (worker.rs).
    pub recovered: bool,
    /// Parked in `kachat_tx_retry` (tx_retry.rs): a worker that processes it removes the row.
    pub parked: bool,
    /// Parked while its pushes were quiet (a startup catch-up row): they stay quiet on a retry.
    pub parked_quiet: bool,
}

pub async fn fetch_transaction(
    pool: &DbPool,
    transaction_id_hex: &str,
) -> Result<Option<Transaction>> {
    // Convert hex string back to bytea for database query
    let transaction_id_bytes = hex::decode(transaction_id_hex)?;

    // The ingester's row, else the copy a reindex recovered (kachat-audits IDX-036), else the
    // copy a retry parked (tx_retry.rs: the ingester keeps an hour only). Whether it is parked,
    // and how, is read with it.
    let row = sqlx::query(
        r#"
        WITH src AS (
            SELECT transaction_id, payload, block_time, block_hash, false AS recovered, 1 AS pri
              FROM transactions WHERE transaction_id = $1
            UNION ALL
            SELECT transaction_id, payload, block_time, block_hash, true AS recovered, 2 AS pri
              FROM kachat_recovered_transactions WHERE transaction_id = $1
            UNION ALL
            SELECT transaction_id, payload, block_time, block_hash, recovered, 3 AS pri
              FROM kachat_tx_retry WHERE transaction_id = $1
        )
        SELECT s.transaction_id, s.payload, s.block_time, s.block_hash,
               s.recovered OR COALESCE(r.recovered, false) AS recovered,
               r.transaction_id IS NOT NULL AS parked, COALESCE(r.quiet, false) AS parked_quiet
          FROM src s LEFT JOIN kachat_tx_retry r ON r.transaction_id = $1
         ORDER BY s.pri
         LIMIT 1
        "#,
    )
    .bind(&transaction_id_bytes)
    .fetch_optional(pool)
    .await?;

    if let Some(row) = row {
        let transaction_id: Vec<u8> = row.get("transaction_id");
        let payload: Option<Vec<u8>> = row.get("payload");

        Ok(Some(Transaction {
            transaction_id: hex::encode(&transaction_id),
            payload: payload.map(|p| hex::encode(&p)),
            block_time: row.get("block_time"),
            block_hash: row.get("block_hash"),
            recovered: row.get("recovered"),
            parked: row.get("parked"),
            parked_quiet: row.get("parked_quiet"),
        }))
    } else {
        Ok(None)
    }
}

async fn get_schema_version(pool: &DbPool) -> Result<Option<i32>> {
    // Check if k_vars table exists
    let table_exists = sqlx::query(
        "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_name = 'k_vars')",
    )
    .fetch_one(pool)
    .await?
    .get::<bool, _>(0);

    if !table_exists {
        return Ok(None);
    }

    // Get schema version from k_vars table
    let result = sqlx::query("SELECT value FROM k_vars WHERE key = 'schema_version'")
        .fetch_optional(pool)
        .await?;

    match result {
        Some(row) => {
            let version_str: String = row.get("value");
            let version = version_str
                .parse::<i32>()
                .map_err(|_| anyhow::anyhow!("Invalid schema version format: {}", version_str))?;
            Ok(Some(version))
        }
        None => Ok(None),
    }
}

/// `ALTER TABLE {table} ADD COLUMN {column} {sql_type}`, only when the column is missing.
/// `ALTER TABLE` takes an ACCESS EXCLUSIVE lock before `IF NOT EXISTS` finds the column, so on
/// every start it waited behind any long read of the table and blocked every read and write
/// queued behind it. `table`, `column` and `sql_type` are constants.
async fn add_column_if_missing(pool: &DbPool, table: &str, column: &str, sql_type: &str) -> Result<()> {
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM information_schema.columns \
         WHERE table_schema = current_schema() AND table_name = $1 AND column_name = $2)",
    )
    .bind(table)
    .bind(column)
    .fetch_one(pool)
    .await?;
    if !exists {
        sqlx::query(&format!("ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {column} {sql_type}"))
            .execute(pool)
            .await?;
        info!("Added column {table}.{column}");
    }
    Ok(())
}

/// The content types `k_contents_content_type_check` must allow.
const CONTENT_TYPES: [&str; 5] = ["post", "reply", "repost", "quote", "poll"];

/// Whether a `k_contents_content_type_check` definition (`pg_get_constraintdef`) allows every
/// content type the processor writes.
fn content_type_check_is_current(definition: &str) -> bool {
    CONTENT_TYPES.iter().all(|kind| definition.contains(&format!("'{kind}'")))
}

/// Widen `k_contents_content_type_check` to take polls, only when it doesn't yet (it was
/// dropped and added again on every start, each under an ACCESS EXCLUSIVE lock, the add
/// scanning the whole table). When it must change, the drop and the new constraint are one
/// transaction and the constraint is added `NOT VALID` (no scan under that lock), then
/// validated, which only takes a lock that lets reads and writes go on.
async fn widen_content_type_check(pool: &DbPool) -> Result<()> {
    let current: Option<(String, bool)> = sqlx::query_as(
        "SELECT pg_get_constraintdef(oid), convalidated FROM pg_constraint \
         WHERE conrelid = 'k_contents'::regclass AND conname = 'k_contents_content_type_check'",
    )
    .fetch_optional(pool)
    .await?;
    let validated = match &current {
        Some((definition, validated)) if content_type_check_is_current(definition) => *validated,
        _ => {
            let list = CONTENT_TYPES.iter().map(|kind| format!("'{kind}'")).collect::<Vec<_>>().join(", ");
            let mut tx = pool.begin().await?;
            sqlx::query("ALTER TABLE k_contents DROP CONSTRAINT IF EXISTS k_contents_content_type_check")
                .execute(&mut *tx)
                .await?;
            sqlx::query(&format!(
                "ALTER TABLE k_contents ADD CONSTRAINT k_contents_content_type_check \
                 CHECK (content_type IN ({list})) NOT VALID"
            ))
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            info!("k_contents content type check widened to {list}");
            false
        }
    };
    if !validated {
        sqlx::query("ALTER TABLE k_contents VALIDATE CONSTRAINT k_contents_content_type_check")
            .execute(pool)
            .await?;
    }
    Ok(())
}

async fn execute_ddl(ddl: &str, pool: &DbPool) -> Result<()> {
    // Split DDL into individual statements and execute each one
    // This matches the Simply Kaspa Indexer implementation pattern
    for statement in ddl.split(";").filter(|stmt| !stmt.trim().is_empty()) {
        sqlx::query(statement).execute(pool).await?;
    }
    Ok(())
}

async fn verify_schema_setup(pool: &DbPool) -> Result<()> {
    info!("Verifying schema setup");

    // Check k_vars table and schema version
    let version = get_schema_version(pool).await?;
    match version {
        Some(v) if v == SCHEMA_VERSION => {
            info!("  ✓ k_vars table and schema version {} verified", v);
        }
        Some(v) => {
            error!(
                "  ✗ Incorrect schema version: expected {}, found {}",
                SCHEMA_VERSION, v
            );
            return Err(anyhow::anyhow!("Schema version mismatch"));
        }
        None => {
            error!("  ✗ k_vars table or schema_version not found");
            return Err(anyhow::anyhow!("Schema version not found"));
        }
    }

    // Check K protocol tables
    let tables = vec![
        "k_contents",
        "k_broadcasts",
        "k_votes",
        "k_mentions",
        "k_blocks",
        "k_follows",
        "k_hashtags",
    ];
    let mut all_verified = true;

    for table in &tables {
        let table_exists = sqlx::query(
            "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_name = $1)",
        )
        .bind(table)
        .fetch_one(pool)
        .await?
        .get::<bool, _>(0);

        if table_exists {
            info!("  ✓ Table '{}' verified", table);
        } else {
            error!("  ✗ Table '{}' NOT found", table);
            all_verified = false;
        }
    }

    // Check transaction trigger
    let function_exists =
        sqlx::query("SELECT EXISTS(SELECT 1 FROM pg_proc WHERE proname = 'notify_transaction')")
            .fetch_one(pool)
            .await?
            .get::<bool, _>(0);

    let trigger_exists = sqlx::query(
        "SELECT EXISTS(SELECT 1 FROM pg_trigger WHERE tgname = 'transaction_notify_trigger')",
    )
    .fetch_one(pool)
    .await?
    .get::<bool, _>(0);

    if function_exists && trigger_exists {
        info!("  ✓ Transaction notification system verified");
    } else {
        error!("  ✗ Transaction notification system verification failed");
        all_verified = false;
    }

    // Explicit verification of all 37 expected K protocol indexes
    let expected_indexes = vec![
        // k_broadcasts indexes
        "idx_k_broadcasts_transaction_id",
        "idx_k_broadcasts_sender_pubkey",
        "idx_k_broadcasts_block_time",
        // k_votes indexes
        "idx_k_votes_transaction_id",
        "idx_k_votes_sender_pubkey",
        "idx_k_votes_sender_signature_unique",
        "idx_k_votes_post_id",
        "idx_k_votes_vote",
        "idx_k_votes_block_time",
        "idx_k_votes_post_id_sender",
        // k_mentions indexes
        "idx_k_mentions_comprehensive",
        "idx_k_mentions_content_id",
        "idx_k_mentions_mentioned_pubkey",
        // k_blocks indexes
        "idx_k_blocks_sender_signature_unique",
        "idx_k_blocks_sender_blocked_xonly_unique",
        "idx_k_blocks_sender_pubkey",
        "idx_k_blocks_blocked_user_pubkey",
        "idx_k_blocks_block_time",
        // k_contents indexes
        "idx_k_contents_transaction_id",
        "idx_k_contents_sender_signature_unique",
        "idx_k_contents_sender_pubkey",
        "idx_k_contents_block_time",
        "idx_k_contents_replies",
        "idx_k_contents_reposts",
        "idx_k_contents_quotes",
        "idx_k_contents_feed_optimized",
        "idx_k_contents_content_type",
        "idx_k_contents_sender_content_type",
        // k_follows indexes
        "idx_k_follows_sender_signature_unique",
        "idx_k_follows_sender_followed_xonly_unique",
        "idx_k_follows_followed_user_pubkey",
        "idx_k_follows_sender_pubkey",
        "idx_k_follows_block_time",
        // k_hashtags indexes
        "idx_k_hashtags_by_hashtag_time",
        "idx_k_hashtags_pattern",
        "idx_k_hashtags_trending",
        "idx_k_hashtags_by_hashtag_sender",
    ];

    let mut missing_indexes = Vec::new();

    for index_name in &expected_indexes {
        let index_exists =
            sqlx::query("SELECT EXISTS(SELECT 1 FROM pg_indexes WHERE indexname = $1)")
                .bind(index_name)
                .fetch_one(pool)
                .await?
                .get::<bool, _>(0);

        if index_exists {
            info!("  ✓ Index '{}' verified", index_name);
        } else {
            error!("  ✗ Index '{}' NOT found", index_name);
            missing_indexes.push(index_name);
            all_verified = false;
        }
    }

    // Verify total count matches expected (37 indexes)
    let index_count = sqlx::query("SELECT COUNT(*) FROM pg_indexes WHERE indexname LIKE 'idx_k_%'")
        .fetch_one(pool)
        .await?
        .get::<i64, _>(0);

    if index_count == 37 {
        info!(
            "  ✓ Expected 37 K protocol indexes verified (found {})",
            index_count
        );
    } else {
        error!("  ✗ Expected 37 K protocol indexes, found {}", index_count);
        all_verified = false;
    }

    if !missing_indexes.is_empty() {
        error!("  ✗ Missing indexes: {:?}", missing_indexes);
    }

    // Verify k_contents table (v4+)
    if version.unwrap_or(0) >= 4 {
        info!("Verifying k_contents table");

        let k_contents_count: i64 = sqlx::query("SELECT COUNT(*) FROM k_contents")
            .fetch_one(pool)
            .await?
            .get(0);

        info!("  k_contents records: {}", k_contents_count);
        info!("  ✓ k_contents is the unified content table (k_posts and k_replies removed in v6)");
    }

    if all_verified {
        info!("✓ Schema setup verification PASSED");
    } else {
        error!("✗ Schema setup verification FAILED");
        return Err(anyhow::anyhow!("Schema setup verification failed"));
    }

    Ok(())
}

#[cfg(test)]
mod ddl_tests {
    use super::*;

    #[test]
    fn the_content_type_check_is_rewritten_only_without_polls() {
        let with_polls = "CHECK (((content_type)::text = ANY ((ARRAY['post'::character varying, 'reply'::character varying, \
                          'repost'::character varying, 'quote'::character varying, 'poll'::character varying])::text[])))";
        assert!(content_type_check_is_current(with_polls));
        assert!(!content_type_check_is_current(&with_polls.replace(", 'poll'::character varying", "")));
        assert!(!content_type_check_is_current(""));
    }

    #[test]
    fn the_notify_trigger_is_recreated_only_when_it_differs() {
        let live = "CREATE TRIGGER transaction_notify_trigger AFTER INSERT ON public.transactions FOR EACH ROW EXECUTE FUNCTION notify_transaction()";
        assert!(notify_trigger_is_current(live, "O"));
        assert!(notify_trigger_is_current(&live.replace("public.", ""), "A"));
        assert!(notify_trigger_is_current(&live.replace("FUNCTION", "PROCEDURE"), "O"));
        assert!(!notify_trigger_is_current(live, "D"), "disabled");
        assert!(!notify_trigger_is_current(&live.replace("AFTER INSERT", "BEFORE INSERT"), "O"));
        assert!(!notify_trigger_is_current(&live.replace("AFTER INSERT", "AFTER INSERT OR UPDATE"), "O"));
        assert!(!notify_trigger_is_current(&live.replace("EACH ROW", "EACH STATEMENT"), "O"));
        assert!(!notify_trigger_is_current(&live.replace("notify_transaction()", "other()"), "O"));
        assert!(!notify_trigger_is_current(&live.replace("public.transactions", "public.transactions_old"), "O"));
        assert!(!notify_trigger_is_current("", "O"));
        // The function is compared by its body as created.
        assert!(notify_function_body("transaction_channel").contains("PERFORM pg_notify('transaction_channel'"));
        assert!(notify_function_body("other_1").contains("PERFORM pg_notify('other_1'"));
        assert!(!NOTIFY_FUNCTION_TEMPLATE.replace("{channel}", "").contains('{'));
    }

    #[test]
    fn an_index_is_known_by_its_name() {
        assert_eq!(index_name("CREATE INDEX IF NOT EXISTS idx_tips_sender ON k_tips(sender_pubkey)"), Some("idx_tips_sender"));
        assert_eq!(index_name("CREATE UNIQUE INDEX IF NOT EXISTS u \
 ON t (x)"), Some("u"));
        assert_eq!(index_name("CREATE INDEX idx ON t (x)"), None);
    }
}

/// The start-up DDL against a real Postgres: `KACHAT_TEST_DB=postgres://… cargo test
/// startup_ddl -- --ignored`. Uses its own table in a fresh schema.
#[cfg(test)]
mod startup_ddl_tests {
    use super::*;
    use sqlx::ConnectOptions;
    use std::str::FromStr;

    #[tokio::test]
    #[ignore]
    async fn startup_ddl_takes_no_lock_when_nothing_changes() {
        let url = std::env::var("KACHAT_TEST_DB").expect("KACHAT_TEST_DB");
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .after_connect(|conn, _| {
                Box::pin(async move {
                    sqlx::query("SET search_path TO startup_ddl_test").execute(&mut *conn).await?;
                    sqlx::query("SET lock_timeout = '500ms'").execute(conn).await.map(|_| ())
                })
            })
            .connect(&url)
            .await
            .unwrap();
        for sql in [
            "DROP SCHEMA IF EXISTS startup_ddl_test CASCADE",
            "CREATE SCHEMA startup_ddl_test",
            "CREATE TABLE k_contents (id BIGSERIAL PRIMARY KEY, \
             content_type VARCHAR(10) NOT NULL CHECK (content_type IN ('post', 'reply', 'repost', 'quote')))",
            "INSERT INTO k_contents (content_type) VALUES ('post'), ('quote')",
        ] {
            sqlx::query(sql).execute(&pool).await.unwrap();
        }
        // The old check refuses a poll; the widened one takes it and is validated.
        assert!(sqlx::query("INSERT INTO k_contents (content_type) VALUES ('poll')").execute(&pool).await.is_err());
        widen_content_type_check(&pool).await.unwrap();
        sqlx::query("INSERT INTO k_contents (content_type) VALUES ('poll')").execute(&pool).await.unwrap();
        assert!(sqlx::query("INSERT INTO k_contents (content_type) VALUES ('nope')").execute(&pool).await.is_err());
        let validated: bool = sqlx::query_scalar(
            "SELECT convalidated FROM pg_constraint WHERE conname = 'k_contents_content_type_check' \
             AND conrelid = 'k_contents'::regclass",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(validated);
        add_column_if_missing(&pool, "k_contents", "edited_at", "BIGINT").await.unwrap();

        // A long read holds the table: a start that changes nothing doesn't wait for it...
        let mut reader = sqlx::postgres::PgConnectOptions::from_str(&url).unwrap().connect().await.unwrap();
        sqlx::query("BEGIN").execute(&mut reader).await.unwrap();
        sqlx::query("LOCK TABLE startup_ddl_test.k_contents IN ACCESS SHARE MODE").execute(&mut reader).await.unwrap();
        widen_content_type_check(&pool).await.unwrap();
        add_column_if_missing(&pool, "k_contents", "edited_at", "BIGINT").await.unwrap();
        // ...while an ALTER TABLE, even one with nothing to do, waits for it (here: times out).
        assert!(sqlx::query("ALTER TABLE k_contents ADD COLUMN IF NOT EXISTS edited_at BIGINT").execute(&pool).await.is_err());
        sqlx::query("ROLLBACK").execute(&mut reader).await.unwrap();

        // An index: created once, then left alone while a write holds the table.
        let index = "CREATE INDEX IF NOT EXISTS kcontents_type_test ON k_contents (content_type)";
        create_index_if_missing(&pool, index).await.unwrap();
        sqlx::query("BEGIN").execute(&mut reader).await.unwrap();
        sqlx::query("LOCK TABLE startup_ddl_test.k_contents IN ROW EXCLUSIVE MODE").execute(&mut reader).await.unwrap();
        create_index_if_missing(&pool, index).await.unwrap();
        assert!(sqlx::query(index).execute(&pool).await.is_err(), "a bare IF NOT EXISTS waits (times out)");
        sqlx::query("ROLLBACK").execute(&mut reader).await.unwrap();

        // The notify trigger and its function: created, recreated when changed, else left alone
        // while a read holds `transactions`.
        sqlx::query("CREATE TABLE transactions (transaction_id BYTEA PRIMARY KEY, payload BYTEA, block_time BIGINT)")
            .execute(&pool)
            .await
            .unwrap();
        let client = KDbClient::new(pool.clone());
        client.create_notification_system().await.unwrap();
        let trigger_oid = || async {
            sqlx::query_scalar::<_, sqlx::postgres::types::Oid>(
                "SELECT oid FROM pg_trigger WHERE tgrelid = 'transactions'::regclass AND tgname = 'transaction_notify_trigger'",
            )
            .fetch_one(&pool)
            .await
            .unwrap()
        };
        let first = trigger_oid().await;
        sqlx::query("BEGIN").execute(&mut reader).await.unwrap();
        sqlx::query("LOCK TABLE startup_ddl_test.transactions IN ACCESS SHARE MODE").execute(&mut reader).await.unwrap();
        client.create_notification_system().await.unwrap();
        assert_eq!(trigger_oid().await, first, "not dropped and re-created");
        sqlx::query("ROLLBACK").execute(&mut reader).await.unwrap();
        // A disabled trigger and an older function body are put right.
        sqlx::query("ALTER TABLE transactions DISABLE TRIGGER transaction_notify_trigger").execute(&pool).await.unwrap();
        sqlx::query("CREATE OR REPLACE FUNCTION notify_transaction() RETURNS TRIGGER AS $$ BEGIN RETURN NEW; END; $$ LANGUAGE plpgsql")
            .execute(&pool)
            .await
            .unwrap();
        client.create_notification_system().await.unwrap();
        assert_ne!(trigger_oid().await, first);
        let (enabled, body): (String, String) = sqlx::query_as(
            "SELECT t.tgenabled::text, p.prosrc FROM pg_trigger t JOIN pg_proc p ON p.oid = t.tgfoid \
             WHERE t.tgrelid = 'transactions'::regclass AND t.tgname = 'transaction_notify_trigger'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!((enabled.as_str(), body.as_str()), ("O", notify_function_body("transaction_channel").as_str()));
        // It fires for a KaChat payload.
        sqlx::query("INSERT INTO transactions VALUES ('\\x01', 'kchat:1:post:x'::bytea, 60000)").execute(&pool).await.unwrap();
        let counted: i64 = sqlx::query_scalar("SELECT n FROM kachat_tx_minutes WHERE minute = 1 AND kind = 'post'")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(counted, 1);
    }
}
