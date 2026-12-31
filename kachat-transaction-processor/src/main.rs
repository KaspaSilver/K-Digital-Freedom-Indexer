#[allow(dead_code)] // `add` and the archive's purges for good are kachat-admin's
mod author_purge;
mod bcast_pending;
mod bcast_sender;
mod config;
mod database;
mod hashtag_extractor;
mod health;
mod k_protocol;
mod listener;
mod push_notify;
mod queue;
mod reindex;
mod tips;
mod word_filter;
mod transaction_reindex_service;
mod tx_retry;
mod worker;

use anyhow::Result;
use clap::Parser;
use tokio::sync::mpsc;
use tracing::{error, info, warn};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

use config::AppConfig;
use database::{KDbClient, create_pool};
use listener::NotificationListener;
use queue::SharedQueue;
use worker::WorkerPool;

#[derive(Parser, Debug)]
#[command(author, version, about = "K-indexer Transaction Processor", long_about = None)]
struct Args {
    #[arg(short = 'H', long, help = "Database host")]
    db_host: Option<String>,

    #[arg(short = 'P', long, help = "Database port")]
    db_port: Option<u16>,

    #[arg(short = 'd', long, help = "Database name")]
    db_name: Option<String>,

    #[arg(short = 'U', long, help = "Database username")]
    db_user: Option<String>,

    /// kachat-audits IDX-011: read from env DB_PASSWORD so it stays off the command line.
    #[arg(short = 'p', long, env = "DB_PASSWORD", hide_env_values = true, help = "Database password")]
    db_password: Option<String>,

    /// Node wRPC (Borsh) URL, used to verify public-chat broadcast senders (XP-012).
    #[arg(long, env = "KASPA_NODE_WBORSH_URL")]
    node_url: Option<String>,

    #[arg(short = 'm', long, help = "Maximum database connections")]
    db_max_connections: Option<usize>,

    #[arg(short = 'w', long, help = "Number of worker threads")]
    workers: Option<usize>,

    #[arg(short = 'C', long, help = "PostgreSQL notification channel name")]
    channel: Option<String>,

    #[arg(short = 'r', long, help = "Number of retry attempts")]
    retry_attempts: Option<u32>,

    #[arg(short = 'D', long, help = "Retry delay in milliseconds")]
    retry_delay: Option<u64>,

    #[arg(long, help = "Initialize database (drops existing schema)")]
    initialize_db: bool,

    #[arg(short = 'u', long, help = "Enable automatic schema upgrades")]
    upgrade_db: bool,

    #[arg(
        short = 'n',
        long,
        help = "Network type: 'testnet-10' or 'mainnet'",
        default_value = "testnet-10"
    )]
    network: String,

    #[arg(
        long,
        help = "Disable the periodic REINDEX of the transactions table indexes"
    )]
    no_reindex: bool,

    #[arg(
        long,
        help = "Days to keep public room messages; 0 (the default) keeps them for good",
        default_value_t = 0
    )]
    broadcast_retention_days: u64,
}

/// Decode a kaspa address to its x-only pubkey as lowercase hex (64 chars) for personal-mode
/// operator matching. Returns None for blank/invalid/non-pubkey input.
fn operator_address_to_xonly(token: &str) -> Option<String> {
    let t = token.trim();
    if t.is_empty() {
        return None;
    }
    match kaspa_addresses::Address::try_from(t.to_string()) {
        Ok(addr) if addr.payload.len() == 32 => Some(hex::encode(addr.payload)),
        Ok(addr) => {
            tracing::warn!(
                "Personal mode: address '{t}' has a {}-byte payload (not an x-only pubkey), skipping",
                addr.payload.len()
            );
            None
        }
        Err(e) => {
            tracing::warn!("Personal mode: could not decode operator address '{t}': {e}");
            None
        }
    }
}

/// A blocked address's x-only key (lowercase hex), to match KaPosts authors: a Schnorr address
/// carries it as its 32-byte payload, an ECDSA one as a compressed key (`02/03 || x`).
fn blocked_address_xonly(address: &str) -> Option<String> {
    let addr = kaspa_addresses::Address::try_from(address.to_string()).ok()?;
    match addr.payload.len() {
        32 => Some(hex::encode(&addr.payload)),
        33 => Some(hex::encode(&addr.payload[1..])),
        _ => None,
    }
}

/// One refresh of what the admin dashboard controls: the `feature_kaposts` /
/// `feature_broadcasts` / `feature_kaplay` / `feature_word_filter` keys from k_vars (absent key =
/// default ON), the KaPosts operator addresses and tracked rooms, the personal-mode denylist, the
/// address blocklist with the running timeouts, and the word filter's list.
/// Flips the runtime switches and lists the processor consults per transaction. A failed read
/// keeps what was there.
async fn refresh_flags(flags_pool: &database::DbPool) {
    use sqlx::Row;
    if let Ok(rows) = sqlx::query(
        "SELECT key, value FROM k_vars WHERE key IN ('feature_kaposts', 'feature_broadcasts', 'feature_kaplay', 'feature_word_filter', 'kaposts_operator_addresses', 'broadcast_channels')",
    )
    .fetch_all(flags_pool)
    .await
    {
        for row in &rows {
            let key: String = row.get("key");
            let value: String = row.get("value");
            match key.as_str() {
                "feature_kaposts" => k_protocol::FEATURE_KAPOSTS.store(
                    value.trim().to_lowercase() != "off",
                    std::sync::atomic::Ordering::Relaxed,
                ),
                "feature_kaplay" => k_protocol::FEATURE_KAPLAY.store(
                    value.trim().to_lowercase() != "off",
                    std::sync::atomic::Ordering::Relaxed,
                ),
                "feature_word_filter" => k_protocol::FEATURE_WORD_FILTER.store(
                    value.trim().to_lowercase() != "off",
                    std::sync::atomic::Ordering::Relaxed,
                ),
                "feature_broadcasts" => k_protocol::FEATURE_BROADCASTS.store(
                    value.trim().to_lowercase() != "off",
                    std::sync::atomic::Ordering::Relaxed,
                ),
                "kaposts_operator_addresses" => {
                    // Decode each kaspa address to its x-only pubkey (hex) for matching.
                    let ops: Vec<String> = value
                        .split(['\n', '\r', ',', ' ', '\t'])
                        .filter_map(operator_address_to_xonly)
                        .collect();
                    k_protocol::set_kaposts_operators(ops);
                }
                "broadcast_channels" => {
                    // Runtime-configurable tracked-channel set (present, even empty). Absent
                    // key never reaches here → the processor keeps the compile-time defaults.
                    let channels: Vec<String> = value
                        .split(['\n', '\r', ',', ' ', '\t'])
                        .map(|s| s.trim().to_lowercase())
                        .filter(|s| !s.is_empty())
                        .collect();
                    k_protocol::set_broadcast_channels(channels);
                }
                _ => {}
            }
        }
    }
    // KaPosts personal-mode block/mute denylist (author pubkeys to never store).
    if let Ok(rows) =
        sqlx::query("SELECT encode(pubkey, 'hex') AS pk FROM kachat_kaposts_denylist")
            .fetch_all(flags_pool)
            .await
    {
        let list: Vec<String> = rows
            .iter()
            .map(|r| r.get::<String, _>("pk").to_lowercase())
            .collect();
        k_protocol::set_kaposts_denylist(list);
    }
    // Address blocklist and timeouts: addresses nothing is stored from.
    if let Ok(rows) = sqlx::query(database::BLOCKED_ADDRESSES_SQL)
        .fetch_all(flags_pool)
        .await
    {
        let addresses: Vec<String> = rows
            .iter()
            .map(|r| r.get::<String, _>("address").trim().to_ascii_lowercase())
            .collect();
        let xonly = addresses.iter().filter_map(|a| blocked_address_xonly(a)).collect();
        k_protocol::set_address_blocklist(addresses, xonly);
    }
    // Word filter: words that keep a message from being stored.
    if let Ok(words) = sqlx::query_scalar::<_, String>("SELECT word FROM kachat_word_filter")
        .fetch_all(flags_pool)
        .await
    {
        k_protocol::set_word_filter(words);
    }
}

/// A later cleanup pass reads again this many ids below where the last one stopped: a row whose
/// id was taken just before that pass may have been committed just after it.
const CLEANUP_ID_MARGIN: i64 = 1_000;

/// The highest `id` in `table` (a constant name), or None when it can't be read.
async fn max_id(pool: &database::DbPool, table: &str) -> Option<i64> {
    sqlx::query_scalar::<_, i64>(&format!("SELECT COALESCE(MAX(id), 0) FROM {table}"))
        .fetch_one(pool)
        .await
        .ok()
}

/// Room messages with `id > after` that carry a picture or a kasanova link, deleted. Postgres
/// only picks candidates with cheap tests on the text as stored; the room gates' own tests
/// (`carries_image`, `has_kasanova_link` on `gate_texts`), which read a JSON message's strings
/// decoded, decide, so the cleanup removes what the gates refuse and a JSON escape doesn't hide
/// a link from it. KaPlay's rooms are left alone. Read a page of `CLEAN_ROOMS_PAGE` candidates
/// at a time, by id: the first pass of a start reads every stored row, and fetching every
/// candidate at once (voice notes up to 1 MB each) held them all in memory. Returns (pictures,
/// links) removed.
async fn clean_rooms(pool: &database::DbPool, after: i64) -> Result<(u64, u64), sqlx::Error> {
    let mut removed = (0, 0);
    let mut from = after;
    loop {
        let rows: Vec<(i64, String)> = sqlx::query_as(
            "SELECT id, content FROM kachat_broadcasts \
             WHERE id > $1 AND channel NOT IN ('chess-arena', 'chess-bots', 'kplay-arcade') \
               AND (content ILIKE '%image%' OR content ILIKE '%kasanova%' OR strpos(content, $2) > 0 \
                    OR replace(content, '\\/', '/') ~ $3) \
             ORDER BY id LIMIT $4",
        )
        .bind(from)
        .bind("\\u")
        .bind(k_protocol::IMAGE_MARKER_PATTERN)
        .bind(CLEAN_ROOMS_PAGE)
        .fetch_all(pool)
        .await?;
        let Some(last) = rows.last().map(|(id, _)| *id) else { break };
        let full_page = rows.len() as i64 == CLEAN_ROOMS_PAGE;
        let (mut pictures, mut links) = (Vec::new(), Vec::new());
        for (id, content) in rows {
            if k_protocol::carries_image(&content) {
                pictures.push(id);
            } else if k_protocol::gate_texts(&content).iter().any(|text| k_protocol::has_kasanova_link(text)) {
                links.push(id);
            }
        }
        for (ids, count) in [(&pictures, &mut removed.0), (&links, &mut removed.1)] {
            if !ids.is_empty() {
                *count += sqlx::query("DELETE FROM kachat_broadcasts WHERE id = ANY($1)")
                    .bind(ids)
                    .execute(pool)
                    .await?
                    .rows_affected();
            }
        }
        if !full_page {
            break;
        }
        from = last;
    }
    Ok(removed)
}

/// Candidate room messages `clean_rooms` reads at a time.
const CLEAN_ROOMS_PAGE: i64 = 200;

/// Posts with `id > after` whose text links to kasanova or is a KasanovaGames result (the tag or the v2 signature), deleted and
/// tombstoned so a reindex never stores them again. What hangs off them goes with them: polls, poll votes, votes and the
/// votes' "liked your post" rows, mentions, translations and edits. Returns the posts removed.
async fn clean_kasanova_posts(pool: &database::DbPool, after: i64, now_ms: i64) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar::<_, i64>(
        "WITH gone AS (DELETE FROM k_contents WHERE id > $3 AND (message_text ~* $1 OR message_text ~* $4) RETURNING transaction_id), \
         tombstones AS (INSERT INTO kachat_removed_txs (transaction_id, removed_at) \
           SELECT transaction_id, $2 FROM gone ON CONFLICT (transaction_id) DO NOTHING), \
         polls AS (DELETE FROM k_polls WHERE post_id IN (SELECT transaction_id FROM gone)), \
         poll_votes AS (DELETE FROM k_poll_votes WHERE poll_id IN (SELECT transaction_id FROM gone)), \
         translations AS (DELETE FROM post_translations WHERE post_id IN (SELECT transaction_id FROM gone)), \
         votes AS (DELETE FROM k_votes WHERE post_id IN (SELECT transaction_id FROM gone) RETURNING transaction_id), \
         mentions AS (DELETE FROM k_mentions WHERE content_id IN (SELECT transaction_id FROM gone) \
           OR (content_type = 'vote' AND content_id IN (SELECT transaction_id FROM votes))), \
         edits AS (DELETE FROM k_edits WHERE post_id IN (SELECT transaction_id FROM gone)) \
         SELECT COUNT(*) FROM gone",
    )
    .bind(k_protocol::KASANOVA_LINK_PATTERN)
    .bind(now_ms)
    .bind(after)
    .bind(k_protocol::KASANOVA_GAMES_TAG_PATTERN)
    .fetch_one(pool)
    .await
}

#[tokio::main]
async fn main() -> Result<()> {
    // Initialize tracing with default INFO level
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();

    info!(
        "Starting Transaction Processor v{}",
        env!("CARGO_PKG_VERSION")
    );

    // Parse CLI arguments
    let args = Args::parse();

    // Load configuration from CLI arguments only
    let config = AppConfig::from_args(&args)?;
    crate::push_notify::set_network(&config.network);
    crate::bcast_sender::init(args.node_url.clone());
    info!(
        "Configuration loaded: {} workers, channel: {}, network: {}, reindex: {}",
        config.workers.count,
        config.processing.channel_name,
        config.network,
        if config.reindex_enabled {
            "enabled"
        } else {
            "disabled"
        }
    );
    info!(
        "Database connection: {}:{}/{}",
        config.database.host, config.database.port, config.database.database
    );

    let db_pool = create_pool(&config).await?;
    info!(
        "Database connection pool created with {} max connections",
        config.database.max_connections
    );

    // Initialize database following Simply Kaspa Indexer pattern
    let database = KDbClient::new(db_pool).with_channel(&config.processing.channel_name);

    if args.initialize_db {
        info!("Initializing database");
        database.drop_schema().await.expect("Unable to drop schema");
    }
    database
        .create_schema(args.upgrade_db)
        .await
        .expect("Unable to create schema");

    // Set and verify network type after schema is created/verified
    database
        .set_and_verify_network(&config.network)
        .await
        .expect("Network verification failed");

    let (notification_sender, notification_receiver) = mpsc::unbounded_channel();

    // One queue every worker takes from (queue.rs). The catch-ups, the reindex and the retries
    // feed the same queue the LISTEN channel does.
    let work_queue = SharedQueue::new(notification_receiver);
    let catch_up_sender = notification_sender.clone();
    let retry_sender = notification_sender.clone();
    let worker_pool = WorkerPool::new(work_queue, notification_sender.clone(), database.pool().clone(), config.clone());
    let notification_listener =
        NotificationListener::new(config.clone(), notification_sender, database.pool().clone());

    info!("Starting all components...");

    // Start transaction reindex service
    let reindex_pool = database.pool().clone();
    let reindex_config = config.clone();
    let reindex_handle = tokio::spawn(async move {
        transaction_reindex_service::start_reindex_service(reindex_config, reindex_pool).await;
    });

    // Liveness heartbeat: write the current time to k_vars every 30s so the admin dashboard
    // can show per-service health for the processor (which it can't probe over HTTP). Written
    // only while the listener hears its own ping and no worker is stuck (health.rs): a wedged
    // processor shows as down instead of healthy.
    health::started(bcast_pending::now_ms());
    let heartbeat_pool = database.pool().clone();
    let heartbeat_channel = config.processing.channel_name.clone();
    let _heartbeat_handle = tokio::spawn(async move {
        loop {
            let _ = sqlx::query("SELECT pg_notify($1, $2)")
                .bind(&heartbeat_channel)
                .bind(health::PING)
                .execute(&heartbeat_pool)
                .await;
            let now_ms = bcast_pending::now_ms();
            match health::problem(now_ms) {
                None => {
                    let _ = sqlx::query(
                        "INSERT INTO k_vars (key, value) VALUES ('processor_heartbeat', $1) \
                         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
                    )
                    .bind(now_ms.to_string())
                    .execute(&heartbeat_pool)
                    .await;
                }
                Some(problem) => warn!("Heartbeat not written: {problem}"),
            }
            tokio::time::sleep(std::time::Duration::from_secs(30)).await;
        }
    });

    // Feature-flag refresher: honor the admin dashboard's indexing toggles, denylist and
    // address blocklist (`refresh_flags`), every 15 s. The first refresh runs to completion
    // here, before the catch-up, the re-queue, the pending queue and the workers start: until it
    // has, the switches are at their defaults (all on) and the lists empty, so the first catch-up
    // would store what the operator switched off or blocked.
    let flags_pool = database.pool().clone();
    refresh_flags(&flags_pool).await;
    let _flags_handle = tokio::spawn(async move {
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(15)).await;
            refresh_flags(&flags_pool).await;
        }
    });

    // Denylisted authors purged once more (author_purge.rs): an operator's on-chain block whose
    // purge failed, or whose second pass a restart cut short, takes effect now. Usually nothing
    // is left to purge. Detached: the workers don't wait for it.
    let denylist_pool = database.pool().clone();
    tokio::spawn(async move {
        match author_purge::purge_listed(&denylist_pool, bcast_pending::now_ms()).await {
            Ok((_, 0)) => {}
            Ok((listed, purged)) => info!("Denylist: purged {purged} rows of {listed} listed author(s) left from before the start"),
            Err(e) => warn!("Denylist: start-up purge failed: {e}"),
        }
    });

    // Public-chat sender retry queue (kachat-audits IDX-020): broadcasts whose sender could
    // not be resolved yet are retried here instead of dropped. Detached, loops forever.
    let pending_pool = database.pool().clone();
    let _bcast_pending_handle = tokio::spawn(bcast_pending::run(pending_pool));

    // Missed KaPosts: a reindex of the node's blocks on request (the panel's Indexer tab). What
    // landed while nothing was listening is caught up by the listener each time LISTEN is active
    // (listener.rs), and every few minutes here, for a notification lost any other way
    // (reindex.rs `catch_up`).
    let reindex_sender = catch_up_sender.clone();
    let _reindex_handle = tokio::spawn(reindex::run(database.pool().clone(), reindex_sender));
    let catch_up_pool = database.pool().clone();
    let _catch_up_handle = tokio::spawn(async move {
        loop {
            tokio::time::sleep(reindex::PERIODIC_EVERY).await;
            reindex::prune_seen(bcast_pending::now_ms());
            reindex::catch_up(&catch_up_pool, catch_up_sender.clone(), reindex::CatchUp::Periodic).await;
        }
    });

    // Transactions parked for a later try: a database error, or a vote, edit, poll vote or tip
    // that came before its target (tx_retry.rs).
    let _retry_handle = tokio::spawn(tx_retry::run(database.pool().clone(), retry_sender));

    // Room clean-up, at start and then hourly. Detached: it loops forever and only stops at
    // process exit. Room messages are kept for good, like posts (ROOM_HISTORY_FOREVER.md);
    // `--broadcast-retention-days` above 0 prunes them by age again. KaPlay's rows
    // (`chess-arena`, `chess-bots`, `kplay-arcade`) are always kept: the all-time chess, bot and
    // arcade boards are replayed from them (CHESS_BOT_LEADERBOARD.md, KPLAY_ARCADE_LEADERBOARD.md).
    let prune_pool = database.pool().clone();
    let retention_days = args.broadcast_retention_days;
    let _prune_handle = tokio::spawn(async move {
        let retention_ms: i64 = (retention_days as i64) * 86_400_000;
        // The picture and kasanova cleanups' progress: rows up to these ids were read.
        let mut rooms_after: i64 = 0;
        let mut posts_after: i64 = 0;
        loop {
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as i64)
                .unwrap_or(0);
            // 0 = never by age (a cutoff of now would delete everything).
            let cutoff = (retention_days > 0).then(|| now_ms - retention_ms);
            // Recovered transactions (reindex.rs): a week after a worker consumed them. One never
            // consumed (it keeps failing) goes after 30 days, so the table can't grow for ever;
            // until then every start queues it again (IDX-038).
            let _ = sqlx::query(
                "DELETE FROM kachat_recovered_transactions \
                 WHERE (consumed_at IS NOT NULL AND inserted_at < $1) OR inserted_at < $2",
            )
            .bind(now_ms - 7 * 86_400_000)
            .bind(now_ms - 30 * 86_400_000)
            .execute(&prune_pool)
            .await;
            if let Some(cutoff) = cutoff {
                // Sender deletes: kept as long as the room messages they could remove, or a
                // re-read of the chain would bring a deleted message back.
                let _ = sqlx::query("DELETE FROM kachat_room_deletes WHERE block_time < $1")
                    .bind(cutoff)
                    .execute(&prune_pool)
                    .await;
                match sqlx::query(
                    "DELETE FROM kachat_broadcasts WHERE block_time < $1 AND channel NOT IN ('chess-arena', 'chess-bots', 'kplay-arcade')",
                )
                .bind(cutoff)
                .execute(&prune_pool)
                .await
                {
                    Ok(r) if r.rows_affected() > 0 => info!(
                        "Broadcast retention: pruned {} rows older than {} days",
                        r.rows_affected(),
                        retention_days
                    ),
                    Ok(_) => {}
                    Err(e) => error!("Broadcast retention prune failed: {}", e),
                }
            }
            // Pictures, kasanova links and #KasanovaGames posts stored before the gates refused
            // them (docs/ROOM_IMAGES.md, docs/KASANOVA_LINKS.md). The gates refuse new ones, so the
            // first pass reads every stored row and later ones only the rows added since.
            let room_top = max_id(&prune_pool, "kachat_broadcasts").await;
            match clean_rooms(&prune_pool, rooms_after).await {
                Ok((pictures, links)) => {
                    if pictures > 0 {
                        info!("Room pictures: removed {} stored message(s)", pictures);
                    }
                    if links > 0 {
                        info!("Kasanova links: removed {} stored room message(s)", links);
                    }
                    if let Some(top) = room_top {
                        rooms_after = (top - CLEANUP_ID_MARGIN).max(rooms_after);
                    }
                }
                Err(e) => error!("Room picture and kasanova link cleanup failed: {}", e),
            }
            let post_top = max_id(&prune_pool, "k_contents").await;
            match clean_kasanova_posts(&prune_pool, posts_after, now_ms).await {
                Ok(n) => {
                    if n > 0 {
                        info!("Kasanova links and KasanovaGames results: removed {} stored post(s)", n);
                    }
                    if let Some(top) = post_top {
                        posts_after = (top - CLEANUP_ID_MARGIN).max(posts_after);
                    }
                }
                Err(e) => error!("Kasanova post cleanup failed: {}", e),
            }
            tokio::time::sleep(std::time::Duration::from_secs(3600)).await;
        }
    });

    let listener_handle = tokio::spawn(async move {
        if let Err(e) = notification_listener.start().await {
            error!("Notification listener failed: {}", e);
        }
    });

    let worker_handle = tokio::spawn(async move {
        worker_pool.start().await;
    });

    info!("Transaction Processor started successfully");
    info!(
        "Listening for notifications on channel: {}",
        config.processing.channel_name
    );

    tokio::select! {
        _ = reindex_handle => {
            error!("Transaction reindex service stopped unexpectedly");
        }
        _ = listener_handle => {
            error!("Notification listener stopped unexpectedly");
        }
        _ = worker_handle => {
            error!("Worker pool stopped unexpectedly");
        }
        _ = tokio::signal::ctrl_c() => {
            info!("Received shutdown signal");
        }
    }

    info!("Transaction Processor shutting down");
    Ok(())
}

#[cfg(test)]
mod blocked_address_tests {
    #[test]
    fn a_schnorr_address_gives_its_xonly_key() {
        let x = super::blocked_address_xonly("kaspa:qq77ha90czy6yxxjay5jj2htwgtkftgmxvl3e2m0mj4em585900cycedvprs9");
        assert_eq!(x.map(|k| k.len()), Some(64));
        assert_eq!(super::blocked_address_xonly("kaspa:nope"), None);
    }
}

/// The room and post cleanups against a real Postgres: `KACHAT_TEST_DB=postgres://… cargo test
/// cleanups -- --ignored`. Uses its own tables in a fresh schema.
#[cfg(test)]
mod cleanup_tests {
    use super::database;

    async fn pool() -> database::DbPool {
        let url = std::env::var("KACHAT_TEST_DB").expect("KACHAT_TEST_DB");
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .after_connect(|conn, _| {
                Box::pin(async move { sqlx::query("SET search_path TO cleanup_test").execute(conn).await.map(|_| ()) })
            })
            .connect(&url)
            .await
            .unwrap();
        for sql in [
            "DROP SCHEMA IF EXISTS cleanup_test CASCADE",
            "CREATE SCHEMA cleanup_test",
            "CREATE TABLE kachat_broadcasts (id BIGSERIAL PRIMARY KEY, channel TEXT NOT NULL, content TEXT NOT NULL)",
            "CREATE TABLE k_contents (id BIGSERIAL PRIMARY KEY, transaction_id BYTEA UNIQUE NOT NULL, message_text TEXT)",
            "CREATE TABLE kachat_removed_txs (transaction_id BYTEA PRIMARY KEY, removed_at BIGINT NOT NULL)",
            "CREATE TABLE k_polls (post_id BYTEA PRIMARY KEY)",
            "CREATE TABLE k_poll_votes (transaction_id BYTEA PRIMARY KEY, poll_id BYTEA NOT NULL)",
            "CREATE TABLE post_translations (post_id BYTEA NOT NULL)",
            "CREATE TABLE k_votes (transaction_id BYTEA PRIMARY KEY, post_id BYTEA NOT NULL)",
            "CREATE TABLE k_mentions (id BIGSERIAL, content_id BYTEA NOT NULL, content_type TEXT NOT NULL)",
            "CREATE TABLE k_edits (transaction_id BYTEA PRIMARY KEY, post_id BYTEA NOT NULL)",
        ] {
            sqlx::query(sql).execute(&pool).await.unwrap();
        }
        pool
    }

    async fn room(pool: &database::DbPool, channel: &str, content: &str) -> i64 {
        sqlx::query_scalar("INSERT INTO kachat_broadcasts (channel, content) VALUES ($1, $2) RETURNING id")
            .bind(channel)
            .bind(content)
            .fetch_one(pool)
            .await
            .unwrap()
    }

    async fn rooms_left(pool: &database::DbPool) -> Vec<i64> {
        sqlx::query_scalar("SELECT id FROM kachat_broadcasts ORDER BY id").fetch_all(pool).await.unwrap()
    }

    #[tokio::test]
    #[ignore]
    async fn cleanups() {
        let pool = pool().await;
        let jpeg = format!("x/9j/4AAQSkZJRgABAQAAAQABAAD{}", "A".repeat(120));
        let voice = format!(
            r#"{{"type":"file","mimeType":"audio/webm","content":"data:audio/webm;base64,GkXf{}/9j/{}"}}"#,
            "Q".repeat(40),
            "Z".repeat(150)
        );
        let hello = room(&pool, "kaspa", "hello, nice image").await;
        room(&pool, "kaspa", r#"{"type":"reply","text":"go to kasanova.app"}"#).await;
        room(&pool, "kaspa", &jpeg).await;
        let voice = room(&pool, "kaspa", &voice).await;
        let game = room(&pool, "kplay-arcade", "kasanova.app").await;
        let last = room(&pool, "kaspa", "see KASANOVA.IO").await;
        assert_eq!(super::clean_rooms(&pool, 0).await.unwrap(), (1, 2));
        assert_eq!(rooms_left(&pool).await, vec![hello, voice, game]);
        // A later pass reads only the rows after where the last one stopped.
        let new = room(&pool, "kaspa", "kasanova.app").await;
        // An old id (below where the last pass stopped) is not read again.
        sqlx::query("INSERT INTO kachat_broadcasts (id, channel, content) VALUES (2, 'kaspa', 'kasanova.app')")
            .execute(&pool)
            .await
            .unwrap();
        assert_eq!(super::clean_rooms(&pool, last).await.unwrap(), (0, 1));
        assert!(!rooms_left(&pool).await.contains(&new));
        assert!(rooms_left(&pool).await.contains(&2));

        for sql in [
            "INSERT INTO k_contents (transaction_id, message_text) VALUES ('\\x01', 'see kasanova.io'), ('\\x02', 'fine')",
            "INSERT INTO k_votes VALUES ('\\x11', '\\x01'), ('\\x12', '\\x02')",
            "INSERT INTO k_mentions (content_id, content_type) VALUES ('\\x01', 'post'), ('\\x11', 'vote'), ('\\x12', 'vote')",
            "INSERT INTO k_polls VALUES ('\\x01')",
            "INSERT INTO k_poll_votes VALUES ('\\x21', '\\x01')",
            "INSERT INTO post_translations VALUES ('\\x01')",
            "INSERT INTO k_edits VALUES ('\\x31', '\\x01')",
        ] {
            sqlx::query(sql).execute(&pool).await.unwrap();
        }
        assert_eq!(super::clean_kasanova_posts(&pool, 0, 5).await.unwrap(), 1);
        let mentions: Vec<Vec<u8>> =
            sqlx::query_scalar("SELECT content_id FROM k_mentions ORDER BY id").fetch_all(&pool).await.unwrap();
        assert_eq!(mentions, vec![vec![0x12u8]]);
        for table in ["k_polls", "k_poll_votes", "post_translations", "k_edits"] {
            let n: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {table}")).fetch_one(&pool).await.unwrap();
            assert_eq!(n, 0, "{table}");
        }
        let tombstones: Vec<Vec<u8>> =
            sqlx::query_scalar("SELECT transaction_id FROM kachat_removed_txs").fetch_all(&pool).await.unwrap();
        assert_eq!(tombstones, vec![vec![1u8]]);
    }
}
