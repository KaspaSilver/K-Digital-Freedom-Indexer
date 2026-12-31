//! Recovering KaPosts the processor missed (the 2026-10-20 outage: two days with no posts,
//! replies, votes, follows, profiles or tips indexed).
//!
//! The processor only ever learns about a transaction from the ingester's insert trigger, and the
//! ingester keeps raw transactions for an hour. Two ways back in:
//!
//! - `catch_up`: every time LISTEN is active (the first time, after each lost connection) and
//!   every few minutes, the KaChat transactions still in that hour this process has not queued
//!   yet are queued, which covers a restart, a listener reconnect or a short outage without
//!   anyone doing anything.
//! - `run`: a reindex on request (`k_vars` key `kaposts_reindex_request`, written by the admin
//!   API from the panel's Indexer tab). It walks every block the node still holds, from its
//!   pruning point to the tip, stores the KaChat transactions it finds that are not indexed yet
//!   in `kachat_recovered_transactions` (its own table: the ingester prunes `transactions` by
//!   block time every hour, so an old row put there would be gone before a worker read it,
//!   kachat-audits IDX-036) and queues them to the workers like the LISTEN channel does. Workers
//!   read the row from that table when `transactions` has none. Progress is in
//!   `kaposts_reindex_status`; a status left at "running" by a restart mid-walk is marked failed
//!   at the next start (IDX-037).
//!
//! Order does not matter: profiles keep the newest by block time, and a follow, block, vote or
//! unvote is ignored when a newer opposing action is known (k_protocol.rs, IDX-035). Content the
//! operator removed (`kachat_removed_txs`) counts as done and is never stored again. Pushes stay
//! quiet for both kinds of re-queued row (worker.rs): a reindexed like is history, and a catch-up
//! row may already have been pushed before the restart (the push service's dedup is in memory).
//! Live transactions push unless they are more than 30 minutes old (the ingester's backlog
//! after an outage).

use crate::bcast_pending::now_ms;
use crate::database::DbPool;
use anyhow::{anyhow, Result};
use kaspa_rpc_core::api::rpc::RpcApi;
use serde_json::{json, Value};
use sqlx::Row;
use std::time::Duration;
use tokio::sync::mpsc;
use tracing::{info, warn};

pub const REQUEST_KEY: &str = "kaposts_reindex_request";
pub const STATUS_KEY: &str = "kaposts_reindex_status";
const PREFIXES: [&[u8]; 2] = [b"kchat:1:", b"ciph_msg:1:bcast:"];
/// How often the request key is looked at.
const POLL: Duration = Duration::from_secs(5);
/// A breath between pages, so a reindex never crowds the node's live callers.
const PAGE_PAUSE: Duration = Duration::from_millis(10);

async fn get_var(pool: &DbPool, key: &str) -> Option<String> {
    sqlx::query("SELECT value FROM k_vars WHERE key = $1")
        .bind(key)
        .fetch_optional(pool)
        .await
        .ok()
        .flatten()
        .map(|r| r.get::<String, _>("value"))
}

async fn set_var(pool: &DbPool, key: &str, value: &str) {
    if let Err(e) = sqlx::query(
        "INSERT INTO k_vars (key, value) VALUES ($1, $2) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
    )
    .bind(key)
    .bind(value)
    .execute(pool)
    .await
    {
        warn!("reindex: could not write {key}: {e}");
    }
}

async fn del_var(pool: &DbPool, key: &str) {
    let _ = sqlx::query("DELETE FROM k_vars WHERE key = $1").bind(key).execute(pool).await;
}

/// What the panel shows while a reindex runs and after.
#[derive(Default)]
struct Status {
    state: &'static str,
    started_at: i64,
    finished_at: Option<i64>,
    blocks: u64,
    found: u64,
    queued: u64,
    oldest_ms: Option<i64>,
    newest_ms: Option<i64>,
    error: Option<String>,
}

impl Status {
    fn json(&self) -> String {
        json!({
            "state": self.state,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "blocks": self.blocks,
            "found": self.found,
            "queued": self.queued,
            "oldest_ms": self.oldest_ms,
            "newest_ms": self.newest_ms,
            "error": self.error,
        })
        .to_string()
    }
}

fn is_kachat(payload: &[u8]) -> bool {
    PREFIXES.iter().any(|p| payload.starts_with(p))
}

/// A walk that was still "running" when the processor stopped (a restart mid-walk, an
/// update) would otherwise read as running forever, and the admin refuses a new request while
/// one runs (kachat-audits IDX-037).
async fn reset_stale_status(pool: &DbPool) {
    let Some(raw) = get_var(pool, STATUS_KEY).await else { return };
    let Ok(mut v) = serde_json::from_str::<Value>(&raw) else { return };
    if v["state"].as_str() != Some("running") {
        return;
    }
    v["state"] = json!("failed");
    v["error"] = json!("interrupted: the processor restarted during the walk; run it again");
    v["finished_at"] = json!(now_ms());
    set_var(pool, STATUS_KEY, &v.to_string()).await;
    warn!("reindex: a walk was running when the processor last stopped; marked failed");
}

/// Recovered rows no worker has consumed yet - a restart while the queue (memory only) was still
/// draining - are queued again at every start, oldest first (kachat-audits IDX-038). Processing
/// is idempotent, so a row consumed just before the restart is a no-op.
async fn requeue_unconsumed(pool: &DbPool, queue: &mpsc::UnboundedSender<String>) {
    let rows = sqlx::query(
        "SELECT transaction_id FROM kachat_recovered_transactions WHERE consumed_at IS NULL ORDER BY block_time",
    )
    .fetch_all(pool)
    .await;
    match rows {
        Ok(rows) if !rows.is_empty() => {
            let n = rows.len();
            for r in rows {
                let id: Vec<u8> = r.get("transaction_id");
                if queue.send(hex::encode(id)).is_err() {
                    return;
                }
            }
            info!("reindex: {n} recovered transaction(s) not yet processed, queued again");
        }
        Ok(_) => {}
        Err(e) => warn!("reindex: could not read unprocessed recovered transactions: {e}"),
    }
}

/// Waits for a request, runs it, records how it went; for the life of the processor.
pub async fn run(pool: DbPool, queue: mpsc::UnboundedSender<String>) {
    reset_stale_status(&pool).await;
    requeue_unconsumed(&pool, &queue).await;
    loop {
        tokio::time::sleep(POLL).await;
        let Some(req) = get_var(&pool, REQUEST_KEY).await else { continue };
        // Claimed before it runs: a crash half way must not start it again on every boot.
        del_var(&pool, REQUEST_KEY).await;
        let from_ms = serde_json::from_str::<Value>(&req).ok().and_then(|v| v["from_ms"].as_i64());
        let mut st = Status { state: "running", started_at: now_ms(), ..Default::default() };
        set_var(&pool, STATUS_KEY, &st.json()).await;
        info!("reindex: starting a walk of the node's blocks{}", from_ms.map(|f| format!(" from {f}")).unwrap_or_default());
        match walk(&pool, &queue, from_ms, &mut st).await {
            Ok(()) => {
                st.state = "done";
                info!("reindex: done: {} blocks, {} KaChat transactions seen, {} queued for indexing", st.blocks, st.found, st.queued);
            }
            Err(e) => {
                st.state = "failed";
                st.error = Some(format!("{e:#}"));
                warn!("reindex: failed after {} blocks: {e:#}", st.blocks);
            }
        }
        st.finished_at = Some(now_ms());
        set_var(&pool, STATUS_KEY, &st.json()).await;
    }
}

/// Already in one of the processor's tables under this transaction id: indexed, nothing to do.
/// A recovered row counts only once a worker consumed it - an unconsumed one is queued again
/// (IDX-038). A delete counts once its tombstone exists (IDX-039). A transaction whose content
/// the operator removed (`kachat_removed_txs`) is done too: a reindex never brings it back. Not
/// a `retraction` (`payload_retracts_only`: a delete, unquote, unvote, unfollow, unblock or room
/// delete), which is never tombstoned now: one an earlier build tombstoned is applied again.
async fn already_indexed(pool: &DbPool, tx_id: &[u8], retraction: bool) -> Result<bool> {
    let hit: Option<i32> = sqlx::query_scalar(
        "SELECT 1 FROM k_contents WHERE transaction_id = $1          UNION ALL SELECT 1 FROM k_broadcasts WHERE transaction_id = $1          UNION ALL SELECT 1 FROM k_votes WHERE transaction_id = $1          UNION ALL SELECT 1 FROM k_follows WHERE transaction_id = $1          UNION ALL SELECT 1 FROM k_blocks WHERE transaction_id = $1          UNION ALL SELECT 1 FROM kachat_broadcasts WHERE transaction_id = $1          UNION ALL SELECT 1 FROM kachat_recovered_transactions WHERE transaction_id = $1 AND consumed_at IS NOT NULL          UNION ALL SELECT 1 FROM kachat_delete_tombstones WHERE transaction_id = $1          UNION ALL SELECT 1 FROM kachat_removed_txs WHERE transaction_id = $1 AND NOT $2          LIMIT 1",
    )
    .bind(tx_id)
    .bind(retraction)
    .fetch_optional(pool)
    .await?;
    Ok(hit.is_some())
}

/// K-network signatures into `kachat_k_signatures`, each kept at its earliest block time.
async fn record_k_signatures(pool: &DbPool, sigs: std::collections::HashMap<Vec<u8>, i64>) -> Result<()> {
    if sigs.is_empty() {
        return Ok(());
    }
    let (sigs, times): (Vec<Vec<u8>>, Vec<i64>) = sigs.into_iter().unzip();
    sqlx::query(
        "INSERT INTO kachat_k_signatures (sender_signature, block_time) \
         SELECT * FROM unnest($1::bytea[], $2::bigint[]) \
         ON CONFLICT (sender_signature) DO UPDATE \
             SET block_time = LEAST(kachat_k_signatures.block_time, EXCLUDED.block_time) \
             WHERE EXCLUDED.block_time < kachat_k_signatures.block_time",
    )
    .bind(&sigs)
    .bind(&times)
    .execute(pool)
    .await?;
    Ok(())
}

/// Pruning point to tip, a page of blocks at a time.
async fn walk(pool: &DbPool, queue: &mpsc::UnboundedSender<String>, from_ms: Option<i64>, st: &mut Status) -> Result<()> {
    let node = crate::bcast_sender::node().ok_or_else(|| anyhow!("no node is configured (KASPA_NODE_WBORSH_URL)"))?;
    if !node.is_connected() {
        return Err(anyhow!("the node is not connected"));
    }
    let dag = node.get_block_dag_info().await.map_err(|e| anyhow!("get_block_dag_info: {e}"))?;
    let mut low = dag.pruning_point_hash;
    let mut pages: u64 = 0;
    loop {
        let page = node.get_blocks(Some(low), true, true).await.map_err(|e| anyhow!("get_blocks: {e}"))?;
        // A page is low itself plus what follows it; low alone means the tip.
        if page.blocks.len() <= 1 {
            break;
        }
        // K-network signatures in this page (earliest block time each): the walk sees every
        // block the node holds, so it records the ones the trigger never saw (k_protocol.rs
        // `k_network_signature`).
        let mut k_sigs: std::collections::HashMap<Vec<u8>, i64> = std::collections::HashMap::new();
        for block in &page.blocks {
            let hash = block.header.hash;
            let at = block.header.timestamp as i64;
            st.blocks += 1;
            st.oldest_ms = Some(st.oldest_ms.map_or(at, |o| o.min(at)));
            st.newest_ms = Some(st.newest_ms.map_or(at, |n| n.max(at)));
            for tx in &block.transactions {
                if let Some(sig) = crate::k_protocol::k_network_signature(&tx.payload) {
                    let first = k_sigs.entry(sig).or_insert(at);
                    *first = (*first).min(at);
                }
            }
            if from_ms.is_some_and(|from| at < from) {
                continue;
            }
            for tx in &block.transactions {
                if !is_kachat(&tx.payload) {
                    continue;
                }
                let Some(v) = &tx.verbose_data else { continue };
                st.found += 1;
                let id = v.transaction_id.as_bytes().to_vec();
                // Edits, tips, polls and unfollows leave rows the check does not look at (or none
                // at all): those are queued again, which the guards make harmless.
                if already_indexed(pool, &id, crate::k_protocol::payload_retracts_only(&tx.payload)).await? {
                    continue;
                }
                // A row stored by an earlier walk but never consumed (a restart mid-drain) is
                // queued again and its prune clock restarted (IDX-038).
                let r = sqlx::query(
                    "INSERT INTO kachat_recovered_transactions (transaction_id, payload, block_time, block_hash, inserted_at) \
                     VALUES ($1, $2, $3, $4, $5) ON CONFLICT (transaction_id) DO UPDATE SET inserted_at = EXCLUDED.inserted_at \
                     WHERE kachat_recovered_transactions.consumed_at IS NULL",
                )
                .bind(&id)
                .bind(tx.payload.clone())
                .bind(v.block_time as i64)
                .bind(hash.as_bytes().to_vec())
                .bind(now_ms())
                .execute(pool)
                .await?;
                if r.rows_affected() > 0 {
                    st.queued += 1;
                    if queue.send(hex::encode(&id)).is_err() {
                        return Err(anyhow!("the worker queue is closed"));
                    }
                }
            }
        }
        record_k_signatures(pool, k_sigs).await?;
        let Some(last) = page.block_hashes.last().copied() else { break };
        if last == low {
            break;
        }
        low = last;
        pages += 1;
        if pages % 50 == 0 {
            set_var(pool, STATUS_KEY, &st.json()).await;
        }
        tokio::time::sleep(PAGE_PAUSE).await;
    }
    Ok(())
}

/// Transaction ids the startup catch-up re-queued and a worker has not taken yet.
static CATCH_UP: std::sync::LazyLock<std::sync::Mutex<std::collections::HashSet<String>>> =
    std::sync::LazyLock::new(Default::default);

/// Whether `tx_id` came from the startup catch-up (and forget it): its pushes stay quiet.
pub fn take_catch_up(tx_id: &str) -> bool {
    CATCH_UP.lock().map(|mut set| set.remove(tx_id)).unwrap_or(false)
}

/// Every transaction id the listener or a catch-up queued, with when (ms), kept `SEEN_KEEP_MS`:
/// a catch-up queues only what this process never saw, so one after a reconnect, or the
/// periodic one, does not process again what the notifications already brought.
static SEEN: std::sync::LazyLock<std::sync::Mutex<std::collections::HashMap<String, i64>>> =
    std::sync::LazyLock::new(Default::default);

/// Longer than any catch-up window (the ingester's hour).
const SEEN_KEEP_MS: i64 = 2 * 3_600_000;

/// Records `tx_id` as queued; false when it already was (so it is not queued twice).
pub fn note_seen(tx_id: &str) -> bool {
    let Ok(mut seen) = SEEN.lock() else { return true };
    match seen.entry(tx_id.to_string()) {
        std::collections::hash_map::Entry::Occupied(_) => false,
        std::collections::hash_map::Entry::Vacant(slot) => {
            slot.insert(now_ms());
            true
        }
    }
}

/// Forgets ids queued more than `SEEN_KEEP_MS` ago.
pub fn prune_seen(now: i64) {
    if let Ok(mut seen) = SEEN.lock() {
        seen.retain(|_, at| *at > now - SEEN_KEEP_MS);
    }
}

/// Why a catch-up runs, which decides how far back it reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CatchUp {
    /// The first LISTEN of this process: the whole hour the ingester keeps. Its rows push
    /// nothing (they may have been pushed before the restart; the push service's dedup is in
    /// memory).
    Startup,
    /// LISTEN again after the connection was lost at `lost_at` (ms).
    Reconnect { lost_at: i64 },
    /// The safety pass every `PERIODIC_EVERY` (main.rs): a notification lost any other way.
    Periodic,
}

/// How far before a lost connection a reconnect's catch-up reads, and how far back the periodic
/// one reads. Rows are found by block time, not by when the ingester inserted them, and an
/// ingester working through a backlog inserts rows with older block times.
const LOOKBACK_MS: i64 = 30 * 60_000;
/// How often the periodic catch-up runs (main.rs).
pub const PERIODIC_EVERY: std::time::Duration = std::time::Duration::from_secs(300);

/// Where a catch-up starts reading (block time, ms), never before the ingester's hour.
fn catch_up_since(mode: CatchUp, now: i64) -> i64 {
    let hour_ago = now - 3_600_000;
    match mode {
        CatchUp::Startup => hour_ago,
        CatchUp::Reconnect { lost_at } => (lost_at - LOOKBACK_MS).max(hour_ago),
        CatchUp::Periodic => now - LOOKBACK_MS,
    }
}

/// The start of a tombstoned payload the catch-up reads, enough to tell a retraction
/// (`payload_retracts_only`).
const RETRACTION_HEAD_BYTES: i32 = 1024;

/// The KaChat transactions still in `transactions` since `catch_up_since(mode)` that this
/// process has not queued yet, queued. The writes they lead to are idempotent, so nothing is
/// doubled; anything already indexed is a quick no-op. A tombstoned transaction
/// (`kachat_removed_txs`: removed by the operator, or dropped for a blocked or timed-out
/// address) is skipped, so a block or timeout that ended before the restart brings none of it
/// back; a retraction is still queued (see `already_indexed`). A denylisted author's dropped
/// transactions are not tombstoned: queued again, they are dropped again while the author is
/// listed, and stored once the author is removed. Runs once LISTEN is active (listener.rs), so
/// nothing inserted between the two is missed. The payload's start is compared as bytes:
/// hex-encoding every payload of the hour to read its first bytes was the costly part.
pub async fn catch_up(pool: &DbPool, queue: mpsc::UnboundedSender<String>, mode: CatchUp) {
    let since = catch_up_since(mode, now_ms());
    let rows = sqlx::query(
        "SELECT t.transaction_id, \
                CASE WHEN EXISTS (SELECT 1 FROM kachat_removed_txs r WHERE r.transaction_id = t.transaction_id) \
                     THEN substring(t.payload FROM 1 FOR $2) END AS removed_head \
         FROM transactions t \
         WHERE t.block_time > $1 AND t.payload IS NOT NULL \
           AND (substring(t.payload FROM 1 FOR 8) = 'kchat:1:'::bytea \
                OR substring(t.payload FROM 1 FOR 17) = 'ciph_msg:1:bcast:'::bytea) \
         ORDER BY t.block_time",
    )
    .bind(since)
    .bind(RETRACTION_HEAD_BYTES)
    .fetch_all(pool)
    .await;
    match rows {
        Ok(rows) => {
            let (mut queued, mut removed) = (0usize, 0usize);
            for r in rows {
                let head: Option<Vec<u8>> = r.get("removed_head");
                if head.is_some_and(|head| !crate::k_protocol::payload_retracts_only(&head)) {
                    removed += 1;
                    continue;
                }
                let id = hex::encode(r.get::<Vec<u8>, _>("transaction_id"));
                if !note_seen(&id) {
                    continue;
                }
                if mode == CatchUp::Startup {
                    if let Ok(mut set) = CATCH_UP.lock() {
                        set.insert(id.clone());
                    }
                }
                if queue.send(id).is_err() {
                    break;
                }
                queued += 1;
            }
            match mode {
                CatchUp::Startup => info!(
                    "startup catch-up: {queued} KaChat transaction(s) from the last hour queued again, {removed} tombstoned skipped"
                ),
                CatchUp::Reconnect { .. } => info!(
                    "reconnect catch-up: {queued} KaChat transaction(s) missed while the listener was away queued, {removed} tombstoned skipped"
                ),
                CatchUp::Periodic if queued > 0 => warn!(
                    "periodic catch-up: {queued} KaChat transaction(s) whose notification never came queued"
                ),
                CatchUp::Periodic => {}
            }
        }
        Err(e) => warn!("catch-up ({mode:?}): {e}"),
    }
}

/// The restart catch-up against a real Postgres: `KACHAT_TEST_DB=postgres://… cargo test
/// catch_up -- --ignored`. Uses its own tables in a fresh schema.
#[cfg(test)]
mod catch_up_tests {
    use super::*;

    #[tokio::test]
    #[ignore]
    async fn catch_up_skips_tombstones_but_not_retractions() {
        let url = std::env::var("KACHAT_TEST_DB").expect("KACHAT_TEST_DB");
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .after_connect(|conn, _| {
                Box::pin(async move { sqlx::query("SET search_path TO catch_up_test").execute(conn).await.map(|_| ()) })
            })
            .connect(&url)
            .await
            .unwrap();
        for sql in [
            "DROP SCHEMA IF EXISTS catch_up_test CASCADE",
            "CREATE SCHEMA catch_up_test",
            "CREATE TABLE transactions (transaction_id BYTEA PRIMARY KEY, payload BYTEA, block_time BIGINT)",
            "CREATE TABLE kachat_removed_txs (transaction_id BYTEA PRIMARY KEY, removed_at BIGINT NOT NULL)",
        ] {
            sqlx::query(sql).execute(&pool).await.unwrap();
        }
        let pk = format!("02{}", "a".repeat(64));
        let sig = "b".repeat(128);
        let target = "c".repeat(64);
        let rows: [(u8, String, bool); 6] = [
            (1, format!("kchat:1:vote:{pk}:{sig}:{target}:upvote:{pk}"), true),
            (2, format!("kchat:1:delete:{pk}:{sig}:{target}"), true),
            (3, format!("kchat:1:vote:{pk}:{sig}:{target}:upvote:{pk}"), false),
            (4, format!(r#"kchat:1:bcast:kaspa:{{"type":"delete","targetTxId":"{target}"}}"#), true),
            (5, "kchat:1:bcast:kaspa:hello".to_string(), true),
            (6, "something else".to_string(), false),
        ];
        let now = now_ms();
        for (n, payload, removed) in &rows {
            sqlx::query("INSERT INTO transactions VALUES ($1, $2, $3)")
                .bind(vec![*n; 32])
                .bind(payload.as_bytes())
                .bind(now)
                .execute(&pool)
                .await
                .unwrap();
            if *removed {
                sqlx::query("INSERT INTO kachat_removed_txs VALUES ($1, 0)").bind(vec![*n; 32]).execute(&pool).await.unwrap();
            }
        }
        let (tx, mut rx) = mpsc::unbounded_channel();
        catch_up(&pool, tx.clone(), CatchUp::Startup).await;
        let mut queued = Vec::new();
        while let Ok(id) = rx.try_recv() {
            assert!(take_catch_up(&id), "startup rows are quiet");
            queued.push(hex::decode(id).unwrap()[0]);
        }
        queued.sort();
        assert_eq!(queued, vec![2, 3, 4]);
        // A later catch-up queues only what was not queued before.
        sqlx::query("INSERT INTO transactions VALUES ($1, 'kchat:1:post:x'::bytea, $2)")
            .bind(vec![7u8; 32])
            .bind(now)
            .execute(&pool)
            .await
            .unwrap();
        catch_up(&pool, tx, CatchUp::Reconnect { lost_at: now }).await;
        let again: Vec<String> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
        assert_eq!(again, vec![hex::encode([7u8; 32])]);
        assert!(!take_catch_up(&again[0]), "a reconnect's rows push as usual");
    }
}

#[cfg(test)]
mod seen_tests {
    use super::*;

    #[test]
    fn a_transaction_is_queued_once() {
        let id = "seen-test-unique-id";
        assert!(note_seen(id));
        assert!(!note_seen(id));
        // Only what was queued longer ago than the keep time is forgotten.
        SEEN.lock().unwrap().insert("seen-test-old-id".to_string(), now_ms() - SEEN_KEEP_MS - 1);
        prune_seen(now_ms());
        assert!(!note_seen(id));
        assert!(note_seen("seen-test-old-id"), "forgotten after the keep time");
    }

    #[test]
    fn catch_up_windows() {
        let now = 100 * 3_600_000;
        assert_eq!(catch_up_since(CatchUp::Startup, now), now - 3_600_000);
        assert_eq!(catch_up_since(CatchUp::Periodic, now), now - LOOKBACK_MS);
        assert_eq!(catch_up_since(CatchUp::Reconnect { lost_at: now - 60_000 }, now), now - 60_000 - LOOKBACK_MS);
        assert_eq!(catch_up_since(CatchUp::Reconnect { lost_at: now - 10 * 3_600_000 }, now), now - 3_600_000);
    }
}
