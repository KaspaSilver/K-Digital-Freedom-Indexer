//! Transactions parked for a later try, in `kachat_tx_retry` (database.rs).
//!
//! Two kinds, by `reason`:
//!
//! - `target`: a vote, edit, poll vote or tip processed before the content it names is indexed.
//!   Workers run in parallel and a reindex queues a post and its likes microseconds apart, so
//!   "not indexed" is often "not indexed yet": dropping it lost the like for good (and a
//!   reindex's recovered row was marked consumed, so no later reindex brought it back). It is
//!   tried again as soon as a post, reply, quote or poll with that id is stored
//!   (`target_arrived`), and otherwise on a slow schedule, for `TARGET_MAX_AGE_MS`. Content that
//!   never comes (a K-network post, a removed or deleted one) gives up then.
//! - `error`: processing failed on the database (a deadlock between concurrent writes, a dropped
//!   connection, a pool timeout). Tried again with backoff, `MAX_ERROR_ATTEMPTS` times.
//!
//! A retry goes back through the worker queue like a notification: the worker reads the row from
//! `transactions`, or from here once the ingester pruned it (`fetch_transaction`), processes it
//! the same way, and removes the row once it went through. A reindex-recovered row is not marked
//! consumed while it is parked.

use crate::database::{DbPool, Transaction};
use anyhow::Result;
use sqlx::Row;
use std::time::Duration;
use tokio::sync::{Notify, mpsc};
use tracing::{error, info, warn};

pub const REASON_TARGET: &str = "target";
pub const REASON_ERROR: &str = "error";

/// A target-less action is kept this long, then given up.
pub const TARGET_MAX_AGE_MS: i64 = 6 * 3_600_000;
/// Database errors are tried again this many times (about 40 minutes in all), then given up.
pub const MAX_ERROR_ATTEMPTS: i32 = 10;
/// Once handed to the workers, a row is not handed out again for this long: the worker's
/// outcome (removed, or parked again with its next time) normally comes well before.
const IN_FLIGHT_MS: i64 = 120_000;
/// Rows handed out per pass.
const BATCH: i64 = 100;

static WAKE: Notify = Notify::const_new();

/// Delay before the next try after `attempts` tries, by reason. A target-less action is tried
/// again 2 s after it was parked (its target may have been stored by another worker between the
/// look-up and the park, too early for `target_arrived` to find the row), then every 30 s
/// doubling up to 30 min; an error after 5 s doubling up to 5 min.
pub fn backoff_ms(reason: &str, attempts: i32) -> i64 {
    let attempts = attempts.clamp(1, 20) as u32;
    if reason == REASON_TARGET {
        if attempts <= 1 {
            return 2_000;
        }
        (30_000i64 << (attempts - 2).min(10)).min(1_800_000)
    } else {
        (5_000i64 << (attempts - 1).min(10)).min(300_000)
    }
}

/// Whether a row that has now been tried `attempts` times, first parked at `first_seen`, is
/// given up.
pub fn exhausted(reason: &str, first_seen: i64, attempts: i32, now: i64) -> bool {
    if reason == REASON_TARGET {
        now - first_seen >= TARGET_MAX_AGE_MS
    } else {
        attempts >= MAX_ERROR_ATTEMPTS
    }
}

/// What `park` did.
#[derive(Debug, PartialEq, Eq)]
pub enum Parked {
    /// Kept; tried again later.
    Kept,
    /// Tried long enough: the row is gone and the transaction dropped.
    GaveUp,
}

/// Park `tx` (or count one more try of a row already parked). `quiet`: its pushes were quiet
/// this time (a startup catch-up row), so they stay quiet on a retry.
pub async fn park(
    pool: &DbPool,
    tx: &Transaction,
    reason: &str,
    target: Option<&[u8]>,
    quiet: bool,
    why: &str,
) -> Result<Parked> {
    let id = hex::decode(&tx.transaction_id)?;
    let payload = hex::decode(tx.payload.as_deref().unwrap_or_default())?;
    let now = crate::bcast_pending::now_ms();
    let row = sqlx::query(
        "INSERT INTO kachat_tx_retry \
             (transaction_id, payload, block_time, block_hash, recovered, quiet, reason, target_id, \
              first_seen, attempts, next_at, last_error) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 1, $10, $11) \
         ON CONFLICT (transaction_id) DO UPDATE SET \
             attempts = CASE WHEN kachat_tx_retry.reason = EXCLUDED.reason \
                             THEN kachat_tx_retry.attempts + 1 ELSE 1 END, \
             first_seen = CASE WHEN kachat_tx_retry.reason = EXCLUDED.reason \
                               THEN kachat_tx_retry.first_seen ELSE EXCLUDED.first_seen END, \
             reason = EXCLUDED.reason, \
             target_id = EXCLUDED.target_id, last_error = EXCLUDED.last_error, \
             block_hash = COALESCE(kachat_tx_retry.block_hash, EXCLUDED.block_hash), \
             quiet = kachat_tx_retry.quiet OR EXCLUDED.quiet \
         RETURNING attempts, first_seen",
    )
    .bind(&id)
    .bind(&payload)
    .bind(tx.block_time)
    .bind(&tx.block_hash)
    .bind(tx.recovered)
    .bind(quiet || tx.parked_quiet)
    .bind(reason)
    .bind(target)
    .bind(now)
    .bind(now + backoff_ms(reason, 1))
    .bind(why)
    .fetch_one(pool)
    .await?;
    let attempts: i32 = row.get("attempts");
    let first_seen: i64 = row.get("first_seen");
    if exhausted(reason, first_seen, attempts, now) {
        sqlx::query("DELETE FROM kachat_tx_retry WHERE transaction_id = $1").bind(&id).execute(pool).await?;
        return Ok(Parked::GaveUp);
    }
    sqlx::query("UPDATE kachat_tx_retry SET next_at = $2 WHERE transaction_id = $1")
        .bind(&id)
        .bind(now + backoff_ms(reason, attempts))
        .execute(pool)
        .await?;
    Ok(Parked::Kept)
}

/// A parked row went through: remove it.
pub async fn done(pool: &DbPool, transaction_id: &str) -> Result<()> {
    sqlx::query("DELETE FROM kachat_tx_retry WHERE transaction_id = $1")
        .bind(hex::decode(transaction_id)?)
        .execute(pool)
        .await?;
    Ok(())
}

/// Content `content_id` was just stored: what waits for it is tried now.
pub async fn target_arrived(pool: &DbPool, content_id: &[u8]) -> Result<()> {
    let n = sqlx::query("UPDATE kachat_tx_retry SET next_at = 0 WHERE target_id = $1 AND reason = $2")
        .bind(content_id)
        .bind(REASON_TARGET)
        .execute(pool)
        .await?
        .rows_affected();
    if n > 0 {
        WAKE.notify_one();
    }
    Ok(())
}

/// The kinds that store content another action can name (a post, reply, quote or poll), read
/// from the payload's start: `target_arrived` is asked only for these.
pub fn stores_target(payload: &str) -> bool {
    ["kchat:1:post:", "kchat:1:reply:", "kchat:1:quote:", "kchat:1:poll:"].iter().any(|p| payload.starts_with(p))
}

/// Hands rows that are due to the workers, for the life of the processor.
pub async fn run(pool: DbPool, queue: mpsc::UnboundedSender<String>) {
    loop {
        let now = crate::bcast_pending::now_ms();
        // Claimed and handed out in one statement: the next pass does not hand them out again.
        let rows = sqlx::query_scalar::<_, Vec<u8>>(
            "UPDATE kachat_tx_retry SET next_at = $2 \
             WHERE transaction_id IN (SELECT transaction_id FROM kachat_tx_retry WHERE next_at <= $1 \
                                      ORDER BY next_at LIMIT $3) \
             RETURNING transaction_id",
        )
        .bind(now)
        .bind(now + IN_FLIGHT_MS)
        .bind(BATCH)
        .fetch_all(&pool)
        .await;
        match rows {
            Ok(rows) => {
                if !rows.is_empty() {
                    info!("Retry: {} parked transaction(s) handed to the workers again", rows.len());
                }
                for id in &rows {
                    if queue.send(hex::encode(id)).is_err() {
                        error!("Retry: the worker queue is closed");
                        return;
                    }
                }
                if rows.len() as i64 == BATCH {
                    continue;
                }
            }
            Err(e) => warn!("Retry: reading the parked transactions failed: {e}"),
        }
        let _ = tokio::time::timeout(Duration::from_secs(5), WAKE.notified()).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_missing_target_is_tried_soon_then_slowly() {
        assert_eq!(backoff_ms(REASON_TARGET, 1), 2_000);
        assert_eq!(backoff_ms(REASON_TARGET, 2), 30_000);
        assert_eq!(backoff_ms(REASON_TARGET, 3), 60_000);
        assert_eq!(backoff_ms(REASON_TARGET, 40), 1_800_000);
    }

    #[test]
    fn an_error_backs_off_to_five_minutes() {
        assert_eq!(backoff_ms(REASON_ERROR, 1), 5_000);
        assert_eq!(backoff_ms(REASON_ERROR, 2), 10_000);
        assert_eq!(backoff_ms(REASON_ERROR, 7), 300_000);
        assert_eq!(backoff_ms(REASON_ERROR, 0), 5_000);
    }

    #[test]
    fn retries_are_bounded() {
        let t0 = 1_000_000;
        assert!(!exhausted(REASON_TARGET, t0, 500, t0 + TARGET_MAX_AGE_MS - 1));
        assert!(exhausted(REASON_TARGET, t0, 1, t0 + TARGET_MAX_AGE_MS));
        assert!(!exhausted(REASON_ERROR, t0, MAX_ERROR_ATTEMPTS - 1, t0 + 10 * TARGET_MAX_AGE_MS));
        assert!(exhausted(REASON_ERROR, t0, MAX_ERROR_ATTEMPTS, t0));
    }

    #[test]
    fn only_content_kinds_wake_their_waiters() {
        assert!(stores_target("kchat:1:post:x"));
        assert!(stores_target("kchat:1:poll:x"));
        assert!(!stores_target("kchat:1:pollvote:x"));
        assert!(!stores_target("kchat:1:vote:x"));
        assert!(!stores_target("kchat:1:bcast:kaspa:hi"));
    }
}
