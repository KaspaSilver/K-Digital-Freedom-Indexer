//! /api/scheduled-posts: every post queued with the webserver's scheduler (`k_scheduled_posts`),
//! read only (docs/SCHEDULED_POSTS_ADMIN.md). The public `/scheduled-posts` lists one key's.

use axum::{
    Json,
    extract::{Query, State},
};
use serde::{Deserialize, Serialize};
use sqlx::Row;

use crate::{ApiError, AppState};

const STATUSES: [&str; 5] = ["scheduled", "submitting", "submitted", "failed", "cancelled"];

#[derive(Deserialize)]
pub struct ScheduledQuery {
    /// One of `STATUSES`, or `all` (the default).
    status: Option<String>,
    limit: Option<i64>,
    offset: Option<i64>,
}

#[derive(Serialize)]
pub struct ScheduledItem {
    tx_id: String,
    /// As /api/moderation/recent sends keys: compressed (`02`/`03` + x). A bare x-only key is
    /// sent as `02` + x, which gives the same address.
    sender_pubkey: String,
    not_before: i64,
    created_at: i64,
    status: String,
    submitted_at: Option<i64>,
    error: Option<String>,
    post_content: Option<String>,
}

#[derive(Serialize, Default)]
pub struct StatusCounts {
    scheduled: i64,
    /// Being relayed right now (claimed by the scheduler's tick; seconds at most).
    submitting: i64,
    submitted: i64,
    failed: i64,
    cancelled: i64,
}

#[derive(Serialize)]
pub struct ScheduledPage {
    /// Rows matching the status filter.
    total: i64,
    /// The whole table, whatever the filter.
    counts: StatusCounts,
    items: Vec<ScheduledItem>,
}

fn compressed_key(pk: &[u8]) -> String {
    if pk.len() == 32 { format!("02{}", hex::encode(pk)) } else { hex::encode(pk) }
}

/// GET /api/scheduled-posts: waiting posts (and any being relayed) first, soonest first; then the finished ones, most
/// recent first (by `submitted_at`, else `not_before`). Never sends `transaction_json`.
pub async fn get_scheduled_posts(
    State(state): State<AppState>,
    Query(q): Query<ScheduledQuery>,
) -> Result<Json<ScheduledPage>, ApiError> {
    let limit = q.limit.unwrap_or(25).clamp(1, 100);
    let offset = q.offset.unwrap_or(0).max(0);
    let status = q.status.map(|s| s.trim().to_lowercase()).filter(|s| !s.is_empty() && s != "all");
    if let Some(s) = &status
        && !STATUSES.contains(&s.as_str())
    {
        return Err(ApiError::bad_request("status must be scheduled, submitting, submitted, failed, cancelled or all"));
    }

    let mut counts = StatusCounts::default();
    for r in sqlx::query("SELECT status, count(*) AS n FROM k_scheduled_posts GROUP BY status")
        .fetch_all(&state.pool)
        .await
        .map_err(ApiError::db)?
    {
        let n: i64 = r.get("n");
        match r.get::<String, _>("status").as_str() {
            "scheduled" => counts.scheduled = n,
            "submitting" => counts.submitting = n,
            "submitted" => counts.submitted = n,
            "failed" => counts.failed = n,
            "cancelled" => counts.cancelled = n,
            _ => {}
        }
    }
    let total = match &status {
        Some(s) => match s.as_str() {
            "scheduled" => counts.scheduled,
            "submitting" => counts.submitting,
            "submitted" => counts.submitted,
            "failed" => counts.failed,
            _ => counts.cancelled,
        },
        None => counts.scheduled + counts.submitting + counts.submitted + counts.failed + counts.cancelled,
    };

    // `$1 IS NULL` = every status.
    let rows = sqlx::query(
        "SELECT tx_id, pubkey, not_before, created_at, status, submitted_at, error, post_content \
         FROM k_scheduled_posts WHERE $1::TEXT IS NULL OR status = $1 \
         ORDER BY status NOT IN ('scheduled', 'submitting'), \
                  CASE WHEN status IN ('scheduled', 'submitting') THEN not_before END, \
                  COALESCE(submitted_at, not_before) DESC, tx_id \
         LIMIT $2 OFFSET $3",
    )
    .bind(&status)
    .bind(limit)
    .bind(offset)
    .fetch_all(&state.pool)
    .await
    .map_err(ApiError::db)?;

    let items = rows
        .iter()
        .map(|r| ScheduledItem {
            tx_id: hex::encode(r.get::<Vec<u8>, _>("tx_id")),
            sender_pubkey: compressed_key(&r.get::<Vec<u8>, _>("pubkey")),
            not_before: r.get("not_before"),
            created_at: r.get("created_at"),
            status: r.get("status"),
            submitted_at: r.get("submitted_at"),
            error: r.get("error"),
            post_content: r.get("post_content"),
        })
        .collect();
    Ok(Json(ScheduledPage { total, counts, items }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn x_only_keys_are_sent_compressed() {
        assert_eq!(compressed_key(&[0xab; 32]), format!("02{}", "ab".repeat(32)));
        let mut c = vec![0x03];
        c.extend([0xcd; 32]);
        assert_eq!(compressed_key(&c), format!("03{}", "cd".repeat(32)));
    }
}
