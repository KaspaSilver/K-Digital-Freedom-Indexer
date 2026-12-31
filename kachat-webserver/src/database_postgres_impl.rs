use anyhow::Result;
use async_trait::async_trait;
use sqlx::{PgPool, Row, postgres::PgPoolOptions};
use tracing::{info, warn};

use crate::database_trait::{
    DatabaseError, DatabaseInterface, DatabaseResult, PaginatedResult, QueryOptions,
};
use crate::models::{
    BroadcastMessage, ContentRecord, EngagementActor, KBroadcastRecord, KPostRecord, KReplyRecord,
    KVoteRecord, NotificationContentRecord, PaginationMetadata, PollData, Tipper,
};

pub struct PostgresDbManager {
    pub pool: PgPool,
}

impl PostgresDbManager {
    pub async fn new(connection_string: &str, max_connections: u32) -> Result<Self, sqlx::Error> {
        loop {
            match PgPoolOptions::new()
                .max_connections(max_connections)
                .acquire_timeout(std::time::Duration::from_secs(30))
                .connect(connection_string)
                .await
            {
                Ok(pool) => {
                    // Test the pool connection
                    match sqlx::query("SELECT 1").fetch_one(&pool).await {
                        Ok(_) => {
                            info!("Database connection pool created and tested successfully");
                            return Ok(Self { pool });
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

    /// Get network type from k_vars table (internal implementation)
    async fn get_network_from_db(&self) -> Result<String, sqlx::Error> {
        let result = sqlx::query("SELECT value FROM k_vars WHERE key = 'network'")
            .fetch_optional(&self.pool)
            .await?;

        Ok(result
            .map(|row| row.get("value"))
            .unwrap_or_else(|| "unknown".to_string()))
    }

    fn create_compound_pagination_metadata<T>(
        &self,
        items: &[T],
        _limit: u32,
        has_more: bool,
    ) -> PaginationMetadata
    where
        T: HasCompoundCursor,
    {
        let next_cursor = if has_more && !items.is_empty() {
            let last_item = items.last().unwrap();
            Some(Self::create_compound_cursor(
                last_item.get_timestamp(),
                last_item.get_id(),
            ))
        } else {
            None
        };

        let prev_cursor = if !items.is_empty() {
            let first_item = items.first().unwrap();
            Some(Self::create_compound_cursor(
                first_item.get_timestamp(),
                first_item.get_id(),
            ))
        } else {
            None
        };

        PaginationMetadata {
            has_more,
            next_cursor,
            prev_cursor,
        }
    }

    /// Both forms of a K identity key: 02 and 03 + the x-only key (from a 33-byte compressed or
    /// a 32-byte x-only key), for matching a person whatever parity byte the request carries -
    /// `= ANY(...)` keeps the sender_pubkey indexes in use (kachat-audits XP-034). Anything else
    /// is matched as given.
    fn pubkey_variants(key: &[u8]) -> Vec<Vec<u8>> {
        let x_only: &[u8] = match key.len() {
            33 if key[0] == 0x02 || key[0] == 0x03 => &key[1..],
            32 => key,
            _ => return vec![key.to_vec()],
        };
        [0x02u8, 0x03u8]
            .iter()
            .map(|prefix| {
                let mut v = Vec::with_capacity(33);
                v.push(*prefix);
                v.extend_from_slice(x_only);
                v
            })
            .collect()
    }

    fn decode_hex_to_bytes(hex_str: &str) -> DatabaseResult<Vec<u8>> {
        hex::decode(hex_str)
            .map_err(|e| DatabaseError::InvalidInput(format!("Invalid hex string: {}", e)))
    }

    fn encode_bytes_to_hex(bytes: &[u8]) -> String {
        hex::encode(bytes)
    }

    /// One `kachat_broadcasts` row (id, tx, sender_address, block_time, content) as (id, row).
    fn channel_row(row: &sqlx::postgres::PgRow) -> (i64, crate::chess::ArenaRow) {
        (
            row.get::<i64, _>("id"),
            crate::chess::ArenaRow {
                tx_id: row.get("tx"),
                sender: row.get("sender_address"),
                block_time: row.get("block_time"),
                content: row.get("content"),
            },
        )
    }

    /// Check a page request's cursors and orient the query for `after`. An empty cursor is no
    /// cursor (as it always was); a malformed one is an error, where it used to be dropped
    /// silently and the first page served instead. With only `after` on a newest-first list the
    /// query has to run oldest-first, so that LIMIT keeps the rows right after the cursor: run
    /// newest-first, it kept the newest ones and any rows between them and the cursor were never
    /// returned. The `true` it returns asks the caller to reverse the page back to newest-first
    /// before building its pagination, so the response order is unchanged.
    fn orient_cursors(mut options: QueryOptions) -> DatabaseResult<(QueryOptions, bool)> {
        for cursor in [&mut options.before, &mut options.after] {
            if cursor.as_deref().is_some_and(|c| c.trim().is_empty()) {
                *cursor = None;
            }
            if let Some(c) = cursor.as_deref() {
                Self::parse_compound_cursor(c)?;
            }
        }
        let reversed = options.sort_descending && options.after.is_some() && options.before.is_none();
        if reversed {
            options.sort_descending = false;
        }
        Ok((options, reversed))
    }

    /// Whether `cursor` is a cursor the feeds accept ("<timestamp>_<id>" or a bare timestamp).
    pub fn is_valid_cursor(cursor: &str) -> bool {
        Self::parse_compound_cursor(cursor).is_ok()
    }

    fn parse_compound_cursor(cursor: &str) -> DatabaseResult<(u64, i64)> {
        // The timestamp is bound as BIGINT; a larger one would wrap to a negative time.
        let in_range = |t: u64| -> DatabaseResult<u64> {
            if t > i64::MAX as u64 {
                Err(DatabaseError::InvalidInput("Invalid timestamp in cursor".to_string()))
            } else {
                Ok(t)
            }
        };
        if cursor.contains('_') {
            let parts: Vec<&str> = cursor.split('_').collect();
            if parts.len() == 2 {
                let timestamp = parts[0].parse::<u64>().map_err(|_| {
                    DatabaseError::InvalidInput("Invalid timestamp in cursor".to_string())
                })?;
                let timestamp = in_range(timestamp)?;
                let id = parts[1]
                    .parse::<i64>()
                    .map_err(|_| DatabaseError::InvalidInput("Invalid ID in cursor".to_string()))?;
                return Ok((timestamp, id));
            }
        }
        // Fallback: treat as simple timestamp cursor for backward compatibility
        let timestamp = cursor
            .parse::<u64>()
            .map_err(|_| DatabaseError::InvalidInput("Invalid cursor format".to_string()))?;
        let timestamp = in_range(timestamp)?;
        Ok((timestamp, i64::MAX)) // Use MAX to include all records with same timestamp
    }

    fn create_compound_cursor(timestamp: u64, id: i64) -> String {
        format!("{}_{}", timestamp, id)
    }

    /// Escape user text for use inside a `LIKE`/`ILIKE` pattern with `ESCAPE '\'`, so that a query
    /// like "50%" or "a_b" is matched literally instead of as wildcards.
    fn escape_like_pattern(input: &str) -> String {
        input
            .replace('\\', "\\\\")
            .replace('%', "\\%")
            .replace('_', "\\_")
    }

    /// Shared implementation behind get_all_posts (content_search = None) and the §5.6 search
    /// endpoint (content_search = Some(q)). Identical enriched-post query as the global feed; when
    /// a search term is present it additionally filters on the decoded post/quote message text.
    async fn query_all_posts(
        &self,
        requester_pubkey: &str,
        content_search: Option<&str>,
        options: QueryOptions,
    ) -> DatabaseResult<PaginatedResult<KPostRecord>> {
        let (options, reversed) = Self::orient_cursors(options)?;
        let requester_pubkey_bytes = Self::decode_hex_to_bytes(requester_pubkey)?;
        let limit = options.limit.unwrap_or(20) as i64;
        let offset_limit = limit + 1; // Get one extra to check if there are more

        let mut bind_count = 1;
        let mut cursor_conditions = String::new();

        // Add cursor logic to the all_posts CTE
        if let Some(before_cursor) = &options.before {
            if let Ok((_before_timestamp, _before_id)) = Self::parse_compound_cursor(before_cursor) {
                bind_count += 2;
                cursor_conditions.push_str(&format!(
                    " AND (c.block_time < ${} OR (c.block_time = ${} AND c.id < ${}))",
                    bind_count - 1,
                    bind_count - 1,
                    bind_count
                ));
            }
        }

        if let Some(after_cursor) = &options.after {
            if let Ok((_after_timestamp, _after_id)) = Self::parse_compound_cursor(after_cursor) {
                bind_count += 2;
                cursor_conditions.push_str(&format!(
                    " AND (c.block_time > ${} OR (c.block_time = ${} AND c.id > ${}))",
                    bind_count - 1,
                    bind_count - 1,
                    bind_count
                ));
            }
        }

        // §5.6: optional case-insensitive substring match on the decoded message text.
        // kachat-audits IDX-022: `message_text` is decoded at ingest (pg_trgm-indexed when the
        // extension exists); the per-row safe decode is only a fallback for rows not filled yet.
        let mut content_conditions = String::new();
        if content_search.is_some() {
            bind_count += 1;
            content_conditions = format!(
                " AND (c.message_text ILIKE ${0} ESCAPE '\\' \
                 OR (c.message_text IS NULL AND kachat_b64_utf8(c.base64_encoded_message) ILIKE ${0} ESCAPE '\\'))",
                bind_count
            );
        }

        let order_clause = if options.sort_descending {
            " ORDER BY c.block_time DESC, c.id DESC"
        } else {
            " ORDER BY c.block_time ASC, c.id ASC"
        };

        let final_order_clause = if options.sort_descending {
            " ORDER BY ps.block_time DESC, ps.id DESC"
        } else {
            " ORDER BY ps.block_time ASC, ps.id ASC"
        };

        let query = format!(
            r#"
            WITH all_posts AS (
                SELECT c.id, c.transaction_id, c.block_time, c.sender_pubkey,
                       c.sender_signature, c.base64_encoded_message, c.content_type,
                       c.referenced_content_id
                FROM k_contents c
                LEFT JOIN k_blocks kb ON kb.sender_pubkey = $1 AND substring(kb.blocked_user_pubkey from 2) = substring(c.sender_pubkey from 2)
                WHERE c.content_type IN ('post', 'quote', 'poll')
                  AND kb.blocked_user_pubkey IS NULL{cursor_conditions}{content_conditions}
                {order_clause}
                LIMIT ${limit_param}
            ), post_stats AS (
                SELECT lp.id, lp.transaction_id, lp.block_time, lp.sender_pubkey,
                       lp.sender_signature, lp.base64_encoded_message, lp.content_type,
                       lp.referenced_content_id,
                       COALESCE(r.replies_count, 0) as replies_count,
                       COALESCE(q.quotes_count, 0) as quotes_count,
                       COALESCE(v.up_votes_count, 0) as up_votes_count,
                       COALESCE(v.down_votes_count, 0) as down_votes_count,
                       COALESCE(v.user_upvoted, false) as is_upvoted,
                       COALESCE(v.user_downvoted, false) as is_downvoted
                FROM all_posts lp
                LEFT JOIN (
                    SELECT referenced_content_id, COUNT(*) as replies_count
                    FROM k_contents r
                    WHERE r.content_type = 'reply'
                      AND EXISTS (SELECT 1 FROM all_posts lp WHERE lp.transaction_id = r.referenced_content_id)
                    GROUP BY referenced_content_id
                ) r ON lp.transaction_id = r.referenced_content_id
                LEFT JOIN (
                    SELECT referenced_content_id, COUNT(*) as quotes_count
                    FROM k_contents qt
                    WHERE qt.content_type = 'quote'
                      AND EXISTS (SELECT 1 FROM all_posts lp WHERE lp.transaction_id = qt.referenced_content_id)
                    GROUP BY referenced_content_id
                ) q ON lp.transaction_id = q.referenced_content_id
                LEFT JOIN (
                    SELECT post_id,
                           COUNT(*) FILTER (WHERE vote = 'upvote') as up_votes_count,
                           COUNT(*) FILTER (WHERE vote = 'downvote') as down_votes_count,
                           bool_or(vote = 'upvote' AND sender_pubkey = $1) as user_upvoted,
                           bool_or(vote = 'downvote' AND sender_pubkey = $1) as user_downvoted
                    FROM k_votes v
                    WHERE EXISTS (SELECT 1 FROM all_posts lp WHERE lp.transaction_id = v.post_id)
                    GROUP BY post_id
                ) v ON lp.transaction_id = v.post_id
            )
            SELECT ps.id, ps.transaction_id, ps.block_time, ps.sender_pubkey,
                   ps.sender_signature, ps.base64_encoded_message,
                   COALESCE(ARRAY(SELECT encode(m.mentioned_pubkey, 'hex') FROM k_mentions m
                                  WHERE m.content_id = ps.transaction_id AND m.content_type IN ('post', 'quote')), '{{}}') as mentioned_pubkeys,
                   ps.replies_count, ps.quotes_count, ps.up_votes_count, ps.down_votes_count,
                   ps.is_upvoted, ps.is_downvoted,
                   COALESCE(b.base64_encoded_nickname, '') as user_nickname,
                   b.base64_encoded_profile_image as user_profile_image,
                   encode(ps.referenced_content_id, 'hex') as referenced_content_id,
                   ref_c.base64_encoded_message as referenced_message,
                   encode(ref_c.sender_pubkey, 'hex') as referenced_sender_pubkey,
                   COALESCE(ref_b.base64_encoded_nickname, '') as referenced_nickname,
                   ref_b.base64_encoded_profile_image as referenced_profile_image
            FROM post_stats ps
            LEFT JOIN LATERAL (
                SELECT base64_encoded_nickname, base64_encoded_profile_image
                FROM k_broadcasts b
                WHERE b.sender_pubkey = ps.sender_pubkey
                LIMIT 1
            ) b ON true
            LEFT JOIN LATERAL (
                SELECT base64_encoded_message, sender_pubkey
                FROM k_contents
                WHERE transaction_id = ps.referenced_content_id
                  AND ps.content_type IN ('reply', 'quote')
                LIMIT 1
            ) ref_c ON true
            LEFT JOIN LATERAL (
                SELECT base64_encoded_nickname, base64_encoded_profile_image
                FROM k_broadcasts
                WHERE sender_pubkey = ref_c.sender_pubkey
                LIMIT 1
            ) ref_b ON ref_c.sender_pubkey IS NOT NULL
            WHERE 1=1
            {final_order_clause}
            "#,
            cursor_conditions = cursor_conditions,
            content_conditions = content_conditions,
            order_clause = order_clause,
            final_order_clause = final_order_clause,
            limit_param = bind_count + 1
        );

        // Build query with parameter binding
        let mut query_builder = sqlx::query(&query).bind(&requester_pubkey_bytes);

        // Add cursor parameters if present
        if let Some(before_cursor) = &options.before {
            if let Ok((before_timestamp, before_id)) = Self::parse_compound_cursor(before_cursor) {
                query_builder = query_builder.bind(before_timestamp as i64).bind(before_id);
            }
        }

        if let Some(after_cursor) = &options.after {
            if let Ok((after_timestamp, after_id)) = Self::parse_compound_cursor(after_cursor) {
                query_builder = query_builder.bind(after_timestamp as i64).bind(after_id);
            }
        }

        // §5.6: bind the content pattern (after cursors, before the limit) to match its $ position.
        if let Some(q) = content_search {
            query_builder = query_builder.bind(format!("%{}%", Self::escape_like_pattern(q)));
        }

        query_builder = query_builder.bind(offset_limit);

        let rows = query_builder
            .fetch_all(&self.pool)
            .await
            .map_err(|e| DatabaseError::QueryError(e.to_string()))?;

        let has_more = rows.len() > limit as usize;
        let actual_items = if has_more {
            rows.into_iter().take(limit as usize).collect::<Vec<_>>()
        } else {
            rows.into_iter().collect::<Vec<_>>()
        };

        let mut posts = Vec::new();
        for row in actual_items {
            let transaction_id: Vec<u8> = row.get("transaction_id");
            let sender_pubkey: Vec<u8> = row.get("sender_pubkey");
            let sender_signature: Vec<u8> = row.get("sender_signature");
            let mentioned_pubkeys_array: Vec<String> = row.get("mentioned_pubkeys");

            let post_record = KPostRecord {
                id: row.get::<i64, _>("id"),
                transaction_id: Self::encode_bytes_to_hex(&transaction_id),
                block_time: row.get::<i64, _>("block_time") as u64,
                sender_pubkey: Self::encode_bytes_to_hex(&sender_pubkey),
                sender_signature: Self::encode_bytes_to_hex(&sender_signature),
                base64_encoded_message: row.get("base64_encoded_message"),
                mentioned_pubkeys: mentioned_pubkeys_array,
                edited_at: None,
                tips_count: None,
                poll: None,
                content_type: None,
                replies_count: Some(row.get::<i64, _>("replies_count") as u64),
                quotes_count: Some(row.get::<i64, _>("quotes_count") as u64),
                up_votes_count: Some(row.get::<i64, _>("up_votes_count") as u64),
                down_votes_count: Some(row.get::<i64, _>("down_votes_count") as u64),
                is_upvoted: Some(row.get("is_upvoted")),
                is_downvoted: Some(row.get("is_downvoted")),
                user_nickname: Some(row.get("user_nickname")),
                user_profile_image: row.get("user_profile_image"),
                referenced_content_id: row.get("referenced_content_id"),
                referenced_message: row.get("referenced_message"),
                referenced_sender_pubkey: row.get("referenced_sender_pubkey"),
                referenced_nickname: row.get("referenced_nickname"),
                referenced_profile_image: row.get("referenced_profile_image"),
            };

            posts.push(post_record);
        }

        // §5.7: fill editedAt for this page (non-fatal).
        let _ = self.enrich_edited_at(&mut posts).await;
        // §5.11: fill tipsCount (non-fatal).
        let _ = self.enrich_tips_count(&mut posts).await;
        // §5.9: attach poll data + content_type="poll" for any poll rows on this page.
        let _ = self.enrich_polls(&mut posts, &requester_pubkey_bytes).await;
        // An `after` page ran oldest-first: back to newest-first (orient_cursors).
        if reversed {
            posts.reverse();
        }
        let pagination = self.create_compound_pagination_metadata(&posts, limit as u32, has_more);

        Ok(PaginatedResult {
            items: posts,
            pagination,
        })
    }
}

trait HasCompoundCursor {
    fn get_timestamp(&self) -> u64;
    fn get_id(&self) -> i64;
}

impl HasCompoundCursor for KPostRecord {
    fn get_timestamp(&self) -> u64 {
        self.block_time
    }

    fn get_id(&self) -> i64 {
        self.id
    }
}

impl HasCompoundCursor for KReplyRecord {
    fn get_timestamp(&self) -> u64 {
        self.block_time
    }

    fn get_id(&self) -> i64 {
        self.id
    }
}

impl HasCompoundCursor for KBroadcastRecord {
    fn get_timestamp(&self) -> u64 {
        self.block_time
    }

    fn get_id(&self) -> i64 {
        self.id
    }
}

impl HasCompoundCursor for KVoteRecord {
    fn get_timestamp(&self) -> u64 {
        self.block_time
    }

    fn get_id(&self) -> i64 {
        self.id
    }
}

impl HasCompoundCursor for ContentRecord {
    fn get_timestamp(&self) -> u64 {
        match self {
            ContentRecord::Post(post) => post.block_time,
            ContentRecord::Reply(reply) => reply.block_time,
            ContentRecord::Vote(vote) => vote.block_time,
        }
    }

    fn get_id(&self) -> i64 {
        match self {
            ContentRecord::Post(post) => post.id,
            ContentRecord::Reply(reply) => reply.id,
            ContentRecord::Vote(vote) => vote.id,
        }
    }
}

impl HasCompoundCursor for EngagementActor {
    fn get_timestamp(&self) -> u64 {
        self.timestamp
    }

    fn get_id(&self) -> i64 {
        self.id
    }
}

/// §5.7: records whose `editedAt` can be filled in from k_contents.edited_at after fetch.
trait HasEditedAt {
    fn edit_tx_id(&self) -> &str;
    fn set_edited_at(&mut self, value: Option<i64>);
}

impl HasEditedAt for KPostRecord {
    fn edit_tx_id(&self) -> &str {
        &self.transaction_id
    }
    fn set_edited_at(&mut self, value: Option<i64>) {
        self.edited_at = value;
    }
}

impl HasEditedAt for KReplyRecord {
    fn edit_tx_id(&self) -> &str {
        &self.transaction_id
    }
    fn set_edited_at(&mut self, value: Option<i64>) {
        self.edited_at = value;
    }
}

/// §5.11: records whose `tipsCount` is filled from k_tips after fetch.
trait HasTipsCount {
    fn tips_tx_id(&self) -> &str;
    fn set_tips_count(&mut self, value: u64);
}

impl HasTipsCount for KPostRecord {
    fn tips_tx_id(&self) -> &str {
        &self.transaction_id
    }
    fn set_tips_count(&mut self, value: u64) {
        self.tips_count = Some(value);
    }
}

impl HasTipsCount for KReplyRecord {
    fn tips_tx_id(&self) -> &str {
        &self.transaction_id
    }
    fn set_tips_count(&mut self, value: u64) {
        self.tips_count = Some(value);
    }
}

impl HasTipsCount for ContentRecord {
    fn tips_tx_id(&self) -> &str {
        match self {
            ContentRecord::Post(p) => &p.transaction_id,
            ContentRecord::Reply(r) => &r.transaction_id,
            ContentRecord::Vote(v) => &v.transaction_id,
        }
    }
    fn set_tips_count(&mut self, value: u64) {
        match self {
            ContentRecord::Post(p) => p.tips_count = Some(value),
            ContentRecord::Reply(r) => r.tips_count = Some(value),
            ContentRecord::Vote(_) => {}
        }
    }
}

impl HasCompoundCursor for Tipper {
    fn get_timestamp(&self) -> u64 {
        self.timestamp
    }

    fn get_id(&self) -> i64 {
        self.row_id
    }
}

impl PostgresDbManager {
    /// §5.11: fill `tipsCount` on a page of records with one batched count over k_tips (one
    /// indexed GROUP BY per page). Records with no tips keep None, which serializes as 0. Failures
    /// are swallowed by callers (a cold start before the processor created k_tips leaves 0).
    async fn enrich_tips_count<T: HasTipsCount>(&self, items: &mut [T]) -> DatabaseResult<()> {
        if items.is_empty() {
            return Ok(());
        }
        let ids: Vec<Vec<u8>> = items
            .iter()
            .filter_map(|it| hex::decode(it.tips_tx_id()).ok())
            .collect();
        if ids.is_empty() {
            return Ok(());
        }
        let rows = sqlx::query(
            "SELECT encode(post_id, 'hex') as pid, COUNT(*) as cnt \
             FROM k_tips WHERE post_id = ANY($1::bytea[]) GROUP BY post_id",
        )
        .bind(&ids)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| DatabaseError::QueryError(e.to_string()))?;
        if rows.is_empty() {
            return Ok(());
        }
        let mut map = std::collections::HashMap::new();
        for row in rows {
            let pid: String = row.get("pid");
            let cnt: i64 = row.get("cnt");
            map.insert(pid, cnt.max(0) as u64);
        }
        for it in items.iter_mut() {
            if let Some(v) = map.get(&it.tips_tx_id().to_lowercase()) {
                it.set_tips_count(*v);
            }
        }
        Ok(())
    }

    /// Fill `edited_at` on a page of records with one batched lookup (§5.7). Content is served
    /// edited regardless (the message is overwritten in place at ingest); this only surfaces the
    /// "edited" timestamp/label. Failures are swallowed by callers so a cold-start race (column
    /// not yet added) simply leaves editedAt absent.
    async fn enrich_edited_at<T: HasEditedAt>(&self, items: &mut [T]) -> DatabaseResult<()> {
        if items.is_empty() {
            return Ok(());
        }
        let ids: Vec<Vec<u8>> = items
            .iter()
            .filter_map(|it| hex::decode(it.edit_tx_id()).ok())
            .collect();
        let rows = sqlx::query(
            "SELECT encode(transaction_id, 'hex') as tid, edited_at \
             FROM k_contents WHERE transaction_id = ANY($1::bytea[]) AND edited_at IS NOT NULL",
        )
        .bind(&ids)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| DatabaseError::QueryError(e.to_string()))?;

        if rows.is_empty() {
            return Ok(());
        }
        let mut map = std::collections::HashMap::new();
        for row in rows {
            let tid: String = row.get("tid");
            let edited_at: Option<i64> = row.get("edited_at");
            if let Some(v) = edited_at {
                map.insert(tid, v);
            }
        }
        for it in items.iter_mut() {
            if let Some(v) = map.get(it.edit_tx_id()) {
                it.set_edited_at(Some(*v));
            }
        }
        Ok(())
    }

    /// §5.9: for any record on the page that is a poll (present in `k_polls`), set content_type
    /// to "poll" and attach the live `poll` object (options, per-option counts of the CURRENT
    /// vote per pubkey, total, closesAt, and the requester's myVote). One membership lookup plus
    /// two aggregate queries per page. Non-poll records are untouched. Failures are swallowed by
    /// callers (a cold-start race before the tables exist simply leaves polls un-enriched).
    async fn enrich_polls(
        &self,
        items: &mut [KPostRecord],
        requester_pubkey: &[u8],
    ) -> DatabaseResult<()> {
        use std::collections::HashMap;
        if items.is_empty() {
            return Ok(());
        }
        let ids: Vec<Vec<u8>> = items
            .iter()
            .filter_map(|it| hex::decode(&it.transaction_id).ok())
            .collect();
        if ids.is_empty() {
            return Ok(());
        }
        // Which page rows are polls? Read their options CSV + close time.
        let poll_rows = sqlx::query(
            "SELECT encode(post_id, 'hex') as pid, options, closes_at \
             FROM k_polls WHERE post_id = ANY($1::bytea[])",
        )
        .bind(&ids)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| DatabaseError::QueryError(e.to_string()))?;
        if poll_rows.is_empty() {
            return Ok(());
        }
        let mut meta: HashMap<String, (String, i64)> = HashMap::new();
        for r in poll_rows {
            let pid: String = r.get("pid");
            let options: String = r.get("options");
            let closes_at: i64 = r.get("closes_at");
            meta.insert(pid, (options, closes_at));
        }
        let poll_ids: Vec<Vec<u8>> = meta.keys().filter_map(|k| hex::decode(k).ok()).collect();

        // Per-option counts of the CURRENT vote per voter (latest by chain time). A voter is
        // their x-only key (the last 32 bytes), so 02x, 03x and x are one voter.
        let count_rows = sqlx::query(
            r#"
            WITH current AS (
                SELECT DISTINCT ON (poll_id, substring(voter_pubkey from octet_length(voter_pubkey) - 31))
                    poll_id, option_index
                FROM k_poll_votes
                WHERE poll_id = ANY($1::bytea[])
                ORDER BY poll_id, substring(voter_pubkey from octet_length(voter_pubkey) - 31),
                    block_time DESC, transaction_id DESC
            )
            SELECT encode(poll_id, 'hex') as pid, option_index, COUNT(*) as cnt
            FROM current GROUP BY poll_id, option_index
            "#,
        )
        .bind(&poll_ids)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| DatabaseError::QueryError(e.to_string()))?;
        let mut counts: HashMap<String, HashMap<i32, u64>> = HashMap::new();
        for r in count_rows {
            let pid: String = r.get("pid");
            let oi: i32 = r.get("option_index");
            let cnt: i64 = r.get("cnt");
            counts.entry(pid).or_default().insert(oi, cnt as u64);
        }

        // The requester's current vote per poll (option index), if any, under any form of
        // their key (matched on the x-only key, as the tally).
        let mut myvotes: HashMap<String, i32> = HashMap::new();
        if !requester_pubkey.is_empty() {
            let mv = sqlx::query(
                r#"
                SELECT DISTINCT ON (poll_id) encode(poll_id, 'hex') as pid, option_index
                FROM k_poll_votes
                WHERE poll_id = ANY($1::bytea[])
                  AND substring(voter_pubkey from octet_length(voter_pubkey) - 31)
                    = substring($2 from octet_length($2) - 31)
                ORDER BY poll_id, block_time DESC, transaction_id DESC
                "#,
            )
            .bind(&poll_ids)
            .bind(requester_pubkey)
            .fetch_all(&self.pool)
            .await
            .map_err(|e| DatabaseError::QueryError(e.to_string()))?;
            for r in mv {
                let pid: String = r.get("pid");
                let oi: i32 = r.get("option_index");
                myvotes.insert(pid, oi);
            }
        }

        for it in items.iter_mut() {
            if let Some((options_csv, closes_at)) = meta.get(&it.transaction_id) {
                let options: Vec<String> =
                    options_csv.split(',').map(|s| s.to_string()).collect();
                let n = options.len() as i32;
                let cmap = counts.get(&it.transaction_id);
                let counts_vec: Vec<u64> = (0..n)
                    .map(|i| cmap.and_then(|m| m.get(&i)).copied().unwrap_or(0))
                    .collect();
                let total: u64 = counts_vec.iter().sum();
                it.content_type = Some("poll".to_string());
                it.poll = Some(PollData {
                    options,
                    counts: counts_vec,
                    total,
                    closes_at: *closes_at as u64,
                    my_vote: myvotes.get(&it.transaction_id).copied(),
                });
            }
        }
        Ok(())
    }
}

/// The processor's fallback room list when `k_vars['broadcast_channels']` is unset. Kept in sync
/// with `DEFAULT_BROADCAST_CHANNELS` in kachat-transaction-processor/src/k_protocol.rs (and
/// kachat-admin, which shows it as suggestions).
const DEFAULT_BROADCAST_CHANNELS: [&str; 17] = [
    "kaspa",
    "report-bugs",
    "kaspa-indonesia",
    "kaspa-czech",
    "kaspa-german",
    "kaspa-espanol",
    "kaspa-francais",
    "kaspa-portugues",
    "kaspa-slovak",
    "kaspa-chinese",
    "kaspa-japanese",
    "kaspa-korean",
    "kaspa-hebrew",
    "kaspa-romania",
    "kaspa-russian",
    "chess-arena",
    "chess-bots",
];

/// KaPlay's hidden rooms: followed for the boards, never listed as public rooms.
/// Most messages sharing the last block time added to a room history page.
const BROADCAST_TIE_MAX: i64 = 500;
const KAPLAY_CHANNELS: [&str; 3] = [crate::chess::ARENA_CHANNEL, crate::chess::BOTS_CHANNEL, crate::arcade::ARCADE_CHANNEL];

/// The tracked rooms from the configured list (None = the defaults), without KaPlay's.
fn public_rooms(configured: Option<&str>) -> Vec<String> {
    let mut channels: Vec<String> = match configured {
        Some(list) => list
            .split(['\n', '\r', ',', ' ', '\t'])
            .map(|s| s.trim().to_lowercase())
            .filter(|s| !s.is_empty())
            .collect(),
        None => DEFAULT_BROADCAST_CHANNELS.iter().map(|s| s.to_string()).collect(),
    };
    channels.retain(|c| !KAPLAY_CHANNELS.contains(&c.as_str()));
    channels.dedup();
    channels
}

#[async_trait]
#[allow(unused_variables)]
impl DatabaseInterface for PostgresDbManager {
    // Broadcast operations

    async fn get_all_users(
        &self,
        requester_pubkey: &str,
        options: QueryOptions,
    ) -> DatabaseResult<PaginatedResult<(KBroadcastRecord, bool, bool)>> {
        let (options, reversed) = Self::orient_cursors(options)?;
        let requester_pubkey_bytes = Self::decode_hex_to_bytes(requester_pubkey)?;
        let limit = options.limit.unwrap_or(20) as i64;
        let offset_limit = limit + 1;

        let mut query = String::from(
            r#"
            SELECT
                b.id, b.transaction_id, b.block_time, b.sender_pubkey, b.sender_signature,
                b.base64_encoded_nickname, b.base64_encoded_profile_image, b.base64_encoded_message,
                CASE
                    WHEN kb.blocked_user_pubkey IS NOT NULL THEN true
                    ELSE false
                END as is_blocked,
                CASE
                    WHEN kf.followed_user_pubkey IS NOT NULL THEN true
                    ELSE false
                END as is_followed
            FROM k_broadcasts b
            LEFT JOIN k_blocks kb ON kb.sender_pubkey = $1 AND substring(kb.blocked_user_pubkey from 2) = substring(b.sender_pubkey from 2)
            LEFT JOIN k_follows kf ON kf.sender_pubkey = $1 AND substring(kf.followed_user_pubkey from 2) = substring(b.sender_pubkey from 2)
            WHERE 1=1
            "#,
        );

        let mut bind_count = 1; // Start with 1 since we already have requester_pubkey

        if let Some(before_cursor) = &options.before {
            if let Ok((before_timestamp, before_id)) = Self::parse_compound_cursor(before_cursor) {
                bind_count += 2;
                query.push_str(&format!(
                    " AND (b.block_time < ${} OR (b.block_time = ${} AND b.id < ${}))",
                    bind_count - 1,
                    bind_count - 1,
                    bind_count
                ));
            }
        }

        if let Some(after_cursor) = &options.after {
            if let Ok((after_timestamp, after_id)) = Self::parse_compound_cursor(after_cursor) {
                bind_count += 2;
                query.push_str(&format!(
                    " AND (b.block_time > ${} OR (b.block_time = ${} AND b.id > ${}))",
                    bind_count - 1,
                    bind_count - 1,
                    bind_count
                ));
            }
        }

        if options.sort_descending {
            query.push_str(" ORDER BY b.block_time DESC, b.id DESC");
        } else {
            query.push_str(" ORDER BY b.block_time ASC, b.id ASC");
        }

        bind_count += 1;
        query.push_str(&format!(" LIMIT ${}", bind_count));

        let mut query_builder = sqlx::query(&query).bind(&requester_pubkey_bytes);

        if let Some(before_cursor) = &options.before {
            if let Ok((before_timestamp, before_id)) = Self::parse_compound_cursor(before_cursor) {
                query_builder = query_builder.bind(before_timestamp as i64).bind(before_id);
            }
        }

        if let Some(after_cursor) = &options.after {
            if let Ok((after_timestamp, after_id)) = Self::parse_compound_cursor(after_cursor) {
                query_builder = query_builder.bind(after_timestamp as i64).bind(after_id);
            }
        }

        query_builder = query_builder.bind(offset_limit);

        let rows = query_builder.fetch_all(&self.pool).await.map_err(|e| {
            DatabaseError::QueryError(format!(
                "Failed to fetch all broadcasts with block status: {}",
                e
            ))
        })?;

        let mut broadcasts_with_block_status = Vec::new();
        for row in &rows {
            let transaction_id: Vec<u8> = row.get("transaction_id");
            let sender_pubkey: Vec<u8> = row.get("sender_pubkey");
            let sender_signature: Vec<u8> = row.get("sender_signature");
            let is_blocked: bool = row.get("is_blocked");
            let is_followed: bool = row.get("is_followed");

            let broadcast_record = KBroadcastRecord {
                id: row.get::<i64, _>("id"),
                transaction_id: Self::encode_bytes_to_hex(&transaction_id),
                block_time: row.get::<i64, _>("block_time") as u64,
                sender_pubkey: Self::encode_bytes_to_hex(&sender_pubkey),
                sender_signature: Self::encode_bytes_to_hex(&sender_signature),
                base64_encoded_nickname: row.get("base64_encoded_nickname"),
                base64_encoded_profile_image: row.get("base64_encoded_profile_image"),
                base64_encoded_message: row.get("base64_encoded_message"),
            };

            broadcasts_with_block_status.push((broadcast_record, is_blocked, is_followed));
        }

        let has_more = broadcasts_with_block_status.len() > limit as usize;
        if has_more {
            broadcasts_with_block_status.pop();
        }

        // An `after` page ran oldest-first: back to newest-first (orient_cursors).
        if reversed {
            broadcasts_with_block_status.reverse();
        }
        // Extract just the broadcast records for pagination metadata calculation
        let broadcast_records: Vec<KBroadcastRecord> = broadcasts_with_block_status
            .iter()
            .map(|(record, _, _)| record.clone())
            .collect();
        let pagination =
            self.create_compound_pagination_metadata(&broadcast_records, limit as u32, has_more);

        Ok(PaginatedResult {
            items: broadcasts_with_block_status,
            pagination,
        })
    }

    async fn get_content_counts(
        &self,
        from_time_millis: u64,
        to_time_millis: u64,
    ) -> DatabaseResult<Vec<(Vec<u8>, i64)>> {
        let rows = sqlx::query(
            "SELECT sender_pubkey, COUNT(*) AS content_count FROM k_contents \
             WHERE block_time >= $1 AND block_time <= $2 GROUP BY sender_pubkey",
        )
        .bind(from_time_millis as i64)
        .bind(to_time_millis as i64)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| DatabaseError::QueryError(format!("Failed to count contents per user: {}", e)))?;
        Ok(rows
            .iter()
            .map(|row| (row.get::<Vec<u8>, _>("sender_pubkey"), row.get::<i64, _>("content_count")))
            .collect())
    }

    async fn get_most_active_users(
        &self,
        requester_pubkey: &str,
        options: QueryOptions,
        content_counts: &[(Vec<u8>, i64)],
    ) -> DatabaseResult<PaginatedResult<(KBroadcastRecord, bool, bool, i64)>> {
        let (options, reversed) = Self::orient_cursors(options)?;
        let requester_pubkey_bytes = Self::decode_hex_to_bytes(requester_pubkey)?;
        let limit = options.limit.unwrap_or(20) as i64;
        let offset_limit = limit + 1;

        let mut query = String::from(
            r#"
            WITH user_content_counts AS (
                -- The window's per-sender counts, computed once and cached by the caller.
                SELECT * FROM unnest($2::bytea[], $3::bigint[]) AS t(sender_pubkey, content_count)
            )
            SELECT
                b.id, b.transaction_id, b.block_time, b.sender_pubkey, b.sender_signature,
                b.base64_encoded_nickname, b.base64_encoded_profile_image, b.base64_encoded_message,
                ucc.content_count,
                CASE
                    WHEN kb.blocked_user_pubkey IS NOT NULL THEN true
                    ELSE false
                END as is_blocked,
                CASE
                    WHEN kf.followed_user_pubkey IS NOT NULL THEN true
                    ELSE false
                END as is_followed
            FROM k_broadcasts b
            INNER JOIN user_content_counts ucc ON ucc.sender_pubkey = b.sender_pubkey
            LEFT JOIN k_blocks kb ON kb.sender_pubkey = $1 AND substring(kb.blocked_user_pubkey from 2) = substring(b.sender_pubkey from 2)
            LEFT JOIN k_follows kf ON kf.sender_pubkey = $1 AND substring(kf.followed_user_pubkey from 2) = substring(b.sender_pubkey from 2)
            WHERE 1=1
            "#,
        );

        // $1 = requester_pubkey, $2 = the senders, $3 = their content counts
        let mut bind_count = 3;

        if let Some(before_cursor) = &options.before {
            if let Ok((before_count, before_id)) = Self::parse_compound_cursor(before_cursor) {
                bind_count += 2;
                query.push_str(&format!(
                    " AND (ucc.content_count < ${} OR (ucc.content_count = ${} AND b.id < ${}))",
                    bind_count - 1,
                    bind_count - 1,
                    bind_count
                ));
            }
        }

        if let Some(after_cursor) = &options.after {
            if let Ok((after_count, after_id)) = Self::parse_compound_cursor(after_cursor) {
                bind_count += 2;
                query.push_str(&format!(
                    " AND (ucc.content_count > ${} OR (ucc.content_count = ${} AND b.id > ${}))",
                    bind_count - 1,
                    bind_count - 1,
                    bind_count
                ));
            }
        }

        if options.sort_descending {
            query.push_str(" ORDER BY ucc.content_count DESC, b.id DESC");
        } else {
            query.push_str(" ORDER BY ucc.content_count ASC, b.id ASC");
        }

        bind_count += 1;
        query.push_str(&format!(" LIMIT ${}", bind_count));

        let senders: Vec<&[u8]> = content_counts.iter().map(|(pk, _)| pk.as_slice()).collect();
        let counts: Vec<i64> = content_counts.iter().map(|(_, n)| *n).collect();
        let mut query_builder = sqlx::query(&query)
            .bind(&requester_pubkey_bytes)
            .bind(&senders)
            .bind(&counts);

        if let Some(before_cursor) = &options.before {
            if let Ok((before_count, before_id)) = Self::parse_compound_cursor(before_cursor) {
                query_builder = query_builder.bind(before_count as i64).bind(before_id);
            }
        }

        if let Some(after_cursor) = &options.after {
            if let Ok((after_count, after_id)) = Self::parse_compound_cursor(after_cursor) {
                query_builder = query_builder.bind(after_count as i64).bind(after_id);
            }
        }

        query_builder = query_builder.bind(offset_limit);

        let rows = query_builder.fetch_all(&self.pool).await.map_err(|e| {
            DatabaseError::QueryError(format!("Failed to fetch most active users: {}", e))
        })?;

        let mut results: Vec<(KBroadcastRecord, bool, bool, i64)> = Vec::new();
        for row in &rows {
            let transaction_id: Vec<u8> = row.get("transaction_id");
            let sender_pubkey: Vec<u8> = row.get("sender_pubkey");
            let sender_signature: Vec<u8> = row.get("sender_signature");
            let is_blocked: bool = row.get("is_blocked");
            let is_followed: bool = row.get("is_followed");
            let content_count: i64 = row.get("content_count");

            let broadcast_record = KBroadcastRecord {
                id: row.get::<i64, _>("id"),
                transaction_id: Self::encode_bytes_to_hex(&transaction_id),
                block_time: row.get::<i64, _>("block_time") as u64,
                sender_pubkey: Self::encode_bytes_to_hex(&sender_pubkey),
                sender_signature: Self::encode_bytes_to_hex(&sender_signature),
                base64_encoded_nickname: row.get("base64_encoded_nickname"),
                base64_encoded_profile_image: row.get("base64_encoded_profile_image"),
                base64_encoded_message: row.get("base64_encoded_message"),
            };

            results.push((broadcast_record, is_blocked, is_followed, content_count));
        }

        let has_more = results.len() > limit as usize;
        if has_more {
            results.pop();
        }

        // An `after` page ran oldest-first: back to newest-first (orient_cursors).
        if reversed {
            results.reverse();
        }
        // Build pagination metadata using content_count as the cursor "timestamp" component
        let pagination = if results.is_empty() {
            PaginationMetadata {
                has_more,
                next_cursor: None,
                prev_cursor: None,
            }
        } else {
            let first = &results[0];
            let last = results.last().unwrap();

            let next_cursor = if has_more {
                Some(Self::create_compound_cursor(last.3 as u64, last.0.id))
            } else {
                None
            };

            let prev_cursor = Some(Self::create_compound_cursor(first.3 as u64, first.0.id));

            PaginationMetadata {
                has_more,
                next_cursor,
                prev_cursor,
            }
        };

        Ok(PaginatedResult {
            items: results,
            pagination,
        })
    }

    async fn search_users(
        &self,
        requester_pubkey: &str,
        options: QueryOptions,
        searched_user_pubkey: Option<String>,
        searched_user_nickname: Option<String>,
    ) -> DatabaseResult<PaginatedResult<(KBroadcastRecord, bool, bool)>> {
        let (options, reversed) = Self::orient_cursors(options)?;
        let requester_pubkey_bytes = Self::decode_hex_to_bytes(requester_pubkey)?;
        let limit = options.limit.unwrap_or(20) as i64;
        let offset_limit = limit + 1;

        let mut query = String::from(
            r#"
            SELECT
                b.id, b.transaction_id, b.block_time, b.sender_pubkey, b.sender_signature,
                b.base64_encoded_nickname, b.base64_encoded_profile_image, b.base64_encoded_message,
                CASE
                    WHEN kb.blocked_user_pubkey IS NOT NULL THEN true
                    ELSE false
                END as is_blocked,
                CASE
                    WHEN kf.followed_user_pubkey IS NOT NULL THEN true
                    ELSE false
                END as is_followed
            FROM k_broadcasts b
            LEFT JOIN k_blocks kb ON kb.sender_pubkey = $1 AND substring(kb.blocked_user_pubkey from 2) = substring(b.sender_pubkey from 2)
            LEFT JOIN k_follows kf ON kf.sender_pubkey = $1 AND substring(kf.followed_user_pubkey from 2) = substring(b.sender_pubkey from 2)
            WHERE 1=1
            "#,
        );

        let mut bind_count = 1; // Start with 1 since we already have requester_pubkey
        let mut search_user_pubkey_bytes: Option<Vec<u8>> = None;

        // Add search filter for user pubkey (matches both 02 and 03 prefix variants)
        if let Some(ref pubkey) = searched_user_pubkey {
            search_user_pubkey_bytes = Some(Self::decode_hex_to_bytes(pubkey)?);
            bind_count += 1;
            query.push_str(&format!(
                " AND encode(b.sender_pubkey, 'hex') LIKE ${}",
                bind_count
            ));
        }

        // Add search filter for nickname (plain text decoded at ingest, IDX-022; the safe
        // decode only for rows not filled yet)
        if let Some(_) = searched_user_nickname.as_ref() {
            bind_count += 1;
            query.push_str(&format!(
                " AND (b.nickname_text ILIKE ${0} ESCAPE '\\' \
                 OR (b.nickname_text IS NULL AND kachat_b64_utf8(b.base64_encoded_nickname) ILIKE ${0} ESCAPE '\\'))",
                bind_count
            ));
        }

        if let Some(before_cursor) = &options.before {
            if let Ok((before_timestamp, before_id)) = Self::parse_compound_cursor(before_cursor) {
                bind_count += 2;
                query.push_str(&format!(
                    " AND (b.block_time < ${} OR (b.block_time = ${} AND b.id < ${}))",
                    bind_count - 1,
                    bind_count - 1,
                    bind_count
                ));
            }
        }

        if let Some(after_cursor) = &options.after {
            if let Ok((after_timestamp, after_id)) = Self::parse_compound_cursor(after_cursor) {
                bind_count += 2;
                query.push_str(&format!(
                    " AND (b.block_time > ${} OR (b.block_time = ${} AND b.id > ${}))",
                    bind_count - 1,
                    bind_count - 1,
                    bind_count
                ));
            }
        }

        if options.sort_descending {
            query.push_str(" ORDER BY b.block_time DESC, b.id DESC");
        } else {
            query.push_str(" ORDER BY b.block_time ASC, b.id ASC");
        }

        bind_count += 1;
        query.push_str(&format!(" LIMIT ${}", bind_count));

        let mut query_builder = sqlx::query(&query).bind(&requester_pubkey_bytes);

        // Bind search user pubkey pattern if provided (matches both 02 and 03 prefix)
        if let Some(ref pubkey_bytes) = search_user_pubkey_bytes {
            let hex_pattern = format!("%{}", hex::encode(pubkey_bytes));
            query_builder = query_builder.bind(hex_pattern);
        }

        // Bind nickname search pattern if provided ("50%" or "a_b" match literally)
        if let Some(ref nickname) = searched_user_nickname {
            let search_pattern = format!("%{}%", Self::escape_like_pattern(nickname));
            query_builder = query_builder.bind(search_pattern);
        }

        if let Some(before_cursor) = &options.before {
            if let Ok((before_timestamp, before_id)) = Self::parse_compound_cursor(before_cursor) {
                query_builder = query_builder.bind(before_timestamp as i64).bind(before_id);
            }
        }

        if let Some(after_cursor) = &options.after {
            if let Ok((after_timestamp, after_id)) = Self::parse_compound_cursor(after_cursor) {
                query_builder = query_builder.bind(after_timestamp as i64).bind(after_id);
            }
        }

        query_builder = query_builder.bind(offset_limit);

        let rows = query_builder
            .fetch_all(&self.pool)
            .await
            .map_err(|e| DatabaseError::QueryError(format!("Failed to search users: {}", e)))?;

        let mut broadcasts_with_block_status = Vec::new();
        for row in &rows {
            let transaction_id: Vec<u8> = row.get("transaction_id");
            let sender_pubkey: Vec<u8> = row.get("sender_pubkey");
            let sender_signature: Vec<u8> = row.get("sender_signature");
            let is_blocked: bool = row.get("is_blocked");
            let is_followed: bool = row.get("is_followed");

            let broadcast_record = KBroadcastRecord {
                id: row.get::<i64, _>("id"),
                transaction_id: Self::encode_bytes_to_hex(&transaction_id),
                block_time: row.get::<i64, _>("block_time") as u64,
                sender_pubkey: Self::encode_bytes_to_hex(&sender_pubkey),
                sender_signature: Self::encode_bytes_to_hex(&sender_signature),
                base64_encoded_nickname: row.get("base64_encoded_nickname"),
                base64_encoded_profile_image: row.get("base64_encoded_profile_image"),
                base64_encoded_message: row.get("base64_encoded_message"),
            };

            broadcasts_with_block_status.push((broadcast_record, is_blocked, is_followed));
        }

        let has_more = broadcasts_with_block_status.len() > limit as usize;
        if has_more {
            broadcasts_with_block_status.pop();
        }

        // An `after` page ran oldest-first: back to newest-first (orient_cursors).
        if reversed {
            broadcasts_with_block_status.reverse();
        }
        // Extract just the broadcast records for pagination metadata calculation
        let broadcast_records: Vec<KBroadcastRecord> = broadcasts_with_block_status
            .iter()
            .map(|(record, _, _)| record.clone())
            .collect();
        let pagination =
            self.create_compound_pagination_metadata(&broadcast_records, limit as u32, has_more);

        Ok(PaginatedResult {
            items: broadcasts_with_block_status,
            pagination,
        })
    }

    async fn search_users_posted(
        &self,
        requester_pubkey: &str,
        query_text: &str,
        options: QueryOptions,
    ) -> DatabaseResult<PaginatedResult<(KBroadcastRecord, bool, bool, i64)>> {
        let (options, reversed) = Self::orient_cursors(options)?;
        let requester_pubkey_bytes = Self::decode_hex_to_bytes(requester_pubkey)?;
        let limit = options.limit.unwrap_or(20) as i64;
        let offset_limit = limit + 1;

        // $1 requester, $2 nickname pattern, $3 pubkey-hex pattern; cursors and limit follow.
        let mut query = String::from(
            r#"
            SELECT
                b.id, b.transaction_id, b.block_time, b.sender_pubkey, b.sender_signature,
                b.base64_encoded_nickname, b.base64_encoded_profile_image, b.base64_encoded_message,
                CASE WHEN kb.blocked_user_pubkey IS NOT NULL THEN true ELSE false END as is_blocked,
                CASE WHEN kf.followed_user_pubkey IS NOT NULL THEN true ELSE false END as is_followed,
                pc.post_count
            FROM k_broadcasts b
            LEFT JOIN k_blocks kb ON kb.sender_pubkey = $1 AND substring(kb.blocked_user_pubkey from 2) = substring(b.sender_pubkey from 2)
            LEFT JOIN k_follows kf ON kf.sender_pubkey = $1 AND substring(kf.followed_user_pubkey from 2) = substring(b.sender_pubkey from 2)
            INNER JOIN (
                SELECT sender_pubkey, COUNT(*) as post_count
                FROM k_contents
                WHERE content_type IN ('post', 'reply', 'quote', 'poll')
                GROUP BY sender_pubkey
            ) pc ON pc.sender_pubkey = b.sender_pubkey
            WHERE (b.nickname_text ILIKE $2 ESCAPE '\'
                   OR (b.nickname_text IS NULL
                       AND kachat_b64_utf8(b.base64_encoded_nickname) ILIKE $2 ESCAPE '\')
                   OR encode(b.sender_pubkey, 'hex') ILIKE $3 ESCAPE '\')
            "#,
        );

        let mut bind_count = 3; // $1 requester, $2 nickname pattern, $3 pubkey pattern

        if let Some(before_cursor) = &options.before {
            if let Ok((_ts, _id)) = Self::parse_compound_cursor(before_cursor) {
                bind_count += 2;
                query.push_str(&format!(
                    " AND (b.block_time < ${} OR (b.block_time = ${} AND b.id < ${}))",
                    bind_count - 1,
                    bind_count - 1,
                    bind_count
                ));
            }
        }

        if let Some(after_cursor) = &options.after {
            if let Ok((_ts, _id)) = Self::parse_compound_cursor(after_cursor) {
                bind_count += 2;
                query.push_str(&format!(
                    " AND (b.block_time > ${} OR (b.block_time = ${} AND b.id > ${}))",
                    bind_count - 1,
                    bind_count - 1,
                    bind_count
                ));
            }
        }

        if options.sort_descending {
            query.push_str(" ORDER BY b.block_time DESC, b.id DESC");
        } else {
            query.push_str(" ORDER BY b.block_time ASC, b.id ASC");
        }

        bind_count += 1;
        query.push_str(&format!(" LIMIT ${}", bind_count));

        let pattern = format!("%{}%", Self::escape_like_pattern(query_text));
        let mut query_builder = sqlx::query(&query)
            .bind(&requester_pubkey_bytes)
            .bind(&pattern)
            .bind(&pattern);

        if let Some(before_cursor) = &options.before {
            if let Ok((ts, id)) = Self::parse_compound_cursor(before_cursor) {
                query_builder = query_builder.bind(ts as i64).bind(id);
            }
        }
        if let Some(after_cursor) = &options.after {
            if let Ok((ts, id)) = Self::parse_compound_cursor(after_cursor) {
                query_builder = query_builder.bind(ts as i64).bind(id);
            }
        }

        query_builder = query_builder.bind(offset_limit);

        let rows = query_builder
            .fetch_all(&self.pool)
            .await
            .map_err(|e| DatabaseError::QueryError(format!("Failed to search users: {}", e)))?;

        let mut items = Vec::new();
        for row in &rows {
            let transaction_id: Vec<u8> = row.get("transaction_id");
            let sender_pubkey: Vec<u8> = row.get("sender_pubkey");
            let sender_signature: Vec<u8> = row.get("sender_signature");
            let is_blocked: bool = row.get("is_blocked");
            let is_followed: bool = row.get("is_followed");
            let post_count: i64 = row.get("post_count");

            let broadcast_record = KBroadcastRecord {
                id: row.get::<i64, _>("id"),
                transaction_id: Self::encode_bytes_to_hex(&transaction_id),
                block_time: row.get::<i64, _>("block_time") as u64,
                sender_pubkey: Self::encode_bytes_to_hex(&sender_pubkey),
                sender_signature: Self::encode_bytes_to_hex(&sender_signature),
                base64_encoded_nickname: row.get("base64_encoded_nickname"),
                base64_encoded_profile_image: row.get("base64_encoded_profile_image"),
                base64_encoded_message: row.get("base64_encoded_message"),
            };

            items.push((broadcast_record, is_blocked, is_followed, post_count));
        }

        let has_more = items.len() > limit as usize;
        if has_more {
            items.pop();
        }

        // An `after` page ran oldest-first: back to newest-first (orient_cursors).
        if reversed {
            items.reverse();
        }
        let broadcast_records: Vec<KBroadcastRecord> =
            items.iter().map(|(record, _, _, _)| record.clone()).collect();
        let pagination =
            self.create_compound_pagination_metadata(&broadcast_records, limit as u32, has_more);

        Ok(PaginatedResult { items, pagination })
    }

    async fn get_user_details(
        &self,
        user_public_key: &str,
        requester_pubkey: &str,
    ) -> DatabaseResult<Option<(KBroadcastRecord, bool, bool, i64, i64, i64)>> {
        let user_pubkey_bytes = Self::decode_hex_to_bytes(user_public_key)?;
        // the person by either form of their key (02/03 + x-only): a key derived from an
        // address may carry the other parity byte (kachat-audits XP-034)
        let user_pubkey_variants = Self::pubkey_variants(&user_pubkey_bytes);
        let requester_pubkey_bytes = Self::decode_hex_to_bytes(requester_pubkey)?;

        // Single query to get broadcast data + block/follow status + follower counts
        let query = r#"
            SELECT
                b.id,
                b.transaction_id,
                b.block_time,
                b.sender_pubkey,
                b.sender_signature,
                b.base64_encoded_nickname,
                b.base64_encoded_profile_image,
                b.base64_encoded_message,
                EXISTS (
                    SELECT 1 FROM k_blocks kb
                    WHERE kb.sender_pubkey = $2 AND kb.blocked_user_pubkey = ANY($1)
                ) as is_blocked,
                EXISTS (
                    SELECT 1 FROM k_follows kf
                    WHERE kf.sender_pubkey = $2 AND kf.followed_user_pubkey = ANY($1)
                ) as is_followed,
                (SELECT COUNT(DISTINCT substring(sender_pubkey from octet_length(sender_pubkey) - 31))
                   FROM k_follows WHERE followed_user_pubkey = ANY($1)) as followers_count,
                (SELECT COUNT(DISTINCT substring(followed_user_pubkey from octet_length(followed_user_pubkey) - 31))
                   FROM k_follows WHERE sender_pubkey = ANY($1)) as following_count,
                (SELECT COUNT(DISTINCT substring(blocked_user_pubkey from octet_length(blocked_user_pubkey) - 31))
                   FROM k_blocks WHERE sender_pubkey = ANY($1)) as blocked_count
            FROM k_broadcasts b
            WHERE b.sender_pubkey = ANY($1)
            ORDER BY b.block_time DESC
            LIMIT 1
        "#;

        let row_opt = sqlx::query(query)
            .bind(&user_pubkey_variants)
            .bind(&requester_pubkey_bytes)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| {
                DatabaseError::QueryError(format!("Failed to fetch broadcast by user: {}", e))
            })?;

        if let Some(row) = row_opt {
            // User has broadcast data
            let transaction_id: Vec<u8> = row.get("transaction_id");
            let sender_pubkey: Vec<u8> = row.get("sender_pubkey");
            let sender_signature: Vec<u8> = row.get("sender_signature");
            let is_blocked: bool = row.get("is_blocked");
            let is_followed: bool = row.get("is_followed");
            let followers_count: i64 = row.get("followers_count");
            let following_count: i64 = row.get("following_count");
            let blocked_count: i64 = row.get("blocked_count");

            let broadcast_record = KBroadcastRecord {
                id: row.get::<i64, _>("id"),
                transaction_id: Self::encode_bytes_to_hex(&transaction_id),
                block_time: row.get::<i64, _>("block_time") as u64,
                sender_pubkey: Self::encode_bytes_to_hex(&sender_pubkey),
                sender_signature: Self::encode_bytes_to_hex(&sender_signature),
                base64_encoded_nickname: row.get("base64_encoded_nickname"),
                base64_encoded_profile_image: row.get("base64_encoded_profile_image"),
                base64_encoded_message: row.get("base64_encoded_message"),
            };

            Ok(Some((
                broadcast_record,
                is_blocked,
                is_followed,
                followers_count,
                following_count,
                blocked_count,
            )))
        } else {
            // No broadcast data found, need separate query for block/follow status and counts
            let status_query = r#"
                SELECT
                    EXISTS (
                        SELECT 1 FROM k_blocks kb
                        WHERE kb.sender_pubkey = $2 AND kb.blocked_user_pubkey = ANY($1)
                    ) as is_blocked,
                    EXISTS (
                        SELECT 1 FROM k_follows kf
                        WHERE kf.sender_pubkey = $2 AND kf.followed_user_pubkey = ANY($1)
                    ) as is_followed,
                    (SELECT COUNT(DISTINCT substring(sender_pubkey from octet_length(sender_pubkey) - 31))
                       FROM k_follows WHERE followed_user_pubkey = ANY($1)) as followers_count,
                    (SELECT COUNT(DISTINCT substring(followed_user_pubkey from octet_length(followed_user_pubkey) - 31))
                       FROM k_follows WHERE sender_pubkey = ANY($1)) as following_count,
                    (SELECT COUNT(DISTINCT substring(blocked_user_pubkey from octet_length(blocked_user_pubkey) - 31))
                       FROM k_blocks WHERE sender_pubkey = ANY($1)) as blocked_count
            "#;

            let status_row = sqlx::query(status_query)
                .bind(&user_pubkey_variants)
                .bind(&requester_pubkey_bytes)
                .fetch_one(&self.pool)
                .await
                .map_err(|e| {
                    DatabaseError::QueryError(format!("Failed to check block/follow status: {}", e))
                })?;

            let is_blocked: bool = status_row.get("is_blocked");
            let is_followed: bool = status_row.get("is_followed");
            let followers_count: i64 = status_row.get("followers_count");
            let following_count: i64 = status_row.get("following_count");
            let blocked_count: i64 = status_row.get("blocked_count");

            // Create a minimal broadcast record with empty fields and the status
            let broadcast_record = KBroadcastRecord {
                id: 0, // Dummy ID
                transaction_id: String::new(),
                block_time: 0,
                sender_pubkey: user_public_key.to_string(),
                sender_signature: String::new(),
                base64_encoded_nickname: String::new(),
                base64_encoded_profile_image: None,
                base64_encoded_message: String::new(),
            };

            Ok(Some((
                broadcast_record,
                is_blocked,
                is_followed,
                followers_count,
                following_count,
                blocked_count,
            )))
        }
    }

    async fn get_blocked_users_by_requester(
        &self,
        requester_pubkey: &str,
        options: QueryOptions,
    ) -> DatabaseResult<PaginatedResult<KBroadcastRecord>> {
        let (options, reversed) = Self::orient_cursors(options)?;
        let requester_pubkey_bytes = Self::decode_hex_to_bytes(requester_pubkey)?;
        let limit = options.limit.unwrap_or(20) as i64;
        let offset_limit = limit + 1;

        let mut query = String::from(
            r#"
            SELECT kb.id, kb.transaction_id, kb.block_time, kb.blocked_user_pubkey as sender_pubkey, kb.sender_signature,
                   COALESCE(b.base64_encoded_nickname, '') as base64_encoded_nickname,
                   b.base64_encoded_profile_image,
                   COALESCE(b.base64_encoded_message, '') as base64_encoded_message
            FROM k_blocks kb
            -- the profile under either form of the key (02/03 + x-only): `= ANY` uses the
            -- sender_pubkey index, where comparing substrings read all of k_broadcasts
            LEFT JOIN k_broadcasts b ON b.sender_pubkey = ANY(ARRAY['\x02'::bytea || substring(kb.blocked_user_pubkey from 2), '\x03'::bytea || substring(kb.blocked_user_pubkey from 2)])
            WHERE kb.sender_pubkey = $1
            "#,
        );

        let mut bind_count = 1;

        if let Some(before_cursor) = &options.before {
            if let Ok((before_timestamp, before_id)) = Self::parse_compound_cursor(before_cursor) {
                bind_count += 2;
                query.push_str(&format!(
                    " AND (kb.block_time < ${} OR (kb.block_time = ${} AND kb.id < ${}))",
                    bind_count - 1,
                    bind_count - 1,
                    bind_count
                ));
            }
        }

        if let Some(after_cursor) = &options.after {
            if let Ok((after_timestamp, after_id)) = Self::parse_compound_cursor(after_cursor) {
                bind_count += 2;
                query.push_str(&format!(
                    " AND (kb.block_time > ${} OR (kb.block_time = ${} AND kb.id > ${}))",
                    bind_count - 1,
                    bind_count - 1,
                    bind_count
                ));
            }
        }

        if options.sort_descending {
            query.push_str(" ORDER BY kb.block_time DESC, kb.id DESC");
        } else {
            query.push_str(" ORDER BY kb.block_time ASC, kb.id ASC");
        }

        bind_count += 1;
        query.push_str(&format!(" LIMIT ${}", bind_count));

        let mut query_builder = sqlx::query(&query);
        query_builder = query_builder.bind(&requester_pubkey_bytes);

        if let Some(before_cursor) = &options.before {
            if let Ok((before_timestamp, before_id)) = Self::parse_compound_cursor(before_cursor) {
                query_builder = query_builder.bind(before_timestamp as i64).bind(before_id);
            }
        }

        if let Some(after_cursor) = &options.after {
            if let Ok((after_timestamp, after_id)) = Self::parse_compound_cursor(after_cursor) {
                query_builder = query_builder.bind(after_timestamp as i64).bind(after_id);
            }
        }

        query_builder = query_builder.bind(offset_limit);

        let rows = query_builder.fetch_all(&self.pool).await.map_err(|e| {
            DatabaseError::QueryError(format!("Failed to fetch blocked users by requester: {}", e))
        })?;

        let mut broadcasts = Vec::new();
        for row in &rows {
            let transaction_id: Vec<u8> = row.get("transaction_id");
            let sender_pubkey: Vec<u8> = row.get("sender_pubkey");
            let sender_signature: Vec<u8> = row.get("sender_signature");

            broadcasts.push(KBroadcastRecord {
                id: row.get::<i64, _>("id"),
                transaction_id: Self::encode_bytes_to_hex(&transaction_id),
                block_time: row.get::<i64, _>("block_time") as u64,
                sender_pubkey: Self::encode_bytes_to_hex(&sender_pubkey),
                sender_signature: Self::encode_bytes_to_hex(&sender_signature),
                base64_encoded_nickname: row.get("base64_encoded_nickname"),
                base64_encoded_profile_image: row.get("base64_encoded_profile_image"),
                base64_encoded_message: row.get("base64_encoded_message"),
            });
        }

        let has_more = broadcasts.len() > limit as usize;
        if has_more {
            broadcasts.pop();
        }

        // An `after` page ran oldest-first: back to newest-first (orient_cursors).
        if reversed {
            broadcasts.reverse();
        }
        let pagination =
            self.create_compound_pagination_metadata(&broadcasts, limit as u32, has_more);

        Ok(PaginatedResult {
            items: broadcasts,
            pagination,
        })
    }

    async fn get_followed_users_by_requester(
        &self,
        requester_pubkey: &str,
        options: QueryOptions,
    ) -> DatabaseResult<PaginatedResult<KBroadcastRecord>> {
        let (options, reversed) = Self::orient_cursors(options)?;
        let requester_pubkey_bytes = Self::decode_hex_to_bytes(requester_pubkey)?;
        let limit = options.limit.unwrap_or(20) as i64;
        let offset_limit = limit + 1;

        let mut query = String::from(
            r#"
            SELECT kf.id, kf.transaction_id, kf.block_time, kf.followed_user_pubkey as sender_pubkey, kf.sender_signature,
                   COALESCE(b.base64_encoded_nickname, '') as base64_encoded_nickname,
                   b.base64_encoded_profile_image,
                   COALESCE(b.base64_encoded_message, '') as base64_encoded_message
            FROM k_follows kf
            -- the profile under either form of the key (02/03 + x-only): `= ANY` uses the
            -- sender_pubkey index, where comparing substrings read all of k_broadcasts
            LEFT JOIN k_broadcasts b ON b.sender_pubkey = ANY(ARRAY['\x02'::bytea || substring(kf.followed_user_pubkey from 2), '\x03'::bytea || substring(kf.followed_user_pubkey from 2)])
            WHERE kf.sender_pubkey = $1
            "#,
        );

        let mut bind_count = 1;

        if let Some(before_cursor) = &options.before {
            if let Ok((before_timestamp, before_id)) = Self::parse_compound_cursor(before_cursor) {
                bind_count += 2;
                query.push_str(&format!(
                    " AND (kf.block_time < ${} OR (kf.block_time = ${} AND kf.id < ${}))",
                    bind_count - 1,
                    bind_count - 1,
                    bind_count
                ));
            }
        }

        if let Some(after_cursor) = &options.after {
            if let Ok((after_timestamp, after_id)) = Self::parse_compound_cursor(after_cursor) {
                bind_count += 2;
                query.push_str(&format!(
                    " AND (kf.block_time > ${} OR (kf.block_time = ${} AND kf.id > ${}))",
                    bind_count - 1,
                    bind_count - 1,
                    bind_count
                ));
            }
        }

        if options.sort_descending {
            query.push_str(" ORDER BY kf.block_time DESC, kf.id DESC");
        } else {
            query.push_str(" ORDER BY kf.block_time ASC, kf.id ASC");
        }

        bind_count += 1;
        query.push_str(&format!(" LIMIT ${}", bind_count));

        let mut query_builder = sqlx::query(&query);
        query_builder = query_builder.bind(&requester_pubkey_bytes);

        if let Some(before_cursor) = &options.before {
            if let Ok((before_timestamp, before_id)) = Self::parse_compound_cursor(before_cursor) {
                query_builder = query_builder.bind(before_timestamp as i64).bind(before_id);
            }
        }

        if let Some(after_cursor) = &options.after {
            if let Ok((after_timestamp, after_id)) = Self::parse_compound_cursor(after_cursor) {
                query_builder = query_builder.bind(after_timestamp as i64).bind(after_id);
            }
        }

        query_builder = query_builder.bind(offset_limit);

        let rows = query_builder.fetch_all(&self.pool).await.map_err(|e| {
            DatabaseError::QueryError(format!(
                "Failed to fetch followed users by requester: {}",
                e
            ))
        })?;

        let mut broadcasts = Vec::new();
        for row in &rows {
            let transaction_id: Vec<u8> = row.get("transaction_id");
            let sender_pubkey: Vec<u8> = row.get("sender_pubkey");
            let sender_signature: Vec<u8> = row.get("sender_signature");

            broadcasts.push(KBroadcastRecord {
                id: row.get::<i64, _>("id"),
                transaction_id: Self::encode_bytes_to_hex(&transaction_id),
                block_time: row.get::<i64, _>("block_time") as u64,
                sender_pubkey: Self::encode_bytes_to_hex(&sender_pubkey),
                sender_signature: Self::encode_bytes_to_hex(&sender_signature),
                base64_encoded_nickname: row.get("base64_encoded_nickname"),
                base64_encoded_profile_image: row.get("base64_encoded_profile_image"),
                base64_encoded_message: row.get("base64_encoded_message"),
            });
        }

        let has_more = broadcasts.len() > limit as usize;
        if has_more {
            broadcasts.pop();
        }

        // An `after` page ran oldest-first: back to newest-first (orient_cursors).
        if reversed {
            broadcasts.reverse();
        }
        let pagination =
            self.create_compound_pagination_metadata(&broadcasts, limit as u32, has_more);

        Ok(PaginatedResult {
            items: broadcasts,
            pagination,
        })
    }

    async fn get_users_following(
        &self,
        requester_pubkey: &str,
        user_pubkey: &str,
        options: QueryOptions,
    ) -> DatabaseResult<PaginatedResult<(KBroadcastRecord, bool)>> {
        let (options, reversed) = Self::orient_cursors(options)?;
        let user_pubkey_bytes = Self::decode_hex_to_bytes(user_pubkey)?;
        // the person by either form of their key (02/03 + x-only): a key derived from an
        // address may carry the other parity byte (kachat-audits XP-034)
        let user_pubkey_variants = Self::pubkey_variants(&user_pubkey_bytes);
        let requester_pubkey_bytes = Self::decode_hex_to_bytes(requester_pubkey)?;
        let limit = options.limit.unwrap_or(20) as i64;
        let offset_limit = limit + 1;

        let mut query = String::from(
            r#"
            SELECT kf.id, kf.transaction_id, kf.block_time, kf.followed_user_pubkey as sender_pubkey, kf.sender_signature,
                   COALESCE(b.base64_encoded_nickname, '') as base64_encoded_nickname,
                   b.base64_encoded_profile_image,
                   COALESCE(b.base64_encoded_message, '') as base64_encoded_message,
                   CASE WHEN kf2.id IS NOT NULL THEN true ELSE false END as is_followed_by_requester
            FROM k_follows kf
            -- the profile under either form of the key (02/03 + x-only): `= ANY` uses the
            -- sender_pubkey index, where comparing substrings read all of k_broadcasts
            LEFT JOIN k_broadcasts b ON b.sender_pubkey = ANY(ARRAY['\x02'::bytea || substring(kf.followed_user_pubkey from 2), '\x03'::bytea || substring(kf.followed_user_pubkey from 2)])
            LEFT JOIN k_follows kf2 ON kf2.sender_pubkey = $2 AND substring(kf2.followed_user_pubkey from 2) = substring(kf.followed_user_pubkey from 2)
            WHERE kf.sender_pubkey = ANY($1)
            "#,
        );

        let mut bind_count = 2;

        if let Some(before_cursor) = &options.before {
            if let Ok((before_timestamp, before_id)) = Self::parse_compound_cursor(before_cursor) {
                bind_count += 2;
                query.push_str(&format!(
                    " AND (kf.block_time < ${} OR (kf.block_time = ${} AND kf.id < ${}))",
                    bind_count - 1,
                    bind_count - 1,
                    bind_count
                ));
            }
        }

        if let Some(after_cursor) = &options.after {
            if let Ok((after_timestamp, after_id)) = Self::parse_compound_cursor(after_cursor) {
                bind_count += 2;
                query.push_str(&format!(
                    " AND (kf.block_time > ${} OR (kf.block_time = ${} AND kf.id > ${}))",
                    bind_count - 1,
                    bind_count - 1,
                    bind_count
                ));
            }
        }

        if options.sort_descending {
            query.push_str(" ORDER BY kf.block_time DESC, kf.id DESC");
        } else {
            query.push_str(" ORDER BY kf.block_time ASC, kf.id ASC");
        }

        bind_count += 1;
        query.push_str(&format!(" LIMIT ${}", bind_count));

        let mut query_builder = sqlx::query(&query);
        query_builder = query_builder
            .bind(&user_pubkey_variants)
            .bind(&requester_pubkey_bytes);

        if let Some(before_cursor) = &options.before {
            if let Ok((before_timestamp, before_id)) = Self::parse_compound_cursor(before_cursor) {
                query_builder = query_builder.bind(before_timestamp as i64).bind(before_id);
            }
        }

        if let Some(after_cursor) = &options.after {
            if let Ok((after_timestamp, after_id)) = Self::parse_compound_cursor(after_cursor) {
                query_builder = query_builder.bind(after_timestamp as i64).bind(after_id);
            }
        }

        query_builder = query_builder.bind(offset_limit);

        let rows = query_builder.fetch_all(&self.pool).await.map_err(|e| {
            DatabaseError::QueryError(format!("Failed to fetch users following: {}", e))
        })?;

        let mut broadcasts_with_follow_status = Vec::new();
        for row in &rows {
            let transaction_id: Vec<u8> = row.get("transaction_id");
            let sender_pubkey: Vec<u8> = row.get("sender_pubkey");
            let sender_signature: Vec<u8> = row.get("sender_signature");
            let is_followed_by_requester: bool = row.get("is_followed_by_requester");

            let broadcast = KBroadcastRecord {
                id: row.get::<i64, _>("id"),
                transaction_id: Self::encode_bytes_to_hex(&transaction_id),
                block_time: row.get::<i64, _>("block_time") as u64,
                sender_pubkey: Self::encode_bytes_to_hex(&sender_pubkey),
                sender_signature: Self::encode_bytes_to_hex(&sender_signature),
                base64_encoded_nickname: row.get("base64_encoded_nickname"),
                base64_encoded_profile_image: row.get("base64_encoded_profile_image"),
                base64_encoded_message: row.get("base64_encoded_message"),
            };

            broadcasts_with_follow_status.push((broadcast, is_followed_by_requester));
        }

        let has_more = broadcasts_with_follow_status.len() > limit as usize;
        if has_more {
            broadcasts_with_follow_status.pop();
        }

        // An `after` page ran oldest-first: back to newest-first (orient_cursors).
        if reversed {
            broadcasts_with_follow_status.reverse();
        }
        // Extract just the broadcasts for pagination metadata
        let broadcasts: Vec<_> = broadcasts_with_follow_status
            .iter()
            .map(|(b, _)| b.clone())
            .collect();
        let pagination =
            self.create_compound_pagination_metadata(&broadcasts, limit as u32, has_more);

        Ok(PaginatedResult {
            items: broadcasts_with_follow_status,
            pagination,
        })
    }

    async fn get_users_followers(
        &self,
        requester_pubkey: &str,
        user_pubkey: &str,
        options: QueryOptions,
    ) -> DatabaseResult<PaginatedResult<(KBroadcastRecord, bool)>> {
        let (options, reversed) = Self::orient_cursors(options)?;
        let user_pubkey_bytes = Self::decode_hex_to_bytes(user_pubkey)?;
        // the person by either form of their key (02/03 + x-only): a key derived from an
        // address may carry the other parity byte (kachat-audits XP-034)
        let user_pubkey_variants = Self::pubkey_variants(&user_pubkey_bytes);
        let requester_pubkey_bytes = Self::decode_hex_to_bytes(requester_pubkey)?;
        let limit = options.limit.unwrap_or(20) as i64;
        let offset_limit = limit + 1;

        let mut query = String::from(
            r#"
            SELECT kf.id, kf.transaction_id, kf.block_time, kf.sender_pubkey, kf.sender_signature,
                   COALESCE(b.base64_encoded_nickname, '') as base64_encoded_nickname,
                   b.base64_encoded_profile_image,
                   COALESCE(b.base64_encoded_message, '') as base64_encoded_message,
                   CASE WHEN kf2.id IS NOT NULL THEN true ELSE false END as is_followed_by_requester
            FROM k_follows kf
            LEFT JOIN k_broadcasts b ON b.sender_pubkey = kf.sender_pubkey
            LEFT JOIN k_follows kf2 ON kf2.sender_pubkey = $2 AND substring(kf2.followed_user_pubkey from 2) = substring(kf.sender_pubkey from 2)
            WHERE kf.followed_user_pubkey = ANY($1)
            "#,
        );

        let mut bind_count = 2;

        if let Some(before_cursor) = &options.before {
            if let Ok((before_timestamp, before_id)) = Self::parse_compound_cursor(before_cursor) {
                bind_count += 2;
                query.push_str(&format!(
                    " AND (kf.block_time < ${} OR (kf.block_time = ${} AND kf.id < ${}))",
                    bind_count - 1,
                    bind_count - 1,
                    bind_count
                ));
            }
        }

        if let Some(after_cursor) = &options.after {
            if let Ok((after_timestamp, after_id)) = Self::parse_compound_cursor(after_cursor) {
                bind_count += 2;
                query.push_str(&format!(
                    " AND (kf.block_time > ${} OR (kf.block_time = ${} AND kf.id > ${}))",
                    bind_count - 1,
                    bind_count - 1,
                    bind_count
                ));
            }
        }

        if options.sort_descending {
            query.push_str(" ORDER BY kf.block_time DESC, kf.id DESC");
        } else {
            query.push_str(" ORDER BY kf.block_time ASC, kf.id ASC");
        }

        bind_count += 1;
        query.push_str(&format!(" LIMIT ${}", bind_count));

        let mut query_builder = sqlx::query(&query);
        query_builder = query_builder
            .bind(&user_pubkey_variants)
            .bind(&requester_pubkey_bytes);

        if let Some(before_cursor) = &options.before {
            if let Ok((before_timestamp, before_id)) = Self::parse_compound_cursor(before_cursor) {
                query_builder = query_builder.bind(before_timestamp as i64).bind(before_id);
            }
        }

        if let Some(after_cursor) = &options.after {
            if let Ok((after_timestamp, after_id)) = Self::parse_compound_cursor(after_cursor) {
                query_builder = query_builder.bind(after_timestamp as i64).bind(after_id);
            }
        }

        query_builder = query_builder.bind(offset_limit);

        let rows = query_builder.fetch_all(&self.pool).await.map_err(|e| {
            DatabaseError::QueryError(format!("Failed to fetch users followers: {}", e))
        })?;

        let mut broadcasts_with_follow_status = Vec::new();
        for row in &rows {
            let transaction_id: Vec<u8> = row.get("transaction_id");
            let sender_pubkey: Vec<u8> = row.get("sender_pubkey");
            let sender_signature: Vec<u8> = row.get("sender_signature");
            let is_followed_by_requester: bool = row.get("is_followed_by_requester");

            let broadcast = KBroadcastRecord {
                id: row.get::<i64, _>("id"),
                transaction_id: Self::encode_bytes_to_hex(&transaction_id),
                block_time: row.get::<i64, _>("block_time") as u64,
                sender_pubkey: Self::encode_bytes_to_hex(&sender_pubkey),
                sender_signature: Self::encode_bytes_to_hex(&sender_signature),
                base64_encoded_nickname: row.get("base64_encoded_nickname"),
                base64_encoded_profile_image: row.get("base64_encoded_profile_image"),
                base64_encoded_message: row.get("base64_encoded_message"),
            };

            broadcasts_with_follow_status.push((broadcast, is_followed_by_requester));
        }

        let has_more = broadcasts_with_follow_status.len() > limit as usize;
        if has_more {
            broadcasts_with_follow_status.pop();
        }

        // An `after` page ran oldest-first: back to newest-first (orient_cursors).
        if reversed {
            broadcasts_with_follow_status.reverse();
        }
        // Extract just the broadcasts for pagination metadata
        let broadcasts: Vec<_> = broadcasts_with_follow_status
            .iter()
            .map(|(b, _)| b.clone())
            .collect();
        let pagination =
            self.create_compound_pagination_metadata(&broadcasts, limit as u32, has_more);

        Ok(PaginatedResult {
            items: broadcasts_with_follow_status,
            pagination,
        })
    }

    // Optimized single-query method for get-posts-watching API with blocking awareness

    async fn get_all_posts(
        &self,
        requester_pubkey: &str,
        options: QueryOptions,
    ) -> DatabaseResult<PaginatedResult<KPostRecord>> {
        self.query_all_posts(requester_pubkey, None, options).await
    }

    async fn search_posts(
        &self,
        requester_pubkey: &str,
        query_text: &str,
        options: QueryOptions,
    ) -> DatabaseResult<PaginatedResult<KPostRecord>> {
        self.query_all_posts(requester_pubkey, Some(query_text), options)
            .await
    }

    async fn get_content_following(
        &self,
        requester_pubkey: &str,
        options: QueryOptions,
    ) -> DatabaseResult<PaginatedResult<KPostRecord>> {
        let (options, reversed) = Self::orient_cursors(options)?;
        let requester_pubkey_bytes = Self::decode_hex_to_bytes(requester_pubkey)?;
        let limit = options.limit.unwrap_or(20) as i64;
        let offset_limit = limit + 1; // Get one extra to check if there are more

        let mut bind_count = 1;
        let mut cursor_conditions = String::new();

        // Add cursor logic
        if let Some(before_cursor) = &options.before {
            if let Ok((before_timestamp, before_id)) = Self::parse_compound_cursor(before_cursor) {
                bind_count += 2;
                cursor_conditions.push_str(&format!(
                    " AND (c.block_time < ${} OR (c.block_time = ${} AND c.id < ${}))",
                    bind_count - 1,
                    bind_count - 1,
                    bind_count
                ));
            }
        }

        if let Some(after_cursor) = &options.after {
            if let Ok((after_timestamp, after_id)) = Self::parse_compound_cursor(after_cursor) {
                bind_count += 2;
                cursor_conditions.push_str(&format!(
                    " AND (c.block_time > ${} OR (c.block_time = ${} AND c.id > ${}))",
                    bind_count - 1,
                    bind_count - 1,
                    bind_count
                ));
            }
        }

        let order_clause = if options.sort_descending {
            " ORDER BY c.block_time DESC, c.id DESC"
        } else {
            " ORDER BY c.block_time ASC, c.id ASC"
        };

        let final_order_clause = if options.sort_descending {
            " ORDER BY ps.block_time DESC, ps.id DESC"
        } else {
            " ORDER BY ps.block_time ASC, ps.id ASC"
        };

        let query = format!(
            r#"
            WITH followed_content AS (
                -- Per followed person (both forms of their key, 02/03 + x-only), their newest
                -- page from the sender index, then the newest page of those. Joining k_contents
                -- on substring(sender_pubkey from 2) instead walked the feed index newest-first
                -- until it found a page from the people followed: nearly all of k_contents for
                -- someone who follows only quiet accounts (audit 2026-12-31 #13). Now the work
                -- is at most one page per person followed.
                SELECT c.id, c.transaction_id, c.block_time, c.sender_pubkey,
                       c.sender_signature, c.base64_encoded_message, c.content_type,
                       c.referenced_content_id
                FROM k_follows kf
                LEFT JOIN k_blocks kb ON kb.sender_pubkey = $1 AND substring(kb.blocked_user_pubkey from 2) = substring(kf.followed_user_pubkey from 2)
                CROSS JOIN LATERAL unnest(ARRAY[
                    '\x02'::bytea || substring(kf.followed_user_pubkey from 2),
                    '\x03'::bytea || substring(kf.followed_user_pubkey from 2)
                ]) AS fk(pubkey)
                CROSS JOIN LATERAL (
                    SELECT c.id, c.transaction_id, c.block_time, c.sender_pubkey,
                           c.sender_signature, c.base64_encoded_message, c.content_type,
                           c.referenced_content_id
                    FROM k_contents c
                    WHERE c.sender_pubkey = fk.pubkey
                      AND c.content_type IN ('post', 'reply', 'quote', 'poll'){cursor_conditions}
                    {order_clause}
                    LIMIT ${limit_param}
                ) c
                WHERE kf.sender_pubkey = $1
                  AND kb.blocked_user_pubkey IS NULL
                {order_clause}
                LIMIT ${limit_param}
            ), content_stats AS (
                SELECT fc.id, fc.transaction_id, fc.block_time, fc.sender_pubkey,
                       fc.sender_signature, fc.base64_encoded_message, fc.content_type,
                       fc.referenced_content_id,
                       COALESCE(r.replies_count, 0) as replies_count,
                       COALESCE(q.quotes_count, 0) as quotes_count,
                       COALESCE(v.up_votes_count, 0) as up_votes_count,
                       COALESCE(v.down_votes_count, 0) as down_votes_count,
                       COALESCE(v.user_upvoted, false) as is_upvoted,
                       COALESCE(v.user_downvoted, false) as is_downvoted
                FROM followed_content fc
                LEFT JOIN (
                    SELECT referenced_content_id, COUNT(*) as replies_count
                    FROM k_contents r
                    WHERE r.content_type = 'reply'
                      AND EXISTS (SELECT 1 FROM followed_content fc WHERE fc.transaction_id = r.referenced_content_id)
                    GROUP BY referenced_content_id
                ) r ON fc.transaction_id = r.referenced_content_id
                LEFT JOIN (
                    SELECT referenced_content_id, COUNT(*) as quotes_count
                    FROM k_contents qt
                    WHERE qt.content_type = 'quote'
                      AND EXISTS (SELECT 1 FROM followed_content fc WHERE fc.transaction_id = qt.referenced_content_id)
                    GROUP BY referenced_content_id
                ) q ON fc.transaction_id = q.referenced_content_id
                LEFT JOIN (
                    SELECT post_id,
                           COUNT(*) FILTER (WHERE vote = 'upvote') as up_votes_count,
                           COUNT(*) FILTER (WHERE vote = 'downvote') as down_votes_count,
                           bool_or(vote = 'upvote' AND sender_pubkey = $1) as user_upvoted,
                           bool_or(vote = 'downvote' AND sender_pubkey = $1) as user_downvoted
                    FROM k_votes v
                    WHERE EXISTS (SELECT 1 FROM followed_content fc WHERE fc.transaction_id = v.post_id)
                    GROUP BY post_id
                ) v ON fc.transaction_id = v.post_id
            )
            SELECT ps.id, ps.transaction_id, ps.block_time, ps.sender_pubkey,
                   ps.sender_signature, ps.base64_encoded_message, ps.content_type,
                   COALESCE(ARRAY(SELECT encode(m.mentioned_pubkey, 'hex') FROM k_mentions m
                                  WHERE m.content_id = ps.transaction_id AND m.content_type = ps.content_type), '{{}}') as mentioned_pubkeys,
                   ps.replies_count, ps.quotes_count, ps.up_votes_count, ps.down_votes_count,
                   ps.is_upvoted, ps.is_downvoted,
                   COALESCE(b.base64_encoded_nickname, '') as user_nickname,
                   b.base64_encoded_profile_image as user_profile_image,
                   encode(ps.referenced_content_id, 'hex') as referenced_content_id,
                   ref_c.base64_encoded_message as referenced_message,
                   encode(ref_c.sender_pubkey, 'hex') as referenced_sender_pubkey,
                   COALESCE(ref_b.base64_encoded_nickname, '') as referenced_nickname,
                   ref_b.base64_encoded_profile_image as referenced_profile_image
            FROM content_stats ps
            LEFT JOIN LATERAL (
                SELECT base64_encoded_nickname, base64_encoded_profile_image
                FROM k_broadcasts b
                WHERE b.sender_pubkey = ps.sender_pubkey
                LIMIT 1
            ) b ON true
            LEFT JOIN LATERAL (
                SELECT base64_encoded_message, sender_pubkey
                FROM k_contents
                WHERE transaction_id = ps.referenced_content_id
                  AND ps.content_type = 'quote'
                LIMIT 1
            ) ref_c ON true
            LEFT JOIN LATERAL (
                SELECT base64_encoded_nickname, base64_encoded_profile_image
                FROM k_broadcasts
                WHERE sender_pubkey = ref_c.sender_pubkey
                LIMIT 1
            ) ref_b ON ref_c.sender_pubkey IS NOT NULL
            WHERE 1=1
            {final_order_clause}
            "#,
            cursor_conditions = cursor_conditions,
            order_clause = order_clause,
            final_order_clause = final_order_clause,
            limit_param = bind_count + 1
        );

        // Build query with parameter binding
        let mut query_builder = sqlx::query(&query).bind(&requester_pubkey_bytes);

        // Add cursor parameters if present
        if let Some(before_cursor) = &options.before {
            if let Ok((before_timestamp, before_id)) = Self::parse_compound_cursor(before_cursor) {
                query_builder = query_builder.bind(before_timestamp as i64).bind(before_id);
            }
        }

        if let Some(after_cursor) = &options.after {
            if let Ok((after_timestamp, after_id)) = Self::parse_compound_cursor(after_cursor) {
                query_builder = query_builder.bind(after_timestamp as i64).bind(after_id);
            }
        }

        query_builder = query_builder.bind(offset_limit);

        let rows = query_builder.fetch_all(&self.pool).await.map_err(|e| {
            DatabaseError::QueryError(format!("Failed to fetch followed content: {}", e))
        })?;

        // Process results and build pagination
        let mut items = Vec::new();
        let mut has_more = false;

        for (index, row) in rows.iter().enumerate() {
            if index >= limit as usize {
                has_more = true;
                break;
            }

            let transaction_id: Vec<u8> = row.get("transaction_id");
            let sender_pubkey: Vec<u8> = row.get("sender_pubkey");
            let sender_signature: Vec<u8> = row.get("sender_signature");
            let mentioned_pubkeys_raw: Vec<String> = row.get("mentioned_pubkeys");

            let referenced_content_id: Option<String> = row.try_get("referenced_content_id").ok();
            let referenced_message: Option<String> = row.try_get("referenced_message").ok();
            let referenced_sender_pubkey: Option<String> =
                row.try_get("referenced_sender_pubkey").ok();
            let referenced_nickname: Option<String> = row.try_get("referenced_nickname").ok();
            let referenced_profile_image: Option<String> =
                row.try_get("referenced_profile_image").ok();

            let record = KPostRecord {
                id: row.get::<i64, _>("id"),
                transaction_id: Self::encode_bytes_to_hex(&transaction_id),
                block_time: row.get::<i64, _>("block_time") as u64,
                sender_pubkey: Self::encode_bytes_to_hex(&sender_pubkey),
                sender_signature: Self::encode_bytes_to_hex(&sender_signature),
                base64_encoded_message: row.get("base64_encoded_message"),
                mentioned_pubkeys: mentioned_pubkeys_raw,
                edited_at: None,
                tips_count: None,
                poll: None,
                content_type: row.try_get("content_type").ok(),
                replies_count: Some(row.get::<i64, _>("replies_count") as u64),
                up_votes_count: Some(row.get::<i64, _>("up_votes_count") as u64),
                down_votes_count: Some(row.get::<i64, _>("down_votes_count") as u64),
                quotes_count: Some(row.get::<i64, _>("quotes_count") as u64),
                is_upvoted: Some(row.get("is_upvoted")),
                is_downvoted: Some(row.get("is_downvoted")),
                user_nickname: Some(row.get("user_nickname")),
                user_profile_image: row.get("user_profile_image"),
                referenced_content_id,
                referenced_message,
                referenced_sender_pubkey,
                referenced_nickname,
                referenced_profile_image,
            };

            items.push(record);
        }

        // An `after` page ran oldest-first: back to newest-first (orient_cursors).
        if reversed {
            items.reverse();
        }
        // Build pagination metadata
        // §5.7: fill editedAt for this page (non-fatal).
        let _ = self.enrich_edited_at(&mut items).await;
        // §5.11: fill tipsCount (non-fatal).
        let _ = self.enrich_tips_count(&mut items).await;
        // §5.9: attach poll data for any poll rows from followed users.
        let _ = self.enrich_polls(&mut items, &requester_pubkey_bytes).await;
        let pagination = if items.is_empty() {
            PaginationMetadata {
                has_more: false,
                next_cursor: None,
                prev_cursor: None,
            }
        } else {
            let first_item = items.first().unwrap();
            let last_item = items.last().unwrap();

            let next_cursor = if has_more {
                Some(Self::create_compound_cursor(
                    last_item.block_time,
                    last_item.id,
                ))
            } else {
                None
            };

            let prev_cursor = Some(Self::create_compound_cursor(
                first_item.block_time,
                first_item.id,
            ));

            PaginationMetadata {
                has_more,
                next_cursor,
                prev_cursor,
            }
        };

        Ok(PaginatedResult { items, pagination })
    }

    async fn get_contents_mentioning_user(
        &self,
        user_public_key: &str,
        requester_pubkey: &str,
        options: QueryOptions,
    ) -> DatabaseResult<PaginatedResult<ContentRecord>> {
        let (options, reversed) = Self::orient_cursors(options)?;
        let mentioned_user_pubkey_bytes = Self::decode_hex_to_bytes(user_public_key)?;
        let requester_pubkey_bytes = Self::decode_hex_to_bytes(requester_pubkey)?;
        let limit = options.limit.unwrap_or(20) as i64;
        let offset_limit = limit + 1; // Get one extra to check if there are more

        let mut bind_count = 1;
        let mut cursor_conditions = String::new();

        // Add cursor logic for unified content table
        if let Some(before_cursor) = &options.before {
            if let Ok((before_timestamp, before_id)) = Self::parse_compound_cursor(before_cursor) {
                bind_count += 2;
                cursor_conditions.push_str(&format!(
                    " AND (c.block_time < ${} OR (c.block_time = ${} AND c.id < ${}))",
                    bind_count - 1,
                    bind_count - 1,
                    bind_count
                ));
            }
        }

        if let Some(after_cursor) = &options.after {
            if let Ok((after_timestamp, after_id)) = Self::parse_compound_cursor(after_cursor) {
                bind_count += 2;
                cursor_conditions.push_str(&format!(
                    " AND (c.block_time > ${} OR (c.block_time = ${} AND c.id > ${}))",
                    bind_count - 1,
                    bind_count - 1,
                    bind_count
                ));
            }
        }

        let order_clause = if options.sort_descending {
            " ORDER BY c.block_time DESC, c.id DESC"
        } else {
            " ORDER BY c.block_time ASC, c.id ASC"
        };

        let cs_final_order_clause = if options.sort_descending {
            " ORDER BY cs.block_time DESC, cs.id DESC"
        } else {
            " ORDER BY cs.block_time ASC, cs.id ASC"
        };

        let query = format!(
            r#"
            WITH mentioned_content AS (
                -- Get content (posts, quotes, and replies) that mention the specific user
                SELECT c.content_type, c.id, c.transaction_id, c.block_time, c.sender_pubkey,
                       c.sender_signature, c.base64_encoded_message, c.referenced_content_id
                FROM k_contents c
                LEFT JOIN k_blocks kb ON kb.sender_pubkey = ${requester_param} AND substring(kb.blocked_user_pubkey from 2) = substring(c.sender_pubkey from 2)
                WHERE EXISTS (
                    SELECT 1
                    FROM k_mentions m
                    -- either form of the user's key (02/03 + x-only): an @mention is stored as
                    -- 02 + x, so an exact match left a 03 user's tab empty (kachat-audits XP-034)
                    WHERE m.mentioned_pubkey = ANY($1)
                      AND m.content_id = c.transaction_id
                      AND m.content_type = c.content_type
                )
                  AND kb.blocked_user_pubkey IS NULL{cursor_conditions}
                {order_clause}
                LIMIT ${limit_param}
            ),
            content_stats AS (
                -- Pre-aggregate all metadata in one pass
                SELECT
                    mc.content_type, mc.id, mc.transaction_id, mc.block_time, mc.sender_pubkey,
                    mc.sender_signature, mc.base64_encoded_message, mc.referenced_content_id,

                    -- Replies count (only applicable for posts and quotes, not replies)
                    CASE WHEN mc.content_type IN ('post', 'quote') THEN COALESCE(r.replies_count, 0) ELSE 0 END as replies_count,

                    -- Quotes count (only applicable for posts and quotes, not replies)
                    CASE WHEN mc.content_type IN ('post', 'quote') THEN COALESCE(q.quotes_count, 0) ELSE 0 END as quotes_count,

                    -- Vote statistics
                    COALESCE(v.up_votes_count, 0) as up_votes_count,
                    COALESCE(v.down_votes_count, 0) as down_votes_count,
                    COALESCE(v.user_upvoted, false) as is_upvoted,
                    COALESCE(v.user_downvoted, false) as is_downvoted

                FROM mentioned_content mc

                -- Optimized replies aggregation (only for posts and quotes)
                LEFT JOIN (
                    SELECT referenced_content_id, COUNT(*) as replies_count
                    FROM k_contents r
                    WHERE r.content_type = 'reply'
                      AND EXISTS (SELECT 1 FROM mentioned_content mc WHERE mc.content_type IN ('post', 'quote') AND mc.transaction_id = r.referenced_content_id)
                    GROUP BY referenced_content_id
                ) r ON mc.content_type IN ('post', 'quote') AND mc.transaction_id = r.referenced_content_id

                -- Optimized quotes aggregation (only for posts and quotes)
                LEFT JOIN (
                    SELECT referenced_content_id, COUNT(*) as quotes_count
                    FROM k_contents qt
                    WHERE qt.content_type = 'quote'
                      AND EXISTS (SELECT 1 FROM mentioned_content mc WHERE mc.content_type IN ('post', 'quote') AND mc.transaction_id = qt.referenced_content_id)
                    GROUP BY referenced_content_id
                ) q ON mc.content_type IN ('post', 'quote') AND mc.transaction_id = q.referenced_content_id

                -- Optimized vote aggregation with user vote in single query
                LEFT JOIN (
                    SELECT
                        post_id,
                        COUNT(*) FILTER (WHERE vote = 'upvote') as up_votes_count,
                        COUNT(*) FILTER (WHERE vote = 'downvote') as down_votes_count,
                        bool_or(vote = 'upvote' AND sender_pubkey = ${requester_param}) as user_upvoted,
                        bool_or(vote = 'downvote' AND sender_pubkey = ${requester_param}) as user_downvoted
                    FROM k_votes v
                    WHERE EXISTS (SELECT 1 FROM mentioned_content mc WHERE mc.transaction_id = v.post_id)
                    GROUP BY post_id
                ) v ON mc.transaction_id = v.post_id
            )
            SELECT
                cs.content_type, cs.id, cs.transaction_id, cs.block_time, cs.sender_pubkey,
                cs.sender_signature, cs.base64_encoded_message, cs.referenced_content_id,

                -- Get mentioned pubkeys efficiently
                COALESCE(
                    ARRAY(
                        SELECT encode(m.mentioned_pubkey, 'hex')
                        FROM k_mentions m
                        WHERE m.content_id = cs.transaction_id AND m.content_type = cs.content_type
                    ),
                    '{{}}'::text[]
                ) as mentioned_pubkeys,

                cs.replies_count,
                cs.quotes_count,
                cs.up_votes_count,
                cs.down_votes_count,
                cs.is_upvoted,
                cs.is_downvoted,

                -- User profile lookup with efficient filtering
                COALESCE(b.base64_encoded_nickname, '') as user_nickname,
                b.base64_encoded_profile_image as user_profile_image,

                -- Quote reference data
                encode(ref_c.transaction_id, 'hex') as ref_transaction_id,
                ref_c.base64_encoded_message as ref_message,
                encode(ref_c.sender_pubkey, 'hex') as ref_sender_pubkey,
                COALESCE(ref_b.base64_encoded_nickname, '') as ref_nickname,
                ref_b.base64_encoded_profile_image as ref_profile_image

            FROM content_stats cs
            LEFT JOIN LATERAL (
                SELECT base64_encoded_nickname, base64_encoded_profile_image
                FROM k_broadcasts b
                WHERE b.sender_pubkey = cs.sender_pubkey
                LIMIT 1
            ) b ON true
            LEFT JOIN LATERAL (
                SELECT transaction_id, base64_encoded_message, sender_pubkey
                FROM k_contents
                WHERE transaction_id = cs.referenced_content_id
                  AND cs.content_type = 'quote'
                LIMIT 1
            ) ref_c ON true
            LEFT JOIN LATERAL (
                SELECT base64_encoded_nickname, base64_encoded_profile_image
                FROM k_broadcasts
                WHERE sender_pubkey = ref_c.sender_pubkey
                LIMIT 1
            ) ref_b ON ref_c.sender_pubkey IS NOT NULL
            WHERE 1=1
            {cs_final_order_clause}
            "#,
            cursor_conditions = cursor_conditions,
            order_clause = order_clause,
            cs_final_order_clause = cs_final_order_clause,
            limit_param = bind_count + 1,
            requester_param = bind_count + 2
        );

        // Build query with parameter binding
        let mut query_builder =
            sqlx::query(&query).bind(Self::pubkey_variants(&mentioned_user_pubkey_bytes));

        // Add cursor parameters if present
        if let Some(before_cursor) = &options.before {
            if let Ok((before_timestamp, before_id)) = Self::parse_compound_cursor(before_cursor) {
                query_builder = query_builder.bind(before_timestamp as i64).bind(before_id);
            }
        }

        if let Some(after_cursor) = &options.after {
            if let Ok((after_timestamp, after_id)) = Self::parse_compound_cursor(after_cursor) {
                query_builder = query_builder.bind(after_timestamp as i64).bind(after_id);
            }
        }

        query_builder = query_builder
            .bind(offset_limit)
            .bind(&requester_pubkey_bytes);

        let rows = query_builder
            .fetch_all(&self.pool)
            .await
            .map_err(|e| DatabaseError::QueryError(e.to_string()))?;

        let has_more = rows.len() > limit as usize;
        let actual_items = if has_more {
            rows.into_iter().take(limit as usize).collect::<Vec<_>>()
        } else {
            rows.into_iter().collect::<Vec<_>>()
        };

        let mut content_records = Vec::new();
        for row in actual_items {
            let content_type: &str = row.get("content_type");
            let transaction_id: Vec<u8> = row.get("transaction_id");
            let sender_pubkey: Vec<u8> = row.get("sender_pubkey");
            let sender_signature: Vec<u8> = row.get("sender_signature");
            let mentioned_pubkeys_array: Vec<String> = row.get("mentioned_pubkeys");

            let content_record = match content_type {
                "post" | "quote" => {
                    let post_record = KPostRecord {
                        id: row.get::<i64, _>("id"),
                        transaction_id: Self::encode_bytes_to_hex(&transaction_id),
                        block_time: row.get::<i64, _>("block_time") as u64,
                        sender_pubkey: Self::encode_bytes_to_hex(&sender_pubkey),
                        sender_signature: Self::encode_bytes_to_hex(&sender_signature),
                        base64_encoded_message: row.get("base64_encoded_message"),
                        mentioned_pubkeys: mentioned_pubkeys_array,
                        edited_at: None,
                        tips_count: None,
                        poll: None,
                        content_type: None,
                        replies_count: Some(row.get::<i64, _>("replies_count") as u64),
                        quotes_count: Some(row.get::<i64, _>("quotes_count") as u64),
                        up_votes_count: Some(row.get::<i64, _>("up_votes_count") as u64),
                        down_votes_count: Some(row.get::<i64, _>("down_votes_count") as u64),
                        is_upvoted: Some(row.get("is_upvoted")),
                        is_downvoted: Some(row.get("is_downvoted")),
                        user_nickname: Some(row.get("user_nickname")),
                        user_profile_image: row.get("user_profile_image"),
                        referenced_content_id: row.get("ref_transaction_id"),
                        referenced_message: row.get("ref_message"),
                        referenced_sender_pubkey: row.get("ref_sender_pubkey"),
                        referenced_nickname: row.get("ref_nickname"),
                        referenced_profile_image: row.get("ref_profile_image"),
                    };
                    ContentRecord::Post(post_record)
                }
                "reply" => {
                    let referenced_content_id: Option<Vec<u8>> = row.get("referenced_content_id");
                    let post_id_hex = match referenced_content_id {
                        Some(bytes) => Self::encode_bytes_to_hex(&bytes),
                        None => {
                            return Err(DatabaseError::QueryError(
                                "Missing referenced_content_id for reply".to_string(),
                            ));
                        }
                    };

                    let reply_record = KReplyRecord {
                        id: row.get::<i64, _>("id"),
                        transaction_id: Self::encode_bytes_to_hex(&transaction_id),
                        block_time: row.get::<i64, _>("block_time") as u64,
                        sender_pubkey: Self::encode_bytes_to_hex(&sender_pubkey),
                        sender_signature: Self::encode_bytes_to_hex(&sender_signature),
                        post_id: post_id_hex,
                        base64_encoded_message: row.get("base64_encoded_message"),
                        mentioned_pubkeys: mentioned_pubkeys_array,
                        edited_at: None,
                        tips_count: None,
                        content_type: None,
                        replies_count: Some(0), // Replies don't have replies
                        quotes_count: None,
                        up_votes_count: Some(row.get::<i64, _>("up_votes_count") as u64),
                        down_votes_count: Some(row.get::<i64, _>("down_votes_count") as u64),
                        is_upvoted: Some(row.get("is_upvoted")),
                        is_downvoted: Some(row.get("is_downvoted")),
                        user_nickname: Some(row.get("user_nickname")),
                        user_profile_image: row.get("user_profile_image"),
                    };
                    ContentRecord::Reply(reply_record)
                }
                _ => {
                    return Err(DatabaseError::QueryError(format!(
                        "Unknown content type: {}",
                        content_type
                    )));
                }
            };

            content_records.push(content_record);
        }

        // An `after` page ran oldest-first: back to newest-first (orient_cursors).
        if reversed {
            content_records.reverse();
        }
        // §5.11: fill tipsCount on the mentioning posts/replies (non-fatal).
        let _ = self.enrich_tips_count(&mut content_records).await;

        let pagination =
            self.create_compound_pagination_metadata(&content_records, limit as u32, has_more);

        Ok(PaginatedResult {
            items: content_records,
            pagination,
        })
    }

    async fn get_post_engagement(
        &self,
        post_id: &str,
        engagement_type: &str,
        options: QueryOptions,
    ) -> DatabaseResult<PaginatedResult<EngagementActor>> {
        let (options, reversed) = Self::orient_cursors(options)?;
        let post_id_bytes = Self::decode_hex_to_bytes(post_id)?;
        let limit = options.limit.unwrap_or(50) as i64;
        let offset_limit = limit + 1;

        // Union votes (kind = upvote/downvote) and quote/repost contents (kind = content_type)
        // referencing this post. `action_tx_id` is the action's own transaction id.
        let mut query = String::from(
            r#"
            SELECT * FROM (
                SELECT id, block_time, sender_pubkey AS actor_pubkey,
                       transaction_id AS action_tx_id, vote AS kind
                FROM k_votes
                WHERE post_id = $1
                UNION ALL
                SELECT id, block_time, sender_pubkey AS actor_pubkey,
                       transaction_id AS action_tx_id, content_type AS kind
                FROM k_contents
                WHERE referenced_content_id = $1 AND content_type IN ('quote', 'repost')
            ) e
            WHERE 1 = 1
            "#,
        );

        let mut bind_count = 1;

        // Optional kind filter (all -> no filter). kind values are exactly the accepted types.
        let filter_kind = engagement_type != "all";
        if filter_kind {
            bind_count += 1;
            query.push_str(&format!(" AND e.kind = ${}", bind_count));
        }

        if let Some(before_cursor) = &options.before {
            if Self::parse_compound_cursor(before_cursor).is_ok() {
                bind_count += 2;
                query.push_str(&format!(
                    " AND (e.block_time < ${} OR (e.block_time = ${} AND e.id < ${}))",
                    bind_count - 1,
                    bind_count - 1,
                    bind_count
                ));
            }
        }

        if let Some(after_cursor) = &options.after {
            if Self::parse_compound_cursor(after_cursor).is_ok() {
                bind_count += 2;
                query.push_str(&format!(
                    " AND (e.block_time > ${} OR (e.block_time = ${} AND e.id > ${}))",
                    bind_count - 1,
                    bind_count - 1,
                    bind_count
                ));
            }
        }

        if options.sort_descending {
            query.push_str(" ORDER BY e.block_time DESC, e.id DESC");
        } else {
            query.push_str(" ORDER BY e.block_time ASC, e.id ASC");
        }

        bind_count += 1;
        query.push_str(&format!(" LIMIT ${}", bind_count));

        let mut query_builder = sqlx::query(&query).bind(&post_id_bytes);

        if filter_kind {
            query_builder = query_builder.bind(engagement_type.to_string());
        }

        if let Some(before_cursor) = &options.before {
            if let Ok((ts, id)) = Self::parse_compound_cursor(before_cursor) {
                query_builder = query_builder.bind(ts as i64).bind(id);
            }
        }

        if let Some(after_cursor) = &options.after {
            if let Ok((ts, id)) = Self::parse_compound_cursor(after_cursor) {
                query_builder = query_builder.bind(ts as i64).bind(id);
            }
        }

        query_builder = query_builder.bind(offset_limit);

        let rows = query_builder.fetch_all(&self.pool).await.map_err(|e| {
            DatabaseError::QueryError(format!("Failed to fetch post engagement: {}", e))
        })?;

        let mut actors: Vec<EngagementActor> = rows
            .iter()
            .map(|row| {
                let actor_pubkey: Vec<u8> = row.get("actor_pubkey");
                let action_tx_id: Vec<u8> = row.get("action_tx_id");
                EngagementActor {
                    actor_pubkey: Self::encode_bytes_to_hex(&actor_pubkey),
                    action_tx_id: Self::encode_bytes_to_hex(&action_tx_id),
                    timestamp: row.get::<i64, _>("block_time") as u64,
                    kind: row.get("kind"),
                    id: row.get::<i64, _>("id"),
                }
            })
            .collect();

        let has_more = actors.len() > limit as usize;
        if has_more {
            actors.pop();
        }

        // An `after` page ran oldest-first: back to newest-first (orient_cursors).
        if reversed {
            actors.reverse();
        }
        let pagination = self.create_compound_pagination_metadata(&actors, limit as u32, has_more);

        Ok(PaginatedResult {
            items: actors,
            pagination,
        })
    }

    async fn get_post_tippers(
        &self,
        post_id: &str,
        options: QueryOptions,
    ) -> DatabaseResult<PaginatedResult<Tipper>> {
        // Newest first, `before` only; a malformed cursor is still refused.
        let (options, _) = Self::orient_cursors(options)?;
        let post_id_bytes = Self::decode_hex_to_bytes(post_id)?;
        let limit = options.limit.unwrap_or(50) as i64;
        let offset_limit = limit + 1;

        // Newest first; `before` is the compound cursor "<block_time>_<id>" of the last row seen.
        let before = options
            .before
            .as_deref()
            .and_then(|c| Self::parse_compound_cursor(c).ok());
        let rows = match before {
            Some((ts, id)) => sqlx::query(
                r#"
                SELECT id, transaction_id, sender_pubkey, amount, block_time
                FROM k_tips
                WHERE post_id = $1
                  AND (block_time < $2 OR (block_time = $2 AND id < $3))
                ORDER BY block_time DESC, id DESC
                LIMIT $4
                "#,
            )
            .bind(&post_id_bytes)
            .bind(ts as i64)
            .bind(id)
            .bind(offset_limit),
            None => sqlx::query(
                r#"
                SELECT id, transaction_id, sender_pubkey, amount, block_time
                FROM k_tips
                WHERE post_id = $1
                ORDER BY block_time DESC, id DESC
                LIMIT $2
                "#,
            )
            .bind(&post_id_bytes)
            .bind(offset_limit),
        }
        .fetch_all(&self.pool)
        .await
        .map_err(|e| DatabaseError::QueryError(format!("Failed to fetch post tippers: {}", e)))?;

        let mut tippers: Vec<Tipper> = rows
            .iter()
            .map(|row| {
                let tx_id: Vec<u8> = row.get("transaction_id");
                let sender: Vec<u8> = row.get("sender_pubkey");
                Tipper {
                    id: Self::encode_bytes_to_hex(&tx_id),
                    user_public_key: Self::encode_bytes_to_hex(&sender),
                    amount_sompi: row.get::<i64, _>("amount").max(0) as u64,
                    timestamp: row.get::<i64, _>("block_time").max(0) as u64,
                    row_id: row.get::<i64, _>("id"),
                }
            })
            .collect();

        let has_more = tippers.len() > limit as usize;
        if has_more {
            tippers.pop();
        }
        let pagination = self.create_compound_pagination_metadata(&tippers, limit as u32, has_more);
        Ok(PaginatedResult {
            items: tippers,
            pagination,
        })
    }

    async fn get_broadcasts(
        &self,
        channel: &str,
        limit: u32,
        before: Option<i64>,
        before_tx_id: Option<&str>,
    ) -> DatabaseResult<(Vec<BroadcastMessage>, bool)> {
        let lim = limit as i64;
        let fetch = lim + 1;
        let base = "SELECT id, encode(transaction_id, 'hex') AS tx, channel, sender_address, \
                    content, block_time FROM kachat_broadcasts WHERE channel = $1";
        let to_message = |row: &sqlx::postgres::PgRow| BroadcastMessage {
            tx_id: row.get("tx"),
            channel: row.get("channel"),
            sender_address: row.get("sender_address"),
            content: row.get("content"),
            block_time: row.get("block_time"),
        };

        // `before` + `beforeTxId` (the page's last message): a (block_time, id) cursor, so a page
        // may end inside a block time and the next one carries on after that exact message. An
        // unknown txId (deleted since) falls back to `before` alone.
        let cursor_id = match (before, before_tx_id.and_then(|t| hex::decode(t.trim()).ok())) {
            (Some(b), Some(tx)) => sqlx::query_scalar::<_, i64>(
                "SELECT id FROM kachat_broadcasts WHERE channel = $1 AND transaction_id = $2 AND block_time = $3",
            )
            .bind(channel)
            .bind(tx)
            .bind(b)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| DatabaseError::QueryError(format!("Failed to fetch broadcasts: {}", e)))?,
            _ => None,
        };
        if let (Some(b), Some(id)) = (before, cursor_id) {
            // A row comparison is an index condition on idx_bcast_channel_time (channel,
            // block_time DESC, id DESC), so a deep page reads only the page; the spelled-out
            // `block_time < $2 OR (block_time = $2 AND id < $3)` filtered every newer row.
            let rows = sqlx::query(&format!(
                "{base} AND (block_time, id) < ($2, $3) \
                 ORDER BY block_time DESC, id DESC LIMIT $4"
            ))
            .bind(channel)
            .bind(b)
            .bind(id)
            .bind(fetch)
            .fetch_all(&self.pool)
            .await
            .map_err(|e| DatabaseError::QueryError(format!("Failed to fetch broadcasts: {}", e)))?;
            let mut messages: Vec<BroadcastMessage> = rows.iter().map(to_message).collect();
            let has_more = messages.len() > lim as usize;
            messages.truncate(lim as usize);
            return Ok((messages, has_more));
        }

        let rows = if let Some(b) = before {
            sqlx::query(&format!(
                "{base} AND block_time < $2 ORDER BY block_time DESC, id DESC LIMIT $3"
            ))
            .bind(channel)
            .bind(b)
            .bind(fetch)
            .fetch_all(&self.pool)
            .await
        } else {
            sqlx::query(&format!(
                "{base} ORDER BY block_time DESC, id DESC LIMIT $2"
            ))
            .bind(channel)
            .bind(fetch)
            .fetch_all(&self.pool)
            .await
        }
        .map_err(|e| DatabaseError::QueryError(format!("Failed to fetch broadcasts: {}", e)))?;

        let mut messages: Vec<BroadcastMessage> = rows.iter().map(to_message).collect();

        let mut has_more = messages.len() > lim as usize;
        if has_more {
            messages.pop();
        }
        // A caller paging by `before` alone asks next for `block_time < ` the last one here, so
        // a page must not end inside a block time: the rest of the messages sharing it come on
        // this page (up to BROADCAST_TIE_MAX), or that next page skips them. A caller that also
        // sends `beforeTxId` pages through any number of them (the cursor branch above).
        if has_more
            && lim > 0
            && rows[lim as usize].get::<i64, _>("block_time") == rows[lim as usize - 1].get::<i64, _>("block_time")
        {
            let last = &rows[lim as usize - 1];
            let last_time: i64 = last.get("block_time");
            let rest = sqlx::query(&format!(
                "{base} AND block_time = $2 AND id < $3 ORDER BY id DESC LIMIT {BROADCAST_TIE_MAX}"
            ))
            .bind(channel)
            .bind(last_time)
            .bind(last.get::<i64, _>("id"))
            .fetch_all(&self.pool)
            .await
            .map_err(|e| DatabaseError::QueryError(format!("Failed to fetch broadcasts: {}", e)))?;
            messages.extend(rest.iter().map(to_message));
            has_more = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM kachat_broadcasts WHERE channel = $1 AND block_time < $2)",
            )
            .bind(channel)
            .bind(last_time)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| DatabaseError::QueryError(format!("Failed to fetch broadcasts: {}", e)))?;
        }
        Ok((messages, has_more))
    }

    async fn get_channel_rows_after(
        &self,
        channels: &[&str],
        after_id: i64,
        limit: i64,
    ) -> DatabaseResult<Vec<(i64, crate::chess::ArenaRow)>> {
        let rows = sqlx::query(
            "SELECT id, encode(transaction_id, 'hex') AS tx, sender_address, block_time, content \
             FROM kachat_broadcasts WHERE channel = ANY($1) AND id > $2 ORDER BY id LIMIT $3",
        )
        .bind(channels)
        .bind(after_id)
        .bind(limit)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| DatabaseError::QueryError(format!("Failed to fetch {}: {}", channels.join(", "), e)))?;
        Ok(rows.iter().map(Self::channel_row).collect())
    }

    async fn count_channel_rows(&self, channels: &[&str], up_to_id: i64) -> DatabaseResult<i64> {
        sqlx::query_scalar("SELECT count(*) FROM kachat_broadcasts WHERE channel = ANY($1) AND id <= $2")
            .bind(channels)
            .bind(up_to_id)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| DatabaseError::QueryError(format!("Failed to count {}: {}", channels.join(", "), e)))
    }

    async fn get_channel_tx_ids(&self, channels: &[&str]) -> DatabaseResult<Vec<String>> {
        sqlx::query_scalar("SELECT encode(transaction_id, 'hex') FROM kachat_broadcasts WHERE channel = ANY($1)")
            .bind(channels)
            .fetch_all(&self.pool)
            .await
            .map_err(|e| DatabaseError::QueryError(format!("Failed to list {}: {}", channels.join(", "), e)))
    }

    async fn get_channel_rows_by_tx(
        &self,
        channels: &[&str],
        tx_ids: &[String],
    ) -> DatabaseResult<Vec<(i64, crate::chess::ArenaRow)>> {
        let ids: Vec<Vec<u8>> = tx_ids.iter().filter_map(|t| hex::decode(t).ok()).collect();
        let rows = sqlx::query(
            "SELECT id, encode(transaction_id, 'hex') AS tx, sender_address, block_time, content \
             FROM kachat_broadcasts WHERE channel = ANY($1) AND transaction_id = ANY($2::bytea[])",
        )
        .bind(channels)
        .bind(&ids)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| DatabaseError::QueryError(format!("Failed to fetch {}: {}", channels.join(", "), e)))?;
        Ok(rows.iter().map(Self::channel_row).collect())
    }

    async fn get_content_by_id(
        &self,
        content_id: &str,
        requester_pubkey: &str,
    ) -> DatabaseResult<Option<(ContentRecord, bool)>> {
        let content_id_bytes = Self::decode_hex_to_bytes(content_id)?;
        let requester_pubkey_bytes = Self::decode_hex_to_bytes(requester_pubkey)?;

        let query = r#"
            SELECT
                c.content_type,
                c.id,
                c.transaction_id,
                c.block_time,
                c.sender_pubkey,
                c.sender_signature,
                c.referenced_content_id,
                c.base64_encoded_message,
                COALESCE(
                    ARRAY(
                        SELECT m.mentioned_pubkey
                        FROM k_mentions m
                        WHERE m.content_id = c.transaction_id AND m.content_type = c.content_type
                    ),
                    ARRAY[]::bytea[]
                ) as mentioned_pubkeys,
                COALESCE(reply_counts.replies_count, 0) as replies_count,
                COALESCE(quote_counts.quotes_count, 0) as quotes_count,
                COALESCE(vote_counts.up_votes_count, 0) as up_votes_count,
                COALESCE(vote_counts.down_votes_count, 0) as down_votes_count,
                COALESCE(user_vote.is_upvoted, false) as is_upvoted,
                COALESCE(user_vote.is_downvoted, false) as is_downvoted,
                user_profile.base64_encoded_nickname as user_nickname,
                user_profile.base64_encoded_profile_image as user_profile_image,
                encode(c.referenced_content_id, 'hex') as ref_content_id,
                ref_c.base64_encoded_message as referenced_message,
                encode(ref_c.sender_pubkey, 'hex') as referenced_sender_pubkey,
                ref_b.base64_encoded_nickname as referenced_nickname,
                ref_b.base64_encoded_profile_image as referenced_profile_image,
                CASE
                    WHEN kb.blocked_user_pubkey IS NOT NULL THEN true
                    ELSE false
                END as is_blocked
            FROM k_contents c
            LEFT JOIN (
                SELECT referenced_content_id, COUNT(*) as replies_count
                FROM k_contents
                WHERE content_type = 'reply'
                GROUP BY referenced_content_id
            ) reply_counts ON c.transaction_id = reply_counts.referenced_content_id
            LEFT JOIN (
                SELECT referenced_content_id, COUNT(*) as quotes_count
                FROM k_contents
                WHERE content_type = 'quote'
                GROUP BY referenced_content_id
            ) quote_counts ON c.transaction_id = quote_counts.referenced_content_id
            LEFT JOIN (
                SELECT
                    post_id,
                    COUNT(*) FILTER (WHERE vote = 'upvote') as up_votes_count,
                    COUNT(*) FILTER (WHERE vote = 'downvote') as down_votes_count
                FROM k_votes
                GROUP BY post_id
            ) vote_counts ON c.transaction_id = vote_counts.post_id
            LEFT JOIN (
                SELECT
                    post_id,
                    sender_pubkey,
                    bool_or(vote = 'upvote') as is_upvoted,
                    bool_or(vote = 'downvote') as is_downvoted
                FROM k_votes
                WHERE sender_pubkey = $2
                GROUP BY post_id, sender_pubkey
            ) user_vote ON c.transaction_id = user_vote.post_id
            -- The author's profile by the sender_pubkey index. A DISTINCT ON over all of
            -- k_broadcasts here was built in full for every lookup (and /get-thread does up to
            -- 26 of them).
            LEFT JOIN LATERAL (
                SELECT base64_encoded_nickname, base64_encoded_profile_image
                FROM k_broadcasts
                WHERE sender_pubkey = c.sender_pubkey
                LIMIT 1
            ) user_profile ON true
            LEFT JOIN LATERAL (
                SELECT base64_encoded_message, sender_pubkey
                FROM k_contents
                WHERE transaction_id = c.referenced_content_id
                  AND c.content_type = 'quote'
                LIMIT 1
            ) ref_c ON true
            LEFT JOIN LATERAL (
                SELECT base64_encoded_nickname, base64_encoded_profile_image
                FROM k_broadcasts
                WHERE sender_pubkey = ref_c.sender_pubkey
                LIMIT 1
            ) ref_b ON ref_c.sender_pubkey IS NOT NULL
            LEFT JOIN k_blocks kb ON kb.sender_pubkey = $2 AND substring(kb.blocked_user_pubkey from 2) = substring(c.sender_pubkey from 2)
            WHERE c.transaction_id = $1
            LIMIT 1
        "#;

        let row = match sqlx::query(query)
            .bind(&content_id_bytes)
            .bind(&requester_pubkey_bytes)
            .fetch_optional(&self.pool)
            .await
        {
            Ok(Some(row)) => row,
            Ok(None) => return Ok(None),
            Err(e) => return Err(DatabaseError::QueryError(e.to_string())),
        };

        let content_type: &str = row.get("content_type");
        let is_blocked: bool = row.get("is_blocked");

        let content_record = match content_type {
            "post" | "quote" | "poll" => {
                let mentioned_pubkeys_bytes: Vec<Vec<u8>> = row.get("mentioned_pubkeys");
                let mentioned_pubkeys: Vec<String> = mentioned_pubkeys_bytes
                    .into_iter()
                    .map(|bytes| hex::encode(bytes))
                    .collect();

                let post_record = KPostRecord {
                    id: row.get("id"),
                    transaction_id: hex::encode(row.get::<Vec<u8>, _>("transaction_id")),
                    block_time: row.get::<i64, _>("block_time") as u64,
                    sender_pubkey: hex::encode(row.get::<Vec<u8>, _>("sender_pubkey")),
                    sender_signature: hex::encode(row.get::<Vec<u8>, _>("sender_signature")),
                    base64_encoded_message: row.get("base64_encoded_message"),
                    mentioned_pubkeys,
                    content_type: None,
                    edited_at: None,
                    tips_count: None,
                    poll: None,
                    replies_count: Some(row.get::<i64, _>("replies_count") as u64),
                    quotes_count: Some(row.get::<i64, _>("quotes_count") as u64),
                    up_votes_count: Some(row.get::<i64, _>("up_votes_count") as u64),
                    down_votes_count: Some(row.get::<i64, _>("down_votes_count") as u64),
                    is_upvoted: Some(row.get("is_upvoted")),
                    is_downvoted: Some(row.get("is_downvoted")),
                    user_nickname: row.get("user_nickname"),
                    user_profile_image: row.get("user_profile_image"),
                    referenced_content_id: row.get("ref_content_id"),
                    referenced_message: row.get("referenced_message"),
                    referenced_sender_pubkey: row.get("referenced_sender_pubkey"),
                    referenced_nickname: row.get("referenced_nickname"),
                    referenced_profile_image: row.get("referenced_profile_image"),
                };

                ContentRecord::Post(post_record)
            }
            "reply" => {
                let mentioned_pubkeys_bytes: Vec<Vec<u8>> = row.get("mentioned_pubkeys");
                let mentioned_pubkeys: Vec<String> = mentioned_pubkeys_bytes
                    .into_iter()
                    .map(|bytes| hex::encode(bytes))
                    .collect();

                let referenced_content_id: Option<Vec<u8>> = row.get("referenced_content_id");
                let post_id = match referenced_content_id {
                    Some(bytes) => hex::encode(bytes),
                    None => {
                        return Err(DatabaseError::QueryError(
                            "Missing referenced_content_id for reply".to_string(),
                        ));
                    }
                };

                let reply_record = KReplyRecord {
                    id: row.get("id"),
                    transaction_id: hex::encode(row.get::<Vec<u8>, _>("transaction_id")),
                    block_time: row.get::<i64, _>("block_time") as u64,
                    sender_pubkey: hex::encode(row.get::<Vec<u8>, _>("sender_pubkey")),
                    sender_signature: hex::encode(row.get::<Vec<u8>, _>("sender_signature")),
                    post_id,
                    base64_encoded_message: row.get("base64_encoded_message"),
                    mentioned_pubkeys,
                    content_type: None,
                    edited_at: None,
                    tips_count: None,
                    replies_count: Some(row.get::<i64, _>("replies_count") as u64),
                    quotes_count: Some(row.get::<i64, _>("quotes_count") as u64),
                    up_votes_count: Some(row.get::<i64, _>("up_votes_count") as u64),
                    down_votes_count: Some(row.get::<i64, _>("down_votes_count") as u64),
                    is_upvoted: Some(row.get("is_upvoted")),
                    is_downvoted: Some(row.get("is_downvoted")),
                    user_nickname: row.get("user_nickname"),
                    user_profile_image: row.get("user_profile_image"),
                };

                ContentRecord::Reply(reply_record)
            }
            _ => {
                return Err(DatabaseError::QueryError(format!(
                    "Unknown content type: {}",
                    content_type
                )));
            }
        };

        // §5.7: fill editedAt on the single record (non-fatal). Powers get-post / get-thread.
        let mut content_record = content_record;
        match &mut content_record {
            ContentRecord::Post(r) => {
                let _ = self.enrich_edited_at(std::slice::from_mut(r)).await;
                // §5.11: fill tipsCount (non-fatal).
                let _ = self.enrich_tips_count(std::slice::from_mut(r)).await;
                // §5.9: a poll fetched by id (get-post / get-thread) carries its poll object.
                let _ = self
                    .enrich_polls(std::slice::from_mut(r), &requester_pubkey_bytes)
                    .await;
            }
            ContentRecord::Reply(r) => {
                let _ = self.enrich_edited_at(std::slice::from_mut(r)).await;
                // §5.11: fill tipsCount (non-fatal).
                let _ = self.enrich_tips_count(std::slice::from_mut(r)).await;
            }
            ContentRecord::Vote(_) => {}
        }

        Ok(Some((content_record, is_blocked)))
    }

    async fn get_replies_by_post_id(
        &self,
        post_id: &str,
        requester_pubkey: &str,
        options: QueryOptions,
    ) -> DatabaseResult<PaginatedResult<KReplyRecord>> {
        let (options, reversed) = Self::orient_cursors(options)?;
        let post_id_bytes = Self::decode_hex_to_bytes(post_id)?;
        let requester_pubkey_bytes = Self::decode_hex_to_bytes(requester_pubkey)?;
        let limit = options.limit.unwrap_or(20) as i64;
        let offset_limit = limit + 1; // Get one extra to check if there are more

        let mut bind_count = 1;
        let mut cursor_conditions = String::new();

        // Add cursor logic to the limited_replies CTE
        if let Some(before_cursor) = &options.before {
            if let Ok((before_timestamp, before_id)) = Self::parse_compound_cursor(before_cursor) {
                bind_count += 2;
                cursor_conditions.push_str(&format!(
                    " AND (c.block_time < ${} OR (c.block_time = ${} AND c.id < ${}))",
                    bind_count - 1,
                    bind_count - 1,
                    bind_count
                ));
            }
        }

        if let Some(after_cursor) = &options.after {
            if let Ok((after_timestamp, after_id)) = Self::parse_compound_cursor(after_cursor) {
                bind_count += 2;
                cursor_conditions.push_str(&format!(
                    " AND (c.block_time > ${} OR (c.block_time = ${} AND c.id > ${}))",
                    bind_count - 1,
                    bind_count - 1,
                    bind_count
                ));
            }
        }

        let order_clause = if options.sort_descending {
            " ORDER BY c.block_time DESC, c.id DESC"
        } else {
            " ORDER BY c.block_time ASC, c.id ASC"
        };

        let final_order_clause = if options.sort_descending {
            " ORDER BY rs.block_time DESC, rs.id DESC"
        } else {
            " ORDER BY rs.block_time ASC, rs.id ASC"
        };

        let query = format!(
            r#"
            WITH limited_replies AS (
                -- Get limited replies for specific post first to reduce data volume
                SELECT c.id, c.transaction_id, c.block_time, c.sender_pubkey,
                       c.sender_signature, c.referenced_content_id, c.base64_encoded_message
                FROM k_contents c
                LEFT JOIN k_blocks kb ON kb.sender_pubkey = ${requester_param} AND substring(kb.blocked_user_pubkey from 2) = substring(c.sender_pubkey from 2)
                WHERE c.content_type = 'reply'
                  AND c.referenced_content_id = $1
                  AND kb.blocked_user_pubkey IS NULL{cursor_conditions}
                {order_clause}
                LIMIT ${limit_param}
            ),
            reply_stats AS (
                -- Pre-aggregate metadata only for limited replies
                SELECT
                    lr.id, lr.transaction_id, lr.block_time, lr.sender_pubkey,
                    lr.sender_signature, lr.referenced_content_id, lr.base64_encoded_message,

                    -- Replies count (nested replies to this reply)
                    COALESCE(r.replies_count, 0) as replies_count,

                    -- Quotes count
                    COALESCE(q.quotes_count, 0) as quotes_count,

                    -- Vote statistics
                    COALESCE(v.up_votes_count, 0) as up_votes_count,
                    COALESCE(v.down_votes_count, 0) as down_votes_count,
                    COALESCE(v.user_upvoted, false) as is_upvoted,
                    COALESCE(v.user_downvoted, false) as is_downvoted

                FROM limited_replies lr

                -- Optimized replies aggregation with EXISTS filter (nested replies)
                LEFT JOIN (
                    SELECT referenced_content_id, COUNT(*) as replies_count
                    FROM k_contents r
                    WHERE r.content_type = 'reply'
                      AND EXISTS (SELECT 1 FROM limited_replies lr WHERE lr.transaction_id = r.referenced_content_id)
                    GROUP BY referenced_content_id
                ) r ON lr.transaction_id = r.referenced_content_id

                -- Optimized quotes aggregation with EXISTS filter
                LEFT JOIN (
                    SELECT referenced_content_id, COUNT(*) as quotes_count
                    FROM k_contents qt
                    WHERE qt.content_type = 'quote'
                      AND EXISTS (SELECT 1 FROM limited_replies lr WHERE lr.transaction_id = qt.referenced_content_id)
                    GROUP BY referenced_content_id
                ) q ON lr.transaction_id = q.referenced_content_id

                -- Optimized vote aggregation with EXISTS filter and combined user vote
                LEFT JOIN (
                    SELECT
                        post_id,
                        COUNT(*) FILTER (WHERE vote = 'upvote') as up_votes_count,
                        COUNT(*) FILTER (WHERE vote = 'downvote') as down_votes_count,
                        bool_or(vote = 'upvote' AND sender_pubkey = ${requester_param}) as user_upvoted,
                        bool_or(vote = 'downvote' AND sender_pubkey = ${requester_param}) as user_downvoted
                    FROM k_votes v
                    WHERE EXISTS (SELECT 1 FROM limited_replies lr WHERE lr.transaction_id = v.post_id)
                    GROUP BY post_id
                ) v ON lr.transaction_id = v.post_id
            )
            SELECT
                rs.id, rs.transaction_id, rs.block_time, rs.sender_pubkey,
                rs.sender_signature, rs.referenced_content_id, rs.base64_encoded_message,

                -- Get mentioned pubkeys efficiently with subquery
                COALESCE(
                    ARRAY(
                        SELECT encode(m.mentioned_pubkey, 'hex')
                        FROM k_mentions m
                        WHERE m.content_id = rs.transaction_id AND m.content_type = 'reply'
                    ),
                    '{{}}'::text[]
                ) as mentioned_pubkeys,

                rs.replies_count,
                rs.quotes_count,
                rs.up_votes_count,
                rs.down_votes_count,
                rs.is_upvoted,
                rs.is_downvoted,

                -- User profile lookup with LATERAL join
                COALESCE(b.base64_encoded_nickname, '') as user_nickname,
                b.base64_encoded_profile_image as user_profile_image

            FROM reply_stats rs
            LEFT JOIN LATERAL (
                SELECT base64_encoded_nickname, base64_encoded_profile_image
                FROM k_broadcasts b
                WHERE b.sender_pubkey = rs.sender_pubkey
                LIMIT 1
            ) b ON true
            WHERE 1=1
            {final_order_clause}
            "#,
            cursor_conditions = cursor_conditions,
            order_clause = order_clause,
            final_order_clause = final_order_clause,
            limit_param = bind_count + 1,
            requester_param = bind_count + 2
        );

        // Build query with parameter binding
        let mut query_builder = sqlx::query(&query).bind(&post_id_bytes);

        // Add cursor parameters if present
        if let Some(before_cursor) = &options.before {
            if let Ok((before_timestamp, before_id)) = Self::parse_compound_cursor(before_cursor) {
                query_builder = query_builder.bind(before_timestamp as i64).bind(before_id);
            }
        }

        if let Some(after_cursor) = &options.after {
            if let Ok((after_timestamp, after_id)) = Self::parse_compound_cursor(after_cursor) {
                query_builder = query_builder.bind(after_timestamp as i64).bind(after_id);
            }
        }

        query_builder = query_builder
            .bind(offset_limit)
            .bind(&requester_pubkey_bytes);

        let rows = query_builder
            .fetch_all(&self.pool)
            .await
            .map_err(|e| DatabaseError::QueryError(e.to_string()))?;

        let has_more = rows.len() > limit as usize;
        let actual_items = if has_more {
            rows.into_iter().take(limit as usize).collect::<Vec<_>>()
        } else {
            rows.into_iter().collect::<Vec<_>>()
        };

        let mut replies = Vec::new();
        for row in actual_items {
            let transaction_id: Vec<u8> = row.get("transaction_id");
            let sender_pubkey: Vec<u8> = row.get("sender_pubkey");
            let sender_signature: Vec<u8> = row.get("sender_signature");
            let referenced_content_id: Vec<u8> = row.get("referenced_content_id");
            let mentioned_pubkeys_array: Vec<String> = row.get("mentioned_pubkeys");

            let reply_record = KReplyRecord {
                id: row.get::<i64, _>("id"),
                transaction_id: Self::encode_bytes_to_hex(&transaction_id),
                block_time: row.get::<i64, _>("block_time") as u64,
                sender_pubkey: Self::encode_bytes_to_hex(&sender_pubkey),
                sender_signature: Self::encode_bytes_to_hex(&sender_signature),
                post_id: Self::encode_bytes_to_hex(&referenced_content_id),
                base64_encoded_message: row.get("base64_encoded_message"),
                mentioned_pubkeys: mentioned_pubkeys_array,
                edited_at: None,
                tips_count: None,
                content_type: None,
                replies_count: Some(row.get::<i64, _>("replies_count") as u64),
                quotes_count: Some(row.get::<i64, _>("quotes_count") as u64),
                up_votes_count: Some(row.get::<i64, _>("up_votes_count") as u64),
                down_votes_count: Some(row.get::<i64, _>("down_votes_count") as u64),
                is_upvoted: Some(row.get("is_upvoted")),
                is_downvoted: Some(row.get("is_downvoted")),
                user_nickname: Some(row.get("user_nickname")),
                user_profile_image: row.get("user_profile_image"),
            };

            replies.push(reply_record);
        }

        // §5.7: fill editedAt for this page (non-fatal).
        let _ = self.enrich_edited_at(&mut replies).await;
        // §5.11: fill tipsCount (non-fatal).
        let _ = self.enrich_tips_count(&mut replies).await;
        // An `after` page ran oldest-first: back to newest-first (orient_cursors).
        if reversed {
            replies.reverse();
        }
        let pagination = self.create_compound_pagination_metadata(&replies, limit as u32, has_more);

        Ok(PaginatedResult {
            items: replies,
            pagination,
        })
    }

    async fn get_replies_by_user(
        &self,
        user_public_key: &str,
        requester_pubkey: &str,
        options: QueryOptions,
    ) -> DatabaseResult<PaginatedResult<KReplyRecord>> {
        let (options, reversed) = Self::orient_cursors(options)?;
        let user_pubkey_bytes = Self::decode_hex_to_bytes(user_public_key)?;
        // the person by either form of their key (02/03 + x-only): a key derived from an
        // address may carry the other parity byte (kachat-audits XP-034)
        let user_pubkey_variants = Self::pubkey_variants(&user_pubkey_bytes);
        let requester_pubkey_bytes = Self::decode_hex_to_bytes(requester_pubkey)?;
        let limit = options.limit.unwrap_or(20) as i64;
        let offset_limit = limit + 1; // Get one extra to check if there are more

        let mut bind_count = 1;
        let mut cursor_conditions = String::new();

        // Add cursor logic to the limited_replies CTE
        if let Some(before_cursor) = &options.before {
            if let Ok((before_timestamp, before_id)) = Self::parse_compound_cursor(before_cursor) {
                bind_count += 2;
                cursor_conditions.push_str(&format!(
                    " AND (c.block_time < ${} OR (c.block_time = ${} AND c.id < ${}))",
                    bind_count - 1,
                    bind_count - 1,
                    bind_count
                ));
            }
        }

        if let Some(after_cursor) = &options.after {
            if let Ok((after_timestamp, after_id)) = Self::parse_compound_cursor(after_cursor) {
                bind_count += 2;
                cursor_conditions.push_str(&format!(
                    " AND (c.block_time > ${} OR (c.block_time = ${} AND c.id > ${}))",
                    bind_count - 1,
                    bind_count - 1,
                    bind_count
                ));
            }
        }

        let order_clause = if options.sort_descending {
            " ORDER BY c.block_time DESC, c.id DESC"
        } else {
            " ORDER BY c.block_time ASC, c.id ASC"
        };

        let final_order_clause = if options.sort_descending {
            " ORDER BY rs.block_time DESC, rs.id DESC"
        } else {
            " ORDER BY rs.block_time ASC, rs.id ASC"
        };

        let query = format!(
            r#"
            WITH limited_replies AS (
                -- Get limited replies for specific user first to reduce data volume
                SELECT c.id, c.transaction_id, c.block_time, c.sender_pubkey,
                       c.sender_signature, c.referenced_content_id, c.base64_encoded_message
                FROM k_contents c
                LEFT JOIN k_blocks kb ON kb.sender_pubkey = ${requester_param} AND substring(kb.blocked_user_pubkey from 2) = substring(c.sender_pubkey from 2)
                WHERE c.content_type = 'reply'
                  AND c.sender_pubkey = ANY($1)
                  AND kb.blocked_user_pubkey IS NULL{cursor_conditions}
                {order_clause}
                LIMIT ${limit_param}
            ),
            reply_stats AS (
                -- Pre-aggregate metadata only for limited replies
                SELECT
                    lr.id, lr.transaction_id, lr.block_time, lr.sender_pubkey,
                    lr.sender_signature, lr.referenced_content_id, lr.base64_encoded_message,

                    -- Replies count (nested replies to this reply)
                    COALESCE(r.replies_count, 0) as replies_count,

                    -- Quotes count
                    COALESCE(q.quotes_count, 0) as quotes_count,

                    -- Vote statistics
                    COALESCE(v.up_votes_count, 0) as up_votes_count,
                    COALESCE(v.down_votes_count, 0) as down_votes_count,
                    COALESCE(v.user_upvoted, false) as is_upvoted,
                    COALESCE(v.user_downvoted, false) as is_downvoted

                FROM limited_replies lr

                -- Optimized replies aggregation with EXISTS filter (nested replies)
                LEFT JOIN (
                    SELECT referenced_content_id, COUNT(*) as replies_count
                    FROM k_contents r
                    WHERE r.content_type = 'reply'
                      AND EXISTS (SELECT 1 FROM limited_replies lr WHERE lr.transaction_id = r.referenced_content_id)
                    GROUP BY referenced_content_id
                ) r ON lr.transaction_id = r.referenced_content_id

                -- Optimized quotes aggregation with EXISTS filter
                LEFT JOIN (
                    SELECT referenced_content_id, COUNT(*) as quotes_count
                    FROM k_contents qt
                    WHERE qt.content_type = 'quote'
                      AND EXISTS (SELECT 1 FROM limited_replies lr WHERE lr.transaction_id = qt.referenced_content_id)
                    GROUP BY referenced_content_id
                ) q ON lr.transaction_id = q.referenced_content_id

                -- Optimized vote aggregation with EXISTS filter and combined user vote
                LEFT JOIN (
                    SELECT
                        post_id,
                        COUNT(*) FILTER (WHERE vote = 'upvote') as up_votes_count,
                        COUNT(*) FILTER (WHERE vote = 'downvote') as down_votes_count,
                        bool_or(vote = 'upvote' AND sender_pubkey = ${requester_param}) as user_upvoted,
                        bool_or(vote = 'downvote' AND sender_pubkey = ${requester_param}) as user_downvoted
                    FROM k_votes v
                    WHERE EXISTS (SELECT 1 FROM limited_replies lr WHERE lr.transaction_id = v.post_id)
                    GROUP BY post_id
                ) v ON lr.transaction_id = v.post_id
            )
            SELECT
                rs.id, rs.transaction_id, rs.block_time, rs.sender_pubkey,
                rs.sender_signature, rs.referenced_content_id, rs.base64_encoded_message,

                -- Get mentioned pubkeys efficiently with subquery
                COALESCE(
                    ARRAY(
                        SELECT encode(m.mentioned_pubkey, 'hex')
                        FROM k_mentions m
                        WHERE m.content_id = rs.transaction_id AND m.content_type = 'reply'
                    ),
                    '{{}}'::text[]
                ) as mentioned_pubkeys,

                rs.replies_count,
                rs.quotes_count,
                rs.up_votes_count,
                rs.down_votes_count,
                rs.is_upvoted,
                rs.is_downvoted,

                -- User profile lookup with LATERAL join
                COALESCE(b.base64_encoded_nickname, '') as user_nickname,
                b.base64_encoded_profile_image as user_profile_image

            FROM reply_stats rs
            LEFT JOIN LATERAL (
                SELECT base64_encoded_nickname, base64_encoded_profile_image
                FROM k_broadcasts b
                WHERE b.sender_pubkey = rs.sender_pubkey
                LIMIT 1
            ) b ON true
            WHERE 1=1
            {final_order_clause}
            "#,
            cursor_conditions = cursor_conditions,
            order_clause = order_clause,
            final_order_clause = final_order_clause,
            limit_param = bind_count + 1,
            requester_param = bind_count + 2
        );

        // Build query with parameter binding
        let mut query_builder = sqlx::query(&query).bind(&user_pubkey_variants);

        // Add cursor parameters if present
        if let Some(before_cursor) = &options.before {
            if let Ok((before_timestamp, before_id)) = Self::parse_compound_cursor(before_cursor) {
                query_builder = query_builder.bind(before_timestamp as i64).bind(before_id);
            }
        }

        if let Some(after_cursor) = &options.after {
            if let Ok((after_timestamp, after_id)) = Self::parse_compound_cursor(after_cursor) {
                query_builder = query_builder.bind(after_timestamp as i64).bind(after_id);
            }
        }

        query_builder = query_builder
            .bind(offset_limit)
            .bind(&requester_pubkey_bytes);

        let rows = query_builder
            .fetch_all(&self.pool)
            .await
            .map_err(|e| DatabaseError::QueryError(e.to_string()))?;

        let has_more = rows.len() > limit as usize;
        let actual_items = if has_more {
            rows.into_iter().take(limit as usize).collect::<Vec<_>>()
        } else {
            rows.into_iter().collect::<Vec<_>>()
        };

        let mut replies = Vec::new();
        for row in actual_items {
            let transaction_id: Vec<u8> = row.get("transaction_id");
            let sender_pubkey: Vec<u8> = row.get("sender_pubkey");
            let sender_signature: Vec<u8> = row.get("sender_signature");
            let referenced_content_id: Vec<u8> = row.get("referenced_content_id");
            let mentioned_pubkeys_array: Vec<String> = row.get("mentioned_pubkeys");

            let reply_record = KReplyRecord {
                id: row.get::<i64, _>("id"),
                transaction_id: Self::encode_bytes_to_hex(&transaction_id),
                block_time: row.get::<i64, _>("block_time") as u64,
                sender_pubkey: Self::encode_bytes_to_hex(&sender_pubkey),
                sender_signature: Self::encode_bytes_to_hex(&sender_signature),
                post_id: Self::encode_bytes_to_hex(&referenced_content_id),
                base64_encoded_message: row.get("base64_encoded_message"),
                mentioned_pubkeys: mentioned_pubkeys_array,
                edited_at: None,
                tips_count: None,
                content_type: None,
                replies_count: Some(row.get::<i64, _>("replies_count") as u64),
                quotes_count: Some(row.get::<i64, _>("quotes_count") as u64),
                up_votes_count: Some(row.get::<i64, _>("up_votes_count") as u64),
                down_votes_count: Some(row.get::<i64, _>("down_votes_count") as u64),
                is_upvoted: Some(row.get("is_upvoted")),
                is_downvoted: Some(row.get("is_downvoted")),
                user_nickname: Some(row.get("user_nickname")),
                user_profile_image: row.get("user_profile_image"),
            };

            replies.push(reply_record);
        }

        // §5.7: fill editedAt for this page (non-fatal).
        let _ = self.enrich_edited_at(&mut replies).await;
        // §5.11: fill tipsCount (non-fatal).
        let _ = self.enrich_tips_count(&mut replies).await;
        // An `after` page ran oldest-first: back to newest-first (orient_cursors).
        if reversed {
            replies.reverse();
        }
        let pagination = self.create_compound_pagination_metadata(&replies, limit as u32, has_more);

        Ok(PaginatedResult {
            items: replies,
            pagination,
        })
    }

    async fn get_posts_by_user(
        &self,
        user_public_key: &str,
        requester_pubkey: &str,
        options: QueryOptions,
    ) -> DatabaseResult<PaginatedResult<KPostRecord>> {
        let (options, reversed) = Self::orient_cursors(options)?;
        let user_pubkey_bytes = Self::decode_hex_to_bytes(user_public_key)?;
        // the person by either form of their key (02/03 + x-only): a key derived from an
        // address may carry the other parity byte (kachat-audits XP-034)
        let user_pubkey_variants = Self::pubkey_variants(&user_pubkey_bytes);
        let requester_pubkey_bytes = Self::decode_hex_to_bytes(requester_pubkey)?;
        let limit = options.limit.unwrap_or(20) as i64;
        let offset_limit = limit + 1; // Get one extra to check if there are more

        let mut bind_count = 1;
        let mut cursor_conditions = String::new();

        // Add cursor logic to the all_posts CTE
        if let Some(before_cursor) = &options.before {
            if let Ok((before_timestamp, before_id)) = Self::parse_compound_cursor(before_cursor) {
                bind_count += 2;
                cursor_conditions.push_str(&format!(
                    " AND (c.block_time < ${} OR (c.block_time = ${} AND c.id < ${}))",
                    bind_count - 1,
                    bind_count - 1,
                    bind_count
                ));
            }
        }

        if let Some(after_cursor) = &options.after {
            if let Ok((after_timestamp, after_id)) = Self::parse_compound_cursor(after_cursor) {
                bind_count += 2;
                cursor_conditions.push_str(&format!(
                    " AND (c.block_time > ${} OR (c.block_time = ${} AND c.id > ${}))",
                    bind_count - 1,
                    bind_count - 1,
                    bind_count
                ));
            }
        }

        let order_clause = if options.sort_descending {
            " ORDER BY c.block_time DESC, c.id DESC"
        } else {
            " ORDER BY c.block_time ASC, c.id ASC"
        };

        let final_order_clause = if options.sort_descending {
            " ORDER BY ps.block_time DESC, ps.id DESC"
        } else {
            " ORDER BY ps.block_time ASC, ps.id ASC"
        };

        let query = format!(
            r#"
            WITH all_posts AS (
                -- Get limited posts for specific user first to reduce data volume
                SELECT c.id, c.transaction_id, c.block_time, c.sender_pubkey,
                       c.sender_signature, c.base64_encoded_message, c.content_type,
                       c.referenced_content_id
                FROM k_contents c
                WHERE c.content_type IN ('post', 'quote', 'poll') AND c.sender_pubkey = ANY($1){cursor_conditions}
                {order_clause}
                LIMIT ${limit_param}
            ),
            post_stats AS (
                -- Pre-aggregate metadata only for limited posts
                SELECT
                    lp.id, lp.transaction_id, lp.block_time, lp.sender_pubkey,
                    lp.sender_signature, lp.base64_encoded_message, lp.content_type,
                    lp.referenced_content_id,

                    -- Replies count (optimized with EXISTS)
                    COALESCE(r.replies_count, 0) as replies_count,

                    -- Quotes count (optimized with EXISTS)
                    COALESCE(q.quotes_count, 0) as quotes_count,

                    -- Vote statistics (optimized with EXISTS)
                    COALESCE(v.up_votes_count, 0) as up_votes_count,
                    COALESCE(v.down_votes_count, 0) as down_votes_count,
                    COALESCE(v.user_upvoted, false) as is_upvoted,
                    COALESCE(v.user_downvoted, false) as is_downvoted

                FROM all_posts lp

                -- Optimized replies aggregation with EXISTS filter
                LEFT JOIN (
                    SELECT referenced_content_id, COUNT(*) as replies_count
                    FROM k_contents r
                    WHERE r.content_type = 'reply'
                      AND EXISTS (SELECT 1 FROM all_posts lp WHERE lp.transaction_id = r.referenced_content_id)
                    GROUP BY referenced_content_id
                ) r ON lp.transaction_id = r.referenced_content_id

                -- Optimized quotes aggregation with EXISTS filter
                LEFT JOIN (
                    SELECT referenced_content_id, COUNT(*) as quotes_count
                    FROM k_contents qt
                    WHERE qt.content_type = 'quote'
                      AND EXISTS (SELECT 1 FROM all_posts lp WHERE lp.transaction_id = qt.referenced_content_id)
                    GROUP BY referenced_content_id
                ) q ON lp.transaction_id = q.referenced_content_id

                -- Optimized vote aggregation with EXISTS filter and combined user vote
                LEFT JOIN (
                    SELECT
                        post_id,
                        COUNT(*) FILTER (WHERE vote = 'upvote') as up_votes_count,
                        COUNT(*) FILTER (WHERE vote = 'downvote') as down_votes_count,
                        bool_or(vote = 'upvote' AND sender_pubkey = ${requester_param}) as user_upvoted,
                        bool_or(vote = 'downvote' AND sender_pubkey = ${requester_param}) as user_downvoted
                    FROM k_votes v
                    WHERE EXISTS (SELECT 1 FROM all_posts lp WHERE lp.transaction_id = v.post_id)
                    GROUP BY post_id
                ) v ON lp.transaction_id = v.post_id
            )
            SELECT
                ps.id, ps.transaction_id, ps.block_time, ps.sender_pubkey,
                ps.sender_signature, ps.base64_encoded_message,

                -- Get mentioned pubkeys efficiently with subquery
                COALESCE(
                    ARRAY(
                        SELECT encode(m.mentioned_pubkey, 'hex')
                        FROM k_mentions m
                        WHERE m.content_id = ps.transaction_id AND m.content_type IN ('post', 'quote')
                    ),
                    '{{}}'::text[]
                ) as mentioned_pubkeys,

                ps.replies_count,
                ps.quotes_count,
                ps.up_votes_count,
                ps.down_votes_count,
                ps.is_upvoted,
                ps.is_downvoted,

                -- User profile lookup with LATERAL join
                COALESCE(b.base64_encoded_nickname, '') as user_nickname,
                b.base64_encoded_profile_image as user_profile_image,

                -- Quote reference data
                encode(ps.referenced_content_id, 'hex') as referenced_content_id,
                ref_c.base64_encoded_message as referenced_message,
                encode(ref_c.sender_pubkey, 'hex') as referenced_sender_pubkey,
                COALESCE(ref_b.base64_encoded_nickname, '') as referenced_nickname,
                ref_b.base64_encoded_profile_image as referenced_profile_image

            FROM post_stats ps
            LEFT JOIN LATERAL (
                SELECT base64_encoded_nickname, base64_encoded_profile_image
                FROM k_broadcasts b
                WHERE b.sender_pubkey = ps.sender_pubkey
                LIMIT 1
            ) b ON true
            LEFT JOIN LATERAL (
                SELECT base64_encoded_message, sender_pubkey
                FROM k_contents
                WHERE transaction_id = ps.referenced_content_id
                  AND ps.content_type IN ('reply', 'quote')
                LIMIT 1
            ) ref_c ON true
            LEFT JOIN LATERAL (
                SELECT base64_encoded_nickname, base64_encoded_profile_image
                FROM k_broadcasts
                WHERE sender_pubkey = ref_c.sender_pubkey
                LIMIT 1
            ) ref_b ON ref_c.sender_pubkey IS NOT NULL
            LEFT JOIN k_blocks kb ON kb.sender_pubkey = ${requester_param} AND substring(kb.blocked_user_pubkey from 2) = substring(ps.sender_pubkey from 2)
            WHERE kb.blocked_user_pubkey IS NULL
            {final_order_clause}
            "#,
            cursor_conditions = cursor_conditions,
            order_clause = order_clause,
            final_order_clause = final_order_clause,
            limit_param = bind_count + 1,
            requester_param = bind_count + 2
        );

        // Build query with parameter binding
        let mut query_builder = sqlx::query(&query).bind(&user_pubkey_variants);

        // Add cursor parameters if present
        if let Some(before_cursor) = &options.before {
            if let Ok((before_timestamp, before_id)) = Self::parse_compound_cursor(before_cursor) {
                query_builder = query_builder.bind(before_timestamp as i64).bind(before_id);
            }
        }

        if let Some(after_cursor) = &options.after {
            if let Ok((after_timestamp, after_id)) = Self::parse_compound_cursor(after_cursor) {
                query_builder = query_builder.bind(after_timestamp as i64).bind(after_id);
            }
        }

        query_builder = query_builder
            .bind(offset_limit)
            .bind(&requester_pubkey_bytes);

        let rows = query_builder
            .fetch_all(&self.pool)
            .await
            .map_err(|e| DatabaseError::QueryError(e.to_string()))?;

        let has_more = rows.len() > limit as usize;
        let actual_items = if has_more {
            rows.into_iter().take(limit as usize).collect::<Vec<_>>()
        } else {
            rows.into_iter().collect::<Vec<_>>()
        };

        let mut posts = Vec::new();
        for row in actual_items {
            let transaction_id: Vec<u8> = row.get("transaction_id");
            let sender_pubkey: Vec<u8> = row.get("sender_pubkey");
            let sender_signature: Vec<u8> = row.get("sender_signature");
            let mentioned_pubkeys_array: Vec<String> = row.get("mentioned_pubkeys");

            let post_record = KPostRecord {
                id: row.get::<i64, _>("id"),
                transaction_id: Self::encode_bytes_to_hex(&transaction_id),
                block_time: row.get::<i64, _>("block_time") as u64,
                sender_pubkey: Self::encode_bytes_to_hex(&sender_pubkey),
                sender_signature: Self::encode_bytes_to_hex(&sender_signature),
                base64_encoded_message: row.get("base64_encoded_message"),
                mentioned_pubkeys: mentioned_pubkeys_array,
                edited_at: None,
                tips_count: None,
                poll: None,
                content_type: None,
                replies_count: Some(row.get::<i64, _>("replies_count") as u64),
                quotes_count: Some(row.get::<i64, _>("quotes_count") as u64),
                up_votes_count: Some(row.get::<i64, _>("up_votes_count") as u64),
                down_votes_count: Some(row.get::<i64, _>("down_votes_count") as u64),
                is_upvoted: Some(row.get("is_upvoted")),
                is_downvoted: Some(row.get("is_downvoted")),
                user_nickname: Some(row.get("user_nickname")),
                user_profile_image: row.get("user_profile_image"),
                referenced_content_id: row.get("referenced_content_id"),
                referenced_message: row.get("referenced_message"),
                referenced_sender_pubkey: row.get("referenced_sender_pubkey"),
                referenced_nickname: row.get("referenced_nickname"),
                referenced_profile_image: row.get("referenced_profile_image"),
            };

            posts.push(post_record);
        }

        // §5.7: fill editedAt for this page (non-fatal).
        let _ = self.enrich_edited_at(&mut posts).await;
        // §5.11: fill tipsCount (non-fatal).
        let _ = self.enrich_tips_count(&mut posts).await;
        // §5.9: attach poll data + content_type="poll" for any poll rows on this page.
        let _ = self.enrich_polls(&mut posts, &requester_pubkey_bytes).await;
        // An `after` page ran oldest-first: back to newest-first (orient_cursors).
        if reversed {
            posts.reverse();
        }
        let pagination = self.create_compound_pagination_metadata(&posts, limit as u32, has_more);

        Ok(PaginatedResult {
            items: posts,
            pagination,
        })
    }

    async fn get_notification_count(
        &self,
        requester_pubkey: &str,
        after: Option<String>,
    ) -> DatabaseResult<u64> {
        let requester_pubkey_bytes = Self::decode_hex_to_bytes(requester_pubkey)?;
        // The requester by either form of their key: `= ANY` lets the mentioned_pubkey index
        // find their rows, where comparing substr(mentioned_pubkey, 2) read all of k_mentions on
        // every poll (audit 2026-12-31 #12, kachat-audits XP-034).
        let requester_variants = Self::pubkey_variants(&requester_pubkey_bytes);
        // An empty cursor is no cursor, as on the feeds.
        let after = after.filter(|c| !c.trim().is_empty());

        let cursor = match after {
            Some(cursor_str) => Some(Self::parse_compound_cursor(&cursor_str)?),
            None => None,
        };
        let cursor_condition = if cursor.is_some() {
            "AND (km.block_time > $3 OR (km.block_time = $3 AND km.id > $4))"
        } else {
            ""
        };
        // The count stops at 31, as it always has: a badge needs no more.
        let query = format!(
            r#"
            SELECT COUNT(*)
            FROM (
                SELECT km.block_time, km.id
                FROM k_mentions km
                WHERE km.mentioned_pubkey = ANY($2)
                  AND km.sender_pubkey IS NOT NULL
                  AND substr(km.sender_pubkey, 2) != substr($1, 2)
                  {cursor_condition}
                  AND NOT EXISTS (
                      SELECT 1 FROM k_blocks kb
                      WHERE kb.sender_pubkey = $1 AND substring(kb.blocked_user_pubkey from 2) = substring(km.sender_pubkey from 2)
                  )
                ORDER BY block_time DESC, id DESC
                LIMIT 31
            ) recent_notifications
            "#
        );
        let mut count_query = sqlx::query_scalar::<_, i64>(&query)
            .bind(&requester_pubkey_bytes)
            .bind(&requester_variants);
        if let Some((cursor_timestamp, cursor_id)) = cursor {
            count_query = count_query.bind(cursor_timestamp as i64).bind(cursor_id);
        }
        let count_result = count_query.fetch_one(&self.pool).await;

        match count_result {
            Ok(count) => Ok(count as u64),
            Err(e) => Err(DatabaseError::QueryError(format!(
                "Failed to count notifications: {}",
                e
            ))),
        }
    }

    async fn get_notifications(
        &self,
        requester_pubkey: &str,
        options: QueryOptions,
    ) -> DatabaseResult<PaginatedResult<NotificationContentRecord>> {
        let (options, reversed) = Self::orient_cursors(options)?;
        let requester_pubkey_bytes = Self::decode_hex_to_bytes(requester_pubkey)?;
        let limit = options.limit.unwrap_or(20) as i64;
        let offset_limit = limit + 1; // Get one extra to check if there are more

        // Build cursor conditions for filtering
        let mut cursor_conditions = String::new();
        let mut bind_count = 1;

        if let Some(before_cursor) = &options.before {
            if let Ok((before_timestamp, before_id)) = Self::parse_compound_cursor(before_cursor) {
                bind_count += 2;
                cursor_conditions.push_str(&format!(
                    " AND (km.block_time < ${} OR (km.block_time = ${} AND km.id < ${}))",
                    bind_count - 1,
                    bind_count - 1,
                    bind_count
                ));
            }
        }
        if let Some(after_cursor) = &options.after {
            if let Ok((after_timestamp, after_id)) = Self::parse_compound_cursor(after_cursor) {
                bind_count += 2;
                cursor_conditions.push_str(&format!(
                    " AND (km.block_time > ${} OR (km.block_time = ${} AND km.id > ${}))",
                    bind_count - 1,
                    bind_count - 1,
                    bind_count
                ));
            }
        }

        let final_order_clause = if options.sort_descending {
            "ORDER BY block_time DESC, notification_id DESC"
        } else {
            "ORDER BY block_time ASC, notification_id ASC"
        };
        let final_limit = format!("LIMIT ${}", bind_count + 1);

        // Optimized query: get all notifications from k_mentions table
        let query = format!(
            r#"
            WITH filtered_notifications AS (
                SELECT km.id as notification_id, km.content_id, km.content_type, km.block_time, km.sender_pubkey,
                       kc.referenced_content_id,
                       CASE WHEN km.content_type = 'quote' THEN 'quote' ELSE 'mention' END as notification_type,
                       -- A reply's mentioned_pubkeys carry the parent author (the reply-notification
                       -- hook) PLUS any @mentioned third parties. Rows whose mentioned pubkey is NOT
                       -- the parent author (x-only compare) are @mentions inside the comment and are
                       -- surfaced as contentType "mention". Unknown parent (deleted) keeps "reply".
                       (km.content_type = 'reply'
                        AND parent_c.sender_pubkey IS NOT NULL
                        AND substr(parent_c.sender_pubkey, 2) != substr(km.mentioned_pubkey, 2)) as is_reply_mention
                FROM k_mentions km
                LEFT JOIN k_contents kc ON km.content_type = 'quote' AND km.content_id = kc.transaction_id
                LEFT JOIN k_contents reply_c ON km.content_type = 'reply' AND km.content_id = reply_c.transaction_id AND reply_c.content_type = 'reply'
                LEFT JOIN k_contents parent_c ON reply_c.referenced_content_id = parent_c.transaction_id
                -- Match on the x-only key: both parity forms of the requester's key. @mentions
                -- are derived from a Kaspa address as `02 + x-only` (even-Y by BIP-340
                -- convention), while a user's real signing key may be odd-parity (`03 + x-only`)
                -- and is what they query with; reply/quote/vote rows are stored with the real key.
                -- Listing both forms with `= ANY` lets the mentioned_pubkey index find the rows,
                -- where comparing substr(mentioned_pubkey, 2) read the whole table (audit
                -- 2026-12-31 #12, kachat-audits XP-034).
                WHERE km.mentioned_pubkey = ANY(${variants_param})
                  AND km.sender_pubkey IS NOT NULL
                  AND substr(km.sender_pubkey, 2) != substr($1, 2)
                  AND NOT EXISTS (
                      SELECT 1 FROM k_blocks kb
                      WHERE kb.sender_pubkey = $1 AND substring(kb.blocked_user_pubkey from 2) = substring(km.sender_pubkey from 2)
                  )
                {cursor_conditions}
                {final_order_clause}
                {final_limit}
            ),
            notifications_with_content AS (
                -- Step 2: Get content details for all notifications
                SELECT
                    CASE fn.content_type
                        WHEN 'post' THEN c.id
                        WHEN 'reply' THEN c.id
                        WHEN 'quote' THEN c.id
                        WHEN 'vote' THEN v.id
                        WHEN 'tip' THEN t.id
                        WHEN 'follow' THEN f.id
                    END as id,
                    fn.content_id as transaction_id,
                    fn.block_time,
                    fn.sender_pubkey,
                    CASE fn.content_type
                        WHEN 'post' THEN c.base64_encoded_message
                        WHEN 'reply' THEN c.base64_encoded_message
                        WHEN 'quote' THEN c.base64_encoded_message
                        WHEN 'vote' THEN ''
                        WHEN 'tip' THEN ''
                        WHEN 'follow' THEN ''
                    END as base64_encoded_message,
                    fn.notification_id,
                    COALESCE(b.base64_encoded_nickname, '') as user_nickname,
                    b.base64_encoded_profile_image as user_profile_image,
                    fn.content_type,
                    fn.notification_type,
                    fn.is_reply_mention,
                    -- Vote-specific fields
                    CASE WHEN fn.content_type = 'vote' THEN v.vote ELSE NULL END as vote_type,
                    CASE WHEN fn.content_type = 'vote' THEN v.block_time ELSE NULL END as vote_block_time,
                    CASE fn.content_type
                        WHEN 'vote' THEN encode(v.post_id, 'hex')
                        WHEN 'tip' THEN encode(t.post_id, 'hex')
                    END as content_id,
                    CASE fn.content_type
                        WHEN 'vote' THEN COALESCE(vc.base64_encoded_message, '')
                        WHEN 'tip' THEN COALESCE(tc.base64_encoded_message, '')
                    END as voted_content,
                    -- Tip-specific: what the tip paid the author, in sompi (§5.11)
                    CASE WHEN fn.content_type = 'tip' THEN t.amount ELSE NULL END as tip_amount,
                    -- Quote-specific fields: the original content that was quoted
                    encode(fn.referenced_content_id, 'hex') as quoted_content_id,
                    CASE WHEN fn.notification_type = 'quote' THEN original.base64_encoded_message ELSE NULL END as quoted_content_message
                FROM filtered_notifications fn
                LEFT JOIN k_contents c ON fn.content_type IN ('post', 'reply', 'quote') AND fn.content_id = c.transaction_id AND c.content_type = fn.content_type
                LEFT JOIN k_votes v ON fn.content_type = 'vote' AND fn.content_id = v.transaction_id
                -- Tips: k_mentions.content_id is the tip tx; the tipped content comes from k_tips
                LEFT JOIN k_tips t ON fn.content_type = 'tip' AND fn.content_id = t.transaction_id
                LEFT JOIN k_contents tc ON fn.content_type = 'tip' AND t.post_id = tc.transaction_id
                -- Follows: k_mentions.content_id is the follow tx; an unfollow deletes both rows
                LEFT JOIN k_follows f ON fn.content_type = 'follow' AND fn.content_id = f.transaction_id
                -- Get user profile for sender
                LEFT JOIN LATERAL (
                    SELECT base64_encoded_nickname, base64_encoded_profile_image
                    FROM k_broadcasts b
                    WHERE b.sender_pubkey = fn.sender_pubkey
                    LIMIT 1
                ) b ON true
                -- For votes, get the content being voted on
                LEFT JOIN k_contents vc ON fn.content_type = 'vote' AND v.post_id = vc.transaction_id
                -- For quotes, get the original content that was quoted
                LEFT JOIN k_contents original ON fn.notification_type = 'quote' AND fn.referenced_content_id = original.transaction_id
                {final_order_clause}
            )
            SELECT * FROM notifications_with_content
            "#,
            cursor_conditions = cursor_conditions,
            final_order_clause = final_order_clause,
            final_limit = final_limit,
            variants_param = bind_count + 2
        );

        // Build query with parameter binding
        let mut query_builder = sqlx::query(&query).bind(&requester_pubkey_bytes);

        // Add cursor parameters if present
        if let Some(before_cursor) = &options.before {
            if let Ok((before_timestamp, before_id)) = Self::parse_compound_cursor(before_cursor) {
                query_builder = query_builder.bind(before_timestamp as i64).bind(before_id);
            }
        }

        if let Some(after_cursor) = &options.after {
            if let Ok((after_timestamp, after_id)) = Self::parse_compound_cursor(after_cursor) {
                query_builder = query_builder.bind(after_timestamp as i64).bind(after_id);
            }
        }

        query_builder = query_builder
            .bind(offset_limit)
            .bind(Self::pubkey_variants(&requester_pubkey_bytes));

        let rows = query_builder
            .fetch_all(&self.pool)
            .await
            .map_err(|e| DatabaseError::QueryError(e.to_string()))?;

        let has_more = rows.len() > limit as usize;
        let actual_items = if has_more {
            rows.into_iter().take(limit as usize).collect::<Vec<_>>()
        } else {
            rows.into_iter().collect::<Vec<_>>()
        };

        let mut notifications = Vec::new();
        for row in actual_items {
            let transaction_id: Vec<u8> = row.get("transaction_id");
            let sender_pubkey: Vec<u8> = row.get("sender_pubkey");
            let content_type: String = row.get("content_type");
            let notification_id: i64 = row.get("notification_id");
            let block_time: i64 = row.get("block_time");

            // KaChat fork: this fork intentionally drops non-KaChat content (U+2060 marker filter)
            // and purges blocklisted authors, so a k_mentions row can reference content that is no
            // longer in k_contents. The joined content columns (id, base64, …) are then NULL.
            // Upstream unwraps them and panics, crashing the whole /get-notifications response.
            // Skip such orphaned notifications instead.
            if row.try_get::<Option<i64>, _>("id").ok().flatten().is_none() {
                continue;
            }

            if content_type == "post" {
                let post_record = KPostRecord {
                    id: row.get::<i64, _>("id"),
                    transaction_id: Self::encode_bytes_to_hex(&transaction_id),
                    block_time: row.get::<i64, _>("block_time") as u64,
                    sender_pubkey: Self::encode_bytes_to_hex(&sender_pubkey),
                    sender_signature: String::new(),
                    base64_encoded_message: row.get("base64_encoded_message"),
                    mentioned_pubkeys: Vec::new(),
                    edited_at: None,
                    tips_count: None,
                    poll: None,
                    content_type: None,
                    up_votes_count: None,
                    down_votes_count: None,
                    is_upvoted: None,
                    is_downvoted: None,
                    replies_count: None,
                    quotes_count: None,
                    user_nickname: Some(row.get("user_nickname")),
                    user_profile_image: row.get("user_profile_image"),
                    referenced_content_id: None,
                    referenced_message: None,
                    referenced_sender_pubkey: None,
                    referenced_nickname: None,
                    referenced_profile_image: None,
                };

                notifications.push(NotificationContentRecord {
                    content: ContentRecord::Post(post_record),
                    mention_id: notification_id,
                    mention_block_time: block_time as u64,
                    is_reply_mention: false,
                    tip_amount_sompi: None,
                    is_follow: false,
                });
            } else if content_type == "quote" {
                // Handle quote notifications - someone quoted my content
                let quoted_content_id: Option<String> = row.get("quoted_content_id");
                let quoted_content_message: Option<String> = row.get("quoted_content_message");

                let post_record = KPostRecord {
                    id: row.get::<i64, _>("id"),
                    transaction_id: Self::encode_bytes_to_hex(&transaction_id),
                    block_time: row.get::<i64, _>("block_time") as u64,
                    sender_pubkey: Self::encode_bytes_to_hex(&sender_pubkey),
                    sender_signature: String::new(),
                    base64_encoded_message: row.get("base64_encoded_message"),
                    mentioned_pubkeys: Vec::new(),
                    edited_at: None,
                    tips_count: None,
                    poll: None,
                    content_type: None,
                    up_votes_count: None,
                    down_votes_count: None,
                    is_upvoted: None,
                    is_downvoted: None,
                    replies_count: None,
                    quotes_count: None,
                    user_nickname: Some(row.get("user_nickname")),
                    user_profile_image: row.get("user_profile_image"),
                    referenced_content_id: quoted_content_id,
                    referenced_message: quoted_content_message,
                    referenced_sender_pubkey: None,
                    referenced_nickname: None,
                    referenced_profile_image: None,
                };

                notifications.push(NotificationContentRecord {
                    content: ContentRecord::Post(post_record),
                    mention_id: notification_id,
                    mention_block_time: block_time as u64,
                    is_reply_mention: false,
                    tip_amount_sompi: None,
                    is_follow: false,
                });
            } else if content_type == "reply" {
                let reply_record = KReplyRecord {
                    id: row.get::<i64, _>("id"),
                    transaction_id: Self::encode_bytes_to_hex(&transaction_id),
                    block_time: row.get::<i64, _>("block_time") as u64,
                    sender_pubkey: Self::encode_bytes_to_hex(&sender_pubkey),
                    sender_signature: String::new(),
                    post_id: String::new(),
                    base64_encoded_message: row.get("base64_encoded_message"),
                    mentioned_pubkeys: Vec::new(),
                    edited_at: None,
                    tips_count: None,
                    content_type: None,
                    replies_count: None,
                    quotes_count: None,
                    up_votes_count: None,
                    down_votes_count: None,
                    is_upvoted: None,
                    is_downvoted: None,
                    user_nickname: Some(row.get("user_nickname")),
                    user_profile_image: row.get("user_profile_image"),
                };

                notifications.push(NotificationContentRecord {
                    content: ContentRecord::Reply(reply_record),
                    mention_id: notification_id,
                    mention_block_time: block_time as u64,
                    is_reply_mention: row
                        .try_get::<Option<bool>, _>("is_reply_mention")
                        .ok()
                        .flatten()
                        .unwrap_or(false),
                    tip_amount_sompi: None,
                    is_follow: false,
                });
            } else if content_type == "vote" || content_type == "tip" || content_type == "follow" {
                let vote_record = KVoteRecord {
                    id: row.get::<i64, _>("id"),
                    transaction_id: Self::encode_bytes_to_hex(&transaction_id),
                    block_time: row.get::<i64, _>("block_time") as u64,
                    sender_pubkey: Self::encode_bytes_to_hex(&sender_pubkey),
                    sender_signature: String::new(),
                    post_id: row
                        .get::<Option<String>, _>("content_id")
                        .unwrap_or_default(),
                    vote: row
                        .get::<Option<String>, _>("vote_type")
                        .unwrap_or_default(),
                    mention_block_time: Some(row.get::<i64, _>("block_time") as u64), // Now k_mentions.block_time
                    voted_content: row.get::<Option<String>, _>("voted_content"),
                    user_nickname: Some(row.get("user_nickname")),
                    user_profile_image: row.get("user_profile_image"),
                };

                notifications.push(NotificationContentRecord {
                    content: ContentRecord::Vote(vote_record),
                    mention_id: notification_id,
                    mention_block_time: block_time as u64,
                    is_reply_mention: false,
                    // A tip rides the vote shape (who, which post, its content) plus its amount;
                    // the handler surfaces it as contentType "tip". A follow rides it too, with
                    // no post, and is surfaced as contentType "follow".
                    is_follow: content_type == "follow",
                    tip_amount_sompi: if content_type == "tip" {
                        row.try_get::<Option<i64>, _>("tip_amount")
                            .ok()
                            .flatten()
                            .map(|a| a.max(0) as u64)
                    } else {
                        None
                    },
                });
            }
        }

        // An `after` page ran oldest-first: back to newest-first (orient_cursors).
        if reversed {
            notifications.reverse();
        }
        // Generate pagination info
        let mut pagination = PaginationMetadata {
            has_more,
            next_cursor: None,
            prev_cursor: None,
        };

        if !notifications.is_empty() {
            let first_item = &notifications[0];
            let last_item = &notifications[notifications.len() - 1];

            // Use mention data for cursor generation
            pagination.prev_cursor = Some(Self::create_compound_cursor(
                first_item.mention_block_time,
                first_item.mention_id,
            ));

            pagination.next_cursor = Some(Self::create_compound_cursor(
                last_item.mention_block_time,
                last_item.mention_id,
            ));
        }

        Ok(PaginatedResult {
            items: notifications,
            pagination,
        })
    }

    async fn get_network(&self) -> DatabaseResult<String> {
        self.get_network_from_db()
            .await
            .map_err(|e| DatabaseError::QueryError(e.to_string()))
    }

    /// The public rooms of the set the processor indexes (`k_protocol::channel_is_tracked`):
    /// `k_vars['broadcast_channels']` when set (an empty value = none), else the defaults;
    /// nothing at all while `feature_broadcasts` is off. KaPlay's hidden rooms are never listed
    /// (docs/KPLAY_ONE_ROOM.md), whatever the list or `feature_kaplay` says.
    async fn get_tracked_broadcast_channels(&self) -> DatabaseResult<Vec<String>> {
        let rows = sqlx::query(
            "SELECT key, value FROM k_vars WHERE key IN ('broadcast_channels', 'feature_broadcasts')",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(|e| DatabaseError::QueryError(e.to_string()))?;
        let mut configured: Option<String> = None;
        for row in rows {
            let key: String = row.get("key");
            let value: String = row.get("value");
            match key.as_str() {
                "feature_broadcasts" if value.trim().to_lowercase() == "off" => return Ok(Vec::new()),
                "broadcast_channels" => configured = Some(value),
                _ => {}
            }
        }
        Ok(public_rooms(configured.as_deref()))
    }

    async fn get_users_count(&self) -> DatabaseResult<u64> {
        let row = sqlx::query(
            r#"
            SELECT COUNT(*) as count FROM k_broadcasts
            "#,
        )
        .fetch_one(&self.pool)
        .await
        .map_err(|e| DatabaseError::QueryError(e.to_string()))?;

        let count: i64 = row.get("count");
        Ok(count as u64)
    }

    async fn get_stats(&self) -> DatabaseResult<crate::database_trait::DatabaseStats> {
        let row = sqlx::query(
            r#"
            SELECT
                (SELECT COUNT(*) FROM k_broadcasts) as broadcasts_count,
                (SELECT COUNT(*) FROM k_contents WHERE content_type = 'post') as posts_count,
                (SELECT COUNT(*) FROM k_contents WHERE content_type = 'reply') as replies_count,
                (SELECT COUNT(*) FROM k_contents WHERE content_type = 'quote') as quotes_count,
                (SELECT COUNT(*) FROM k_votes) as votes_count,
                (SELECT COUNT(*) FROM k_follows) as follows_count,
                (SELECT COUNT(*) FROM k_blocks) as blocks_count
            "#,
        )
        .fetch_one(&self.pool)
        .await
        .map_err(|e| DatabaseError::QueryError(e.to_string()))?;

        Ok(crate::database_trait::DatabaseStats {
            broadcasts_count: row.get("broadcasts_count"),
            posts_count: row.get("posts_count"),
            replies_count: row.get("replies_count"),
            quotes_count: row.get("quotes_count"),
            votes_count: row.get("votes_count"),
            follows_count: row.get("follows_count"),
            blocks_count: row.get("blocks_count"),
        })
    }

    /// Get content (posts, replies, quotes) containing a specific hashtag
    async fn get_hashtag_content(
        &self,
        hashtag: &str,
        requester_pubkey: &str,
        options: QueryOptions,
    ) -> DatabaseResult<PaginatedResult<KPostRecord>> {
        let (options, reversed) = Self::orient_cursors(options)?;
        let requester_pubkey_bytes = Self::decode_hex_to_bytes(requester_pubkey)?;
        let limit = options.limit.unwrap_or(20) as i64;
        let offset_limit = limit + 1; // Get one extra to check if there are more

        let mut bind_count = 2; // $1 for requester_pubkey, $2 for hashtag
        let mut cursor_conditions = String::new();

        // Add cursor logic
        if let Some(before_cursor) = &options.before {
            if let Ok((before_timestamp, before_id)) = Self::parse_compound_cursor(before_cursor) {
                bind_count += 2;
                cursor_conditions.push_str(&format!(
                    " AND (c.block_time < ${} OR (c.block_time = ${} AND c.id < ${}))",
                    bind_count - 1,
                    bind_count - 1,
                    bind_count
                ));
            }
        }

        if let Some(after_cursor) = &options.after {
            if let Ok((after_timestamp, after_id)) = Self::parse_compound_cursor(after_cursor) {
                bind_count += 2;
                cursor_conditions.push_str(&format!(
                    " AND (c.block_time > ${} OR (c.block_time = ${} AND c.id > ${}))",
                    bind_count - 1,
                    bind_count - 1,
                    bind_count
                ));
            }
        }

        let order_clause = if options.sort_descending {
            " ORDER BY c.block_time DESC, c.id DESC"
        } else {
            " ORDER BY c.block_time ASC, c.id ASC"
        };

        let final_order_clause = if options.sort_descending {
            " ORDER BY ps.block_time DESC, ps.id DESC"
        } else {
            " ORDER BY ps.block_time ASC, ps.id ASC"
        };

        let query = format!(
            r#"
            WITH hashtag_content AS (
                SELECT c.id, c.transaction_id, c.block_time, c.sender_pubkey,
                       c.sender_signature, c.base64_encoded_message, c.content_type,
                       c.referenced_content_id
                FROM k_contents c
                INNER JOIN k_hashtags h ON h.content_id = c.transaction_id
                LEFT JOIN k_blocks kb ON kb.sender_pubkey = $1 AND substring(kb.blocked_user_pubkey from 2) = substring(c.sender_pubkey from 2)
                WHERE h.hashtag = $2
                  AND c.content_type IN ('post', 'reply', 'quote')
                  AND kb.blocked_user_pubkey IS NULL{cursor_conditions}
                {order_clause}
                LIMIT ${limit_param}
            ), content_stats AS (
                SELECT hc.id, hc.transaction_id, hc.block_time, hc.sender_pubkey,
                       hc.sender_signature, hc.base64_encoded_message, hc.content_type,
                       hc.referenced_content_id,
                       COALESCE(r.replies_count, 0) as replies_count,
                       COALESCE(q.quotes_count, 0) as quotes_count,
                       COALESCE(v.up_votes_count, 0) as up_votes_count,
                       COALESCE(v.down_votes_count, 0) as down_votes_count,
                       COALESCE(v.user_upvoted, false) as is_upvoted,
                       COALESCE(v.user_downvoted, false) as is_downvoted
                FROM hashtag_content hc
                LEFT JOIN (
                    SELECT referenced_content_id, COUNT(*) as replies_count
                    FROM k_contents r
                    WHERE r.content_type = 'reply'
                      AND EXISTS (SELECT 1 FROM hashtag_content hc WHERE hc.transaction_id = r.referenced_content_id)
                    GROUP BY referenced_content_id
                ) r ON hc.transaction_id = r.referenced_content_id
                LEFT JOIN (
                    SELECT referenced_content_id, COUNT(*) as quotes_count
                    FROM k_contents qt
                    WHERE qt.content_type = 'quote'
                      AND EXISTS (SELECT 1 FROM hashtag_content hc WHERE hc.transaction_id = qt.referenced_content_id)
                    GROUP BY referenced_content_id
                ) q ON hc.transaction_id = q.referenced_content_id
                LEFT JOIN (
                    SELECT post_id,
                           COUNT(*) FILTER (WHERE vote = 'upvote') as up_votes_count,
                           COUNT(*) FILTER (WHERE vote = 'downvote') as down_votes_count,
                           bool_or(vote = 'upvote' AND sender_pubkey = $1) as user_upvoted,
                           bool_or(vote = 'downvote' AND sender_pubkey = $1) as user_downvoted
                    FROM k_votes v
                    WHERE EXISTS (SELECT 1 FROM hashtag_content hc WHERE hc.transaction_id = v.post_id)
                    GROUP BY post_id
                ) v ON hc.transaction_id = v.post_id
            )
            SELECT ps.id, ps.transaction_id, ps.block_time, ps.sender_pubkey,
                   ps.sender_signature, ps.base64_encoded_message, ps.content_type,
                   COALESCE(ARRAY(SELECT encode(m.mentioned_pubkey, 'hex') FROM k_mentions m
                                  WHERE m.content_id = ps.transaction_id AND m.content_type = ps.content_type), '{{}}') as mentioned_pubkeys,
                   ps.replies_count, ps.quotes_count, ps.up_votes_count, ps.down_votes_count,
                   ps.is_upvoted, ps.is_downvoted,
                   COALESCE(b.base64_encoded_nickname, '') as user_nickname,
                   b.base64_encoded_profile_image as user_profile_image,
                   encode(ps.referenced_content_id, 'hex') as referenced_content_id,
                   ref_c.base64_encoded_message as referenced_message,
                   encode(ref_c.sender_pubkey, 'hex') as referenced_sender_pubkey,
                   COALESCE(ref_b.base64_encoded_nickname, '') as referenced_nickname,
                   ref_b.base64_encoded_profile_image as referenced_profile_image
            FROM content_stats ps
            LEFT JOIN LATERAL (
                SELECT base64_encoded_nickname, base64_encoded_profile_image
                FROM k_broadcasts b
                WHERE b.sender_pubkey = ps.sender_pubkey
                LIMIT 1
            ) b ON true
            LEFT JOIN LATERAL (
                SELECT base64_encoded_message, sender_pubkey
                FROM k_contents
                WHERE transaction_id = ps.referenced_content_id
                  AND ps.content_type = 'quote'
                LIMIT 1
            ) ref_c ON true
            LEFT JOIN LATERAL (
                SELECT base64_encoded_nickname, base64_encoded_profile_image
                FROM k_broadcasts
                WHERE sender_pubkey = ref_c.sender_pubkey
                LIMIT 1
            ) ref_b ON ref_c.sender_pubkey IS NOT NULL
            WHERE 1=1
            {final_order_clause}
            "#,
            cursor_conditions = cursor_conditions,
            order_clause = order_clause,
            final_order_clause = final_order_clause,
            limit_param = bind_count + 1
        );

        // Build query with parameter binding
        let mut query_builder = sqlx::query(&query)
            .bind(&requester_pubkey_bytes)
            .bind(hashtag);

        // Add cursor parameters if present
        if let Some(before_cursor) = &options.before {
            if let Ok((before_timestamp, before_id)) = Self::parse_compound_cursor(before_cursor) {
                query_builder = query_builder.bind(before_timestamp as i64).bind(before_id);
            }
        }

        if let Some(after_cursor) = &options.after {
            if let Ok((after_timestamp, after_id)) = Self::parse_compound_cursor(after_cursor) {
                query_builder = query_builder.bind(after_timestamp as i64).bind(after_id);
            }
        }

        query_builder = query_builder.bind(offset_limit);

        let rows = query_builder.fetch_all(&self.pool).await.map_err(|e| {
            DatabaseError::QueryError(format!("Failed to fetch hashtag content: {}", e))
        })?;

        // Process results and build pagination
        let mut items = Vec::new();
        let mut has_more = false;

        for (index, row) in rows.iter().enumerate() {
            if index >= limit as usize {
                has_more = true;
                break;
            }

            let transaction_id: Vec<u8> = row.get("transaction_id");
            let sender_pubkey: Vec<u8> = row.get("sender_pubkey");
            let sender_signature: Vec<u8> = row.get("sender_signature");
            let mentioned_pubkeys_raw: Vec<String> = row.get("mentioned_pubkeys");

            let referenced_content_id: Option<String> = row.try_get("referenced_content_id").ok();
            let referenced_message: Option<String> = row.try_get("referenced_message").ok();
            let referenced_sender_pubkey: Option<String> =
                row.try_get("referenced_sender_pubkey").ok();
            let referenced_nickname: Option<String> = row.try_get("referenced_nickname").ok();
            let referenced_profile_image: Option<String> =
                row.try_get("referenced_profile_image").ok();

            let record = KPostRecord {
                id: row.get::<i64, _>("id"),
                transaction_id: Self::encode_bytes_to_hex(&transaction_id),
                block_time: row.get::<i64, _>("block_time") as u64,
                sender_pubkey: Self::encode_bytes_to_hex(&sender_pubkey),
                sender_signature: Self::encode_bytes_to_hex(&sender_signature),
                base64_encoded_message: row.get("base64_encoded_message"),
                mentioned_pubkeys: mentioned_pubkeys_raw,
                edited_at: None,
                tips_count: None,
                poll: None,
                content_type: row.try_get("content_type").ok(),
                replies_count: Some(row.get::<i64, _>("replies_count") as u64),
                up_votes_count: Some(row.get::<i64, _>("up_votes_count") as u64),
                down_votes_count: Some(row.get::<i64, _>("down_votes_count") as u64),
                quotes_count: Some(row.get::<i64, _>("quotes_count") as u64),
                is_upvoted: Some(row.get("is_upvoted")),
                is_downvoted: Some(row.get("is_downvoted")),
                user_nickname: Some(row.get("user_nickname")),
                user_profile_image: row.get("user_profile_image"),
                referenced_content_id,
                referenced_message,
                referenced_sender_pubkey,
                referenced_nickname,
                referenced_profile_image,
            };

            items.push(record);
        }

        // An `after` page ran oldest-first: back to newest-first (orient_cursors).
        if reversed {
            items.reverse();
        }
        // Build pagination metadata
        // §5.7: fill editedAt for this page (non-fatal).
        let _ = self.enrich_edited_at(&mut items).await;
        // §5.11: fill tipsCount (non-fatal).
        let _ = self.enrich_tips_count(&mut items).await;
        let pagination = if items.is_empty() {
            PaginationMetadata {
                has_more: false,
                next_cursor: None,
                prev_cursor: None,
            }
        } else {
            let first_item = items.first().unwrap();
            let last_item = items.last().unwrap();

            let next_cursor = if has_more {
                Some(Self::create_compound_cursor(
                    last_item.block_time,
                    last_item.id,
                ))
            } else {
                None
            };

            let prev_cursor = Some(Self::create_compound_cursor(
                first_item.block_time,
                first_item.id,
            ));

            PaginationMetadata {
                has_more,
                next_cursor,
                prev_cursor,
            }
        };

        Ok(PaginatedResult { items, pagination })
    }

    /// Get trending hashtags within a time window
    async fn get_trending_hashtags(
        &self,
        from_time: u64,
        to_time: u64,
        limit: u32,
    ) -> DatabaseResult<Vec<(String, u64)>> {
        // Ranked by how many people used a tag (x-only key, so both forms of one key are one
        // person), not by how often: counting uses let one account push a tag to the top by
        // posting it over and over.
        let query = r#"
            SELECT hashtag,
                   COUNT(DISTINCT substring(sender_pubkey from octet_length(sender_pubkey) - 31)) as usage_count
            FROM k_hashtags
            WHERE block_time >= $1 AND block_time <= $2
            GROUP BY hashtag
            ORDER BY usage_count DESC, hashtag ASC
            LIMIT $3
        "#;

        let rows = sqlx::query(query)
            .bind(from_time as i64)
            .bind(to_time as i64)
            .bind(limit as i64)
            .fetch_all(&self.pool)
            .await
            .map_err(|e| {
                DatabaseError::QueryError(format!("Failed to fetch trending hashtags: {}", e))
            })?;

        let trending_hashtags: Vec<(String, u64)> = rows
            .iter()
            .map(|row| {
                let hashtag: String = row.get("hashtag");
                let usage_count: i64 = row.get("usage_count");
                (hashtag, usage_count as u64)
            })
            .collect();

        Ok(trending_hashtags)
    }

    async fn get_post_base64_message(&self, tx_id_hex: &str) -> DatabaseResult<Option<(String, bool)>> {
        let tx_id = Self::decode_hex_to_bytes(tx_id_hex)?;
        let row = sqlx::query(
            "SELECT base64_encoded_message, edited_at IS NOT NULL AS edited FROM k_contents \
             WHERE transaction_id = $1 LIMIT 1",
        )
        .bind(tx_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| DatabaseError::QueryError(format!("Failed to fetch post message: {}", e)))?;
        Ok(row.map(|r| (r.get::<String, _>("base64_encoded_message"), r.get::<bool, _>("edited"))))
    }

    async fn get_cached_translation(
        &self,
        tx_id_hex: &str,
        target_lang: &str,
        source_hash: &[u8],
        edited: bool,
    ) -> DatabaseResult<Option<(String, String)>> {
        let tx_id = Self::decode_hex_to_bytes(tx_id_hex)?;
        let row = sqlx::query(
            "SELECT source_lang, text FROM post_translations WHERE post_id = $1 AND target_lang = $2 \
             AND (source_hash = $3 OR (source_hash IS NULL AND NOT $4))",
        )
        .bind(tx_id)
        .bind(target_lang)
        .bind(source_hash)
        .bind(edited)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| DatabaseError::QueryError(format!("Failed to fetch cached translation: {}", e)))?;
        Ok(row.map(|r| (r.get::<String, _>("source_lang"), r.get::<String, _>("text"))))
    }

    async fn insert_translation(
        &self,
        tx_id_hex: &str,
        target_lang: &str,
        source_lang: &str,
        text: &str,
        source_hash: &[u8],
        created_at_ms: i64,
    ) -> DatabaseResult<()> {
        let tx_id = Self::decode_hex_to_bytes(tx_id_hex)?;
        sqlx::query(
            "INSERT INTO post_translations (post_id, target_lang, source_lang, text, created_at, source_hash) \
             VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (post_id, target_lang) DO UPDATE \
             SET source_lang = EXCLUDED.source_lang, text = EXCLUDED.text, \
                 created_at = EXCLUDED.created_at, source_hash = EXCLUDED.source_hash",
        )
        .bind(tx_id)
        .bind(target_lang)
        .bind(source_lang)
        .bind(text)
        .bind(created_at_ms)
        .bind(source_hash)
        .execute(&self.pool)
        .await
        .map_err(|e| DatabaseError::QueryError(format!("Failed to insert translation: {}", e)))?;
        Ok(())
    }
}

#[cfg(test)]
mod pubkey_variant_tests {
    use super::PostgresDbManager;

    #[test]
    fn a_key_matches_in_both_parities() {
        let x = [7u8; 32];
        let mut odd = vec![0x03u8];
        odd.extend_from_slice(&x);
        let mut even = vec![0x02u8];
        even.extend_from_slice(&x);
        assert_eq!(PostgresDbManager::pubkey_variants(&odd), vec![even.clone(), odd.clone()]);
        assert_eq!(PostgresDbManager::pubkey_variants(&even), vec![even.clone(), odd.clone()]);
        assert_eq!(PostgresDbManager::pubkey_variants(&x), vec![even, odd]);
        assert_eq!(PostgresDbManager::pubkey_variants(&[1, 2, 3]), vec![vec![1, 2, 3]]);
    }
}

#[cfg(test)]
mod cursor_tests {
    use super::PostgresDbManager;
    use crate::database_trait::QueryOptions;

    fn opts(before: Option<&str>, after: Option<&str>) -> QueryOptions {
        QueryOptions {
            limit: Some(20),
            before: before.map(str::to_string),
            after: after.map(str::to_string),
            sort_descending: true,
        }
    }

    #[test]
    fn only_after_runs_oldest_first_and_is_reversed() {
        let (o, reversed) = PostgresDbManager::orient_cursors(opts(None, Some("1700_5"))).unwrap();
        assert!(reversed && !o.sort_descending);
        // With `before` too, or neither, the page is newest-first as it was.
        let (o, reversed) = PostgresDbManager::orient_cursors(opts(Some("1800_1"), Some("1700_5"))).unwrap();
        assert!(!reversed && o.sort_descending);
        let (o, reversed) = PostgresDbManager::orient_cursors(opts(None, None)).unwrap();
        assert!(!reversed && o.sort_descending);
    }

    #[test]
    fn a_malformed_cursor_is_an_error_and_an_empty_one_is_none() {
        assert!(PostgresDbManager::orient_cursors(opts(None, Some("1700_x"))).is_err());
        assert!(PostgresDbManager::orient_cursors(opts(Some("x"), None)).is_err());
        // A timestamp past BIGINT would wrap to a negative block time.
        assert!(PostgresDbManager::orient_cursors(opts(Some("18446744073709551615_1"), None)).is_err());
        let (o, reversed) = PostgresDbManager::orient_cursors(opts(Some(""), Some(" "))).unwrap();
        assert!(o.before.is_none() && o.after.is_none() && !reversed);
        assert!(PostgresDbManager::is_valid_cursor("1700"));
    }
}

#[cfg(test)]
mod public_room_tests {
    use super::public_rooms;

    #[test]
    fn kaplay_rooms_are_never_listed() {
        let defaults = public_rooms(None);
        assert!(defaults.contains(&"kaspa".to_string()));
        assert!(!defaults.iter().any(|c| c.starts_with("chess-") || c == "kplay-arcade"));
        assert_eq!(
            public_rooms(Some("Kaspa\nchess-arena, kplay-arcade chess-bots\nkaspa-german")),
            vec!["kaspa".to_string(), "kaspa-german".to_string()]
        );
        assert!(public_rooms(Some("")).is_empty());
    }
}

/// The feed queries against a real Postgres (schema from the processor's up.sql, in a scratch
/// schema it drops first). Run with
/// `KACHAT_WEBSERVER_TEST_DB=postgres://user:pass@host/db cargo test -p kachat-webserver -- --ignored`.
#[cfg(test)]
mod postgres_tests {
    use super::PostgresDbManager;
    use crate::database_trait::{DatabaseError, DatabaseInterface, QueryOptions};
    use crate::models::ContentRecord;
    use std::str::FromStr;

    /// What the processor adds outside up.sql, as far as these queries read it.
    const EXTRA_SCHEMA: &str = r#"
        ALTER TABLE k_contents DROP CONSTRAINT IF EXISTS k_contents_content_type_check;
        ALTER TABLE k_contents ADD CONSTRAINT k_contents_content_type_check
            CHECK (content_type IN ('post', 'reply', 'repost', 'quote', 'poll'));
        ALTER TABLE k_contents ADD COLUMN IF NOT EXISTS edited_at BIGINT;
        ALTER TABLE k_contents ADD COLUMN IF NOT EXISTS message_text TEXT;
        ALTER TABLE k_broadcasts ADD COLUMN IF NOT EXISTS nickname_text TEXT;
        CREATE TABLE k_polls (post_id BYTEA PRIMARY KEY, options TEXT NOT NULL, closes_at BIGINT NOT NULL, block_time BIGINT NOT NULL);
        CREATE TABLE k_poll_votes (transaction_id BYTEA PRIMARY KEY, poll_id BYTEA NOT NULL, voter_pubkey BYTEA NOT NULL,
            option_index INT NOT NULL, block_time BIGINT NOT NULL, sender_signature BYTEA UNIQUE NOT NULL);
        CREATE TABLE k_tips (id BIGSERIAL NOT NULL, transaction_id BYTEA PRIMARY KEY, block_time BIGINT NOT NULL,
            sender_pubkey BYTEA NOT NULL, sender_signature BYTEA UNIQUE NOT NULL, post_id BYTEA NOT NULL,
            author_pubkey BYTEA NOT NULL, amount BIGINT NOT NULL);
    "#;

    fn key(prefix: u8, x: u8) -> Vec<u8> {
        let mut k = vec![prefix];
        k.extend([x; 32]);
        k
    }

    fn tx(n: u8) -> Vec<u8> {
        vec![n; 32]
    }

    fn page(limit: u64, before: Option<&str>, after: Option<&str>) -> QueryOptions {
        QueryOptions {
            limit: Some(limit),
            before: before.map(str::to_string),
            after: after.map(str::to_string),
            sort_descending: true,
        }
    }

    async fn setup() -> Option<PostgresDbManager> {
        let url = std::env::var("KACHAT_WEBSERVER_TEST_DB").ok()?;
        let admin = sqlx::PgPool::connect(&url).await.unwrap();
        sqlx::raw_sql("DROP SCHEMA IF EXISTS webserver_test CASCADE; CREATE SCHEMA webserver_test")
            .execute(&admin)
            .await
            .unwrap();
        let options = sqlx::postgres::PgConnectOptions::from_str(&url)
            .unwrap()
            .options([("search_path", "webserver_test")]);
        let pool = sqlx::postgres::PgPoolOptions::new().max_connections(2).connect_with(options).await.unwrap();
        let schema = std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../kachat-transaction-processor/src/migrations/schema/up.sql"
        ))
        .unwrap()
        .replace("CREATE EXTENSION IF NOT EXISTS pg_stat_statements;", "");
        sqlx::raw_sql(&schema).execute(&pool).await.unwrap();
        sqlx::raw_sql(EXTRA_SCHEMA).execute(&pool).await.unwrap();
        Some(PostgresDbManager { pool })
    }

    async fn content(db: &PostgresDbManager, n: u8, sender: &[u8], at: i64, tags: &[&str]) {
        sqlx::query(
            "INSERT INTO k_contents (transaction_id, block_time, sender_pubkey, sender_signature, \
             base64_encoded_message, content_type) VALUES ($1, $2, $3, $4, 'aGk=', 'post')",
        )
        .bind(tx(n))
        .bind(at)
        .bind(sender)
        .bind(vec![n; 64])
        .execute(&db.pool)
        .await
        .unwrap();
        for tag in tags {
            sqlx::query("INSERT INTO k_hashtags (sender_pubkey, content_id, block_time, hashtag) VALUES ($1, $2, $3, $4)")
                .bind(sender)
                .bind(tx(n))
                .bind(at)
                .bind(*tag)
                .execute(&db.pool)
                .await
                .unwrap();
        }
    }

    async fn relation(db: &PostgresDbManager, table: &str, n: u8, sender: &[u8], target: &[u8]) {
        let (action_col, action, target_col) = if table == "k_follows" {
            ("following_action", "follow", "followed_user_pubkey")
        } else {
            ("blocking_action", "block", "blocked_user_pubkey")
        };
        sqlx::query(&format!(
            "INSERT INTO {table} (transaction_id, block_time, sender_pubkey, sender_signature, {action_col}, {target_col}) \
             VALUES ($1, $2, $3, $4, '{action}', $5)"
        ))
        .bind(tx(n))
        .bind(n as i64)
        .bind(sender)
        .bind(vec![n; 64])
        .bind(target)
        .execute(&db.pool)
        .await
        .unwrap();
    }

    fn ids(items: &[crate::models::KPostRecord]) -> Vec<String> {
        items.iter().map(|p| p.transaction_id[..2].to_string()).collect()
    }

    #[tokio::test]
    #[ignore = "needs Postgres: KACHAT_WEBSERVER_TEST_DB"]
    async fn feeds_match_either_form_of_a_key_and_page_after_a_cursor() {
        let Some(db) = setup().await else { return };
        // alice signs with 03 + x; mentions name her 02 + x. Bob's profile is under 02, alice
        // follows him under 03; she follows carol and dave too, and blocks dave.
        let (alice, alice_even) = (key(3, 0xa1), key(2, 0xa1));
        let (bob, carol, dave) = (key(2, 0xb2), key(3, 0xc3), key(2, 0xd4));
        sqlx::query(
            "INSERT INTO k_broadcasts (transaction_id, block_time, sender_pubkey, sender_signature, \
             base64_encoded_nickname, base64_encoded_message) VALUES ($1, 1, $2, $3, 'Ym9i', '')",
        )
        .bind(tx(0xee))
        .bind(&bob)
        .bind(vec![0xeeu8; 64])
        .execute(&db.pool)
        .await
        .unwrap();
        for (n, at) in [(0x11, 1000), (0x12, 2000), (0x13, 3000), (0x14, 4000), (0x15, 5000)] {
            content(&db, n, &bob, at, &["spam"]).await;
        }
        content(&db, 0x21, &carol, 1500, &["kaspa"]).await;
        content(&db, 0x31, &dave, 2500, &[]).await;
        content(&db, 0x41, &alice, 3500, &["kaspa"]).await;
        relation(&db, "k_follows", 0x51, &alice, &key(3, 0xb2)).await;
        relation(&db, "k_follows", 0x52, &alice, &key(2, 0xc3)).await;
        relation(&db, "k_follows", 0x53, &alice, &dave).await;
        relation(&db, "k_blocks", 0x54, &alice, &key(3, 0xd4)).await;
        // Mentions of alice: by bob (counts), by dave (blocked), by herself (never a notification).
        for (n, by, at) in [(0x12u8, &bob, 2000i64), (0x31, &dave, 2500), (0x41, &alice, 3500)] {
            sqlx::query(
                "INSERT INTO k_mentions (content_id, content_type, mentioned_pubkey, block_time, sender_pubkey) \
                 VALUES ($1, 'post', $2, $3, $4)",
            )
            .bind(tx(n))
            .bind(&alice_even)
            .bind(at)
            .bind(by)
            .execute(&db.pool)
            .await
            .unwrap();
        }
        let alice_hex = hex::encode(&alice);

        // Following: bob (followed under the other parity) and carol, not blocked dave.
        let feed = db.get_content_following(&alice_hex, page(10, None, None)).await.unwrap();
        assert_eq!(ids(&feed.items), ["15", "14", "13", "12", "21", "11"]);
        assert_eq!(feed.items[0].user_nickname.as_deref(), Some("Ym9i"));
        // After a cursor: the rows right after it (not the newest), still newest first.
        let after_12 = format!("2000_{}", feed.items[3].id);
        let newer = db.get_content_following(&alice_hex, page(2, None, Some(&after_12))).await.unwrap();
        assert_eq!(ids(&newer.items), ["14", "13"]);
        assert!(newer.pagination.has_more);
        // A malformed cursor is refused; an empty one is no cursor.
        let bad = db.get_content_following(&alice_hex, page(2, None, Some("2000_x"))).await;
        assert!(matches!(bad, Err(DatabaseError::InvalidInput(_))));
        let empty = db.get_content_following(&alice_hex, page(10, Some(""), None)).await.unwrap();
        assert_eq!(empty.items.len(), 6);

        // The global feed pages after a cursor the same way.
        let all = db.get_all_posts(&alice_hex, page(3, None, Some(&after_12))).await.unwrap();
        assert_eq!(ids(&all.items), ["14", "41", "13"], "dave is blocked");

        // Notifications and their count find the 02 mentions for the 03 key, and for the 02 key
        // too (where dave counts: his block was made with the 03 key, and blocks are read by the
        // requester's exact key, as before).
        for (who, expected) in [(&alice, 1), (&alice_even, 2)] {
            let who = hex::encode(who);
            assert_eq!(db.get_notification_count(&who, None).await.unwrap(), expected);
            assert_eq!(db.get_notification_count(&who, Some("2000_0".into())).await.unwrap(), expected);
            assert_eq!(db.get_notification_count(&who, Some("2500_999999".into())).await.unwrap(), 0);
            let n = db.get_notifications(&who, page(10, None, None)).await.unwrap();
            assert_eq!(n.items.len() as u64, expected);
            let last = n.items.last().unwrap();
            assert!(matches!(&last.content, ContentRecord::Post(p) if p.transaction_id.starts_with("12")));
        }
        // After a cursor, the notifications right after it.
        let after = db.get_notifications(&hex::encode(&alice_even), page(1, None, Some("1999_0"))).await.unwrap();
        assert!(matches!(&after.items[0].content, ContentRecord::Post(p) if p.transaction_id.starts_with("12")));
        // Mentions tab: an exact match left a 03 user's empty.
        let mentions = db.get_contents_mentioning_user(&alice_hex, &alice_hex, page(10, None, None)).await.unwrap();
        assert_eq!(mentions.items.len(), 2, "bob's and her own; dave is blocked");

        // Follow list: bob's profile though the follow names his other form.
        let followed = db.get_followed_users_by_requester(&alice_hex, page(10, None, None)).await.unwrap();
        let bob_row = followed.items.iter().find(|r| r.sender_pubkey.ends_with(&"b2".repeat(32))).unwrap();
        assert_eq!(bob_row.base64_encoded_nickname, "Ym9i");
        let blocked = db.get_blocked_users_by_requester(&alice_hex, page(10, None, None)).await.unwrap();
        assert_eq!(blocked.items.len(), 1);

        // One post: its author's profile.
        let (post, _) = db.get_content_by_id(&hex::encode(tx(0x11)), &alice_hex).await.unwrap().unwrap();
        assert!(matches!(post, ContentRecord::Post(p) if p.user_nickname.as_deref() == Some("Ym9i")));

        // Trending counts people: two used #kaspa, one (five times) #spam.
        let trending = db.get_trending_hashtags(0, 10_000, 10).await.unwrap();
        assert_eq!(trending, vec![("kaspa".to_string(), 2), ("spam".to_string(), 1)]);

        // Most active, from the cached counts.
        let counts = db.get_content_counts(0, 10_000).await.unwrap();
        let active = db.get_most_active_users(&alice_hex, page(10, None, None), &counts).await.unwrap();
        assert_eq!(active.items.len(), 1, "only bob has a profile");
        assert_eq!(active.items[0].3, 5);
    }
}
