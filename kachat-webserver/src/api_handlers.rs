use crate::database_trait::{DatabaseInterface, QueryOptions};
use crate::models::{
    ApiError, ContentRecord, NotificationPost, PaginatedEngagementResponse,
    PaginatedNotificationsResponse, PaginatedPostsResponse, PaginatedRepliesResponse,
    GetThreadResponse, PaginatedUsersResponse, PostDetailsResponse, ServerPost, ServerReply,
    ServerUserPost,
};
use crate::snapshot::SnapshotCache;
use serde_json;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tracing::error as log_error;

/// How long trending hashtags and the most-active ranking are served before they are computed
/// again. Each is a GROUP BY over up to 30 days of rows that ran for every request; like /stats,
/// nothing needs them fresher than this.
const RANKING_CACHE_FOR: Duration = Duration::from_secs(30);

/// Trending hashtags are computed once per window for the largest limit a request may ask, and
/// cut to each request's own limit.
const TRENDING_CACHE_ROWS: u32 = 100;

/// The time windows of /get-trending-hashtags and /get-most-active-users, in milliseconds
/// (block_time is stored in milliseconds).
const TIME_WINDOWS: [(&str, u64); 5] = [
    ("1h", 3_600_000),
    ("6h", 21_600_000),
    ("24h", 86_400_000),
    ("7d", 604_800_000),
    ("30d", 2_592_000_000),
];

fn window_millis(time_window: &str) -> Option<u64> {
    TIME_WINDOWS.iter().find(|(w, _)| *w == time_window).map(|(_, ms)| *ms)
}

/// One cache per time window.
type WindowCaches<T> = HashMap<&'static str, Arc<SnapshotCache<T>>>;

fn window_caches<T: Clone + Send + 'static>() -> WindowCaches<T> {
    TIME_WINDOWS.iter().map(|(w, _)| (*w, Arc::new(SnapshotCache::new(())))).collect()
}

/// A window's trending hashtags, as computed at `to_ms`.
#[derive(Clone)]
struct TrendingSnapshot {
    from_ms: u64,
    to_ms: u64,
    hashtags: Arc<Vec<(String, u64)>>,
}

fn now_millis() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

pub struct ApiHandlers {
    db: Arc<dyn DatabaseInterface>,
    trending: WindowCaches<TrendingSnapshot>,
    /// Per-sender content counts per window; the per-requester part (blocks, follows, cursors)
    /// is still read for each request.
    content_counts: WindowCaches<Arc<Vec<(Vec<u8>, i64)>>>,
}

impl ApiHandlers {
    pub fn new(db: Arc<dyn DatabaseInterface>) -> Self {
        Self { db, trending: window_caches(), content_counts: window_caches() }
    }

    /// GET /get-posts with pagination
    /// Fetch paginated posts for a specific user with cursor-based pagination and voting status
    pub async fn get_posts_paginated(
        &self,
        user_public_key: &str,
        requester_pubkey: &str,
        limit: u32,
        before: Option<String>,
        after: Option<String>,
    ) -> Result<String, String> {
        // Validate user public key format (66 hex characters for compressed public key)
        if user_public_key.len() != 66 {
            return Err(self.create_error_response(
                "Invalid user public key format. Must be 66 hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        if !user_public_key.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(self.create_error_response(
                "Invalid user public key format. Must contain only hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        // Validate compressed public key prefix (should start with 02 or 03)
        if !user_public_key.starts_with("02") && !user_public_key.starts_with("03") {
            return Err(self.create_error_response(
                "Invalid user public key format. Compressed public key must start with 02 or 03.",
                "INVALID_USER_KEY",
            ));
        }

        // Validate requester public key format (66 hex characters for compressed public key)
        if requester_pubkey.len() != 66 {
            return Err(self.create_error_response(
                "Invalid requester public key format. Must be 66 hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        if !requester_pubkey.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(self.create_error_response(
                "Invalid requester public key format. Must contain only hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        // Validate compressed public key prefix (should start with 02 or 03)
        if !requester_pubkey.starts_with("02") && !requester_pubkey.starts_with("03") {
            return Err(self.create_error_response(
                "Invalid requester public key format. Compressed public key must start with 02 or 03.",
                "INVALID_USER_KEY",
            ));
        }

        let options = QueryOptions {
            limit: Some(limit as u64),
            before,
            after,
            sort_descending: true,
        };

        // Use the new k_contents table method with blocking awareness
        let posts_result = match self
            .db
            .get_posts_by_user(user_public_key, requester_pubkey, options)
            .await
        {
            Ok(result) => result,
            Err(err) => {
                log_error!(
                    "Database error while querying paginated posts with metadata for user {}: {}",
                    user_public_key,
                    err
                );
                return Err(self.create_error_response(
                    "Internal server error during database query",
                    "DATABASE_ERROR",
                ));
            }
        };

        // Convert enriched KPostRecords to ServerPosts (blocked users already excluded)
        let all_posts: Vec<ServerPost> = posts_result
            .items
            .iter()
            .map(|post_record| {
                ServerPost::from_enriched_k_post_record_with_block_status(post_record, false)
            })
            .collect();

        let response = PaginatedPostsResponse {
            posts: all_posts,
            pagination: posts_result.pagination,
        };

        match serde_json::to_string(&response) {
            Ok(json) => Ok(json),
            Err(err) => {
                log_error!("Failed to serialize paginated posts response: {}", err);
                Err(self.create_error_response(
                    "Internal server error during serialization",
                    "SERIALIZATION_ERROR",
                ))
            }
        }
    }

    /// GET /get-posts-watching with pagination (OPTIMIZED VERSION)
    /// Fetch paginated posts for watching with cursor-based pagination and voting status
    /// Uses a single optimized database query to avoid N+1 query problem
    pub async fn get_posts_watching_paginated(
        &self,
        requester_pubkey: &str,
        limit: u32,
        before: Option<String>,
        after: Option<String>,
    ) -> Result<String, String> {
        // Validate requester public key format (66 hex characters for compressed public key)
        if requester_pubkey.len() != 66 {
            return Err(self.create_error_response(
                "Invalid requester public key format. Must be 66 hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        if !requester_pubkey.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(self.create_error_response(
                "Invalid requester public key format. Must contain only hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        // Validate compressed public key prefix (should start with 02 or 03)
        if !requester_pubkey.starts_with("02") && !requester_pubkey.starts_with("03") {
            return Err(self.create_error_response(
                "Invalid requester public key format. Compressed public key must start with 02 or 03.",
                "INVALID_USER_KEY",
            ));
        }

        let options = QueryOptions {
            limit: Some(limit as u64),
            before,
            after,
            sort_descending: true,
        };

        // Use the new k_contents table query method with blocking awareness
        let posts_result = match self.db.get_all_posts(requester_pubkey, options).await {
            Ok(result) => result,
            Err(err) => {
                log_error!(
                    "Database error while querying paginated posts with metadata: {}",
                    err
                );
                return Err(self.create_error_response(
                    "Internal server error during database query",
                    "DATABASE_ERROR",
                ));
            }
        };

        // Convert enriched KPostRecords to ServerPosts (blocked users already excluded)
        let all_posts: Vec<ServerPost> = posts_result
            .items
            .iter()
            .map(|post_record| {
                ServerPost::from_enriched_k_post_record_with_block_status(post_record, false)
            })
            .collect();

        let response = PaginatedPostsResponse {
            posts: all_posts,
            pagination: posts_result.pagination,
        };

        match serde_json::to_string(&response) {
            Ok(json) => Ok(json),
            Err(err) => {
                log_error!("Failed to serialize paginated posts response: {}", err);
                Err(self.create_error_response(
                    "Internal server error during serialization",
                    "SERIALIZATION_ERROR",
                ))
            }
        }
    }

    /// GET /get-content-following with pagination
    /// Fetch paginated content (posts, replies, quotes) from followed users
    pub async fn get_content_following_paginated(
        &self,
        requester_pubkey: &str,
        limit: u32,
        before: Option<String>,
        after: Option<String>,
    ) -> Result<String, String> {
        // Validate requester public key format (66 hex characters for compressed public key)
        if requester_pubkey.len() != 66 {
            return Err(self.create_error_response(
                "Invalid requester public key format. Must be 66 hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        if !requester_pubkey.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(self.create_error_response(
                "Invalid requester public key format. Must contain only hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        // Validate compressed public key prefix (should start with 02 or 03)
        if !requester_pubkey.starts_with("02") && !requester_pubkey.starts_with("03") {
            return Err(self.create_error_response(
                "Invalid requester public key format. Compressed public key must start with 02 or 03.",
                "INVALID_USER_KEY",
            ));
        }

        let options = QueryOptions {
            limit: Some(limit as u64),
            before,
            after,
            sort_descending: true,
        };

        // Get content from followed users
        let content_result = match self
            .db
            .get_content_following(requester_pubkey, options)
            .await
        {
            Ok(result) => result,
            Err(err) => {
                log_error!(
                    "Database error while querying content from followed users: {}",
                    err
                );
                return Err(self.create_error_response(
                    "Internal server error during database query",
                    "DATABASE_ERROR",
                ));
            }
        };

        // Convert enriched KPostRecords to ServerPosts (blocked users already excluded)
        let all_posts: Vec<ServerPost> = content_result
            .items
            .iter()
            .map(|post_record| {
                ServerPost::from_enriched_k_post_record_with_block_status(post_record, false)
            })
            .collect();

        let response = PaginatedPostsResponse {
            posts: all_posts,
            pagination: content_result.pagination,
        };

        match serde_json::to_string(&response) {
            Ok(json) => Ok(json),
            Err(err) => {
                log_error!("Failed to serialize paginated content response: {}", err);
                Err(self.create_error_response(
                    "Internal server error during serialization",
                    "SERIALIZATION_ERROR",
                ))
            }
        }
    }

    /// GET /get-users with pagination and blocked users awareness
    /// Fetch paginated user introduction posts with cursor-based pagination and blocking status
    pub async fn get_users_paginated(
        &self,
        limit: u32,
        requester_pubkey: &str,
        before: Option<String>,
        after: Option<String>,
    ) -> Result<String, String> {
        let options = QueryOptions {
            limit: Some(limit as u64),
            before,
            after,
            sort_descending: true,
        };

        let broadcasts_result = match self.db.get_all_users(requester_pubkey, options).await {
            Ok(result) => result,
            Err(err) => {
                log_error!(
                    "Database error while querying paginated user broadcasts with block status: {}",
                    err
                );
                return Err(self.create_error_response(
                    "Internal server error during database query",
                    "DATABASE_ERROR",
                ));
            }
        };

        let mut all_posts = Vec::new();

        for (k_broadcast_record, is_blocked, is_followed) in broadcasts_result.items {
            let mut server_user_post = ServerUserPost::from_k_broadcast_record_with_block_status(
                &k_broadcast_record,
                is_blocked,
            );

            // Enrich with user profile data from broadcasts (self-enrichment)
            server_user_post.user_nickname = Some(k_broadcast_record.base64_encoded_nickname);
            server_user_post.user_profile_image = k_broadcast_record.base64_encoded_profile_image;
            server_user_post.followed_user = Some(is_followed);

            all_posts.push(server_user_post);
        }

        let response = PaginatedUsersResponse {
            posts: all_posts,
            pagination: broadcasts_result.pagination,
        };

        match serde_json::to_string(&response) {
            Ok(json) => Ok(json),
            Err(err) => {
                log_error!(
                    "Failed to serialize paginated users response with block status: {}",
                    err
                );
                Err(self.create_error_response(
                    "Internal server error during serialization",
                    "SERIALIZATION_ERROR",
                ))
            }
        }
    }

    /// GET /get-most-active-users with pagination
    /// Fetch users ranked by total content count (posts, replies, quotes) in k_contents
    /// within a specific time window
    pub async fn get_most_active_users_paginated(
        &self,
        limit: u32,
        requester_pubkey: &str,
        time_window: &str,
        before: Option<String>,
        after: Option<String>,
    ) -> Result<String, String> {
        let (Some(window), Some(cache)) = (window_millis(time_window), self.content_counts.get(time_window))
        else {
            return Err(self.create_error_response("Invalid time window parameter", "INVALID_PARAMETER"));
        };

        let db = self.db.clone();
        let counts = cache
            .get(RANKING_CACHE_FOR, "most active users", move |_| {
                Box::pin(async move {
                    let to_time_millis = now_millis();
                    let from_time_millis = to_time_millis.saturating_sub(window);
                    db.get_content_counts(from_time_millis, to_time_millis)
                        .await
                        .map(Arc::new)
                        .map_err(|e| e.to_string())
                })
            })
            .await;
        let Some(counts) = counts else {
            return Err(self.create_error_response(
                "Internal server error during database query",
                "DATABASE_ERROR",
            ));
        };

        let options = QueryOptions {
            limit: Some(limit as u64),
            before,
            after,
            sort_descending: true,
        };

        let result = match self
            .db
            .get_most_active_users(requester_pubkey, options, &counts)
            .await
        {
            Ok(result) => result,
            Err(err) => {
                log_error!("Database error while querying most active users: {}", err);
                return Err(self.create_error_response(
                    "Internal server error during database query",
                    "DATABASE_ERROR",
                ));
            }
        };

        let mut all_posts = Vec::new();

        for (k_broadcast_record, is_blocked, is_followed, content_count) in result.items {
            let mut server_user_post = ServerUserPost::from_k_broadcast_record_with_block_status(
                &k_broadcast_record,
                is_blocked,
            );

            server_user_post.user_nickname = Some(k_broadcast_record.base64_encoded_nickname);
            server_user_post.user_profile_image = k_broadcast_record.base64_encoded_profile_image;
            server_user_post.followed_user = Some(is_followed);
            server_user_post.contents_count = Some(content_count);

            all_posts.push(server_user_post);
        }

        let response = PaginatedUsersResponse {
            posts: all_posts,
            pagination: result.pagination,
        };

        match serde_json::to_string(&response) {
            Ok(json) => Ok(json),
            Err(err) => {
                log_error!("Failed to serialize most active users response: {}", err);
                Err(self.create_error_response(
                    "Internal server error during serialization",
                    "SERIALIZATION_ERROR",
                ))
            }
        }
    }

    /// GET /search-users with pagination
    /// Search users with optional filters for pubkey or nickname
    pub async fn search_users_paginated(
        &self,
        limit: u32,
        requester_pubkey: &str,
        before: Option<String>,
        after: Option<String>,
        searched_user_pubkey: Option<String>,
        searched_user_nickname: Option<String>,
    ) -> Result<String, String> {
        // A malformed requester key is the caller's mistake (400), not a database error (500).
        if let Err(e) = Self::validate_requester_pubkey(requester_pubkey) {
            return Err(self.create_error_response(&e, "INVALID_USER_KEY"));
        }
        // Validate searched_user_pubkey if provided
        if let Some(ref pubkey) = searched_user_pubkey {
            if pubkey.len() != 66 || !pubkey.chars().all(|c| c.is_ascii_hexdigit()) {
                return Err(self.create_error_response(
                    "Invalid searched user public key format. Must be 66 hex characters.",
                    "INVALID_USER_KEY",
                ));
            }
            if !pubkey.starts_with("02") && !pubkey.starts_with("03") {
                return Err(self.create_error_response(
                    "Invalid searched user public key prefix. Must start with 02 or 03.",
                    "INVALID_USER_KEY",
                ));
            }
        }

        let options = QueryOptions {
            limit: Some(limit as u64),
            before,
            after,
            sort_descending: true,
        };

        // Strip the 02/03 prefix from the searched pubkey to match both variants
        let searched_pubkey_without_prefix = searched_user_pubkey.map(|pk| pk[2..].to_string());

        let broadcasts_result = match self
            .db
            .search_users(
                requester_pubkey,
                options,
                searched_pubkey_without_prefix,
                searched_user_nickname,
            )
            .await
        {
            Ok(result) => result,
            Err(err) => {
                log_error!("Database error while searching users: {}", err);
                return Err(self.create_error_response(
                    "Internal server error during database query",
                    "DATABASE_ERROR",
                ));
            }
        };

        let mut all_posts = Vec::new();

        for (k_broadcast_record, is_blocked, is_followed) in broadcasts_result.items {
            let mut server_user_post = ServerUserPost::from_k_broadcast_record_with_block_status(
                &k_broadcast_record,
                is_blocked,
            );

            // Enrich with user profile data from broadcasts (self-enrichment)
            server_user_post.user_nickname = Some(k_broadcast_record.base64_encoded_nickname);
            server_user_post.user_profile_image = k_broadcast_record.base64_encoded_profile_image;
            server_user_post.followed_user = Some(is_followed);

            all_posts.push(server_user_post);
        }

        let response = PaginatedUsersResponse {
            posts: all_posts,
            pagination: broadcasts_result.pagination,
        };

        match serde_json::to_string(&response) {
            Ok(json) => Ok(json),
            Err(err) => {
                log_error!("Failed to serialize search users response: {}", err);
                Err(self.create_error_response(
                    "Internal server error during serialization",
                    "SERIALIZATION_ERROR",
                ))
            }
        }
    }

    /// GET /search?type=posts — full-text search over post/quote content (§5.6).
    /// Same enriched KPost shape and pagination envelope as the global feed.
    pub async fn search_posts_paginated(
        &self,
        requester_pubkey: &str,
        query_text: &str,
        limit: u32,
        before: Option<String>,
        after: Option<String>,
    ) -> Result<String, String> {
        if let Err(e) = Self::validate_requester_pubkey(requester_pubkey) {
            return Err(self.create_error_response(&e, "INVALID_USER_KEY"));
        }

        let options = QueryOptions {
            limit: Some(limit as u64),
            before,
            after,
            sort_descending: true,
        };

        let posts_result = match self.db.search_posts(requester_pubkey, query_text, options).await {
            Ok(result) => result,
            Err(err) => {
                log_error!("Database error while searching posts: {}", err);
                return Err(self.create_error_response(
                    "Internal server error during database query",
                    "DATABASE_ERROR",
                ));
            }
        };

        let all_posts: Vec<ServerPost> = posts_result
            .items
            .iter()
            .map(|post_record| {
                ServerPost::from_enriched_k_post_record_with_block_status(post_record, false)
            })
            .collect();

        let response = PaginatedPostsResponse {
            posts: all_posts,
            pagination: posts_result.pagination,
        };

        match serde_json::to_string(&response) {
            Ok(json) => Ok(json),
            Err(err) => {
                log_error!("Failed to serialize search posts response: {}", err);
                Err(self.create_error_response(
                    "Internal server error during serialization",
                    "SERIALIZATION_ERROR",
                ))
            }
        }
    }

    /// GET /search?type=users — search users by nickname/pubkey who have posted at least once
    /// (§5.6). `contentsCount` carries each user's post count. Same envelope as get-users.
    pub async fn search_users_posted_paginated(
        &self,
        requester_pubkey: &str,
        query_text: &str,
        limit: u32,
        before: Option<String>,
        after: Option<String>,
    ) -> Result<String, String> {
        if let Err(e) = Self::validate_requester_pubkey(requester_pubkey) {
            return Err(self.create_error_response(&e, "INVALID_USER_KEY"));
        }

        let options = QueryOptions {
            limit: Some(limit as u64),
            before,
            after,
            sort_descending: true,
        };

        let result = match self
            .db
            .search_users_posted(requester_pubkey, query_text, options)
            .await
        {
            Ok(result) => result,
            Err(err) => {
                log_error!("Database error while searching users: {}", err);
                return Err(self.create_error_response(
                    "Internal server error during database query",
                    "DATABASE_ERROR",
                ));
            }
        };

        let mut all_posts = Vec::new();
        for (k_broadcast_record, is_blocked, is_followed, post_count) in result.items {
            let mut server_user_post = ServerUserPost::from_k_broadcast_record_with_block_status(
                &k_broadcast_record,
                is_blocked,
            );
            server_user_post.user_nickname = Some(k_broadcast_record.base64_encoded_nickname);
            server_user_post.user_profile_image = k_broadcast_record.base64_encoded_profile_image;
            server_user_post.followed_user = Some(is_followed);
            server_user_post.contents_count = Some(post_count);
            all_posts.push(server_user_post);
        }

        let response = PaginatedUsersResponse {
            posts: all_posts,
            pagination: result.pagination,
        };

        match serde_json::to_string(&response) {
            Ok(json) => Ok(json),
            Err(err) => {
                log_error!("Failed to serialize search users response: {}", err);
                Err(self.create_error_response(
                    "Internal server error during serialization",
                    "SERIALIZATION_ERROR",
                ))
            }
        }
    }

    /// Shared requester-pubkey validation (66 hex chars, compressed 02/03 prefix).
    fn validate_requester_pubkey(requester_pubkey: &str) -> Result<(), String> {
        if requester_pubkey.len() != 66 {
            return Err("Invalid requester public key format. Must be 66 hex characters.".to_string());
        }
        if !requester_pubkey.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(
                "Invalid requester public key format. Must contain only hex characters.".to_string(),
            );
        }
        if !requester_pubkey.starts_with("02") && !requester_pubkey.starts_with("03") {
            return Err(
                "Invalid requester public key format. Compressed public key must start with 02 or 03."
                    .to_string(),
            );
        }
        Ok(())
    }

    /// GET /get-replies with pagination (Post Replies Mode)
    /// Fetch paginated replies for a specific post with cursor-based pagination and voting status
    pub async fn get_replies_paginated(
        &self,
        post_id: &str,
        requester_pubkey: &str,
        limit: u32,
        before: Option<String>,
        after: Option<String>,
    ) -> Result<String, String> {
        // Validate post ID format (64 hex characters for transaction hash)
        if post_id.len() != 64 {
            return Err(self.create_error_response(
                "Invalid post ID format. Must be 64 hex characters.",
                "INVALID_POST_ID",
            ));
        }

        if !post_id.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(self.create_error_response(
                "Invalid post ID format. Must contain only hex characters.",
                "INVALID_POST_ID",
            ));
        }

        // Validate requester public key format (66 hex characters for compressed public key)
        if requester_pubkey.len() != 66 {
            return Err(self.create_error_response(
                "Invalid requester public key format. Must be 66 hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        if !requester_pubkey.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(self.create_error_response(
                "Invalid requester public key format. Must contain only hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        // Validate compressed public key prefix (should start with 02 or 03)
        if !requester_pubkey.starts_with("02") && !requester_pubkey.starts_with("03") {
            return Err(self.create_error_response(
                "Invalid requester public key format. Compressed public key must start with 02 or 03.",
                "INVALID_USER_KEY",
            ));
        }

        let options = QueryOptions {
            limit: Some(limit as u64),
            before,
            after,
            sort_descending: true,
        };

        // Use the new k_contents table method with blocking awareness
        let replies_result = match self
            .db
            .get_replies_by_post_id(post_id, requester_pubkey, options)
            .await
        {
            Ok(result) => result,
            Err(err) => {
                log_error!(
                    "Database error while querying paginated replies with metadata for post {}: {}",
                    post_id,
                    err
                );
                return Err(self.create_error_response(
                    "Internal server error during database query",
                    "DATABASE_ERROR",
                ));
            }
        };

        // Convert enriched KReplyRecords to ServerReplies (blocked users already excluded)
        let all_replies: Vec<ServerReply> = replies_result
            .items
            .iter()
            .map(|reply_record| {
                ServerReply::from_enriched_k_reply_record_with_block_status(reply_record, false)
            })
            .collect();

        let response = PaginatedRepliesResponse {
            replies: all_replies,
            pagination: replies_result.pagination,
        };

        match serde_json::to_string(&response) {
            Ok(json) => Ok(json),
            Err(err) => {
                log_error!("Failed to serialize paginated replies response: {}", err);
                Err(self.create_error_response(
                    "Internal server error during serialization",
                    "SERIALIZATION_ERROR",
                ))
            }
        }
    }

    /// GET /get-replies with pagination (User Replies Mode)
    /// Fetch paginated replies made by a specific user with cursor-based pagination and voting status
    pub async fn get_user_replies_paginated(
        &self,
        user_public_key: &str,
        requester_pubkey: &str,
        limit: u32,
        before: Option<String>,
        after: Option<String>,
    ) -> Result<String, String> {
        // Validate user public key format (66 hex characters for compressed public key)
        if user_public_key.len() != 66 {
            return Err(self.create_error_response(
                "Invalid user public key format. Must be 66 hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        if !user_public_key.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(self.create_error_response(
                "Invalid user public key format. Must contain only hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        // Validate compressed public key prefix (should start with 02 or 03)
        if !user_public_key.starts_with("02") && !user_public_key.starts_with("03") {
            return Err(self.create_error_response(
                "Invalid user public key format. Compressed public key must start with 02 or 03.",
                "INVALID_USER_KEY",
            ));
        }

        // Validate requester public key format (66 hex characters for compressed public key)
        if requester_pubkey.len() != 66 {
            return Err(self.create_error_response(
                "Invalid requester public key format. Must be 66 hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        if !requester_pubkey.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(self.create_error_response(
                "Invalid requester public key format. Must contain only hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        // Validate compressed public key prefix (should start with 02 or 03)
        if !requester_pubkey.starts_with("02") && !requester_pubkey.starts_with("03") {
            return Err(self.create_error_response(
                "Invalid requester public key format. Compressed public key must start with 02 or 03.",
                "INVALID_USER_KEY",
            ));
        }

        let options = QueryOptions {
            limit: Some(limit as u64),
            before,
            after,
            sort_descending: true,
        };

        // Use the new k_contents table method with blocking awareness
        let replies_result = match self
            .db
            .get_replies_by_user(user_public_key, requester_pubkey, options)
            .await
        {
            Ok(result) => result,
            Err(err) => {
                log_error!(
                    "Database error while querying paginated user replies with metadata for user {}: {}",
                    user_public_key,
                    err
                );
                return Err(self.create_error_response(
                    "Internal server error during database query",
                    "DATABASE_ERROR",
                ));
            }
        };

        // Convert enriched KReplyRecords to ServerReplies (blocked users already excluded)
        let all_replies: Vec<ServerReply> = replies_result
            .items
            .iter()
            .map(|reply_record| {
                ServerReply::from_enriched_k_reply_record_with_block_status(reply_record, false)
            })
            .collect();

        let response = PaginatedRepliesResponse {
            replies: all_replies,
            pagination: replies_result.pagination,
        };

        match serde_json::to_string(&response) {
            Ok(json) => Ok(json),
            Err(err) => {
                log_error!(
                    "Failed to serialize paginated user replies response: {}",
                    err
                );
                Err(self.create_error_response(
                    "Internal server error during serialization",
                    "SERIALIZATION_ERROR",
                ))
            }
        }
    }

    /// GET /get-mentions with pagination
    /// Fetch paginated posts and replies where a specific user has been mentioned with voting status
    pub async fn get_mentions_paginated(
        &self,
        user_public_key: &str,
        requester_pubkey: &str,
        limit: u32,
        before: Option<String>,
        after: Option<String>,
    ) -> Result<String, String> {
        // Validate user public key format (66 hex characters for compressed public key)
        if user_public_key.len() != 66 {
            return Err(self.create_error_response(
                "Invalid user public key format. Must be 66 hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        if !user_public_key.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(self.create_error_response(
                "Invalid user public key format. Must contain only hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        // Validate compressed public key prefix (should start with 02 or 03)
        if !user_public_key.starts_with("02") && !user_public_key.starts_with("03") {
            return Err(self.create_error_response(
                "Invalid user public key format. Compressed public key must start with 02 or 03.",
                "INVALID_USER_KEY",
            ));
        }

        // Validate requester public key format (66 hex characters for compressed public key)
        if requester_pubkey.len() != 66 {
            return Err(self.create_error_response(
                "Invalid requester public key format. Must be 66 hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        if !requester_pubkey.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(self.create_error_response(
                "Invalid requester public key format. Must contain only hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        // Validate compressed public key prefix (should start with 02 or 03)
        if !requester_pubkey.starts_with("02") && !requester_pubkey.starts_with("03") {
            return Err(self.create_error_response(
                "Invalid requester public key format. Compressed public key must start with 02 or 03.",
                "INVALID_USER_KEY",
            ));
        }

        // Fetch limit + 1 to check if there are more results
        let fetch_limit = limit + 1;
        let options = QueryOptions {
            limit: Some(fetch_limit as u64),
            before,
            after,
            sort_descending: true,
        };

        // Use the new k_contents table method with blocking awareness
        let mentions_result = match self
            .db
            .get_contents_mentioning_user(user_public_key, requester_pubkey, options)
            .await
        {
            Ok(result) => result,
            Err(err) => {
                log_error!("Error getting mentions with metadata for user: {}", err);
                return Err(self.create_error_response(
                    "Internal server error during database query",
                    "DATABASE_ERROR",
                ));
            }
        };

        // Convert enriched ContentRecords (posts and replies) to ServerPosts (blocked users already excluded)
        let all_mentions: Vec<ServerPost> = mentions_result
            .items
            .iter()
            .map(|content_record| match content_record {
                ContentRecord::Post(post_record) => {
                    ServerPost::from_enriched_k_post_record_with_block_status(post_record, false)
                }
                ContentRecord::Reply(reply_record) => {
                    ServerReply::from_enriched_k_reply_record_with_block_status(reply_record, false)
                }
                ContentRecord::Vote(_vote_record) => {
                    // For get-mentions, votes are returned as ServerReply (same structure as ServerPost)
                    // but with minimal content since votes don't have message content
                    ServerPost {
                        id: _vote_record.transaction_id.clone(),
                        user_public_key: _vote_record.sender_pubkey.clone(),
                        post_content: String::new(), // Votes don't have content in mentions
                        signature: _vote_record.sender_signature.clone(),
                        timestamp: _vote_record.block_time,
                        replies_count: 0,
                        quotes_count: 0,
                        up_votes_count: 0,
                        down_votes_count: 0,
                        reposts_count: 0,
                        parent_post_id: Some(_vote_record.post_id.clone()),
                        mentioned_pubkeys: Vec::new(),
                        is_upvoted: None,
                        is_downvoted: None,
                        user_nickname: _vote_record.user_nickname.clone(),
                        user_profile_image: _vote_record.user_profile_image.clone(),
                        blocked_user: Some(false),
                        content_type: Some("vote".to_string()),
                        is_quote: false,
                        quote: None,
                        edited_at: None,
                        tips_count: 0,
                        poll: None,
                    }
                }
            })
            .collect();

        let pagination = mentions_result.pagination;

        let response = PaginatedPostsResponse {
            posts: all_mentions,
            pagination,
        };

        match serde_json::to_string(&response) {
            Ok(json) => Ok(json),
            Err(err) => {
                log_error!("Failed to serialize paginated mentions response: {}", err);
                Err(self.create_error_response(
                    "Internal server error during serialization",
                    "SERIALIZATION_ERROR",
                ))
            }
        }
    }

    /// GET /get-notifications?requesterPubkey={requesterPubkey}&limit={limit}&before={before}&after={after}
    /// Fetch notifications for a user based on mentions in k_mentions table with detailed content information
    pub async fn get_notifications_paginated(
        &self,
        requester_pubkey: &str,
        limit: u32,
        before: Option<String>,
        after: Option<String>,
    ) -> Result<String, String> {
        // Validate requester public key format (66 hex characters for compressed public key)
        if requester_pubkey.len() != 66 {
            return Err(self.create_error_response(
                "Invalid requester public key format. Must be 66 hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        if !requester_pubkey.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(self.create_error_response(
                "Invalid requester public key format. Must contain only hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        // Validate compressed public key prefix (should start with 02 or 03)
        if !requester_pubkey.starts_with("02") && !requester_pubkey.starts_with("03") {
            return Err(self.create_error_response(
                "Invalid requester public key format. Compressed public key must start with 02 or 03.",
                "INVALID_USER_KEY",
            ));
        }

        // Fetch limit + 1 to check if there are more results
        let fetch_limit = limit + 1;
        let options = QueryOptions {
            limit: Some(fetch_limit as u64),
            before,
            after,
            sort_descending: true,
        };

        // Use the new k_contents table method to get notifications with content details
        let notifications_result = match self.db.get_notifications(requester_pubkey, options).await
        {
            Ok(result) => result,
            Err(err) => {
                log_error!("Error getting notifications for user: {}", err);
                return Err(self.create_error_response(
                    "Internal server error during database query",
                    "DATABASE_ERROR",
                ));
            }
        };

        // Convert NotificationContentRecords to NotificationPost with correct mention cursors
        let all_notifications: Vec<NotificationPost> = notifications_result
            .items
            .iter()
            .map(|notification_record| match &notification_record.content {
                ContentRecord::Post(post_record) => {
                    NotificationPost::from_k_post_record_with_mention_cursor(
                        &post_record,
                        notification_record.mention_id,
                        notification_record.mention_block_time,
                    )
                }
                ContentRecord::Reply(reply_record) => {
                    let mut post = NotificationPost::from_k_reply_record_with_mention_cursor(
                        &reply_record,
                        notification_record.mention_id,
                        notification_record.mention_block_time,
                    );
                    // @mention inside a comment (mentioned pubkey != parent author): surface as a
                    // "mention" pointing at the comment itself; the parent author's row keeps
                    // contentType "reply" so they are never double-notified.
                    if notification_record.is_reply_mention {
                        post.content_type = "mention".to_string();
                        post.content_id = Some(reply_record.transaction_id.clone());
                    }
                    post
                }
                ContentRecord::Vote(vote_record) => {
                    // For votes, we now have enriched vote record with all necessary data
                    let mut post = NotificationPost::from_k_vote_record_with_mention_cursor(
                        &vote_record,
                        notification_record.mention_id,
                        notification_record.mention_block_time,
                        vote_record.voted_content.clone().unwrap_or_default(),
                        vote_record.user_nickname.clone(),
                        vote_record.user_profile_image.clone(),
                    );
                    // A tip (§5.11): same shape, contentId = the tipped content, plus the amount.
                    if let Some(amount) = notification_record.tip_amount_sompi {
                        post.content_type = "tip".to_string();
                        post.vote_type = None;
                        post.tip_amount_sompi = Some(amount);
                    }
                    // A follow: "<name> followed you", no post.
                    if notification_record.is_follow {
                        post = post.into_follow();
                    }
                    post
                }
            })
            .collect();

        let pagination = notifications_result.pagination;

        let response = PaginatedNotificationsResponse {
            notifications: all_notifications,
            pagination,
        };

        match serde_json::to_string(&response) {
            Ok(json) => Ok(json),
            Err(err) => {
                log_error!(
                    "Failed to serialize paginated notifications response: {}",
                    err
                );
                Err(self.create_error_response(
                    "Internal server error during serialization",
                    "SERIALIZATION_ERROR",
                ))
            }
        }
    }

    /// Shared validation for the by-id read endpoints: a 64-hex content id and a
    /// 66-hex compressed requester pubkey (02/03 prefix).
    fn validate_content_request(
        &self,
        content_id: &str,
        requester_pubkey: &str,
    ) -> Result<(), String> {
        if content_id.len() != 64 || !content_id.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(self.create_error_response(
                "Invalid content ID format. Must be 64 hex characters.",
                "INVALID_POST_ID",
            ));
        }
        if requester_pubkey.len() != 66
            || !requester_pubkey.chars().all(|c| c.is_ascii_hexdigit())
            || !(requester_pubkey.starts_with("02") || requester_pubkey.starts_with("03"))
        {
            return Err(self.create_error_response(
                "Invalid requester public key format. Must be 66 hex characters starting with 02 or 03.",
                "INVALID_USER_KEY",
            ));
        }
        Ok(())
    }

    /// Turns any content row into the feed's ServerPost shape. A post keeps a
    /// null parent, a reply carries the id of what it replies to (the link the
    /// thread walk follows), and a vote is rendered the same way get-post-details
    /// renders it.
    fn content_to_server_post(record: ContentRecord, is_blocked: bool) -> ServerPost {
        match record {
            ContentRecord::Post(r) => {
                ServerPost::from_enriched_k_post_record_with_block_status(&r, is_blocked)
            }
            ContentRecord::Reply(r) => {
                ServerReply::from_enriched_k_reply_record_with_block_status(&r, is_blocked)
            }
            ContentRecord::Vote(v) => ServerPost {
                id: v.transaction_id.clone(),
                user_public_key: v.sender_pubkey.clone(),
                post_content: String::new(),
                signature: v.sender_signature.clone(),
                timestamp: v.block_time,
                replies_count: 0,
                quotes_count: 0,
                up_votes_count: 0,
                down_votes_count: 0,
                reposts_count: 0,
                parent_post_id: Some(v.post_id.clone()),
                mentioned_pubkeys: Vec::new(),
                is_upvoted: None,
                is_downvoted: None,
                user_nickname: v.user_nickname.clone(),
                user_profile_image: v.user_profile_image.clone(),
                blocked_user: Some(is_blocked),
                content_type: Some("vote".to_string()),
                is_quote: false,
                quote: None,
                edited_at: None,
                tips_count: 0,
                poll: None,
            },
        }
    }

    /// GET /get-thread?id={postId}&requesterPubkey={requesterPubkey}
    /// The requested post plus its chain of parents, walked server-side one
    /// level at a time via parentPostId. Ancestors come back ROOT FIRST and
    /// exclude the requested post. The chain is capped at 25; a longer chain is
    /// truncated from the root end, keeping the 25 parents nearest the post.
    pub async fn get_thread(
        &self,
        content_id: &str,
        requester_pubkey: &str,
    ) -> Result<String, String> {
        self.validate_content_request(content_id, requester_pubkey)?;

        // Only the 25 nearest parents are returned, so the walk stops there: each step is a
        // full post lookup, and walking further only to drop the rest cost up to 200 of them.
        const MAX_ANCESTORS: usize = 25;

        let post = match self.db.get_content_by_id(content_id, requester_pubkey).await {
            Ok(Some((record, is_blocked))) => Self::content_to_server_post(record, is_blocked),
            Ok(None) => return Err(self.create_error_response("Content not found", "NOT_FOUND")),
            Err(err) => {
                log_error!("Database error while querying content by ID {}: {}", content_id, err);
                return Err(self.create_error_response("Internal server error", "DATABASE_ERROR"));
            }
        };

        let db = &self.db;
        let mut ancestors = walk_ancestors(&post, MAX_ANCESTORS, |parent_id| async move {
            match db.get_content_by_id(&parent_id, requester_pubkey).await {
                Ok(Some((record, is_blocked))) => Some(Self::content_to_server_post(record, is_blocked)),
                // A parent that is not indexed ends the chain honestly.
                Ok(None) => None,
                Err(err) => {
                    log_error!("Database error while walking thread parent {}: {}", parent_id, err);
                    None
                }
            }
        })
        .await;

        // Present the parents root first.
        ancestors.reverse();

        let response = GetThreadResponse { ancestors, post };
        serde_json::to_string(&response).map_err(|err| {
            log_error!("Failed to serialize thread response: {}", err);
            self.create_error_response(
                "Internal server error during serialization",
                "SERIALIZATION_ERROR",
            )
        })
    }

    /// GET /get-post-details?id={postId}&requesterPubkey={requesterPubkey}
    /// Fetch details for a specific post or reply by its ID with voting information for the requesting user

    /// GET /get-post-details?id={postId}&requesterPubkey={requesterPubkey}
    /// Fetch details for a specific post or reply by its ID with voting information and blocking status for the requesting user
    pub async fn get_post_details(
        &self,
        content_id: &str,
        requester_pubkey: &str,
    ) -> Result<String, String> {
        // Validate content ID format (64 hex characters for transaction hash)
        if content_id.len() != 64 {
            return Err(self.create_error_response(
                "Invalid content ID format. Must be 64 hex characters.",
                "INVALID_POST_ID",
            ));
        }

        if !content_id.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(self.create_error_response(
                "Invalid content ID format. Must contain only hex characters.",
                "INVALID_POST_ID",
            ));
        }

        // Validate requester public key format (66 hex characters for compressed public key)
        if requester_pubkey.len() != 66 {
            return Err(self.create_error_response(
                "Invalid requester public key format. Must be 66 hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        if !requester_pubkey.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(self.create_error_response(
                "Invalid requester public key format. Must contain only hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        // Validate compressed public key prefix (should start with 02 or 03)
        if !requester_pubkey.starts_with("02") && !requester_pubkey.starts_with("03") {
            return Err(self.create_error_response(
                "Invalid requester public key format. Compressed public key must start with 02 or 03.",
                "INVALID_USER_KEY",
            ));
        }

        // Use the new k_contents table function to get content with metadata and block status
        match self
            .db
            .get_content_by_id(content_id, requester_pubkey)
            .await
        {
            Ok(Some((content_record, is_blocked))) => {
                let response = match content_record {
                    ContentRecord::Post(k_post_record) => {
                        let server_post = ServerPost::from_enriched_k_post_record_with_block_status(
                            &k_post_record,
                            is_blocked,
                        );
                        PostDetailsResponse { post: server_post }
                    }
                    ContentRecord::Reply(k_reply_record) => {
                        let server_reply =
                            ServerReply::from_enriched_k_reply_record_with_block_status(
                                &k_reply_record,
                                is_blocked,
                            );
                        PostDetailsResponse { post: server_reply }
                    }
                    ContentRecord::Vote(k_vote_record) => {
                        // For get-post-details, votes are returned as ServerPost with vote-specific info
                        let server_vote = ServerPost {
                            id: k_vote_record.transaction_id.clone(),
                            user_public_key: k_vote_record.sender_pubkey.clone(),
                            post_content: String::new(), // Votes don't have content
                            signature: k_vote_record.sender_signature.clone(),
                            timestamp: k_vote_record.block_time,
                            replies_count: 0,
                            quotes_count: 0,
                            up_votes_count: 0,
                            down_votes_count: 0,
                            reposts_count: 0,
                            parent_post_id: Some(k_vote_record.post_id.clone()),
                            mentioned_pubkeys: Vec::new(),
                            is_upvoted: None,
                            is_downvoted: None,
                            user_nickname: k_vote_record.user_nickname.clone(),
                            user_profile_image: k_vote_record.user_profile_image.clone(),
                            blocked_user: Some(is_blocked),
                            content_type: Some("vote".to_string()),
                            is_quote: false,
                            quote: None,
                            edited_at: None,
                            tips_count: 0,
                            poll: None,
                        };
                        PostDetailsResponse { post: server_vote }
                    }
                };

                match serde_json::to_string(&response) {
                    Ok(json) => Ok(json),
                    Err(err) => {
                        log_error!("Failed to serialize content details response: {}", err);
                        Err(self.create_error_response(
                            "Internal server error during serialization",
                            "SERIALIZATION_ERROR",
                        ))
                    }
                }
            }
            Ok(None) => {
                // Content not found
                Err(self.create_error_response("Content not found", "NOT_FOUND"))
            }
            Err(err) => {
                log_error!(
                    "Database error while querying content by ID {}: {}",
                    content_id,
                    err
                );
                Err(self.create_error_response(
                    "Internal server error during database query",
                    "DATABASE_ERROR",
                ))
            }
        }
    }

    /// GET /get-user-details with user parameter
    /// Fetch user details from k_broadcast table for a specific user public key
    pub async fn get_user_details(
        &self,
        user_public_key: &str,
        requester_pubkey: &str,
    ) -> Result<String, String> {
        // Validate user public key format (66 hex characters for compressed public key)
        if user_public_key.len() != 66 {
            return Err(self.create_error_response(
                "Invalid user public key format. Must be 66 hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        if !user_public_key.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(self.create_error_response(
                "Invalid user public key format. Must contain only hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        // Validate compressed public key prefix (should start with 02 or 03)
        if !user_public_key.starts_with("02") && !user_public_key.starts_with("03") {
            return Err(self.create_error_response(
                "Invalid user public key format. Compressed public key must start with 02 or 03.",
                "INVALID_USER_KEY",
            ));
        }

        // Validate requester public key format (66 hex characters for compressed public key)
        if requester_pubkey.len() != 66 {
            return Err(self.create_error_response(
                "Invalid requester public key format. Must be 66 hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        if !requester_pubkey.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(self.create_error_response(
                "Invalid requester public key format. Must contain only hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        // Validate compressed public key prefix (should start with 02 or 03)
        if !requester_pubkey.starts_with("02") && !requester_pubkey.starts_with("03") {
            return Err(self.create_error_response(
                "Invalid requester public key format. Compressed public key must start with 02 or 03.",
                "INVALID_USER_KEY",
            ));
        }

        // Get the user's broadcast record from k_broadcast table with block/follow status
        let broadcast_result = match self
            .db
            .get_user_details(user_public_key, requester_pubkey)
            .await
        {
            Ok(result) => result,
            Err(err) => {
                log_error!(
                    "Database error while querying user details for user {}: {}",
                    user_public_key,
                    err
                );
                return Err(self.create_error_response(
                    "Internal server error during database query",
                    "DATABASE_ERROR",
                ));
            }
        };

        // Handle user data (even if no broadcast exists)
        let server_user_post = match broadcast_result {
            Some((record, blocked, followed, followers_count, following_count, blocked_count)) => {
                // Check if this is a dummy record (no real broadcast data)
                if record.id == 0 && record.transaction_id.is_empty() {
                    // User has no broadcast data - create minimal response with empty fields
                    ServerUserPost {
                        id: String::new(),
                        user_public_key: user_public_key.to_string(),
                        post_content: String::new(),
                        signature: String::new(),
                        timestamp: 0,
                        user_nickname: None,
                        user_profile_image: None,
                        blocked_user: Some(blocked), // Use the actual blocking status from database
                        followed_user: Some(followed), // Use the actual following status from database
                        followers_count: Some(followers_count),
                        following_count: Some(following_count),
                        blocked_count: Some(blocked_count),
                        contents_count: None,
                    }
                } else {
                    // User has real broadcast data
                    let mut user_post =
                        ServerUserPost::from_k_broadcast_record_with_block_and_follow_status(
                            &record, blocked, followed,
                        );
                    user_post.user_nickname = Some(record.base64_encoded_nickname);
                    user_post.user_profile_image = record.base64_encoded_profile_image;
                    user_post.followers_count = Some(followers_count);
                    user_post.following_count = Some(following_count);
                    user_post.blocked_count = Some(blocked_count);
                    user_post
                }
            }
            None => {
                // This case should no longer happen with our new implementation
                ServerUserPost {
                    id: String::new(),
                    user_public_key: user_public_key.to_string(),
                    post_content: String::new(),
                    signature: String::new(),
                    timestamp: 0,
                    user_nickname: None,
                    user_profile_image: None,
                    blocked_user: Some(false),
                    followed_user: Some(false),
                    followers_count: Some(0),
                    following_count: Some(0),
                    blocked_count: Some(0),
                    contents_count: None,
                }
            }
        };

        match serde_json::to_string(&server_user_post) {
            Ok(json) => Ok(json),
            Err(err) => {
                log_error!("Failed to serialize user details response: {}", err);
                Err(self.create_error_response(
                    "Internal server error during serialization",
                    "SERIALIZATION_ERROR",
                ))
            }
        }
    }

    /// GET /get-blocked-users with pagination
    /// Fetch paginated list of users blocked by the requester
    pub async fn get_blocked_users_paginated(
        &self,
        requester_pubkey: &str,
        limit: u32,
        before: Option<String>,
        after: Option<String>,
    ) -> Result<String, String> {
        // Validate requester public key format (66 hex characters for compressed public key)
        if requester_pubkey.len() != 66 {
            return Err(self.create_error_response(
                "Invalid requester public key format. Must be 66 hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        if !requester_pubkey.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(self.create_error_response(
                "Invalid requester public key format. Must contain only hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        // Validate compressed public key prefix (should start with 02 or 03)
        if !requester_pubkey.starts_with("02") && !requester_pubkey.starts_with("03") {
            return Err(self.create_error_response(
                "Invalid requester public key format. Compressed public key must start with 02 or 03.",
                "INVALID_USER_KEY",
            ));
        }

        let options = QueryOptions {
            limit: Some(limit as u64),
            before,
            after,
            sort_descending: true,
        };

        let broadcasts_result = match self
            .db
            .get_blocked_users_by_requester(requester_pubkey, options)
            .await
        {
            Ok(result) => result,
            Err(err) => {
                log_error!(
                    "Database error while querying blocked users for requester {}: {}",
                    requester_pubkey,
                    err
                );
                return Err(self.create_error_response(
                    "Internal server error during database query",
                    "DATABASE_ERROR",
                ));
            }
        };

        let mut all_posts = Vec::new();

        for k_broadcast_record in broadcasts_result.items {
            let mut server_user_post = ServerUserPost::from_k_broadcast_record(&k_broadcast_record);

            // Enrich with user profile data from broadcasts (self-enrichment)
            server_user_post.user_nickname = Some(k_broadcast_record.base64_encoded_nickname);
            server_user_post.user_profile_image = k_broadcast_record.base64_encoded_profile_image;

            // Since these are blocked users, set blocked_user to true
            server_user_post.blocked_user = Some(true);

            // Remove post content for blocked users
            server_user_post.post_content = String::new();

            all_posts.push(server_user_post);
        }

        let response = PaginatedUsersResponse {
            posts: all_posts,
            pagination: broadcasts_result.pagination,
        };

        match serde_json::to_string(&response) {
            Ok(json) => Ok(json),
            Err(err) => {
                log_error!(
                    "Failed to serialize paginated blocked users response: {}",
                    err
                );
                Err(self.create_error_response(
                    "Internal server error during serialization",
                    "SERIALIZATION_ERROR",
                ))
            }
        }
    }

    pub async fn get_followed_users_paginated(
        &self,
        requester_pubkey: &str,
        limit: u32,
        before: Option<String>,
        after: Option<String>,
    ) -> Result<String, String> {
        // Validate requester public key format (66 hex characters for compressed public key)
        if requester_pubkey.len() != 66 {
            return Err(self.create_error_response(
                "Invalid requester public key format. Must be 66 hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        if !requester_pubkey.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(self.create_error_response(
                "Invalid requester public key format. Must contain only hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        // Validate compressed public key prefix (should start with 02 or 03)
        if !requester_pubkey.starts_with("02") && !requester_pubkey.starts_with("03") {
            return Err(self.create_error_response(
                "Invalid requester public key format. Compressed public key must start with 02 or 03.",
                "INVALID_USER_KEY",
            ));
        }

        let options = QueryOptions {
            limit: Some(limit as u64),
            before,
            after,
            sort_descending: true,
        };

        let broadcasts_result = match self
            .db
            .get_followed_users_by_requester(requester_pubkey, options)
            .await
        {
            Ok(result) => result,
            Err(err) => {
                log_error!(
                    "Database error while querying followed users for requester {}: {}",
                    requester_pubkey,
                    err
                );
                return Err(self.create_error_response(
                    "Internal server error during database query",
                    "DATABASE_ERROR",
                ));
            }
        };

        let mut all_posts = Vec::new();

        for k_broadcast_record in broadcasts_result.items {
            let mut server_user_post = ServerUserPost::from_k_broadcast_record(&k_broadcast_record);

            // Enrich with user profile data from broadcasts (self-enrichment)
            server_user_post.user_nickname = Some(k_broadcast_record.base64_encoded_nickname);
            server_user_post.user_profile_image = k_broadcast_record.base64_encoded_profile_image;

            // Since these are followed users, set followed_user to true
            server_user_post.followed_user = Some(true);

            // Remove post content for followed users
            server_user_post.post_content = String::new();

            all_posts.push(server_user_post);
        }

        let response = PaginatedUsersResponse {
            posts: all_posts,
            pagination: broadcasts_result.pagination,
        };

        match serde_json::to_string(&response) {
            Ok(json) => Ok(json),
            Err(err) => {
                log_error!(
                    "Failed to serialize paginated followed users response: {}",
                    err
                );
                Err(self.create_error_response(
                    "Internal server error during serialization",
                    "SERIALIZATION_ERROR",
                ))
            }
        }
    }

    pub async fn get_users_following_paginated(
        &self,
        requester_pubkey: &str,
        user_pubkey: &str,
        limit: u32,
        before: Option<String>,
        after: Option<String>,
    ) -> Result<String, String> {
        // Validate requester public key format (66 hex characters for compressed public key)
        if requester_pubkey.len() != 66 {
            return Err(self.create_error_response(
                "Invalid requester public key format. Must be 66 hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        if !requester_pubkey.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(self.create_error_response(
                "Invalid requester public key format. Must contain only hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        // Validate compressed public key prefix (should start with 02 or 03)
        if !requester_pubkey.starts_with("02") && !requester_pubkey.starts_with("03") {
            return Err(self.create_error_response(
                "Invalid requester public key format. Compressed public key must start with 02 or 03.",
                "INVALID_USER_KEY",
            ));
        }

        // Validate user public key format (66 hex characters for compressed public key)
        if user_pubkey.len() != 66 {
            return Err(self.create_error_response(
                "Invalid user public key format. Must be 66 hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        if !user_pubkey.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(self.create_error_response(
                "Invalid user public key format. Must contain only hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        // Validate compressed public key prefix (should start with 02 or 03)
        if !user_pubkey.starts_with("02") && !user_pubkey.starts_with("03") {
            return Err(self.create_error_response(
                "Invalid user public key format. Compressed public key must start with 02 or 03.",
                "INVALID_USER_KEY",
            ));
        }

        let options = QueryOptions {
            limit: Some(limit as u64),
            before,
            after,
            sort_descending: true,
        };

        let broadcasts_result = match self
            .db
            .get_users_following(requester_pubkey, user_pubkey, options)
            .await
        {
            Ok(result) => result,
            Err(err) => {
                log_error!(
                    "Database error while querying users following for user {}: {}",
                    user_pubkey,
                    err
                );
                return Err(self.create_error_response(
                    "Internal server error during database query",
                    "DATABASE_ERROR",
                ));
            }
        };

        let mut all_posts = Vec::new();

        for (k_broadcast_record, is_followed_by_requester) in broadcasts_result.items {
            let mut server_user_post = ServerUserPost::from_k_broadcast_record(&k_broadcast_record);

            // Enrich with user profile data from broadcasts (self-enrichment)
            server_user_post.user_nickname = Some(k_broadcast_record.base64_encoded_nickname);
            server_user_post.user_profile_image = k_broadcast_record.base64_encoded_profile_image;

            // Set followed_user based on whether requester follows this user
            server_user_post.followed_user = Some(is_followed_by_requester);

            // Remove post content
            server_user_post.post_content = String::new();

            all_posts.push(server_user_post);
        }

        let response = PaginatedUsersResponse {
            posts: all_posts,
            pagination: broadcasts_result.pagination,
        };

        match serde_json::to_string(&response) {
            Ok(json) => Ok(json),
            Err(err) => {
                log_error!(
                    "Failed to serialize paginated users following response: {}",
                    err
                );
                Err(self.create_error_response(
                    "Internal server error during serialization",
                    "SERIALIZATION_ERROR",
                ))
            }
        }
    }

    pub async fn get_users_followers_paginated(
        &self,
        requester_pubkey: &str,
        user_pubkey: &str,
        limit: u32,
        before: Option<String>,
        after: Option<String>,
    ) -> Result<String, String> {
        // Validate requester public key format (66 hex characters for compressed public key)
        if requester_pubkey.len() != 66 {
            return Err(self.create_error_response(
                "Invalid requester public key format. Must be 66 hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        if !requester_pubkey.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(self.create_error_response(
                "Invalid requester public key format. Must contain only hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        // Validate compressed public key prefix (should start with 02 or 03)
        if !requester_pubkey.starts_with("02") && !requester_pubkey.starts_with("03") {
            return Err(self.create_error_response(
                "Invalid requester public key format. Compressed public key must start with 02 or 03.",
                "INVALID_USER_KEY",
            ));
        }

        // Validate user public key format (66 hex characters for compressed public key)
        if user_pubkey.len() != 66 {
            return Err(self.create_error_response(
                "Invalid user public key format. Must be 66 hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        if !user_pubkey.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(self.create_error_response(
                "Invalid user public key format. Must contain only hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        // Validate compressed public key prefix (should start with 02 or 03)
        if !user_pubkey.starts_with("02") && !user_pubkey.starts_with("03") {
            return Err(self.create_error_response(
                "Invalid user public key format. Compressed public key must start with 02 or 03.",
                "INVALID_USER_KEY",
            ));
        }

        let options = QueryOptions {
            limit: Some(limit as u64),
            before,
            after,
            sort_descending: true,
        };

        let broadcasts_result = match self
            .db
            .get_users_followers(requester_pubkey, user_pubkey, options)
            .await
        {
            Ok(result) => result,
            Err(err) => {
                log_error!(
                    "Database error while querying users followers for user {}: {}",
                    user_pubkey,
                    err
                );
                return Err(self.create_error_response(
                    "Internal server error during database query",
                    "DATABASE_ERROR",
                ));
            }
        };

        let mut all_posts = Vec::new();

        for (k_broadcast_record, is_followed_by_requester) in broadcasts_result.items {
            let mut server_user_post = ServerUserPost::from_k_broadcast_record(&k_broadcast_record);

            // Enrich with user profile data from broadcasts (self-enrichment)
            server_user_post.user_nickname = Some(k_broadcast_record.base64_encoded_nickname);
            server_user_post.user_profile_image = k_broadcast_record.base64_encoded_profile_image;

            // Set followed_user based on whether requester follows this user
            server_user_post.followed_user = Some(is_followed_by_requester);

            // Remove post content
            server_user_post.post_content = String::new();

            all_posts.push(server_user_post);
        }

        let response = PaginatedUsersResponse {
            posts: all_posts,
            pagination: broadcasts_result.pagination,
        };

        match serde_json::to_string(&response) {
            Ok(json) => Ok(json),
            Err(err) => {
                log_error!(
                    "Failed to serialize paginated users followers response: {}",
                    err
                );
                Err(self.create_error_response(
                    "Internal server error during serialization",
                    "SERIALIZATION_ERROR",
                ))
            }
        }
    }

    /// GET /get-notifications-amount
    /// Get count of notifications for a specific user, optionally with cursor
    pub async fn get_notification_count(
        &self,
        requester_pubkey: &str,
        after: Option<String>,
    ) -> Result<String, String> {
        // Validate requester public key format (66 hex characters for compressed public key)
        if requester_pubkey.len() != 66 {
            return Err(self.create_error_response(
                "Invalid requester public key format. Must be 66 hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        if !requester_pubkey.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(self.create_error_response(
                "Invalid requester public key format. Must contain only hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        // Validate compressed public key prefix (should start with 02 or 03)
        if !requester_pubkey.starts_with("02") && !requester_pubkey.starts_with("03") {
            return Err(self.create_error_response(
                "Invalid requester public key format. Compressed public key must start with 02 or 03.",
                "INVALID_USER_KEY",
            ));
        }

        // Get notification count from database
        match self
            .db
            .get_notification_count(requester_pubkey, after)
            .await
        {
            Ok(count) => {
                let response = serde_json::json!({
                    "count": count
                });
                match serde_json::to_string(&response) {
                    Ok(json_response) => Ok(json_response),
                    Err(err) => {
                        log_error!("Failed to serialize notification count response: {}", err);
                        Err(self.create_error_response(
                            "Internal server error during serialization",
                            "SERIALIZATION_ERROR",
                        ))
                    }
                }
            }
            Err(err) => {
                log_error!(
                    "Database error while getting notification count for user {}: {}",
                    requester_pubkey,
                    err
                );
                Err(self.create_error_response(
                    "Internal server error during database query",
                    "DATABASE_ERROR",
                ))
            }
        }
    }

    pub async fn get_users_count(&self) -> Result<String, String> {
        // Get users count from database
        match self.db.get_users_count().await {
            Ok(count) => {
                let response = serde_json::json!({
                    "count": count
                });
                match serde_json::to_string(&response) {
                    Ok(json_response) => Ok(json_response),
                    Err(err) => {
                        log_error!("Failed to serialize users count response: {}", err);
                        Err(self.create_error_response(
                            "Internal server error during serialization",
                            "SERIALIZATION_ERROR",
                        ))
                    }
                }
            }
            Err(err) => {
                log_error!("Database error while getting users count: {}", err);
                Err(self.create_error_response(
                    "Internal server error during database query",
                    "DATABASE_ERROR",
                ))
            }
        }
    }

    /// GET /get-hashtag-content with pagination
    /// Fetch paginated content (posts, replies, quotes) containing a specific hashtag
    pub async fn get_hashtag_content_paginated(
        &self,
        hashtag: &str,
        requester_pubkey: &str,
        limit: u32,
        before: Option<String>,
        after: Option<String>,
    ) -> Result<String, String> {
        // Validate requester public key format (66 hex characters for compressed public key)
        if requester_pubkey.len() != 66 {
            return Err(self.create_error_response(
                "Invalid requester public key format. Must be 66 hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        if !requester_pubkey.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(self.create_error_response(
                "Invalid requester public key format. Must contain only hex characters.",
                "INVALID_USER_KEY",
            ));
        }

        // Validate compressed public key prefix (should start with 02 or 03)
        if !requester_pubkey.starts_with("02") && !requester_pubkey.starts_with("03") {
            return Err(self.create_error_response(
                "Invalid requester public key format. Compressed public key must start with 02 or 03.",
                "INVALID_USER_KEY",
            ));
        }

        let options = QueryOptions {
            limit: Some(limit as u64),
            before,
            after,
            sort_descending: true,
        };

        // Get content with this hashtag
        let content_result = match self
            .db
            .get_hashtag_content(hashtag, requester_pubkey, options)
            .await
        {
            Ok(result) => result,
            Err(err) => {
                log_error!(
                    "Database error while querying hashtag content for #{}: {}",
                    hashtag,
                    err
                );
                return Err(self.create_error_response(
                    "Internal server error during database query",
                    "DATABASE_ERROR",
                ));
            }
        };

        // Convert enriched KPostRecords to ServerPosts (blocked users already excluded)
        let all_posts: Vec<ServerPost> = content_result
            .items
            .iter()
            .map(|post_record| {
                ServerPost::from_enriched_k_post_record_with_block_status(post_record, false)
            })
            .collect();

        let response = PaginatedPostsResponse {
            posts: all_posts,
            pagination: content_result.pagination,
        };

        match serde_json::to_string(&response) {
            Ok(json) => Ok(json),
            Err(err) => {
                log_error!(
                    "Failed to serialize paginated hashtag content response: {}",
                    err
                );
                Err(self.create_error_response(
                    "Internal server error during serialization",
                    "SERIALIZATION_ERROR",
                ))
            }
        }
    }

    /// Create a standardized error response
    /// GET /get-post-engagement — actors who upvoted/downvoted/reposted/quoted a post
    /// (fork addition). `engagement_type` is one of upvote|downvote|repost|quote|all.
    pub async fn get_post_engagement_paginated(
        &self,
        post_id: &str,
        engagement_type: &str,
        limit: u32,
        before: Option<String>,
        after: Option<String>,
    ) -> Result<String, String> {
        // Validate post id (64 hex chars for a Kaspa transaction id)
        if post_id.len() != 64 || !post_id.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(self.create_error_response(
                "Invalid post id. Must be 64 hex characters.",
                "INVALID_POST_ID",
            ));
        }

        // Validate engagement type
        let engagement_type = engagement_type.to_lowercase();
        if !matches!(
            engagement_type.as_str(),
            "upvote" | "downvote" | "repost" | "quote" | "all"
        ) {
            return Err(self.create_error_response(
                "Invalid type. Must be one of: upvote, downvote, repost, quote, all.",
                "INVALID_PARAMETER",
            ));
        }

        let options = QueryOptions {
            limit: Some(limit as u64),
            before,
            after,
            sort_descending: true,
        };

        let result = match self
            .db
            .get_post_engagement(post_id, &engagement_type, options)
            .await
        {
            Ok(result) => result,
            Err(err) => {
                log_error!(
                    "Database error while querying engagement for post {}: {}",
                    post_id,
                    err
                );
                return Err(self.create_error_response(
                    "Internal server error during database query",
                    "DATABASE_ERROR",
                ));
            }
        };

        let response = PaginatedEngagementResponse {
            engagement: result.items,
            pagination: result.pagination,
        };

        match serde_json::to_string(&response) {
            Ok(json) => Ok(json),
            Err(err) => {
                log_error!("Failed to serialize post engagement response: {}", err);
                Err(self.create_error_response(
                    "Internal server error during serialization",
                    "SERIALIZATION_ERROR",
                ))
            }
        }
    }

    fn create_error_response(&self, message: &str, code: &str) -> String {
        let error = ApiError {
            error: message.to_string(),
            code: code.to_string(),
        };

        serde_json::to_string(&error).unwrap_or_else(|_| {
            r#"{"error":"Internal error creating error response","code":"INTERNAL_ERROR"}"#
                .to_string()
        })
    }

    /// GET /get-trending-hashtags
    /// Fetch trending hashtags within a time window
    pub async fn get_trending_hashtags(
        &self,
        time_window: &str,
        limit: u32,
    ) -> Result<String, String> {
        use crate::models::{TrendingHashtag, TrendingHashtagsResponse};

        let (Some(window), Some(cache)) = (window_millis(time_window), self.trending.get(time_window))
        else {
            return Err(self.create_error_response("Invalid time window parameter", "INVALID_PARAMETER"));
        };

        // The window's top hashtags (using milliseconds for block_time comparison), cached.
        let db = self.db.clone();
        let snapshot = cache
            .get(RANKING_CACHE_FOR, "trending hashtags", move |_| {
                Box::pin(async move {
                    let to_ms = now_millis();
                    let from_ms = to_ms.saturating_sub(window);
                    let hashtags = db
                        .get_trending_hashtags(from_ms, to_ms, TRENDING_CACHE_ROWS)
                        .await
                        .map_err(|e| e.to_string())?;
                    Ok(TrendingSnapshot { from_ms, to_ms, hashtags: Arc::new(hashtags) })
                })
            })
            .await;
        let Some(snapshot) = snapshot else {
            return Err(self.create_error_response(
                "Internal server error during database query",
                "DATABASE_ERROR",
            ));
        };

        // Convert to seconds for the response (API returns seconds in fromTime/toTime)
        let to_time = snapshot.to_ms / 1000;
        let from_time = snapshot.from_ms / 1000;

        // Add rank to each hashtag
        let hashtags_with_rank: Vec<TrendingHashtag> = snapshot
            .hashtags
            .iter()
            .take(limit as usize)
            .enumerate()
            .map(|(index, (hashtag, usage_count))| TrendingHashtag {
                hashtag: hashtag.clone(),
                usage_count: *usage_count,
                rank: (index + 1) as u32,
            })
            .collect();

        let response = TrendingHashtagsResponse {
            time_window: time_window.to_string(),
            from_time,
            to_time,
            hashtags: hashtags_with_rank,
        };

        match serde_json::to_string(&response) {
            Ok(json) => Ok(json),
            Err(err) => {
                log_error!("Failed to serialize trending hashtags response: {}", err);
                Err(self.create_error_response(
                    "Internal server error during serialization",
                    "SERIALIZATION_ERROR",
                ))
            }
        }
    }
}

/// The parents of `post`, nearest first, fetched one level at a time via `parentPostId` and
/// stopping after `max` of them, at a parent that `fetch` can't find, or at a cycle (a parent
/// already seen).
async fn walk_ancestors<F, Fut>(post: &ServerPost, max: usize, mut fetch: F) -> Vec<ServerPost>
where
    F: FnMut(String) -> Fut,
    Fut: std::future::Future<Output = Option<ServerPost>>,
{
    let mut ancestors: Vec<ServerPost> = Vec::new();
    let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
    seen.insert(post.id.clone());
    let mut next_parent = post.parent_post_id.clone();
    while let Some(parent_id) = next_parent {
        if ancestors.len() >= max || !seen.insert(parent_id.clone()) {
            break;
        }
        let Some(parent) = fetch(parent_id).await else { break };
        next_parent = parent.parent_post_id.clone();
        ancestors.push(parent);
    }
    ancestors
}

#[cfg(test)]
mod tests {
    use super::*;

    fn post(id: &str, parent: Option<&str>) -> ServerPost {
        ServerPost {
            id: id.to_string(),
            user_public_key: String::new(),
            post_content: String::new(),
            signature: String::new(),
            timestamp: 0,
            replies_count: 0,
            quotes_count: 0,
            up_votes_count: 0,
            down_votes_count: 0,
            reposts_count: 0,
            parent_post_id: parent.map(str::to_string),
            mentioned_pubkeys: Vec::new(),
            is_upvoted: None,
            is_downvoted: None,
            user_nickname: None,
            user_profile_image: None,
            blocked_user: None,
            content_type: None,
            is_quote: false,
            quote: None,
            edited_at: None,
            tips_count: 0,
            poll: None,
        }
    }

    /// Walk a chain where post n's parent is n-1, down to post 0, counting lookups.
    async fn walk(from: usize, max: usize, cycle_at: Option<usize>) -> (Vec<String>, usize) {
        let lookups = std::cell::Cell::new(0);
        let parent_of = |n: usize| -> Option<String> {
            match (n, cycle_at) {
                (0, _) => None,
                (n, Some(c)) if n == c => Some(format!("{from}")),
                (n, _) => Some(format!("{}", n - 1)),
            }
        };
        let start = post(&from.to_string(), parent_of(from).as_deref());
        let found = walk_ancestors(&start, max, |id| {
            lookups.set(lookups.get() + 1);
            let n: usize = id.parse().unwrap();
            let parent = parent_of(n);
            async move { Some(post(&id, parent.as_deref())) }
        })
        .await;
        (found.into_iter().map(|p| p.id).collect(), lookups.get())
    }

    #[tokio::test]
    async fn the_thread_walk_stops_at_the_ancestors_it_returns() {
        // 200 parents: 25 are returned, nearest first, and only 25 are looked up.
        let (ids, lookups) = walk(200, 25, None).await;
        assert_eq!(ids.len(), 25);
        assert_eq!((ids[0].as_str(), ids[24].as_str()), ("199", "175"));
        assert_eq!(lookups, 25);
        // A short chain ends at its root.
        let (ids, lookups) = walk(3, 25, None).await;
        assert_eq!((ids, lookups), (vec!["2".to_string(), "1".to_string(), "0".to_string()], 3));
        // A cycle back to the post ends the walk.
        let (ids, _) = walk(5, 25, Some(3)).await;
        assert_eq!(ids, ["4", "3"]);
    }

    #[test]
    fn every_time_window_has_a_length() {
        assert_eq!(window_millis("24h"), Some(86_400_000));
        assert_eq!(window_millis("30d"), Some(2_592_000_000));
        assert_eq!(window_millis("2d"), None);
    }
}
