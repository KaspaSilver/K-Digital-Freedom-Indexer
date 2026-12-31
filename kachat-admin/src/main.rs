// kachat-admin — ops/admin dashboard for the KaChat indexer.
//
// A small axum service that reads the same PostgreSQL database the processor writes and the
// webserver reads, and serves:
//   - a self-contained static dashboard (embedded index.html) at `/`
//   - GET  /api/health              pipeline freshness (node/ingest lag from `transactions`)
//   - GET  /api/stats               row counts per table, ingest rate, DB size
//   - GET  /api/moderation/recent   newest indexed content (for picking removal targets)
//   - POST /api/moderation/remove   dry-run preview or atomic remove-all-by-pubkey
//   - GET  /api/broadcasts          stored room messages, newest first, paged (channel, limit, offset)
//   - GET  /api/word-filter         the word filter's list (+ add, remove, purge)
//   - GET  /api/scheduled-posts     every queued post, read only
//
// It intentionally does NOT talk to Docker or the Kaspa node: container status/logs stay in
// Portainer, and pipeline freshness is derived purely from the database.

use axum::{
    Json, Router,
    extract::{Query, State},
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post},
};
use base64::{Engine as _, engine::general_purpose};
use clap::Parser;
use serde::{Deserialize, Serialize};
use sqlx::{Row, postgres::{PgConnectOptions, PgPoolOptions}, PgPool};
use std::time::{SystemTime, UNIX_EPOCH};
use tracing::{error, info};

/// The processor's author purge and the denylist's archive and restore, shared so both purge and
/// restore the same rows.
#[path = "../../kachat-transaction-processor/src/author_purge.rs"]
#[allow(dead_code)] // the later passes of an on-chain block and the unquote's are the processor's
mod author_purge;
mod blocklist;
mod scheduled;
mod timeouts;
mod upload;
/// The processor's matcher, shared so a purge finds exactly what the processor would drop.
#[path = "../../kachat-transaction-processor/src/word_filter.rs"]
#[allow(dead_code)] // `blocks` is the processor's
mod word_filter;
mod words;

/// Moderation tombstones, shared with the processor: a transaction id here is never stored
/// again. Written by the admin deletes below, in the same statement as each delete.
const CREATE_REMOVED_TXS: &str = "CREATE TABLE IF NOT EXISTS kachat_removed_txs (\
     transaction_id BYTEA PRIMARY KEY, removed_at BIGINT NOT NULL DEFAULT 0)";

#[derive(Parser, Debug)]
#[command(name = "kachat-admin", about = "Ops/admin dashboard for the KaChat indexer")]
struct Args {
    #[arg(long, default_value = "localhost")]
    db_host: String,
    #[arg(long, default_value_t = 5432)]
    db_port: u16,
    #[arg(long, default_value = "k-db")]
    db_name: String,
    #[arg(long, default_value = "username")]
    db_user: String,
    /// kachat-audits IDX-011: read from env DB_PASSWORD so it stays off the command line.
    /// Required: there is no default password to fall back on.
    #[arg(long, env = "DB_PASSWORD", hide_env_values = true)]
    db_password: String,
    #[arg(long, default_value_t = 4)]
    db_max_connections: u32,
    /// Loopback by default (kachat-audits IDX-003). Kaspa Quick Start overrides it so
    /// its panel can reach the API over the stack's private network; it never publishes it.
    #[arg(long, default_value = "127.0.0.1:3081")]
    bind_address: String,
    /// Shared token the caller must send as `x-admin-token` on every request. Required when
    /// the API is bound beyond loopback (the admin refuses to start without it): the API has no
    /// login of its own, so without it any container on that network could export or purge
    /// chat. Unset on a loopback bind = no check. Read from env ADMIN_TOKEN so it stays off the
    /// command line.
    #[arg(long, env = "ADMIN_TOKEN", hide_env_values = true)]
    admin_token: Option<String>,
    /// With no ADMIN_TOKEN, only requests naming the API by IP address or localhost in `Host`
    /// are answered (DNS rebinding). Other host names to answer to, comma separated (for
    /// example a proxy's `kachat-app`). Not needed, and not checked, when ADMIN_TOKEN is set.
    #[arg(long, env = "ADMIN_ALLOWED_HOSTS", value_delimiter = ',')]
    allowed_hosts: Vec<String>,
    /// URL of the vendored kasia (chat) indexer's metrics endpoint, proxied to the Chat tab.
    #[arg(long, default_value = "http://127.0.0.1:8600/metrics")]
    chat_metrics_url: String,
    /// Webserver health URL, probed for the per-service health panel.
    #[arg(long, default_value = "http://127.0.0.1:3080/health")]
    webserver_health_url: String,
    /// Chat indexer's contextual-message import endpoint (chat-history backfill target).
    #[arg(long, default_value = "http://127.0.0.1:8600/contextual-messages/import")]
    chat_import_url: String,
    /// Block explorer base URL used to page an address's full transaction history.
    #[arg(long, default_value = "https://api.kaspa.org")]
    explorer_url: String,
    /// Chat indexer export endpoint (full dump download).
    #[arg(long, default_value = "http://127.0.0.1:8600/export")]
    chat_export_url: String,
    /// Chat indexer import-file endpoint (restore a dump). Plain http:// only: the dump is
    /// streamed through without being held in memory.
    #[arg(long, default_value = "http://127.0.0.1:8600/import-file")]
    chat_import_file_url: String,
    /// Chat indexer purge-all endpoint (personal-mode store wipe).
    #[arg(long, default_value = "http://127.0.0.1:8600/personal/purge-all")]
    chat_purge_url: String,
    /// File the chat indexer reads its personal-mode address allowlist from (shared volume).
    #[arg(long, default_value = "/app/data/personal_addresses.txt")]
    personal_file: String,
    /// File the chat indexer reads the address blocklist from (shared volume), rewritten from
    /// `kachat_address_blocklist` on every change and at start.
    #[arg(long, default_value = "/app/data/blocked_addresses.txt")]
    blocklist_file: String,
    /// Chat indexer endpoint that purges everything one address sent.
    #[arg(long, default_value = "http://127.0.0.1:8600/personal/purge-sender")]
    chat_purge_sender_url: String,
    /// File the chat indexer reads its personal-mode GROUP-id allowlist from (shared volume).
    #[arg(long, default_value = "/app/data/personal_group_ids.txt")]
    personal_groups_file: String,
    /// The chat indexer's fjall store directory; its on-disk size is shown on the dashboard
    /// overview (the chat messages live here, separate from the KaPosts Postgres DB).
    #[arg(long, default_value = "/app/data/mainnet")]
    chat_data_dir: String,

    #[arg(long, default_value = "http://127.0.0.1:5000")]
    libretranslate_url: String,
}

/// True when this indexer runs on testnet (the stack passes NETWORK=testnet-10).
fn is_testnet() -> bool {
    std::env::var("NETWORK").map(|n| n.starts_with("testnet")).unwrap_or(false)
}

/// A flag still at its mainnet default takes the testnet equivalent on a testnet
/// indexer (explorer API, chat store directory); an explicit value always wins.
fn network_default(value: &str, mainnet_default: &str, testnet_default: &str) -> String {
    if is_testnet() && value == mainnet_default { testnet_default.to_string() } else { value.to_string() }
}

/// kachat-audits IDX-001: the chat indexer's maintenance routes (/export, /import-file,
/// /personal/purge-all, /contextual-messages/import) require `x-internal-secret` =
/// INTERNAL_PUSH_SECRET. Attaches it when set; unset means the indexer answers 401.
fn with_internal_secret(rb: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
    match std::env::var("INTERNAL_PUSH_SECRET").map(|s| s.trim().to_string()) {
        Ok(s) if !s.is_empty() => rb.header("x-internal-secret", s),
        _ => rb,
    }
}

/// kachat-audits IDX-024: what to tell the panel when the chat indexer answered but refused
/// (401 without the secret) or failed (500). 4xx pass through; 5xx become 500, not 502,
/// because the panel reads 502 as "the indexer is not answering yet". The message carries
/// the upstream status and the start of its body.
fn upstream_failure(status: reqwest::StatusCode, body: &str) -> (StatusCode, String) {
    let code = if status.is_server_error() {
        StatusCode::INTERNAL_SERVER_ERROR
    } else {
        StatusCode::from_u16(status.as_u16()).unwrap_or(StatusCode::BAD_GATEWAY)
    };
    let snippet: String = body.trim().chars().take(200).collect();
    (code, format!("chat indexer answered {}: {}", status.as_u16(), snippet))
}

#[derive(Clone)]
struct AppState {
    pool: PgPool,
    // Last observed (newest_transaction_time, sampled_at_ms) so /api/health can tell
    // "catching up" (lag high but advancing) from genuinely "stalled".
    last_tx_sample: std::sync::Arc<std::sync::Mutex<Option<(i64, i64)>>>,
    chat_metrics_url: String,
    webserver_health_url: String,
    chat_import_url: String,
    explorer_url: String,
    chat_export_url: String,
    chat_import_file_url: String,
    chat_purge_url: String,
    personal_file: String,
    personal_groups_file: String,
    chat_data_dir: String,
    libretranslate_url: String,
    blocklist_file: String,
    chat_purge_sender_url: String,
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info".into()),
        )
        .init();

    let args = Args::parse();
    let admin_token: Option<std::sync::Arc<str>> = args
        .admin_token
        .as_deref()
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .map(std::sync::Arc::from);
    // Fail closed: beyond loopback the token is the API's only lock, so with none the admin
    // does not start at all (it used to only warn, and the stack's compose default is empty).
    if let Err(e) = check_bind_is_locked(admin_token.is_some(), &args.bind_address) {
        error!("{e}");
        anyhow::bail!(e);
    }
    // Field by field, not a URL: a password with `@`, `/` or `:` in it went into the URL
    // unescaped and broke or misdirected the connection.
    let conn = PgConnectOptions::new()
        .host(&args.db_host)
        .port(args.db_port)
        .database(&args.db_name)
        .username(&args.db_user)
        .password(&args.db_password);

    info!("kachat-admin connecting to database {}:{}/{}", args.db_host, args.db_port, args.db_name);
    let pool = PgPoolOptions::new()
        .max_connections(args.db_max_connections)
        .acquire_timeout(std::time::Duration::from_secs(30))
        .connect_with(conn)
        .await?;

    // Idempotently ensure the KaPosts denylist table exists (the processor also creates it;
    // this covers kachat-admin starting first on a fresh DB).
    let _ = sqlx::query(
        "CREATE TABLE IF NOT EXISTS kachat_kaposts_denylist (pubkey BYTEA PRIMARY KEY, \
         kind VARCHAR(8) NOT NULL DEFAULT 'block', added_at BIGINT NOT NULL DEFAULT 0)",
    )
    .execute(&pool)
    .await;

    // Moderation tombstones: every post and room message deleted here, by transaction id, so
    // the processor never stores it again (a reindex, a late copy of the tx).
    let _ = sqlx::query(CREATE_REMOVED_TXS).execute(&pool).await;
    // The denylist's archive (the processor creates it too). Again before each denylist change
    // if this fails.
    if let Err(e) = author_purge::ensure_archive(&pool).await {
        tracing::warn!("could not create kachat_denylist_archive yet: {e}");
    }

    // The word filter's list (the processor creates and seeds it).
    let _ = sqlx::query(words::CREATE_TABLE).execute(&pool).await;

    // The address blocklist (the processor creates it too), and the chat indexer's copy of it.
    let _ = sqlx::query(blocklist::CREATE_TABLE).execute(&pool).await;
    if let Err(e) = blocklist::write_file(&pool, &args.blocklist_file).await {
        tracing::warn!("could not write the address blocklist file {}: {e}", args.blocklist_file);
    }
    // Address timeouts (public posts only; the chat indexer never sees them), and the sweep that
    // clears ended ones.
    let _ = sqlx::query(timeouts::CREATE_TABLE).execute(&pool).await;
    {
        let pool = pool.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(timeouts::SWEEP_EVERY).await;
                timeouts::sweep(&pool).await;
            }
        });
    }

    let host_guard = HostGuard {
        token_set: admin_token.is_some(),
        allowed: args
            .allowed_hosts
            .iter()
            .map(|h| host_name(h.trim()))
            .filter(|h| !h.is_empty())
            .collect::<Vec<_>>()
            .into(),
    };

    let state = AppState {
        pool,
        last_tx_sample: std::sync::Arc::new(std::sync::Mutex::new(None)),
        chat_metrics_url: args.chat_metrics_url.clone(),
        webserver_health_url: args.webserver_health_url.clone(),
        chat_import_url: args.chat_import_url.clone(),
        explorer_url: network_default(&args.explorer_url, "https://api.kaspa.org", "https://api-tn10.kaspa.org"),
        chat_export_url: args.chat_export_url.clone(),
        chat_import_file_url: args.chat_import_file_url.clone(),
        chat_purge_url: args.chat_purge_url.clone(),
        personal_file: args.personal_file.clone(),
        personal_groups_file: args.personal_groups_file.clone(),
        chat_data_dir: network_default(&args.chat_data_dir, "/app/data/mainnet", "/app/data/testnet"),
        libretranslate_url: args.libretranslate_url.clone(),
        blocklist_file: args.blocklist_file.clone(),
        chat_purge_sender_url: args.chat_purge_sender_url.clone(),
    };

    let app = Router::new()
        .route("/api/health", get(get_health))
        .route("/api/stats", get(get_stats))
        .route("/api/moderation/recent", get(get_recent))
        .route("/api/moderation/remove", post(post_remove))
        .route("/api/broadcasts", get(get_broadcasts))
        .route("/api/chat-metrics", get(get_chat_metrics))
        .route("/api/services", get(get_services))
        .route("/api/chat-import", post(post_chat_import))
        .route("/api/chat-export", get(get_chat_export))
        // The only route taking a large body: a chat backup file, passed on to the chat indexer.
        .route(
            "/api/chat-import-file",
            post(post_chat_import_file).layer(axum::extract::DefaultBodyLimit::max(IMPORT_FILE_BODY_LIMIT)),
        )
        .route("/api/settings", get(get_settings).post(post_settings))
        .route("/api/broadcasts/delete", post(post_broadcast_delete))
        .route("/api/kaposts/delete", post(post_content_delete))
        .route("/api/kaposts/reindex", get(get_kaposts_reindex).post(post_kaposts_reindex))
        .route("/api/kaposts/denylist", get(get_denylist))
        .route("/api/kaposts/denylist/add", post(post_denylist_add))
        .route("/api/kaposts/denylist/remove", post(post_denylist_remove))
        .route("/api/chat/purge", post(post_chat_purge))
        .route("/api/blocklist", get(blocklist::get_blocklist))
        .route("/api/blocklist/add", post(blocklist::post_blocklist_add))
        .route("/api/blocklist/remove", post(blocklist::post_blocklist_remove))
        .route("/api/timeouts", get(timeouts::get_timeouts))
        .route("/api/timeouts/add", post(timeouts::post_timeout_add))
        .route("/api/timeouts/remove", post(timeouts::post_timeout_remove))
        .route("/api/word-filter", get(words::get_word_filter))
        .route("/api/word-filter/add", post(words::post_word_filter_add))
        .route("/api/word-filter/remove", post(words::post_word_filter_remove))
        .route("/api/word-filter/purge", post(words::post_word_filter_purge))
        .route("/api/scheduled-posts", get(scheduled::get_scheduled_posts))
        .route("/api/translate-status", get(get_translate_status))
        .layer(axum::extract::DefaultBodyLimit::max(BODY_LIMIT))
        // No CORS layer (kachat-audits IDX-003): the dashboard is same-origin or
        // proxied server-side by the panel, so other web origins get no access.
        .layer(axum::middleware::from_fn(move |req, next| refuse_cross_site(host_guard.clone(), req, next)))
        .layer(axum::middleware::from_fn(move |req, next| {
            require_admin_token(admin_token.clone(), req, next)
        }))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(&args.bind_address).await?;
    info!("kachat-admin dashboard listening on http://{}", args.bind_address);
    axum::serve(listener, app).await?;
    Ok(())
}

/// Request body limit on every route but the chat import file: JSON requests, the largest being
/// settings with the personal address list.
const BODY_LIMIT: usize = 2 * 1024 * 1024;

/// Body limit for `/api/chat-import-file`, a whole chat backup.
const IMPORT_FILE_BODY_LIMIT: usize = 1024 * 1024 * 1024;

/// 401 unless the request carries `x-admin-token` equal to the configured token (constant
/// time). With no token configured every request passes, as before.
async fn require_admin_token(
    token: Option<std::sync::Arc<str>>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    if let Some(token) = token {
        let sent = req.headers().get("x-admin-token").map(|v| v.as_bytes());
        if !sent.is_some_and(|sent| token_matches(sent, token.as_bytes())) {
            return (StatusCode::UNAUTHORIZED, "admin token required").into_response();
        }
    }
    next.run(req).await
}

/// Constant-time equality: a wrong token takes as long to refuse whatever its prefix.
fn token_matches(sent: &[u8], expected: &[u8]) -> bool {
    if sent.len() != expected.len() {
        return false;
    }
    sent.iter().zip(expected).fold(0u8, |acc, (a, b)| acc | (a ^ b)) == 0
}

fn is_loopback_bind(bind_address: &str) -> bool {
    if let Ok(addr) = bind_address.parse::<std::net::SocketAddr>() {
        return addr.ip().is_loopback();
    }
    // `localhost:<port>` resolves to loopback only.
    bind_address.rsplit_once(':').is_some_and(|(host, port)| host.eq_ignore_ascii_case("localhost") && port.parse::<u16>().is_ok())
}

/// Ok unless the API would listen beyond loopback with no ADMIN_TOKEN; the error says what to do.
fn check_bind_is_locked(token_set: bool, bind_address: &str) -> Result<(), String> {
    if token_set || is_loopback_bind(bind_address) {
        return Ok(());
    }
    Err(format!(
        "refusing to start: the admin API would listen on {bind_address} with no ADMIN_TOKEN, so anything that \
         can reach that address could export or purge chat. Set ADMIN_TOKEN, or bind to 127.0.0.1"
    ))
}

#[cfg(test)]
mod admin_token_tests {
    use super::{check_bind_is_locked, is_loopback_bind, token_matches};

    #[test]
    fn only_the_exact_token_matches() {
        assert!(token_matches(b"s3cret-token", b"s3cret-token"));
        assert!(!token_matches(b"s3cret-tokeN", b"s3cret-token"));
        assert!(!token_matches(b"s3cret", b"s3cret-token"));
        assert!(!token_matches(b"", b"s3cret-token"));
    }

    #[test]
    fn a_network_bind_is_not_loopback() {
        assert!(is_loopback_bind("127.0.0.1:3081"));
        assert!(is_loopback_bind("[::1]:3081"));
        assert!(is_loopback_bind("localhost:3081"));
        assert!(!is_loopback_bind("0.0.0.0:3081"));
        assert!(!is_loopback_bind("kachat-app:3081"));
        assert!(!is_loopback_bind("localhost.evil.example:3081"));
    }

    #[test]
    fn no_token_beyond_loopback_refuses_to_start() {
        assert!(check_bind_is_locked(false, "127.0.0.1:3081").is_ok(), "loopback dev use without a token works");
        assert!(check_bind_is_locked(true, "0.0.0.0:3081").is_ok());
        assert!(check_bind_is_locked(false, "0.0.0.0:3081").is_err());
        assert!(check_bind_is_locked(false, "kachat-app:3081").is_err());
    }
}

/// Which `Host` names the API answers to when no ADMIN_TOKEN is set.
#[derive(Clone)]
struct HostGuard {
    token_set: bool,
    /// ADMIN_ALLOWED_HOSTS, as `host_name` gives them.
    allowed: std::sync::Arc<[String]>,
}

impl HostGuard {
    /// A host (with or without a port) the API may be named by in a browser: with a token any,
    /// else one DNS rebinding can't produce, or one the operator listed.
    fn trusts(&self, host: &str) -> bool {
        self.token_set || rebinding_safe(host) || self.allowed.contains(&host_name(host))
    }
}

/// Refuses requests a browser could have been tricked into sending.
///
/// - Every method, with no ADMIN_TOKEN: a `Host` that is not an IP address, localhost or a name
///   in ADMIN_ALLOWED_HOSTS. DNS rebinding points an attacker's name at this machine, and its
///   page can then read the API (chat export, settings) as same-origin; its requests name the
///   attacker's host. Rebinding can't add the token, so with one set any name works. A request
///   with no `Host` (not a browser) passes.
/// - State-changing requests sent from another site (kachat-audits IDX-003): an `Origin` whose
///   host is not this request's `Host`, or `Sec-Fetch-Site: cross-site`. A plain HTML form POST
///   from any web page used to be enough to purge the chat store. Server-side callers (the
///   panel's proxy, curl) send no Origin and are unaffected.
async fn refuse_cross_site(
    guard: HostGuard,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    use axum::http::{Method, StatusCode};
    use axum::response::IntoResponse;
    if !host_trusted(req.headers(), &guard) {
        return (
            StatusCode::FORBIDDEN,
            "request refused: open the dashboard by IP address or localhost, list this host name in \
             ADMIN_ALLOWED_HOSTS, or set ADMIN_TOKEN",
        )
            .into_response();
    }
    if !matches!(*req.method(), Method::GET | Method::HEAD | Method::OPTIONS) && is_cross_site(req.headers(), &guard) {
        return (
            StatusCode::FORBIDDEN,
            "cross-site request refused (open the dashboard by IP address or localhost, or set ADMIN_TOKEN)",
        )
            .into_response();
    }
    next.run(req).await
}

/// The request's `Host` is one the guard trusts, or there is none.
fn host_trusted(headers: &axum::http::HeaderMap, guard: &HostGuard) -> bool {
    match headers.get("host") {
        None => true,
        Some(host) => host.to_str().is_ok_and(|host| guard.trusts(host)),
    }
}

fn is_cross_site(headers: &axum::http::HeaderMap, guard: &HostGuard) -> bool {
    let get = |name: &str| headers.get(name).and_then(|v| v.to_str().ok());
    if get("sec-fetch-site") == Some("cross-site") {
        return true;
    }
    match get("origin") {
        None => false,
        Some(origin) => {
            let origin_host = origin.split_once("://").map(|(_, rest)| rest).unwrap_or(origin);
            let origin_host = origin_host.trim_end_matches('/');
            Some(origin_host) != get("host") || !guard.trusts(origin_host)
        }
    }
}

/// The name in a host with or without a port (`[::1]:3081` gives `::1`), lowercase.
fn host_name(host: &str) -> String {
    let name = match host.strip_prefix('[') {
        Some(v6) => v6.split(']').next().unwrap_or(""),
        None => host.rsplit_once(':').map_or(host, |(name, port)| {
            if port.bytes().all(|b| b.is_ascii_digit()) { name } else { host }
        }),
    };
    name.to_ascii_lowercase()
}

/// A host (with or without a port) no one else's DNS can point here: an IP address, or
/// localhost, which browsers resolve to this machine themselves.
fn rebinding_safe(host: &str) -> bool {
    let name = host_name(host);
    name.parse::<std::net::IpAddr>().is_ok() || name == "localhost" || name.ends_with(".localhost")
}

#[cfg(test)]
mod cross_site_tests {
    use super::{HostGuard, host_trusted, is_cross_site, rebinding_safe};
    use axum::http::HeaderMap;

    fn guard(token_set: bool, allowed: &[&str]) -> HostGuard {
        HostGuard { token_set, allowed: allowed.iter().map(|h| h.to_string()).collect::<Vec<_>>().into() }
    }

    fn h(pairs: &[(&'static str, &'static str)]) -> HeaderMap {
        let mut m = HeaderMap::new();
        for (k, v) in pairs {
            m.insert(*k, v.parse().unwrap());
        }
        m
    }

    #[test]
    fn refuses_other_origins_and_allows_same_origin_or_none() {
        for token_set in [false, true] {
            let g = guard(token_set, &[]);
            assert!(is_cross_site(&h(&[("origin", "http://evil.example"), ("host", "localhost:3081")]), &g));
            assert!(is_cross_site(&h(&[("sec-fetch-site", "cross-site"), ("host", "localhost:3081")]), &g));
            assert!(!is_cross_site(&h(&[("origin", "http://localhost:3081"), ("host", "localhost:3081")]), &g));
            assert!(!is_cross_site(&h(&[("origin", "http://192.168.1.5:3081"), ("host", "192.168.1.5:3081")]), &g));
            assert!(!is_cross_site(&h(&[("host", "kachat-app:3081")]), &g), "server-side proxy sends no Origin");
        }
        // DNS rebinding: the attacker's name, same in Origin and Host. Only the token stops it.
        let rebound = h(&[("origin", "http://evil.example:3081"), ("host", "evil.example:3081")]);
        assert!(is_cross_site(&rebound, &guard(false, &[])));
        assert!(!is_cross_site(&rebound, &guard(true, &[])));
    }

    #[test]
    fn without_a_token_every_method_needs_a_trusted_host() {
        let open = guard(false, &[]);
        // A rebound page's GET sends no Origin, only the attacker's name in Host.
        assert!(!host_trusted(&h(&[("host", "evil.example:3081")]), &open));
        assert!(!host_trusted(&h(&[("host", "kachat-app:3081")]), &open));
        for host in ["127.0.0.1:3081", "localhost:3081", "[::1]:3081", "192.168.1.5:3081"] {
            let headers: HeaderMap = [(axum::http::header::HOST, host.parse().unwrap())].into_iter().collect();
            assert!(host_trusted(&headers, &open), "{host}");
        }
        assert!(host_trusted(&HeaderMap::new(), &open), "no Host: not a browser");
        // Names the operator listed, with any port and in any case.
        let listed = guard(false, &["kachat-app"]);
        assert!(host_trusted(&h(&[("host", "KaChat-App:3081")]), &listed));
        assert!(!host_trusted(&h(&[("host", "evil.example")]), &listed));
        assert!(!is_cross_site(&h(&[("origin", "http://kachat-app:3081"), ("host", "kachat-app:3081")]), &listed));
        // With a token any name is answered (rebinding can't add the token).
        assert!(host_trusted(&h(&[("host", "evil.example:3081")]), &guard(true, &[])));
    }

    #[test]
    fn only_addresses_and_localhost_are_rebinding_safe() {
        for host in ["127.0.0.1:3081", "localhost", "LOCALHOST:3081", "[::1]:3081", "app.localhost:1", "10.0.0.2"] {
            assert!(rebinding_safe(host), "{host}");
        }
        for host in ["evil.example", "evil.example:3081", "localhost.evil.example", "kachat-app:3081"] {
            assert!(!rebinding_safe(host), "{host}");
        }
    }
}

#[cfg(test)]
mod upstream_failure_tests {
    use super::upstream_failure;
    use axum::http::StatusCode;

    #[test]
    fn keeps_4xx_maps_5xx_to_500_and_names_the_status() {
        let (code, msg) = upstream_failure(reqwest::StatusCode::UNAUTHORIZED, "unauthorized");
        assert_eq!(code, StatusCode::UNAUTHORIZED);
        assert_eq!(msg, "chat indexer answered 401: unauthorized");
        let (code, msg) = upstream_failure(
            reqwest::StatusCode::INTERNAL_SERVER_ERROR,
            "{\"error\":\"import failed\"}",
        );
        assert_eq!(code, StatusCode::INTERNAL_SERVER_ERROR, "502 would read as 'not answering' in the panel");
        assert!(msg.contains("500") && msg.contains("import failed"));
    }
}

// ---------------------------------------------------------------------------
// /api/health
// ---------------------------------------------------------------------------

#[derive(Serialize)]
struct HealthResponse {
    db_ok: bool,
    now_ms: i64,
    newest_transaction_time: i64,
    newest_content_time: i64,
    node_lag_ms: i64,
    status: String,
}

async fn get_health(State(state): State<AppState>) -> Result<Json<HealthResponse>, ApiError> {
    // `transactions` is simply-kaspa's table (pruned to ~1h); its freshest block_time tracks
    // how caught-up node ingestion is. k_contents freshness is informational (KaChat posts
    // are sparse, so it legitimately lags when nobody has posted recently).
    let row = sqlx::query(
        r#"
        SELECT
            COALESCE((SELECT MAX(block_time) FROM transactions), 0) AS newest_tx,
            COALESCE((SELECT MAX(block_time) FROM k_contents), 0)  AS newest_content
        "#,
    )
    .fetch_one(&state.pool)
    .await
    .map_err(ApiError::db)?;

    let newest_tx: i64 = row.get("newest_tx");
    let newest_content: i64 = row.get("newest_content");
    let now = now_ms();
    let node_lag_ms = if newest_tx == 0 { -1 } else { now - newest_tx };

    // Did the transaction frontier advance since the previous poll? If so, a large lag means
    // initial backfill / catch-up, not a stall. Requires two samples, so the first call after
    // startup can't yet distinguish and falls back to the lag thresholds.
    let advancing = {
        let mut guard = state.last_tx_sample.lock().unwrap();
        let advancing = match *guard {
            Some((prev_tx, _)) => newest_tx > prev_tx,
            None => false,
        };
        *guard = Some((newest_tx, now));
        advancing
    };

    let mut status = if newest_tx == 0 {
        "starting"
    } else if node_lag_ms < 120_000 {
        "healthy"
    } else if advancing {
        "catching_up"
    } else if node_lag_ms < 600_000 {
        "lagging"
    } else {
        "stalled"
    };

    // Ingestion being current says nothing about the processor (the KaPosts/profile/names
    // writer): with its heartbeat stale the dashboard's rollup read "healthy" over a red
    // Processor tile for a day. A stale or missing heartbeat is at least degraded.
    if status == "healthy" || status == "catching_up" {
        let hb: Option<String> = sqlx::query_scalar("SELECT value FROM k_vars WHERE key = 'processor_heartbeat'")
            .fetch_optional(&state.pool)
            .await
            .ok()
            .flatten();
        let fresh = hb.and_then(|v| v.parse::<i64>().ok()).is_some_and(|ts| now - ts < 90_000);
        if !fresh {
            status = "degraded";
        }
    }

    Ok(Json(HealthResponse {
        db_ok: true,
        now_ms: now,
        newest_transaction_time: newest_tx,
        newest_content_time: newest_content,
        node_lag_ms,
        status: status.to_string(),
    }))
}

// ---------------------------------------------------------------------------
// /api/stats
// ---------------------------------------------------------------------------

/// One tracked broadcast channel and its stored-row count (for the admin dashboard's per-channel
/// cards). Built from a `GROUP BY channel` so all channels are covered without hardcoding names.
#[derive(Serialize)]
struct ChannelCount {
    channel: String,
    count: i64,
}

#[derive(Serialize)]
struct StatsResponse {
    posts: i64,
    replies: i64,
    quotes: i64,
    reposts: i64,
    upvotes: i64,
    downvotes: i64,
    follows: i64,
    blocks: i64,
    mentions: i64,
    hashtags: i64,
    broadcasts: i64,
    newest_content_time: i64,
    ingest_last_5m: i64,
    ingest_last_60m: i64,
    db_size_bytes: i64,
    // On-disk size of the chat indexer's fjall store (the DMs/handshakes/payments/groups) — a
    // different subsystem from the KaPosts Postgres DB that `db_size_bytes` measures.
    chat_store_bytes: i64,
    bcast_total: i64,
    // Per-channel stored-row counts (only channels that currently have rows appear here; the UI
    // merges these against the full tracked-channel list so empty rooms still render as 0).
    bcast_by_channel: Vec<ChannelCount>,
    /// Every KaChat transaction in the last 24 hours (`tx_24h`); null with an older processor.
    tx_24h: Option<Tx24h>,
}

/// Every KaChat transaction in the last 24 hours (kachat-audits IDX-026): each `kchat:1:`
/// transaction is counted by minute and kind as the ingester inserts it (the processor's trigger
/// on `transactions`, table `kachat_tx_minutes`), so this is the exact sum, whatever the
/// transaction is (chats, public chats, KaPosts, payments, .kachat, profiles, chess, ...).
/// `by_kind` keys are the word after `kchat:1:`. `since` is when counting started, while that is
/// less than a day ago; None when it covers the whole day.
#[derive(Serialize)]
struct Tx24h {
    total: i64,
    by_kind: std::collections::BTreeMap<String, i64>,
    since: Option<i64>,
}

const TX_MINUTES_KEEP_MS: i64 = 3 * 86_400_000;

/// None until the processor has created `kachat_tx_minutes` (an older processor).
async fn tx_24h(pool: &PgPool, now: i64) -> Option<Tx24h> {
    let day_minute = (now - 86_400_000) / 60_000;
    let rows: Vec<(String, i64)> = sqlx::query_as(
        "SELECT kind, COALESCE(sum(n), 0)::BIGINT FROM kachat_tx_minutes WHERE minute >= $1 GROUP BY kind",
    )
    .bind(day_minute)
    .fetch_all(pool)
    .await
    .ok()?;
    let first: Option<i64> = sqlx::query_scalar("SELECT min(minute) FROM kachat_tx_minutes").fetch_one(pool).await.ok()?;
    // Counts older than a few days are no use to anyone.
    let _ = sqlx::query("DELETE FROM kachat_tx_minutes WHERE minute < $1")
        .bind((now - TX_MINUTES_KEEP_MS) / 60_000)
        .execute(pool)
        .await;
    let by_kind: std::collections::BTreeMap<String, i64> = rows.into_iter().collect();
    Some(Tx24h {
        total: by_kind.values().sum(),
        by_kind,
        since: first.map(|m| m * 60_000).filter(|t| *t > now - 86_400_000),
    })
}

/// Recursively sum file sizes under `path` (the chat indexer's fjall store). Metadata-only, so it's
/// cheap even for a large store. Best-effort: unreadable entries are skipped; 0 if the dir is gone.
fn dir_size(path: &str) -> u64 {
    fn walk(p: &std::path::Path) -> u64 {
        let Ok(entries) = std::fs::read_dir(p) else {
            return 0;
        };
        let mut total = 0u64;
        for entry in entries.flatten() {
            match entry.file_type() {
                Ok(ft) if ft.is_dir() => total += walk(&entry.path()),
                Ok(_) => {
                    if let Ok(md) = entry.metadata() {
                        total += md.len();
                    }
                }
                Err(_) => {}
            }
        }
        total
    }
    walk(std::path::Path::new(path))
}

async fn get_stats(State(state): State<AppState>) -> Result<Json<StatsResponse>, ApiError> {
    let now = now_ms();
    let cutoff_5m = now - 5 * 60_000;
    let cutoff_60m = now - 60 * 60_000;

    let row = sqlx::query(
        r#"
        SELECT
            (SELECT COUNT(*) FROM k_contents WHERE content_type = 'post')     AS posts,
            (SELECT COUNT(*) FROM k_contents WHERE content_type = 'reply')    AS replies,
            (SELECT COUNT(*) FROM k_contents WHERE content_type = 'quote')    AS quotes,
            (SELECT COUNT(*) FROM k_contents WHERE content_type = 'repost')   AS reposts,
            (SELECT COUNT(*) FROM k_votes WHERE vote = 'upvote')             AS upvotes,
            (SELECT COUNT(*) FROM k_votes WHERE vote = 'downvote')           AS downvotes,
            (SELECT COUNT(*) FROM k_follows)                                  AS follows,
            (SELECT COUNT(*) FROM k_blocks)                                   AS blocks,
            (SELECT COUNT(*) FROM k_mentions)                                 AS mentions,
            (SELECT COUNT(*) FROM k_hashtags)                                 AS hashtags,
            (SELECT COUNT(*) FROM k_broadcasts)                               AS broadcasts,
            COALESCE((SELECT MAX(block_time) FROM k_contents), 0)             AS newest_content_time,
            (SELECT COUNT(*) FROM k_contents WHERE block_time >= $1)          AS ingest_last_5m,
            (SELECT COUNT(*) FROM k_contents WHERE block_time >= $2)          AS ingest_last_60m,
            pg_database_size(current_database())                             AS db_size_bytes,
            (SELECT COUNT(*) FROM kachat_broadcasts)                          AS bcast_total
        "#,
    )
    .bind(cutoff_5m)
    .bind(cutoff_60m)
    .fetch_one(&state.pool)
    .await
    .map_err(ApiError::db)?;

    // Per-channel broadcast counts — one row per channel that has data. Avoids hardcoding channel
    // names so newly-tracked rooms show up automatically. The UI fills in 0 for tracked-but-empty
    // channels from its own channel list.
    let bcast_by_channel = sqlx::query(
        "SELECT channel, COUNT(*) AS count FROM kachat_broadcasts GROUP BY channel ORDER BY count DESC, channel",
    )
    .fetch_all(&state.pool)
    .await
    .map_err(ApiError::db)?
    .into_iter()
    .map(|r| ChannelCount {
        channel: r.get("channel"),
        count: r.get("count"),
    })
    .collect();

    // Chat store size is a filesystem walk — run it off the async runtime.
    let chat_dir = state.chat_data_dir.clone();
    let chat_store_bytes = tokio::task::spawn_blocking(move || dir_size(&chat_dir) as i64)
        .await
        .unwrap_or(0);

    let tx_24h = tx_24h(&state.pool, now).await;

    Ok(Json(StatsResponse {
        posts: row.get("posts"),
        replies: row.get("replies"),
        quotes: row.get("quotes"),
        reposts: row.get("reposts"),
        upvotes: row.get("upvotes"),
        downvotes: row.get("downvotes"),
        follows: row.get("follows"),
        blocks: row.get("blocks"),
        mentions: row.get("mentions"),
        hashtags: row.get("hashtags"),
        broadcasts: row.get("broadcasts"),
        newest_content_time: row.get("newest_content_time"),
        ingest_last_5m: row.get("ingest_last_5m"),
        ingest_last_60m: row.get("ingest_last_60m"),
        db_size_bytes: row.get("db_size_bytes"),
        chat_store_bytes,
        bcast_total: row.get("bcast_total"),
        bcast_by_channel,
        tx_24h,
    }))
}

// ---------------------------------------------------------------------------
// /api/broadcasts  (stored KaChat broadcasts, newest first, optionally filtered by channel)
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct BroadcastQuery {
    channel: Option<String>,
    limit: Option<i64>,
    /// Zero-based offset for numbered-page navigation (page N = offset (N-1)*limit), as in
    /// /api/moderation/recent.
    offset: Option<i64>,
}

#[derive(Serialize)]
struct BroadcastItem {
    tx_id: String,
    channel: String,
    sender_address: String,
    preview: String,
    timestamp: i64,
}

/// A page of broadcasts plus the total matching the channel filter (every stored row without
/// one), so the panel can page through a room's whole history. Every room is readable, the
/// hidden KaPlay rooms and rooms no longer followed included, so anything stored can be deleted.
#[derive(Serialize)]
struct BroadcastPage {
    total: i64,
    items: Vec<BroadcastItem>,
}

async fn get_broadcasts(
    State(state): State<AppState>,
    Query(params): Query<BroadcastQuery>,
) -> Result<Json<BroadcastPage>, ApiError> {
    let limit = params.limit.unwrap_or(25).clamp(1, 200);
    let offset = params.offset.unwrap_or(0).max(0);
    let channel = params
        .channel
        .map(|c| c.trim().to_lowercase())
        .filter(|c| !c.is_empty());

    // `$1 IS NULL` = every room.
    let total: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM kachat_broadcasts WHERE $1::TEXT IS NULL OR channel = $1",
    )
    .bind(&channel)
    .fetch_one(&state.pool)
    .await
    .map_err(ApiError::db)?;

    let rows = sqlx::query(
        "SELECT encode(transaction_id,'hex') AS tx, channel, sender_address, content, block_time \
         FROM kachat_broadcasts WHERE $1::TEXT IS NULL OR channel = $1 \
         ORDER BY block_time DESC, id DESC LIMIT $2 OFFSET $3",
    )
    .bind(&channel)
    .bind(limit)
    .bind(offset)
    .fetch_all(&state.pool)
    .await
    .map_err(ApiError::db)?;

    let items = rows
        .iter()
        .map(|row| {
            let content: String = row.get("content");
            // Preview: broadcasts may be reply/audio JSON envelopes; show a bounded snippet.
            let preview: String = content.chars().take(200).collect();
            BroadcastItem {
                tx_id: row.get("tx"),
                channel: row.get("channel"),
                sender_address: row.get("sender_address"),
                preview,
                timestamp: row.get("block_time"),
            }
        })
        .collect();
    Ok(Json(BroadcastPage { total, items }))
}

// ---------------------------------------------------------------------------
// /api/moderation/recent
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct RecentQuery {
    limit: Option<i64>,
    /// Zero-based offset for numbered-page navigation (page N = offset (N-1)*limit).
    offset: Option<i64>,
}

#[derive(Serialize)]
struct RecentItem {
    id: i64,
    transaction_id: String,
    sender_pubkey: String,
    content_type: String,
    timestamp: i64,
    preview: String,
}

/// A page of recent content plus the grand total, so the panel can render numbered page buttons.
#[derive(Serialize)]
struct RecentPage {
    total: i64,
    items: Vec<RecentItem>,
}

/// The KaChat exclusivity marker (U+2060), stripped from previews for readability.
const KACHAT_MARKER: &str = "\u{2060}";

fn decode_preview(base64_message: &str) -> String {
    let text = match general_purpose::STANDARD.decode(base64_message) {
        Ok(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
        Err(_) => return String::new(),
    };
    let stripped = text.strip_prefix(KACHAT_MARKER).unwrap_or(&text);
    let trimmed: String = stripped.chars().take(140).collect();
    trimmed
}

async fn get_recent(
    State(state): State<AppState>,
    Query(params): Query<RecentQuery>,
) -> Result<Json<RecentPage>, ApiError> {
    let limit = params.limit.unwrap_or(25).clamp(1, 200);
    let offset = params.offset.unwrap_or(0).max(0);

    // Offset pagination so the panel can jump to any numbered page. `total` drives how many page
    // buttons it shows. COUNT(*) is fine for a dashboard-sized table.
    let total: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM k_contents")
        .fetch_one(&state.pool)
        .await
        .map_err(ApiError::db)?;

    let rows = sqlx::query(
        r#"
        SELECT id, transaction_id, sender_pubkey, content_type, block_time, base64_encoded_message
        FROM k_contents
        ORDER BY block_time DESC, id DESC
        LIMIT $1 OFFSET $2
        "#,
    )
    .bind(limit)
    .bind(offset)
    .fetch_all(&state.pool)
    .await
    .map_err(ApiError::db)?;

    let items = rows
        .iter()
        .map(|row| {
            let tx: Vec<u8> = row.get("transaction_id");
            let sender: Vec<u8> = row.get("sender_pubkey");
            let msg: String = row.get("base64_encoded_message");
            RecentItem {
                id: row.get("id"),
                transaction_id: hex::encode(&tx),
                sender_pubkey: hex::encode(&sender),
                content_type: row.get("content_type"),
                timestamp: row.get("block_time"),
                preview: decode_preview(&msg),
            }
        })
        .collect();

    Ok(Json(RecentPage { total, items }))
}

// ---------------------------------------------------------------------------
// /api/moderation/remove  (dry-run preview OR atomic remove-all-by-pubkey)
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct RemoveRequest {
    pubkey: String,
    #[serde(default)]
    dry_run: bool,
}

#[derive(Serialize)]
struct RemovalStats {
    dry_run: bool,
    pubkey: String,
    mentions: i64,
    contents: i64,
    votes: i64,
    /// Others' votes and poll votes on the author's posts, which go with them.
    votes_on_posts: i64,
    broadcasts: i64,
    blocks: i64,
    follows: i64,
    total: i64,
    /// Rows of the author's in the posts denylist's archive (a listed author's posts), dropped
    /// with the rest: removing the author from the denylist then brings none of it back. Not in
    /// `total`.
    archived: i64,
}

async fn post_remove(
    State(state): State<AppState>,
    Json(req): Json<RemoveRequest>,
) -> Result<Json<RemovalStats>, ApiError> {
    let pubkey = req.pubkey.trim().to_lowercase();
    if (pubkey.len() != 66 && pubkey.len() != 64) || !pubkey.chars().all(|c| c.is_ascii_hexdigit())
    {
        return Err(ApiError::bad_request(
            "Invalid pubkey: expected 64 or 66 hex characters",
        ));
    }
    let pubkey_bytes = hex::decode(&pubkey).map_err(|_| ApiError::bad_request("Invalid pubkey hex"))?;

    // Everything the author sent on posts, under any form of the key (`02x`, `03x`, bare `x`
    // are one author to the processor), tombstoned so the processor never stores it again. A
    // preview only counts the same rows (a plain read: nothing deleted, no row locks).
    let xonly = pubkey_bytes[pubkey_bytes.len() - 32..].to_vec();
    author_purge::ensure_archive(&state.pool).await.map_err(ApiError::db)?;
    let (row, archived) = if req.dry_run {
        let row = sqlx::query(&blocklist::author_preview_sql()).bind(&xonly).fetch_one(&state.pool).await;
        let archived = sqlx::query_scalar::<_, i64>(author_purge::ARCHIVED_COUNT_SQL).bind(&xonly).fetch_one(&state.pool).await;
        (row.map_err(ApiError::db)?, archived.map_err(ApiError::db)?)
    } else {
        // A listed author's posts sit in the denylist's archive: dropped in the same transaction,
        // their tombstones kept, so removing the author from the denylist brings none of it back.
        // The archive's lock first, so a denylist change running now is waited for.
        let mut tx = state.pool.begin().await.map_err(ApiError::db)?;
        sqlx::query(author_purge::LOCK_FOR_FORGET_SQL).execute(&mut *tx).await.map_err(ApiError::db)?;
        let row = sqlx::query(&blocklist::author_purge_sql())
            .bind(&xonly)
            .bind(now_ms())
            .fetch_one(&mut *tx)
            .await
            .map_err(ApiError::db)?;
        let archived: i64 =
            sqlx::query_scalar(author_purge::FORGET_AUTHOR_SQL).bind(&xonly).fetch_one(&mut *tx).await.map_err(ApiError::db)?;
        tx.commit().await.map_err(ApiError::db)?;
        (row, archived)
    };
    if !req.dry_run {
        info!("kachat-admin executed content removal for {}", pubkey);
    }
    let count = |cte: &str| row.get::<i64, _>(cte);
    let (mentions, contents, votes, broadcasts, blocks, follows) = (
        count("d0") + count("vote_mentions"),
        count("contents"),
        count("d1"),
        count("d9"),
        count("d2"),
        count("d3"),
    );
    let votes_on_posts = count("on_posts0") + count("on_posts1");
    // Tips, edits, polls and the rest are in the total.
    let total = count("total");
    Ok(Json(RemovalStats {
        dry_run: req.dry_run,
        pubkey,
        mentions,
        contents,
        votes,
        votes_on_posts,
        broadcasts,
        blocks,
        follows,
        total,
        archived,
    }))
}

// ---------------------------------------------------------------------------
// /api/chat-import  (backfill DM history: page a block explorer, forward to the chat indexer)
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct ChatImportRequest {
    address: String,
}

#[derive(Serialize)]
struct ChatImportResponse {
    scanned: usize,
    forwarded: usize,
    imported: usize,
    skipped: usize,
    pages: usize,
    error: Option<String>,
}

#[derive(Deserialize)]
struct ExplorerOutput {
    script_public_key_address: Option<String>,
}

#[derive(Deserialize)]
struct ExplorerTx {
    transaction_id: String,
    payload: Option<String>,
    block_time: Option<i64>,
    // A transaction can appear in multiple blocks, so the explorer returns an array.
    block_hash: Option<Vec<String>>,
    outputs: Option<Vec<ExplorerOutput>>,
}

#[derive(Serialize)]
struct ImportTx {
    tx_id: String,
    payload: String,
    block_time: u64,
    block_hash: String,
    address: String,
}

#[derive(Deserialize, Default)]
struct ImportResultDto {
    imported: usize,
    skipped: usize,
}

async fn post_chat_import(
    State(state): State<AppState>,
    Json(req): Json<ChatImportRequest>,
) -> Json<ChatImportResponse> {
    // "ciph_msg:" as hex — the on-chain prefix for all Kasia messaging payloads.
    const CIPH_PREFIX: &str = "636970685f6d73673a";
    let mut resp = ChatImportResponse {
        scanned: 0,
        forwarded: 0,
        imported: 0,
        skipped: 0,
        pages: 0,
        error: None,
    };
    // A checked address of this network, in its canonical form: it goes into the explorer's
    // URL path.
    let address = match blocklist::parse_address(&req.address, is_testnet()) {
        Ok(addr) => addr.to_string(),
        Err(e) => {
            resp.error = Some(e.message);
            return Json(resp);
        }
    };

    let client = match reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .build()
    {
        Ok(c) => c,
        Err(_) => {
            resp.error = Some("http client error".into());
            return Json(resp);
        }
    };

    // Each page is forwarded as soon as it is read, so at most one page of payloads is held.
    let mut offset = 0usize;
    'pages: loop {
        let url = format!(
            "{}/addresses/{}/full-transactions?limit=500&offset={}&resolve_previous_outpoints=no",
            state.explorer_url, address, offset
        );
        let txs: Vec<ExplorerTx> = match client.get(&url).send().await {
            Ok(r) => match r.json().await {
                Ok(v) => v,
                Err(e) => {
                    resp.error = Some(format!("explorer parse error: {e}"));
                    break;
                }
            },
            Err(e) => {
                resp.error = Some(format!("explorer request error: {e}"));
                break;
            }
        };
        let n = txs.len();
        resp.scanned += n;
        resp.pages += 1;
        let mut to_import: Vec<ImportTx> = Vec::new();
        for tx in txs {
            let Some(payload) = tx.payload.filter(|p| p.starts_with(CIPH_PREFIX)) else {
                continue;
            };
            let addr = tx
                .outputs
                .as_ref()
                .and_then(|o| o.first())
                .and_then(|o| o.script_public_key_address.clone());
            let bh = tx.block_hash.as_ref().and_then(|v| v.first()).cloned();
            let (Some(bt), Some(bh), Some(addr)) = (tx.block_time, bh, addr) else {
                continue;
            };
            to_import.push(ImportTx {
                tx_id: tx.transaction_id,
                payload,
                block_time: bt as u64,
                block_hash: bh,
                address: addr,
            });
        }
        resp.forwarded += to_import.len();
        for chunk in to_import.chunks(200) {
            match with_internal_secret(client.post(&state.chat_import_url)).json(&chunk).send().await {
                Ok(r) if !r.status().is_success() => {
                    let status = r.status();
                    let body = r.text().await.unwrap_or_default();
                    resp.error = Some(upstream_failure(status, &body).1);
                    break 'pages;
                }
                Ok(r) => {
                    let dto: ImportResultDto = r.json().await.unwrap_or_default();
                    resp.imported += dto.imported;
                    resp.skipped += dto.skipped;
                }
                Err(e) => {
                    resp.error = Some(format!("chat indexer import error: {e}"));
                    break 'pages;
                }
            }
        }
        if n < 500 || resp.pages >= 40 {
            break;
        }
        offset += 500;
    }

    Json(resp)
}

// ---------------------------------------------------------------------------
// /api/chat-export + /api/chat-import-file  (full-file dump / restore, proxied to the chat indexer)
// ---------------------------------------------------------------------------

async fn get_chat_export(State(state): State<AppState>) -> axum::response::Response {
    use axum::http::header;
    let client = match reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(600))
        .build()
    {
        Ok(c) => c,
        Err(_) => return (StatusCode::INTERNAL_SERVER_ERROR, "client error").into_response(),
    };
    match with_internal_secret(client.get(&state.chat_export_url)).send().await {
        Ok(r) if r.status().is_success() => {
            // Streamed through as it arrives: a full dump can be far larger than the admin should
            // hold in memory. A reqwest response is itself an HTTP body.
            let body = axum::body::Body::new(reqwest::Body::from(r));
            (
                StatusCode::OK,
                [
                    (header::CONTENT_TYPE, "application/octet-stream"),
                    (
                        header::CONTENT_DISPOSITION,
                        "attachment; filename=\"kachat-chat-export.txt\"",
                    ),
                ],
                body,
            )
                .into_response()
        }
        _ => (StatusCode::BAD_GATEWAY, "chat indexer unreachable").into_response(),
    }
}

async fn post_chat_import_file(State(state): State<AppState>, req: axum::extract::Request) -> axum::response::Response {
    use axum::RequestExt;
    let content_length = req
        .headers()
        .get(axum::http::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<u64>().ok());
    // The route's body limit (IMPORT_FILE_BODY_LIMIT) still applies to the streamed body.
    let body = req.into_limited_body();
    let secret = std::env::var("INTERNAL_PUSH_SECRET").map(|s| s.trim().to_string()).unwrap_or_default();
    let headers: Vec<(&str, String)> = if secret.is_empty() { Vec::new() } else { vec![("x-internal-secret", secret)] };
    let sent = tokio::time::timeout(
        std::time::Duration::from_secs(1200),
        upload::post_streamed(&state.chat_import_file_url, &headers, content_length, body, IMPORT_FILE_BODY_LIMIT as u64),
    )
    .await
    .unwrap_or_else(|_| Err((StatusCode::BAD_GATEWAY, "import failed: timed out".into())));
    match sent {
        Ok(answer) => {
            let status = reqwest::StatusCode::from_u16(answer.status).unwrap_or(reqwest::StatusCode::BAD_GATEWAY);
            if !status.is_success() {
                // Plain text: the panel shows this body as the error.
                return upstream_failure(status, &answer.body).into_response();
            }
            (StatusCode::OK, answer.body).into_response()
        }
        Err(e) => e.into_response(),
    }
}

// ---------------------------------------------------------------------------
// /api/services  (per-service health for the dashboard — replaces needing Portainer)
// ---------------------------------------------------------------------------

#[derive(Serialize)]
struct ServiceHealth {
    name: String,
    status: String, // "healthy" | "degraded" | "down"
    detail: String,
}

fn svc(name: &str, status: &str, detail: String) -> ServiceHealth {
    ServiceHealth { name: name.to_string(), status: status.to_string(), detail }
}

async fn probe_http(name: &str, url: &str) -> ServiceHealth {
    let client = match reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(3))
        .build()
    {
        Ok(c) => c,
        Err(_) => return svc(name, "down", "client error".into()),
    };
    match client.get(url).send().await {
        Ok(r) if r.status().is_success() => svc(name, "healthy", "responding".into()),
        Ok(r) => svc(name, "degraded", format!("HTTP {}", r.status().as_u16())),
        Err(_) => svc(name, "down", "unreachable".into()),
    }
}

async fn get_services(State(state): State<AppState>) -> Json<Vec<ServiceHealth>> {
    let now = now_ms();
    let mut out = Vec::new();

    // Database, ingest freshness, and processor heartbeat come from one DB round-trip.
    match sqlx::query(
        "SELECT COALESCE((SELECT MAX(block_time) FROM transactions), 0) AS newest_tx, \
         (SELECT value FROM k_vars WHERE key = 'processor_heartbeat') AS hb",
    )
    .fetch_one(&state.pool)
    .await
    {
        Ok(row) => {
            out.push(svc("Database", "healthy", "connected".into()));

            let newest_tx: i64 = row.get("newest_tx");
            let lag = if newest_tx == 0 { -1 } else { now - newest_tx };
            let ingest = if newest_tx == 0 {
                svc("Ingest (blocks)", "degraded", "no transactions yet".into())
            } else if lag < 120_000 {
                svc("Ingest (blocks)", "healthy", format!("{}s behind tip", lag / 1000))
            } else {
                svc("Ingest (blocks)", "degraded", format!("{}m behind tip", lag / 60_000))
            };
            out.push(ingest);

            let hb: Option<String> = row.get("hb");
            let proc = match hb.and_then(|v| v.parse::<i64>().ok()) {
                Some(ts) => {
                    let age = now - ts;
                    if age < 90_000 {
                        svc("Processor", "healthy", format!("heartbeat {}s ago", age / 1000))
                    } else {
                        svc("Processor", "down", format!("stale {}s", age / 1000))
                    }
                }
                None => svc("Processor", "degraded", "no heartbeat yet".into()),
            };
            out.push(proc);
        }
        Err(_) => {
            out.push(svc("Database", "down", "unreachable".into()));
            out.push(svc("Ingest (blocks)", "down", "db unreachable".into()));
            out.push(svc("Processor", "down", "db unreachable".into()));
        }
    }

    // Webserver + chat indexer probed over HTTP.
    out.push(probe_http("Webserver (API)", &state.webserver_health_url).await);
    out.push(probe_http("Chat indexer", &state.chat_metrics_url).await);

    Json(out)
}

// ---------------------------------------------------------------------------
// /api/chat-metrics  (proxy the vendored kasia chat indexer's /metrics)
// ---------------------------------------------------------------------------

#[derive(Serialize)]
struct ChatMetricsResponse {
    reachable: bool,
    metrics: Option<serde_json::Value>,
}

async fn get_chat_metrics(State(state): State<AppState>) -> Json<ChatMetricsResponse> {
    let client = match reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(3))
        .build()
    {
        Ok(c) => c,
        Err(_) => return Json(ChatMetricsResponse { reachable: false, metrics: None }),
    };
    match client.get(&state.chat_metrics_url).send().await {
        Ok(resp) if resp.status().is_success() => match resp.json::<serde_json::Value>().await {
            Ok(v) => Json(ChatMetricsResponse { reachable: true, metrics: Some(v) }),
            Err(_) => Json(ChatMetricsResponse { reachable: true, metrics: None }),
        },
        // Not yet up / still building index / connection refused → reachable:false (normal).
        _ => Json(ChatMetricsResponse { reachable: false, metrics: None }),
    }
}

// ---------------------------------------------------------------------------
// /api/kaposts/denylist  (personal-mode block/mute: archive + purge + never store an author)
// ---------------------------------------------------------------------------

fn decode_pubkey(pubkey: &str) -> Result<(String, Vec<u8>), ApiError> {
    let pk = pubkey.trim().to_lowercase();
    if (pk.len() != 66 && pk.len() != 64) || !pk.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err(ApiError::bad_request(
            "Invalid pubkey: expected 64 or 66 hex characters",
        ));
    }
    let bytes = hex::decode(&pk).map_err(|_| ApiError::bad_request("Invalid pubkey hex"))?;
    Ok((pk, bytes))
}

#[derive(Serialize)]
struct DenylistItem {
    pubkey: String,
    kind: String,
    added_at: i64,
}

async fn get_denylist(State(state): State<AppState>) -> Result<Json<Vec<DenylistItem>>, ApiError> {
    let rows = sqlx::query(
        "SELECT encode(pubkey, 'hex') AS pk, kind, added_at \
         FROM kachat_kaposts_denylist ORDER BY added_at DESC",
    )
    .fetch_all(&state.pool)
    .await
    .map_err(ApiError::db)?;
    Ok(Json(
        rows.iter()
            .map(|r| DenylistItem {
                pubkey: r.get("pk"),
                kind: r.get("kind"),
                added_at: r.get("added_at"),
            })
            .collect(),
    ))
}

#[derive(Deserialize)]
struct DenylistAdd {
    pubkey: String,
    /// "block" or "mute" (informational; both stop storage, and purge into the archive until the
    /// author is removed). Defaults to "block".
    kind: Option<String>,
}

/// Said with every denylist add and remove: what a block or mute takes away, and what removing
/// it brings back.
const DENYLIST_PURGE_NOTE: &str = "Adding to the denylist (block or mute) deletes everything the author has posted, \
     keeps a copy of each row in an archive and tombstones each transaction; a second pass 20 s later takes what was \
     stored meanwhile. Removing the author puts every archived row back and lifts those tombstones, except what was \
     taken back while listed (the author's deletes, unquotes, unvotes, unfollows and unblocks, others' unvotes on \
     the posts), which is deleted again; queued posts come back failed, never relayed late. Remove-author and the \
     word filter's purge also drop what they remove from the archive. Posts the author made while listed are not \
     stored; they come back only through the processor's restart catch-up (the last hour) or a reindex, as far back \
     as the node still holds blocks. Nothing is restored while the author's address is blocked or timed out, or another form of the key is \
     still listed: the archive is kept, and removing the author again later restores it.";

/// The second pass of a denylist add runs this long after it (the processor rereads the list
/// about every 15 s), as the blocklist's and the timeouts' do.
const DENYLIST_SECOND_PASS: std::time::Duration = std::time::Duration::from_secs(20);

async fn post_denylist_add(
    State(state): State<AppState>,
    Json(req): Json<DenylistAdd>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let (pk, bytes) = decode_pubkey(&req.pubkey)?;
    let kind = match req.kind.as_deref() {
        Some("mute") => "mute",
        _ => "block",
    };
    // The entry, the archive of everything this author has already published (under any form
    // of the key) and its purge with tombstones, all or nothing; tried again when a concurrent
    // write (an unvote, a delete) fails it. Removing the entry restores the archive
    // (docs/ADDRESS_BLOCKLIST.md).
    author_purge::ensure_archive(&state.pool).await.map_err(ApiError::db)?;
    let (archived, purged) = author_purge::add(&state.pool, &bytes, kind, now_ms()).await.map_err(ApiError::db)?;
    info!("kachat-admin {kind} author {pk}: purged {purged} existing rows, {archived} archived until it is removed");

    // The processor rereads the list about every 15 s, and a post committed after the purge's
    // snapshot is not in it: a second pass archives and purges what was stored in between, as
    // for the blocklist and timeouts. Not if the author was removed in the meantime.
    let (pool, late) = (state.pool.clone(), pk.clone());
    tokio::spawn(async move {
        tokio::time::sleep(DENYLIST_SECOND_PASS).await;
        match author_purge::purge_if_listed(&pool, &bytes, now_ms()).await {
            Ok(Some((archived, purged))) if purged > 0 => {
                info!("kachat-admin {kind} author {late}: second pass purged {purged} rows, {archived} archived")
            }
            Ok(_) => {}
            Err(e) => error!("kachat-admin {kind} author {late}: second pass failed: {e}"),
        }
    });
    Ok(Json(serde_json::json!({
        "pubkey": pk,
        "kind": kind,
        "purged": purged,
        "archived": archived,
        "note": DENYLIST_PURGE_NOTE,
    })))
}

#[derive(Deserialize)]
struct DenylistRemove {
    pubkey: String,
}

/// Addresses nothing is stored from right now: the blocklist and running timeouts (the
/// processor's `BLOCKED_ADDRESSES_SQL`).
const HELD_ADDRESSES_SQL: &str = "SELECT address FROM kachat_address_blocklist UNION \
     SELECT address FROM kachat_address_timeouts WHERE expires_at > $1";

/// Taken by a restore before `address_held`: a blocklist or timeout add (or change) waits until
/// the restore commits. Reads go on.
const HOLD_ADDRESSES_SQL: &str = "LOCK TABLE kachat_address_blocklist, kachat_address_timeouts IN SHARE MODE";

/// Whether x-only key `xonly` is a blocked or timed-out address's: its archive is not restored
/// then, the address blocklist and timeouts purge for good.
async fn address_held(conn: &mut sqlx::PgConnection, xonly: &[u8]) -> Result<bool, sqlx::Error> {
    let addresses: Vec<String> = sqlx::query_scalar(HELD_ADDRESSES_SQL).bind(now_ms()).fetch_all(conn).await?;
    Ok(addresses.iter().any(|a| {
        kaspa_addresses::Address::try_from(a.trim().to_ascii_lowercase())
            .ok()
            .and_then(|addr| blocklist::xonly_key(&addr))
            .is_some_and(|k| k == xonly)
    }))
}

/// Stops refusing the author's new posts, and puts back what the add purged: every archived row,
/// with its tombstone lifted. Restores even when the entry is already gone, so an archive kept
/// while the address was blocked comes back by removing the author again.
async fn post_denylist_remove(
    State(state): State<AppState>,
    Json(req): Json<DenylistRemove>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let (pk, bytes) = decode_pubkey(&req.pubkey)?;
    let xonly = &bytes[bytes.len() - 32..];
    author_purge::ensure_archive(&state.pool).await.map_err(ApiError::db)?;
    let mut tx = author_purge::begin_restore(&state.pool).await.map_err(ApiError::db)?;
    let deleted = sqlx::query("DELETE FROM kachat_kaposts_denylist WHERE pubkey = $1")
        .bind(&bytes)
        .execute(&mut *tx)
        .await
        .map_err(ApiError::db)?
        .rows_affected();
    // A blocklist or timeout add waits for the restore (and then purges what it put back), so
    // one committed during it can't be missed by the check below.
    sqlx::query(HOLD_ADDRESSES_SQL).execute(&mut *tx).await.map_err(ApiError::db)?;
    let restored = if address_held(&mut tx, xonly).await.map_err(ApiError::db)? {
        Err("the author's address is blocked or timed out")
    } else {
        author_purge::restore(&mut tx, xonly)
            .await
            .map_err(ApiError::db)?
            .ok_or("another form of the author's key is still listed")
    };
    tx.commit().await.map_err(ApiError::db)?;
    let mut answer = serde_json::json!({ "deleted": deleted, "note": DENYLIST_PURGE_NOTE });
    match restored {
        Ok(r) => {
            info!(
                "kachat-admin removed author {pk} from the denylist: restored {} rows ({} taken back while listed, deleted \
                 again; {} queued posts failed), lifted {} tombstones",
                r.total(),
                r.retracted,
                r.held_scheduled,
                r.untombstoned
            );
            let tables: serde_json::Map<String, serde_json::Value> =
                r.rows.iter().map(|(table, n)| (table.to_string(), serde_json::json!(n))).collect();
            answer["restored"] = serde_json::json!(r.total());
            answer["restored_rows"] = serde_json::Value::Object(tables);
            answer["untombstoned"] = serde_json::json!(r.untombstoned);
            answer["retracted"] = serde_json::json!(r.retracted);
            answer["held_scheduled"] = serde_json::json!(r.held_scheduled);
        }
        Err(held) => {
            info!("kachat-admin removed author {pk} from the denylist; its archive is kept: {held}");
            answer["restored"] = serde_json::json!(0);
            answer["held"] = serde_json::json!(held);
        }
    }
    Ok(Json(answer))
}

// ---------------------------------------------------------------------------
// /api/settings  (instance identity + indexing feature toggles)
// ---------------------------------------------------------------------------

/// k_vars keys carrying operator-set text identity. Feature toggles live in the same table
/// (`feature_kaposts` / `feature_broadcasts`) and are honored by the processor's flag refresher.
async fn kv_get(pool: &PgPool, key: &str) -> Option<String> {
    sqlx::query("SELECT value FROM k_vars WHERE key = $1")
        .bind(key)
        .fetch_optional(pool)
        .await
        .ok()
        .flatten()
        .map(|r| r.get::<String, _>("value"))
}

async fn kv_set(pool: &PgPool, key: &str, value: &str) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO k_vars (key, value) VALUES ($1, $2) \
         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
    )
    .bind(key)
    .bind(value)
    .execute(pool)
    .await
    .map(|_| ())
}

/// Run `supervisorctl <action> <program>` inside this container (kachat-admin and the chat indexer
/// share the same supervisord). Returns the combined output; a non-zero exit (no access to the
/// socket, unknown program, failed start) is an Err carrying that output.
fn supervisorctl(action: &str, program: &str) -> Result<String, String> {
    let out = std::process::Command::new("supervisorctl")
        .args(["-c", "/etc/supervisord.conf", action, program])
        .output()
        .map_err(|e| format!("supervisorctl spawn failed: {e}"))?;
    let mut s = String::from_utf8_lossy(&out.stdout).into_owned();
    s.push_str(&String::from_utf8_lossy(&out.stderr));
    if out.status.success() || supervisor_answered(action, out.status.code(), &s) {
        Ok(s)
    } else {
        Err(format!("supervisorctl {action} {program} failed: {}", s.trim()))
    }
}

/// A non-zero supervisorctl exit that is an answer, not a failure: `status` exits 3 for a
/// stopped program; starting what already runs, stopping what is already stopped, and
/// restarting a stopped program (`ERROR (not running)`, then it starts it) all did the job.
fn supervisor_answered(action: &str, code: Option<i32>, output: &str) -> bool {
    match action {
        "status" => code == Some(3),
        "start" => output.contains("already started"),
        "stop" => output.contains("not running"),
        "restart" => output.contains("not running") && output.contains("started"),
        _ => false,
    }
}

/// Runs a supervisorctl action off the async runtime; the error is the message to show.
async fn supervise(action: &'static str, program: &'static str) -> Result<(), String> {
    let result = tokio::task::spawn_blocking(move || supervisorctl(action, program))
        .await
        .map_err(|e| format!("supervisorctl task: {e}"))?;
    result.map(|_| ()).inspect_err(|e| error!("kachat-admin: {e}"))
}

/// Is the chat indexer process currently running under supervisord? Asked off the async
/// runtime: supervisorctl is a blocking child process.
async fn chat_indexer_running() -> bool {
    tokio::task::spawn_blocking(|| supervisorctl("status", "chat"))
        .await
        .ok()
        .and_then(Result::ok)
        .is_some_and(|s| s.contains("RUNNING"))
}

/// Default broadcast channels — the fallback the processor uses when `k_vars['broadcast_channels']`
/// is unset. Kept in sync with `DEFAULT_BROADCAST_CHANNELS` in
/// `kachat-transaction-processor/src/k_protocol.rs` (separate crate, so duplicated here). Exposed to
/// the dashboard/panel as `available_broadcast_channels` so the UI shows suggestions without
/// hardcoding them.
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
    // Chess Tournaments transport (not a chat room). Dropping it from a saved list stops
    // chess on every client, so it has to be offered here too.
    "chess-arena",
    // KaPlay's bot game results (per-bot leaderboards), likewise.
    "chess-bots",
];

#[derive(Serialize)]
struct SettingsResponse {
    instance_name: String,
    instance_tagline: String,
    instance_url: String,
    network: String,
    feature_kaposts: bool,
    feature_broadcasts: bool,
    /// KaPlay's rooms (chess, bots, arcade), apart from the public chats.
    feature_kaplay: bool,
    /// New profile saves (the profiles follower).
    feature_profiles: bool,
    /// The word filter (/api/word-filter).
    feature_word_filter: bool,
    chat_indexer: bool,
    personal_addresses: String,
    personal_mode: bool,
    personal_group_ids: String,
    group_personal_mode: bool,
    kaposts_operator_address: String,
    kaposts_personal_mode: bool,
    // Effective tracked broadcast channels (newline-joined). Absent key => the defaults are active,
    // so this returns the defaults; a present-but-empty value means "index nothing".
    broadcast_channels: String,
    // The defaults, offered as suggestions in the UI.
    available_broadcast_channels: Vec<String>,
    /// After a save: what could not be applied (the chat indexer's supervisorctl action).
    #[serde(skip_serializing_if = "Option::is_none")]
    warning: Option<String>,
}

/// Read the personal-mode allowlist file (one address per line) into a newline-joined string.
fn read_personal_file(path: &str) -> String {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(|l| l.trim())
        .filter(|l| !l.is_empty())
        .collect::<Vec<_>>()
        .join("\n")
}

async fn get_settings(State(state): State<AppState>) -> Json<SettingsResponse> {
    let on = |v: Option<String>| v.map(|s| s.trim().to_lowercase() != "off").unwrap_or(true);
    let personal = read_personal_file(&state.personal_file);
    let personal_groups = read_personal_file(&state.personal_groups_file);
    let kaposts_op = kv_get(&state.pool, "kaposts_operator_addresses").await.unwrap_or_default();
    // Absent key => defaults are active (show them). Present (even empty "") => return verbatim.
    let broadcast_channels = kv_get(&state.pool, "broadcast_channels")
        .await
        .unwrap_or_else(|| DEFAULT_BROADCAST_CHANNELS.join("\n"));
    Json(SettingsResponse {
        instance_name: kv_get(&state.pool, "instance_name")
            .await
            .unwrap_or_else(|| "KaChat Indexer".to_string()),
        instance_tagline: kv_get(&state.pool, "instance_tagline").await.unwrap_or_default(),
        instance_url: kv_get(&state.pool, "instance_url").await.unwrap_or_default(),
        network: kv_get(&state.pool, "network").await.unwrap_or_else(|| "mainnet".to_string()),
        feature_kaposts: on(kv_get(&state.pool, "feature_kaposts").await),
        feature_broadcasts: on(kv_get(&state.pool, "feature_broadcasts").await),
        feature_kaplay: on(kv_get(&state.pool, "feature_kaplay").await),
        feature_profiles: on(kv_get(&state.pool, "feature_profiles").await),
        feature_word_filter: on(kv_get(&state.pool, "feature_word_filter").await),
        chat_indexer: chat_indexer_running().await,
        personal_mode: !personal.is_empty(),
        personal_addresses: personal,
        group_personal_mode: !personal_groups.is_empty(),
        personal_group_ids: personal_groups,
        kaposts_personal_mode: !kaposts_op.is_empty(),
        kaposts_operator_address: kaposts_op,
        broadcast_channels,
        available_broadcast_channels: DEFAULT_BROADCAST_CHANNELS.iter().map(|s| s.to_string()).collect(),
        warning: None,
    })
}

#[derive(Deserialize)]
struct SettingsUpdate {
    instance_name: Option<String>,
    instance_tagline: Option<String>,
    instance_url: Option<String>,
    feature_kaposts: Option<bool>,
    feature_broadcasts: Option<bool>,
    feature_kaplay: Option<bool>,
    feature_profiles: Option<bool>,
    feature_word_filter: Option<bool>,
    chat_indexer: Option<bool>,
    /// Newline/comma/space separated kaspa: addresses. Empty string turns personal mode off.
    personal_addresses: Option<String>,
    /// Newline/comma/space separated 64-char hex blinded group ids. Empty string turns group
    /// personal mode off.
    personal_group_ids: Option<String>,
    /// Your kaspa address(es), newline/comma separated. Their on-chain blocks auto-drive the
    /// KaPosts denylist. Empty string turns KaPosts personal mode off.
    kaposts_operator_address: Option<String>,
    /// Newline/comma/space separated broadcast channel names to index. Present-but-empty = index
    /// nothing; omit the field entirely to leave the setting unchanged (absent => defaults active).
    /// Applied by the processor within ~15s — no restart.
    broadcast_channels: Option<String>,
}

async fn post_settings(
    State(state): State<AppState>,
    Json(req): Json<SettingsUpdate>,
) -> Result<Json<SettingsResponse>, ApiError> {
    if let Some(v) = &req.instance_name {
        kv_set(&state.pool, "instance_name", v.trim()).await.map_err(ApiError::db)?;
    }
    if let Some(v) = &req.instance_tagline {
        kv_set(&state.pool, "instance_tagline", v.trim()).await.map_err(ApiError::db)?;
    }
    if let Some(v) = &req.instance_url {
        kv_set(&state.pool, "instance_url", v.trim()).await.map_err(ApiError::db)?;
    }
    if let Some(b) = req.feature_kaposts {
        kv_set(&state.pool, "feature_kaposts", if b { "on" } else { "off" }).await.map_err(ApiError::db)?;
    }
    if let Some(b) = req.feature_broadcasts {
        kv_set(&state.pool, "feature_broadcasts", if b { "on" } else { "off" }).await.map_err(ApiError::db)?;
    }
    if let Some(b) = req.feature_kaplay {
        kv_set(&state.pool, "feature_kaplay", if b { "on" } else { "off" }).await.map_err(ApiError::db)?;
    }
    if let Some(b) = req.feature_profiles {
        kv_set(&state.pool, "feature_profiles", if b { "on" } else { "off" }).await.map_err(ApiError::db)?;
    }
    if let Some(b) = req.feature_word_filter {
        kv_set(&state.pool, "feature_word_filter", if b { "on" } else { "off" }).await.map_err(ApiError::db)?;
    }
    // Personal-mode allowlist files the chat indexer reads on startup. Writing either one means we
    // must restart the chat process so it reloads — but only ONCE, even if both are saved together.
    let mut restart_chat = false;
    if let Some(raw) = &req.personal_addresses {
        // Normalize into one kaspa: address per line; write the file the chat indexer reads.
        let normalized: Vec<String> = raw
            .split(['\n', '\r', ',', ' ', '\t'])
            .map(|s| s.trim())
            .filter(|s| s.starts_with("kaspa:") || s.starts_with("kaspatest:"))
            .map(|s| s.to_string())
            .collect();
        std::fs::write(&state.personal_file, normalized.join("\n"))
            .map_err(|e| ApiError::server(&format!("write personal file: {e}")))?;
        restart_chat = true;
        info!("kachat-admin set {} personal address(es)", normalized.len());
    }
    if let Some(raw) = &req.personal_group_ids {
        // Normalize into one 64-char lowercase hex blinded group id per line (32-byte ids).
        let normalized: Vec<String> = raw
            .split(['\n', '\r', ',', ' ', '\t'])
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()))
            .collect();
        std::fs::write(&state.personal_groups_file, normalized.join("\n"))
            .map_err(|e| ApiError::server(&format!("write personal groups file: {e}")))?;
        restart_chat = true;
        info!("kachat-admin set {} personal group id(s)", normalized.len());
    }
    if let Some(raw) = &req.kaposts_operator_address {
        // Store your kaspa address(es); the processor decodes each to an x-only pubkey and
        // watches the chain for your `k:1:block`/`unblock` actions. Empty = personal mode off.
        let addrs: Vec<String> = raw
            .split(['\n', '\r', ',', ' ', '\t'])
            .map(|s| s.trim().to_string())
            .filter(|s| s.starts_with("kaspa:") || s.starts_with("kaspatest:"))
            .collect();
        kv_set(&state.pool, "kaposts_operator_addresses", &addrs.join("\n"))
            .await
            .map_err(ApiError::db)?;
        info!("kachat-admin set {} KaPosts operator address(es)", addrs.len());
    }
    if let Some(raw) = &req.broadcast_channels {
        // Runtime tracked-channel set. Normalize (trim/lowercase, non-empty, <=36 to fit the
        // kachat_broadcasts.channel VARCHAR(36) column), dedupe. No restart — the processor's k_vars
        // refresher applies it within ~15s. Present-but-empty writes "" = index nothing.
        let mut channels: Vec<String> = Vec::new();
        for tok in raw.split(['\n', '\r', ',', ' ', '\t']) {
            let c = tok.trim().to_lowercase();
            if !c.is_empty() && c.len() <= 36 && !channels.contains(&c) {
                channels.push(c);
            }
        }
        kv_set(&state.pool, "broadcast_channels", &channels.join("\n"))
            .await
            .map_err(ApiError::db)?;
        info!("kachat-admin set {} tracked broadcast channel(s)", channels.len());
    }
    // Every field is written; now the chat process. A failure here is a warning in the answer,
    // not an error: the settings above are saved either way.
    let mut warnings: Vec<String> = Vec::new();
    if let Some(action) = chat_action(req.chat_indexer, restart_chat) {
        match supervise(action, "chat").await {
            Ok(()) => info!("kachat-admin ran supervisorctl {action} chat"),
            Err(e) => warnings.push(e),
        }
    }
    let Json(mut settings) = get_settings(State(state)).await;
    if !warnings.is_empty() {
        settings.warning = Some(format!("settings saved, but {}", warnings.join("; ")));
    }
    Ok(Json(settings))
}

/// The one supervisorctl action a settings save needs for the chat indexer: start/stop the
/// whole vendored indexer (1:1 + group + payments + handshakes) when asked, and a restart when
/// a personal-mode allowlist changed so it reloads it (once, even if both were saved). A stop
/// wins over the reload; a start that also needs a reload is a restart.
fn chat_action(chat_indexer: Option<bool>, reload: bool) -> Option<&'static str> {
    match (chat_indexer, reload) {
        (Some(false), _) => Some("stop"),
        (_, true) => Some("restart"),
        (Some(true), false) => Some("start"),
        (None, false) => None,
    }
}

/// POST /api/chat/purge — proxy the chat indexer's personal-mode store wipe.
async fn post_chat_purge(State(state): State<AppState>) -> axum::response::Response {
    let client = match reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(600))
        .build()
    {
        Ok(c) => c,
        Err(_) => return (StatusCode::INTERNAL_SERVER_ERROR, "client error").into_response(),
    };
    match with_internal_secret(client.post(&state.chat_purge_url)).send().await {
        Ok(r) => {
            let status = r.status();
            let txt = r.text().await.unwrap_or_default();
            if !status.is_success() {
                // JSON `error`: the panel's kachat() helper reads `data.error`.
                let (code, msg) = upstream_failure(status, &txt);
                error!("chat store purge failed: {msg}");
                return (code, Json(serde_json::json!({ "error": msg }))).into_response();
            }
            info!("kachat-admin triggered chat store purge");
            (StatusCode::OK, txt).into_response()
        }
        Err(e) => (StatusCode::BAD_GATEWAY, format!("purge failed: {e}")).into_response(),
    }
}

// ---------------------------------------------------------------------------
// /api/broadcasts/delete  (targeted broadcast removal: by tx, by channel, or all)
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct BroadcastDelete {
    tx_id: Option<String>,
    channel: Option<String>,
    #[serde(default)]
    all: bool,
}

#[derive(Serialize)]
struct DeleteResult {
    deleted: u64,
}

#[derive(Serialize)]
struct TranslateStatus {
    /// LibreTranslate reachable + serving its language list.
    libretranslate_ok: bool,
    /// Languages currently loaded (bare BCP-47 subtags).
    languages: Vec<String>,
    /// Number of post translations cached in `post_translations`.
    cached_translations: i64,
}

/// GET /api/translate-status — ops view for the control panel (Quick-Start): is the /translate
/// backend up, which languages are loaded, and how many translations are cached. Degrades to
/// `libretranslate_ok=false` (never errors) when LibreTranslate is unreachable.
async fn get_translate_status(
    State(state): State<AppState>,
) -> Result<Json<TranslateStatus>, ApiError> {
    // Cached-translation count (fork table; tolerate its absence on older DBs → 0).
    let cached_translations: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM post_translations")
        .fetch_one(&state.pool)
        .await
        .unwrap_or(0);

    let mut libretranslate_ok = false;
    let mut languages: Vec<String> = Vec::new();
    let url = format!("{}/languages", state.libretranslate_url);
    if let Ok(client) = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(8))
        .build()
    {
        if let Ok(resp) = client.get(&url).send().await {
            if resp.status().is_success() {
                if let Ok(arr) = resp.json::<serde_json::Value>().await {
                    if let Some(list) = arr.as_array() {
                        let mut set = std::collections::BTreeSet::new();
                        for item in list {
                            if let Some(code) = item.get("code").and_then(|c| c.as_str()) {
                                set.insert(
                                    code.split(['-', '_']).next().unwrap_or(code).to_lowercase(),
                                );
                            }
                        }
                        languages = set.into_iter().collect();
                        libretranslate_ok = true;
                    }
                }
            }
        }
    }

    Ok(Json(TranslateStatus {
        libretranslate_ok,
        languages,
        cached_translations,
    }))
}

async fn post_broadcast_delete(
    State(state): State<AppState>,
    Json(req): Json<BroadcastDelete>,
) -> Result<Json<DeleteResult>, ApiError> {
    // Every deleted row is tombstoned, a whole channel or everything included.
    let res = if req.all {
        sqlx::query_scalar::<_, i64>(&tombstoned_delete("DELETE FROM kachat_broadcasts RETURNING transaction_id"))
            .bind(now_ms())
            .fetch_one(&state.pool)
            .await
    } else if let Some(ch) = req.channel.as_ref().map(|c| c.trim().to_lowercase()).filter(|c| !c.is_empty()) {
        sqlx::query_scalar::<_, i64>(&tombstoned_delete(
            "DELETE FROM kachat_broadcasts WHERE channel = $2 RETURNING transaction_id",
        ))
        .bind(now_ms())
        .bind(ch)
        .fetch_one(&state.pool)
        .await
    } else if let Some(tx) = req.tx_id.as_ref().map(|t| t.trim().to_lowercase()).filter(|t| !t.is_empty()) {
        let bytes = hex::decode(&tx).map_err(|_| ApiError::bad_request("Invalid tx id hex"))?;
        sqlx::query_scalar::<_, i64>(&tombstoned_delete(
            "DELETE FROM kachat_broadcasts WHERE transaction_id = $2 RETURNING transaction_id",
        ))
        .bind(now_ms())
        .bind(bytes)
        .fetch_one(&state.pool)
        .await
    } else {
        return Err(ApiError::bad_request("Specify tx_id, channel, or all=true"));
    };
    let deleted = res.map_err(ApiError::db)?.max(0) as u64;
    info!("kachat-admin deleted {} broadcast row(s)", deleted);
    Ok(Json(DeleteResult { deleted }))
}

/// One statement that runs `delete` (a DELETE … RETURNING transaction_id whose own parameters
/// start at $2), tombstones every transaction id it removed in `kachat_removed_txs` with
/// `removed_at` = $1, and answers the number of rows deleted.
fn tombstoned_delete(delete: &str) -> String {
    format!(
        "WITH gone AS ({delete}), \
         tombstones AS (INSERT INTO kachat_removed_txs (transaction_id, removed_at) \
           SELECT transaction_id, $1 FROM gone ON CONFLICT (transaction_id) DO NOTHING) \
         SELECT COUNT(*) FROM gone"
    )
}

// ---------------------------------------------------------------------------
// /api/kaposts/delete  (delete a single indexed content item by transaction id)
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct ContentDelete {
    tx_id: String,
}

async fn post_content_delete(
    State(state): State<AppState>,
    Json(req): Json<ContentDelete>,
) -> Result<Json<DeleteResult>, ApiError> {
    let tx = req.tx_id.trim().to_lowercase();
    let bytes = hex::decode(&tx).map_err(|_| ApiError::bad_request("Invalid tx id hex"))?;
    // k_hashtags cascade from k_contents via FK; votes/replies referencing this post remain
    // (their live counts simply no longer resolve to a stored parent). Tombstoned, so the
    // processor never stores it again.
    let deleted = sqlx::query_scalar::<_, i64>(&tombstoned_delete(
        "DELETE FROM k_contents WHERE transaction_id = $2 RETURNING transaction_id",
    ))
    .bind(now_ms())
    .bind(bytes)
    .fetch_one(&state.pool)
    .await
    .map_err(ApiError::db)?
    .max(0) as u64;
    info!("kachat-admin deleted {} content row(s) for tx {}", deleted, tx);
    Ok(Json(DeleteResult { deleted }))
}

// ---------------------------------------------------------------------------
// /api/kaposts/reindex  (recover missed KaPosts: the processor walks the node's blocks)
// ---------------------------------------------------------------------------

#[derive(Deserialize, Default)]
struct ReindexRequest {
    /// Skip blocks older than this (unix ms); absent = everything the node still holds.
    from_ms: Option<i64>,
    /// Ask even while the status still says running: for a walk that stopped with the
    /// processor and never wrote its end (kachat-audits IDX-037).
    force: Option<bool>,
}

#[derive(Serialize)]
struct ReindexView {
    /// Asked for, not picked up by the processor yet (it looks every few seconds).
    requested: bool,
    /// The processor's `kaposts_reindex_status`: state running/done/failed, counts, times.
    status: Option<serde_json::Value>,
}

async fn reindex_view(pool: &PgPool) -> Result<ReindexView, ApiError> {
    let requested = sqlx::query_scalar::<_, String>("SELECT value FROM k_vars WHERE key = 'kaposts_reindex_request'")
        .fetch_optional(pool)
        .await
        .map_err(ApiError::db)?
        .is_some();
    let status = sqlx::query_scalar::<_, String>("SELECT value FROM k_vars WHERE key = 'kaposts_reindex_status'")
        .fetch_optional(pool)
        .await
        .map_err(ApiError::db)?
        .and_then(|s| serde_json::from_str(&s).ok());
    Ok(ReindexView { requested, status })
}

async fn get_kaposts_reindex(State(state): State<AppState>) -> Result<Json<ReindexView>, ApiError> {
    Ok(Json(reindex_view(&state.pool).await?))
}

/// Asks the processor for a reindex. One at a time: refused while one runs or waits.
async fn post_kaposts_reindex(
    State(state): State<AppState>,
    Json(req): Json<ReindexRequest>,
) -> Result<Json<ReindexView>, ApiError> {
    let view = reindex_view(&state.pool).await?;
    let running = view.status.as_ref().and_then(|s| s["state"].as_str()) == Some("running");
    if (view.requested || running) && req.force != Some(true) {
        return Err(ApiError::bad_request("A reindex is already running or waiting to start."));
    }
    let value = serde_json::json!({ "requested_at": now_ms(), "from_ms": req.from_ms }).to_string();
    sqlx::query("INSERT INTO k_vars (key, value) VALUES ('kaposts_reindex_request', $1) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value")
        .bind(value)
        .execute(&state.pool)
        .await
        .map_err(ApiError::db)?;
    info!("kachat-admin: KaPosts reindex requested{}", req.from_ms.map(|f| format!(" from {f}")).unwrap_or_default());
    Ok(Json(reindex_view(&state.pool).await?))
}

// ---------------------------------------------------------------------------
// Error type
// ---------------------------------------------------------------------------

struct ApiError {
    status: StatusCode,
    message: String,
}

impl ApiError {
    fn db(e: sqlx::Error) -> Self {
        error!("database error: {}", e);
        ApiError {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: "Database error".to_string(),
        }
    }
    fn bad_request(msg: &str) -> Self {
        ApiError {
            status: StatusCode::BAD_REQUEST,
            message: msg.to_string(),
        }
    }
    fn server(msg: &str) -> Self {
        error!("server error: {}", msg);
        ApiError {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: msg.to_string(),
        }
    }
}

impl axum::response::IntoResponse for ApiError {
    fn into_response(self) -> axum::response::Response {
        (self.status, Json(serde_json::json!({ "error": self.message }))).into_response()
    }
}

#[cfg(test)]
mod settings_tests {
    use super::{chat_action, supervisor_answered, tombstoned_delete};

    #[test]
    fn a_save_runs_one_chat_action() {
        assert_eq!(chat_action(None, false), None);
        assert_eq!(chat_action(None, true), Some("restart"));
        assert_eq!(chat_action(Some(true), false), Some("start"));
        assert_eq!(chat_action(Some(true), true), Some("restart"));
        assert_eq!(chat_action(Some(false), true), Some("stop"));
        assert_eq!(chat_action(Some(false), false), Some("stop"));
    }

    #[test]
    fn supervisor_answers_are_not_failures() {
        assert!(supervisor_answered("status", Some(3), "chat STOPPED"));
        assert!(!supervisor_answered("status", Some(4), "chat: ERROR (no such process)"));
        assert!(supervisor_answered("start", Some(1), "chat: ERROR (already started)"));
        assert!(supervisor_answered("stop", Some(1), "chat: ERROR (not running)"));
        // Restarting a stopped program: the stop half fails, then it starts.
        assert!(supervisor_answered("restart", Some(1), "chat: ERROR (not running)\nchat: started"));
        assert!(!supervisor_answered("restart", Some(1), "chat: ERROR (not running)\nchat: ERROR (spawn error)"));
        assert!(!supervisor_answered("restart", Some(2), "unix:///run/supervisor.sock refused connection"));
    }

    #[test]
    fn deletes_tombstone_in_the_same_statement() {
        let sql = tombstoned_delete("DELETE FROM kachat_broadcasts WHERE channel = $2 RETURNING transaction_id");
        assert!(sql.starts_with("WITH gone AS (DELETE FROM kachat_broadcasts WHERE channel = $2 RETURNING transaction_id)"));
        assert!(sql.contains("INSERT INTO kachat_removed_txs (transaction_id, removed_at)"));
        assert!(sql.contains("SELECT transaction_id, $1 FROM gone ON CONFLICT (transaction_id) DO NOTHING"));
        assert!(sql.ends_with("SELECT COUNT(*) FROM gone"));
    }
}
