//! /api/blocklist: addresses nothing is stored from (the panel's Indexer > Manage > Block).
//!
//! The list lives in `kachat_address_blocklist`. Each process that stores data rereads it about
//! every 15 s: the transaction processor and the profiles follower from that table, the chat
//! indexer from `blocklist_file`, which is rewritten here on every change and at start. Adding an
//! address also purges what is already stored from it; removing one only stops blocking.

use axum::{Json, extract::State};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Row};
use tracing::{error, info, warn};

use crate::{ApiError, AppState, DeleteResult, is_testnet, now_ms, with_internal_secret};

pub const CREATE_TABLE: &str = "CREATE TABLE IF NOT EXISTS kachat_address_blocklist (\
     address TEXT PRIMARY KEY, note TEXT NOT NULL DEFAULT '', \
     added_at BIGINT NOT NULL DEFAULT 0, purged BIGINT NOT NULL DEFAULT 0)";

/// Longest note kept, in characters.
const MAX_NOTE_CHARS: usize = 200;

/// Room channels whose messages are game stamps (chess and arcade boards), counted as `games`.
const GAME_CHANNELS: [&str; 3] = ["chess-arena", "chess-bots", "kplay-arcade"];

/// The canonical form of `input` when it is an address of this indexer's network.
pub(crate) fn parse_address(input: &str, testnet: bool) -> Result<kaspa_addresses::Address, ApiError> {
    let addr = kaspa_addresses::Address::try_from(input.trim().to_ascii_lowercase())
        .map_err(|_| ApiError::bad_request("Not a valid Kaspa address"))?;
    let want = if testnet { kaspa_addresses::Prefix::Testnet } else { kaspa_addresses::Prefix::Mainnet };
    if addr.prefix != want {
        return Err(ApiError::bad_request(if testnet {
            "This indexer is on testnet: use a kaspatest: address"
        } else {
            "This indexer is on mainnet: use a kaspa: address"
        }));
    }
    Ok(addr)
}

/// The x-only key KaPosts records an address's posts under: a Schnorr address's 32-byte
/// payload, or an ECDSA address's compressed key (`02/03 || x`) without its first byte.
pub(crate) fn xonly_key(addr: &kaspa_addresses::Address) -> Option<Vec<u8>> {
    match addr.payload.len() {
        32 => Some(addr.payload.to_vec()),
        33 => Some(addr.payload[1..].to_vec()),
        _ => None,
    }
}

/// Rewrite the chat indexer's copy of the list (one address per line). Written to a temporary
/// file and renamed, so the indexer never reads half a list. Timeouts are not in it: they leave
/// private chats alone.
pub async fn write_file(pool: &PgPool, path: &str) -> anyhow::Result<()> {
    // One writer at a time, so two changes can't interleave their temporary files.
    static WRITING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let _writing = WRITING.lock().await;
    let rows: Vec<String> = sqlx::query_scalar("SELECT address FROM kachat_address_blocklist ORDER BY address")
        .fetch_all(pool)
        .await?;
    let mut text = rows.join("\n");
    if !text.is_empty() {
        text.push('\n');
    }
    let tmp = format!("{path}.{}.tmp", std::process::id());
    tokio::fs::write(&tmp, text).await?;
    tokio::fs::rename(&tmp, path).await?;
    Ok(())
}

#[derive(Serialize)]
struct BlockedAddress {
    address: String,
    note: String,
    added_at: i64,
    purged: i64,
}

#[derive(Serialize)]
pub struct BlocklistView {
    addresses: Vec<BlockedAddress>,
}

pub async fn get_blocklist(State(state): State<AppState>) -> Result<Json<BlocklistView>, ApiError> {
    let rows = sqlx::query(
        "SELECT address, note, added_at, purged FROM kachat_address_blocklist ORDER BY added_at DESC, address",
    )
    .fetch_all(&state.pool)
    .await
    .map_err(ApiError::db)?;
    Ok(Json(BlocklistView {
        addresses: rows
            .iter()
            .map(|r| BlockedAddress {
                address: r.get("address"),
                note: r.get("note"),
                added_at: r.get("added_at"),
                purged: r.get("purged"),
            })
            .collect(),
    }))
}

#[derive(Deserialize)]
pub struct BlocklistAdd {
    address: String,
    #[serde(default)]
    note: Option<String>,
}

#[derive(Serialize, Default)]
struct Purged {
    kaposts: i64,
    public_chats: i64,
    chats: i64,
    groups: i64,
    profiles: i64,
    games: i64,
}

impl Purged {
    fn total(&self) -> i64 {
        self.kaposts + self.public_chats + self.chats + self.groups + self.profiles + self.games
    }
}

#[derive(Serialize)]
pub struct AddResult {
    address: String,
    purged: Purged,
    total: i64,
    /// Set when part of the purge could not run (the chat indexer not answering): the address
    /// is listed and blocked all the same, and adding it again retries the purge.
    #[serde(skip_serializing_if = "Option::is_none")]
    warning: Option<String>,
}

/// POST /api/blocklist/add: list the address (or update its note), then purge what is stored
/// from it. Adding it again purges again, which also clears anything stored in the seconds
/// before every process reread the list.
pub async fn post_blocklist_add(
    State(state): State<AppState>,
    Json(req): Json<BlocklistAdd>,
) -> Result<Json<AddResult>, ApiError> {
    let addr = parse_address(&req.address, is_testnet())?;
    let address = addr.to_string();
    let note: String = req.note.as_deref().unwrap_or("").trim().chars().take(MAX_NOTE_CHARS).collect();
    sqlx::query(
        "INSERT INTO kachat_address_blocklist (address, note, added_at) VALUES ($1, $2, $3) \
         ON CONFLICT (address) DO UPDATE SET note = EXCLUDED.note",
    )
    .bind(&address)
    .bind(&note)
    .bind(now_ms())
    .execute(&state.pool)
    .await
    .map_err(ApiError::db)?;
    // The chat indexer stops storing from it before its old messages go.
    if let Err(e) = write_file(&state.pool, &state.blocklist_file).await {
        return Err(ApiError::server(&format!("could not write {}: {e}", state.blocklist_file)));
    }

    // None only if the address was removed again in this instant: nothing to purge then.
    let mut purged =
        purge_postgres(&state.pool, &address, xonly_key(&addr)).await.map_err(ApiError::db)?.unwrap_or_default();
    let warning = match purge_chats(&state, &address).await {
        Ok((chats, groups)) => {
            purged.chats = chats;
            purged.groups = groups;
            None
        }
        Err(e) => {
            warn!("blocklist: chat purge for {address} failed: {e}");
            Some(format!("chat messages not purged yet: {e}"))
        }
    };
    let total = purged.total();
    sqlx::query("UPDATE kachat_address_blocklist SET purged = purged + $2 WHERE address = $1")
        .bind(&address)
        .bind(total)
        .execute(&state.pool)
        .await
        .map_err(ApiError::db)?;
    info!("kachat-admin blocked {address} and purged {total} stored rows");

    // The processes reread the list about every 15 s: what they stored in between goes in a
    // second pass, as for timeouts. Not if the address was removed in the meantime: an unblock
    // means what it posts since is kept.
    let pool = state.pool.clone();
    let late = address.clone();
    let xonly = xonly_key(&addr);
    tokio::spawn(async move {
        tokio::time::sleep(SECOND_PASS).await;
        match purge_postgres(&pool, &late, xonly).await {
            Ok(None) => info!("kachat-admin block of {late}: removed before the second pass, skipped"),
            Ok(Some(more)) if more.total() > 0 => {
                info!("kachat-admin block of {late}: second pass purged {} rows", more.total());
                if let Err(e) = sqlx::query("UPDATE kachat_address_blocklist SET purged = purged + $2 WHERE address = $1")
                    .bind(&late)
                    .bind(more.total())
                    .execute(&pool)
                    .await
                {
                    warn!("blocklist: could not count the second pass for {late}: {e}");
                }
            }
            Ok(_) => {}
            Err(e) => warn!("blocklist: second pass for {late} failed: {e}"),
        }
    });

    Ok(Json(AddResult { address, purged, total, warning }))
}

/// The processes reread the list about every 15 s, so what they store in between is purged by a
/// second pass this long after the first.
const SECOND_PASS: std::time::Duration = std::time::Duration::from_secs(20);

/// The post tables an author's rows are purged from: the column holding the author's key, and
/// the one holding each row's transaction id (None: the row goes with its post).
const AUTHOR_TABLES: [(&str, &str, Option<&str>); 11] = [
    ("k_mentions", "sender_pubkey", None),
    ("k_votes", "sender_pubkey", Some("transaction_id")),
    ("k_blocks", "sender_pubkey", Some("transaction_id")),
    ("k_follows", "sender_pubkey", Some("transaction_id")),
    ("k_tips", "sender_pubkey", Some("transaction_id")),
    ("k_edits", "sender_pubkey", Some("transaction_id")),
    ("k_deletes", "sender_pubkey", Some("transaction_id")),
    ("k_hashtags", "sender_pubkey", None),
    ("k_poll_votes", "voter_pubkey", Some("transaction_id")),
    // Profile broadcasts.
    ("k_broadcasts", "sender_pubkey", Some("transaction_id")),
    // Its queued posts, so the scheduler doesn't relay them later.
    ("k_scheduled_posts", "pubkey", None),
];

/// What an author purge deletes, as CTEs of one statement. `$1` is the author's x-only key; its
/// three forms (`02x`, `03x`, bare `x`) are one author to the processor, so all are matched.
pub struct AuthorPurge {
    /// `contents` (the posts), their `polls` and `translations`, others' votes and poll votes on
    /// them (`on_posts0`, `on_posts1`) with those votes' notifications (`vote_mentions`), and
    /// `d0`… for AUTHOR_TABLES.
    pub ctes: Vec<String>,
    /// The CTE behind each table's count: every CTE above.
    pub counted: Vec<String>,
    /// Queries of the transaction ids removed, to tombstone (`kachat_removed_txs`).
    pub tx_ids: Vec<String>,
}

/// One CTE of the author purge: `name AS (DELETE FROM table WHERE filter RETURNING returning)`,
/// or, for a preview, the same rows selected.
struct AuthorCte {
    name: String,
    table: &'static str,
    filter: String,
    returning: String,
}

impl AuthorCte {
    fn sql(&self, delete: bool) -> String {
        let AuthorCte { name, table, filter, returning } = self;
        if delete {
            format!("{name} AS (DELETE FROM {table} WHERE {filter} RETURNING {returning})")
        } else {
            format!("{name} AS (SELECT {returning} FROM {table} WHERE {filter})")
        }
    }
}

/// The author purge's CTEs, in order, and the queries of the transaction ids it removes. The
/// row sets are disjoint (a row deleted by two CTEs is deleted by one, unpredictably, and would be
/// counted twice by a preview).
fn author_ctes() -> (Vec<AuthorCte>, Vec<String>) {
    // `kx(col)`: the key in any of its three valid forms, as an `IN` list so each table's sender
    // index can be used.
    let kx = |col: &str| format!("{col} IN ('\\x02'::bytea || $1, '\\x03'::bytea || $1, $1)");
    let cte = |name: &str, table: &'static str, filter: String, returning: &str| AuthorCte {
        name: name.to_string(),
        table,
        filter,
        returning: returning.to_string(),
    };
    let mut ctes = vec![
        cte("contents", "k_contents", kx("sender_pubkey"), "transaction_id"),
        // The posts' polls and cached translations are keyed by the posts' transaction ids, so
        // they go with them.
        cte("polls", "k_polls", "post_id IN (SELECT transaction_id FROM contents)".to_string(), "1"),
        cte("translations", "post_translations", "post_id IN (SELECT transaction_id FROM contents)".to_string(), "1"),
    ];
    // Others' votes on the posts go with them, as in timeouts::POST_DEPENDENTS. The author's own
    // are d-tables below.
    for (i, (table, col, author)) in [("k_votes", "post_id", "sender_pubkey"), ("k_poll_votes", "poll_id", "voter_pubkey")]
        .into_iter()
        .enumerate()
    {
        ctes.push(cte(
            &format!("on_posts{i}"),
            table,
            format!("{col} IN (SELECT transaction_id FROM contents) AND NOT ({})", kx(author)),
            "transaction_id",
        ));
    }
    // The notifications those votes gave the author (`content_id` is the vote). Their sender is
    // the voter, never the author, so `d0` doesn't take them.
    ctes.push(cte(
        "vote_mentions",
        "k_mentions",
        "content_type = 'vote' AND content_id IN (SELECT transaction_id FROM on_posts0)".to_string(),
        "1",
    ));
    let mut tx_ids = vec!["SELECT transaction_id FROM contents".to_string()];
    for (i, (table, col, tx_col)) in AUTHOR_TABLES.iter().enumerate() {
        let returning = tx_col.map_or("1 AS id".to_string(), |c| format!("{c} AS id"));
        ctes.push(cte(&format!("d{i}"), table, kx(col), &returning));
        if tx_col.is_some() {
            tx_ids.push(format!("SELECT id FROM d{i}"));
        }
    }
    (ctes, tx_ids)
}

pub fn author_purge() -> AuthorPurge {
    let (ctes, tx_ids) = author_ctes();
    AuthorPurge {
        counted: ctes.iter().map(|c| c.name.clone()).collect(),
        ctes: ctes.iter().map(|c| c.sql(true)).collect(),
        tx_ids,
    }
}

/// `SELECT` of each CTE's count under its name and their `total`.
fn author_counts(counted: &[String]) -> String {
    let counts: Vec<String> = counted.iter().map(|cte| format!("(SELECT COUNT(*) FROM {cte}) AS {cte}")).collect();
    let total: Vec<String> = counted.iter().map(|cte| format!("(SELECT COUNT(*) FROM {cte})")).collect();
    format!("SELECT {}, {} AS total", counts.join(", "), total.join(" + "))
}

/// One statement purging everything key `$1` (x-only) sent on posts, tombstoned with removed_at
/// `$2`. Answers each table's count under its CTE name (`contents`, `d0`…) and the `total`.
/// AUTHOR_TABLES gives `d0` mentions, `d1` votes, `d2` blocks, `d3` follows, `d9` profile
/// broadcasts.
pub fn author_purge_sql() -> String {
    let author = author_purge();
    format!(
        "WITH {}, \
         tombstones AS (INSERT INTO kachat_removed_txs (transaction_id, removed_at) \
             SELECT id, $2 FROM ({}) removed(id) ON CONFLICT (transaction_id) DO NOTHING) \
         {}",
        author.ctes.join(", "),
        author.tx_ids.join(" UNION "),
        author_counts(&author.counted),
    )
}

/// What `author_purge_sql` would remove, counted the same way under the same names, without
/// deleting or locking anything: a plain read for the remove-author preview. Only `$1`.
pub fn author_preview_sql() -> String {
    let (ctes, _) = author_ctes();
    let counted: Vec<String> = ctes.iter().map(|c| c.name.clone()).collect();
    let ctes: Vec<String> = ctes.iter().map(|c| c.sql(false)).collect();
    format!("WITH {} {}", ctes.join(", "), author_counts(&counted))
}

/// The purge statement: $1 = x-only key, $2 = address, $3 = the game channels, $4 = now (ms).
/// Every transaction removed is tombstoned, so a reindex after an unblock doesn't store it again.
fn purge_sql() -> String {
    let author = author_purge();
    let counts: Vec<String> = author.counted.iter().map(|cte| format!("(SELECT COUNT(*) FROM {cte})")).collect();
    let mut tx_ids = author.tx_ids.clone();
    tx_ids.extend(["SELECT transaction_id FROM rooms", "SELECT tx_id FROM saves", "SELECT tx_id FROM profiles"].map(String::from));
    format!(
        "WITH {}, \
         rooms AS (DELETE FROM kachat_broadcasts WHERE sender_address = $2 RETURNING channel, transaction_id), \
         saves AS (DELETE FROM profile_saves WHERE address = $2 RETURNING tx_id), \
         profiles AS (DELETE FROM names_profiles WHERE address = $2 RETURNING tx_id), \
         tombstones AS (INSERT INTO kachat_removed_txs (transaction_id, removed_at) \
             SELECT id, $4 FROM ({}) removed(id) ON CONFLICT (transaction_id) DO NOTHING) \
         SELECT {} AS kaposts, \
                (SELECT COUNT(*) FROM rooms WHERE channel <> ALL($3)) AS public_chats, \
                (SELECT COUNT(*) FROM rooms WHERE channel = ANY($3)) AS games, \
                (SELECT COUNT(*) FROM saves) + (SELECT COUNT(*) FROM profiles) AS profiles",
        author.ctes.join(", "),
        tx_ids.join(" UNION "),
        counts.join(" + "),
    )
}

/// Everything in Postgres sent from the address, in one statement (all or nothing): KaPosts by
/// its key (with its posts' polls and translations), room messages and game stamps by address,
/// its profile. Only while the address is still listed: None, and nothing purged, once it has
/// been removed (the second pass runs 20 s after the add). The entry is held (`FOR SHARE`) until
/// the purge commits, so a removal waits for it rather than racing it.
async fn purge_postgres(pool: &PgPool, address: &str, xonly: Option<Vec<u8>>) -> Result<Option<Purged>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let listed = sqlx::query_scalar::<_, i32>(STILL_LISTED_SQL)
        .bind(address)
        .fetch_optional(&mut *tx)
        .await?
        .is_some();
    if !listed {
        return Ok(None);
    }
    // An address with no x-only key (a script address) has no KaPosts: match nothing.
    let row = sqlx::query(&purge_sql())
        .bind(xonly.unwrap_or_default())
        .bind(address)
        .bind(GAME_CHANNELS.iter().map(|c| c.to_string()).collect::<Vec<_>>())
        .bind(now_ms())
        .fetch_one(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(Some(Purged {
        kaposts: row.get::<i64, _>("kaposts"),
        public_chats: row.get::<i64, _>("public_chats"),
        games: row.get::<i64, _>("games"),
        profiles: row.get::<i64, _>("profiles"),
        ..Purged::default()
    }))
}

/// Locks the address's blocklist entry for the purge's transaction; no row once it is removed.
const STILL_LISTED_SQL: &str = "SELECT 1 FROM kachat_address_blocklist WHERE address = $1 FOR SHARE";

#[derive(Deserialize)]
struct ChatPurgeCounts {
    #[serde(default)]
    chats: i64,
    #[serde(default)]
    groups: i64,
}

/// The chat indexer's purge of everything the address sent: (chats, groups) removed.
async fn purge_chats(state: &AppState, address: &str) -> anyhow::Result<(i64, i64)> {
    let client = reqwest::Client::builder().timeout(std::time::Duration::from_secs(600)).build()?;
    let resp = with_internal_secret(client.post(&state.chat_purge_sender_url))
        .json(&serde_json::json!({ "address": address }))
        .send()
        .await?;
    let status = resp.status();
    if !status.is_success() {
        let body: String = resp.text().await.unwrap_or_default().trim().chars().take(200).collect();
        error!("chat indexer purge-sender answered {status}: {body}");
        anyhow::bail!("chat indexer answered {}", status.as_u16());
    }
    let counts: ChatPurgeCounts = resp.json().await?;
    Ok((counts.chats, counts.groups))
}

#[derive(Deserialize)]
pub struct BlocklistRemove {
    address: String,
}

/// POST /api/blocklist/remove: stop blocking. What was purged does not come back.
pub async fn post_blocklist_remove(
    State(state): State<AppState>,
    Json(req): Json<BlocklistRemove>,
) -> Result<Json<DeleteResult>, ApiError> {
    // An entry that no longer parses can still be removed by its stored text.
    let address = parse_address(&req.address, is_testnet())
        .map(|a| a.to_string())
        .unwrap_or_else(|_| req.address.trim().to_ascii_lowercase());
    let deleted = sqlx::query("DELETE FROM kachat_address_blocklist WHERE address = $1")
        .bind(&address)
        .execute(&state.pool)
        .await
        .map_err(ApiError::db)?
        .rows_affected();
    if let Err(e) = write_file(&state.pool, &state.blocklist_file).await {
        return Err(ApiError::server(&format!("could not write {}: {e}", state.blocklist_file)));
    }
    if deleted > 0 {
        info!("kachat-admin unblocked {address}");
    }
    Ok(Json(DeleteResult { deleted }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn addresses_are_checked_against_the_network() {
        let main = "kaspa:qq77ha90czy6yxxjay5jj2htwgtkftgmxvl3e2m0mj4em585900cycedvprs9";
        let Ok(addr) = parse_address(&format!("  {}  ", main.to_uppercase()), false) else {
            panic!("a mainnet address, in any case, is accepted");
        };
        assert_eq!(addr.to_string(), main);
        assert!(parse_address(main, true).is_err());
        assert!(parse_address("kaspa:nope", false).is_err());
        // A Schnorr address carries its x-only key.
        assert_eq!(xonly_key(&addr).map(|k| k.len()), Some(32));
    }

    #[test]
    fn the_purge_takes_the_posts_polls_and_translations() {
        let sql = purge_sql();
        assert!(sql.starts_with("WITH contents AS (DELETE FROM k_contents WHERE "));
        assert!(sql.contains("RETURNING transaction_id)"));
        assert!(sql.contains("DELETE FROM k_polls WHERE post_id IN (SELECT transaction_id FROM contents)"));
        assert!(sql.contains("DELETE FROM post_translations WHERE post_id IN (SELECT transaction_id FROM contents)"));
        // Both count as KaPosts, with every other KaPosts table.
        let kaposts = &sql[sql.find("SELECT (SELECT COUNT(*)").unwrap()..sql.find(" AS kaposts").unwrap()];
        for cte in ["contents", "polls", "translations", "d0", "d10"] {
            assert!(kaposts.contains(&format!("FROM {cte})")), "{cte} is counted");
        }
        // Parameterised: only $1..$4, and k_contents is no longer one of the d-tables.
        assert!(!sql.contains("$5"));
        assert!(sql.contains("d10 AS (DELETE FROM k_scheduled_posts"));
        // Every transaction removed is tombstoned; rows that go with a post are not.
        assert!(sql.contains("INSERT INTO kachat_removed_txs (transaction_id, removed_at)"));
        for id in ["SELECT transaction_id FROM contents", "SELECT id FROM d1", "SELECT transaction_id FROM rooms", "SELECT tx_id FROM saves"] {
            assert!(sql.contains(id), "{id} is tombstoned");
        }
        assert!(!sql.contains("SELECT id FROM d0 ") && !sql.contains("SELECT id FROM d0)"), "mentions have no tx");
        assert!(!sql.contains("d11 AS"));
        assert_eq!(sql.matches("DELETE FROM k_contents").count(), 1);
    }

    #[test]
    fn others_votes_on_the_posts_and_their_notifications_are_purged_and_counted() {
        let sql = author_purge_sql();
        assert!(sql.contains("on_posts0 AS (DELETE FROM k_votes WHERE post_id IN (SELECT transaction_id FROM contents) AND NOT ("));
        assert!(sql.contains("on_posts1 AS (DELETE FROM k_poll_votes WHERE poll_id IN (SELECT transaction_id FROM contents)"));
        assert!(sql.contains(
            "vote_mentions AS (DELETE FROM k_mentions WHERE content_type = 'vote' AND content_id IN (SELECT transaction_id FROM on_posts0)"
        ));
        let total = &sql[sql.rfind(", (SELECT COUNT(*) FROM contents) +").unwrap()..];
        for cte in ["contents", "on_posts0", "on_posts1", "vote_mentions", "d0", "d10"] {
            assert!(total.contains(&format!("(SELECT COUNT(*) FROM {cte})")), "{cte} is in the total");
        }
        // Others' votes go with the post, not tombstoned.
        assert!(!sql.contains("FROM on_posts0 UNION") && !sql.contains("SELECT id FROM on_posts"));
    }

    #[test]
    fn the_preview_counts_the_same_rows_without_writing() {
        let preview = author_preview_sql();
        let purge = author_purge_sql();
        assert!(!preview.contains("DELETE") && !preview.contains("INSERT") && !preview.contains("UPDATE"));
        assert!(!preview.contains("$2"), "only the key is bound");
        assert!(preview.starts_with("WITH contents AS (SELECT transaction_id FROM k_contents WHERE "));
        assert!(preview.contains("on_posts0 AS (SELECT transaction_id FROM k_votes WHERE post_id IN (SELECT transaction_id FROM contents)"));
        assert!(preview.contains("d1 AS (SELECT transaction_id AS id FROM k_votes WHERE sender_pubkey IN ("));
        // The same counts under the same names, total included.
        let counts = |sql: &str| sql[sql.rfind(" SELECT (SELECT COUNT(*) FROM contents) AS contents").unwrap()..].to_string();
        assert_eq!(counts(&preview), counts(&purge));
        // Every delete has its select twin with the same filter.
        let (ctes, _) = author_ctes();
        for c in &ctes {
            assert!(purge.contains(&c.sql(true)) && preview.contains(&c.sql(false)), "{}", c.name);
        }
    }
}
