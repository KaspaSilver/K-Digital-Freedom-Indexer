//! Purging everything a posts author sent, and the posts denylist's archive of it
//! (docs/ADDRESS_BLOCKLIST.md).
//!
//! kachat-admin compiles this file too (`#[path]`), so the panel's denylist, remove-author and
//! address blocklist purge with the same statement as the processor's operator on-chain block,
//! and the denylist's archive and restore have one copy. It uses std and sqlx only.
//!
//! Only the denylist archives. Adding an author to it (the panel's block or mute, or the
//! operator's on-chain block in personal mode) saves every row the purge deletes in
//! `kachat_denylist_archive`, in the purge's transaction; removing the author puts those rows back
//! and lifts their tombstones. Remove-author, the address blocklist and timeouts purge for good.

use sqlx::{PgConnection, PgPool};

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
pub struct AuthorCte {
    pub name: String,
    pub table: &'static str,
    filter: String,
    returning: String,
    /// The column of the transaction id the purge tombstones for this CTE's rows (None: the rows
    /// go with a post, untombstoned).
    tombstoned: Option<&'static str>,
}

impl AuthorCte {
    pub fn sql(&self, delete: bool) -> String {
        let AuthorCte { name, table, filter, returning, .. } = self;
        if delete {
            format!("{name} AS (DELETE FROM {table} WHERE {filter} RETURNING {returning})")
        } else {
            format!("{name} AS (SELECT {returning} FROM {table} WHERE {filter})")
        }
    }

    /// The same rows, whole, for the archive.
    fn sql_rows(&self) -> String {
        let AuthorCte { name, table, filter, .. } = self;
        format!("{name} AS (SELECT * FROM {table} WHERE {filter})")
    }
}

/// The author purge's CTEs, in order, and the queries of the transaction ids it removes. The
/// row sets are disjoint (a row deleted by two CTEs is deleted by one, unpredictably, and would be
/// counted twice by a preview).
pub fn author_ctes() -> (Vec<AuthorCte>, Vec<String>) {
    // `kx(col)`: the key in any of its three valid forms, as an `IN` list so each table's sender
    // index can be used.
    let kx = |col: &str| format!("{col} IN ('\\x02'::bytea || $1, '\\x03'::bytea || $1, $1)");
    let cte = |name: &str, table: &'static str, filter: String, returning: &str, tombstoned: Option<&'static str>| AuthorCte {
        name: name.to_string(),
        table,
        filter,
        returning: returning.to_string(),
        tombstoned,
    };
    let mut ctes = vec![
        cte("contents", "k_contents", kx("sender_pubkey"), "transaction_id", Some("transaction_id")),
        // The posts' polls and cached translations are keyed by the posts' transaction ids, so
        // they go with them.
        cte("polls", "k_polls", "post_id IN (SELECT transaction_id FROM contents)".to_string(), "1", None),
        cte("translations", "post_translations", "post_id IN (SELECT transaction_id FROM contents)".to_string(), "1", None),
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
            None,
        ));
    }
    // The notifications those votes gave the author (`content_id` is the vote). Their sender is
    // the voter, never the author, so `d0` doesn't take them.
    ctes.push(cte(
        "vote_mentions",
        "k_mentions",
        "content_type = 'vote' AND content_id IN (SELECT transaction_id FROM on_posts0)".to_string(),
        "1",
        None,
    ));
    let mut tx_ids = vec!["SELECT transaction_id FROM contents".to_string()];
    for (i, (table, col, tx_col)) in AUTHOR_TABLES.iter().enumerate() {
        let returning = tx_col.map_or("1 AS id".to_string(), |c| format!("{c} AS id"));
        ctes.push(cte(&format!("d{i}"), table, kx(col), &returning, *tx_col));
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
pub fn author_counts(counted: &[String]) -> String {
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

/// One statement saving, whole, every row `author_purge_sql` deletes for key `$1`, archived at
/// `$2` (the same binds). Each row is kept with its table and the transaction id the purge
/// tombstones for it. Run in the purge's transaction, before it, at REPEATABLE READ, so both see
/// the same rows.
pub fn archive_sql() -> String {
    let (ctes, _) = author_ctes();
    let rows: Vec<String> = ctes
        .iter()
        .map(|c| {
            let tx_id = c.tombstoned.map_or("NULL::bytea".to_string(), |col| format!("x.{col}"));
            format!("SELECT $1::bytea, '{}', to_jsonb(x), {tx_id}, $2::bigint FROM {} x", c.table, c.name)
        })
        .collect();
    format!(
        "WITH {} \
         INSERT INTO kachat_denylist_archive (pubkey, table_name, row_data, tx_id, archived_at) {}",
        ctes.iter().map(AuthorCte::sql_rows).collect::<Vec<_>>().join(", "),
        rows.join(" UNION ALL "),
    )
}

/// The archive: rows a denylist add purged, by the author's x-only key, until the author is
/// removed. `tx_id` is the transaction id the purge tombstoned for the row, if any.
const CREATE_ARCHIVE: [&str; 2] = [
    "CREATE TABLE IF NOT EXISTS kachat_denylist_archive (\
         pubkey BYTEA NOT NULL, \
         table_name TEXT NOT NULL, \
         row_data JSONB NOT NULL, \
         tx_id BYTEA, \
         archived_at BIGINT NOT NULL)",
    "CREATE INDEX IF NOT EXISTS kachat_denylist_archive_pubkey ON kachat_denylist_archive (pubkey)",
];

static ARCHIVE_READY: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Create the archive and its index unless they exist (the processor at start, the admin before
/// its first denylist change; they start in either order). The DDL runs only when the index is
/// missing, so a start that changes nothing takes no lock. Retried once: the other process may
/// be creating it at the same moment.
pub async fn ensure_archive(pool: &PgPool) -> Result<(), sqlx::Error> {
    use std::sync::atomic::Ordering;
    if ARCHIVE_READY.load(Ordering::Relaxed) {
        return Ok(());
    }
    let mut tries = 0;
    loop {
        let created = async {
            let exists: bool = sqlx::query_scalar("SELECT to_regclass('kachat_denylist_archive_pubkey') IS NOT NULL")
                .fetch_one(pool)
                .await?;
            if !exists {
                for sql in CREATE_ARCHIVE {
                    sqlx::query(sql).execute(pool).await?;
                }
            }
            Ok::<(), sqlx::Error>(())
        }
        .await;
        match created {
            Ok(()) => {
                ARCHIVE_READY.store(true, Ordering::Relaxed);
                return Ok(());
            }
            Err(_) if tries == 0 => tries += 1,
            Err(e) => return Err(e),
        }
    }
}

/// Begins a denylist change: a REPEATABLE READ transaction holding the archive's lock, so one
/// add or removal at a time, and a removal never restores while an add purges. The lock is taken
/// before the transaction's snapshot (LOCK takes none), so each change sees what the last one
/// wrote. The archive must exist (`ensure_archive`).
pub async fn begin_change(pool: &PgPool) -> Result<sqlx::Transaction<'static, sqlx::Postgres>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    for sql in BEGIN_SQL {
        sqlx::query(sql).execute(&mut *tx).await?;
    }
    Ok(tx)
}

const BEGIN_SQL: [&str; 2] = [
    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
    "LOCK TABLE kachat_denylist_archive IN SHARE ROW EXCLUSIVE MODE",
];

/// In a transaction begun with `begin_change`: archives, then purges and tombstones, everything
/// x-only key `xonly` sent on posts. Answers (rows archived, rows purged).
pub async fn archive_and_purge(conn: &mut PgConnection, xonly: &[u8], now_ms: i64) -> Result<(u64, i64), sqlx::Error> {
    let archived = sqlx::query(&archive_sql()).bind(xonly).bind(now_ms).execute(&mut *conn).await?.rows_affected();
    let purged = sqlx::query(&author_purge_sql()).bind(xonly).bind(now_ms).fetch_one(&mut *conn).await?;
    Ok((archived, sqlx::Row::get::<i64, _>(&purged, "total")))
}

/// The tables an archive is restored to, in this order (posts before what hangs off them).
/// Every table the purge deletes from, and only these: a table name is never read from the
/// archive.
pub const RESTORE_TABLES: [&str; 14] = [
    "k_contents",
    "k_polls",
    "post_translations",
    "k_votes",
    "k_poll_votes",
    "k_mentions",
    "k_blocks",
    "k_follows",
    "k_tips",
    "k_edits",
    "k_deletes",
    "k_hashtags",
    "k_broadcasts",
    "k_scheduled_posts",
];

/// Puts key `$1`'s archived rows of `table` (one of RESTORE_TABLES) back as they were, columns by
/// name. A row whose key is taken again since is left out. One row at a time, not one JSON array
/// of them all: a prolific author's posts with pictures can be larger than a JSON value may be.
fn restore_sql(table: &str) -> String {
    format!(
        "INSERT INTO {table} SELECT r.* FROM kachat_denylist_archive a \
         CROSS JOIN LATERAL jsonb_populate_record(NULL::{table}, a.row_data) r \
         WHERE a.pubkey = $1 AND a.table_name = '{table}' ON CONFLICT DO NOTHING"
    )
}

/// Another form of the key (`02x`, `03x`, bare `x`) still on the denylist: nothing is restored.
const STILL_LISTED_SQL: &str = "SELECT EXISTS (SELECT 1 FROM kachat_kaposts_denylist \
     WHERE substring(pubkey from octet_length(pubkey) - 31) = $1)";

/// The tombstones the purge wrote for the archived rows.
const UNTOMBSTONE_SQL: &str = "DELETE FROM kachat_removed_txs WHERE transaction_id IN \
     (SELECT tx_id FROM kachat_denylist_archive WHERE pubkey = $1 AND tx_id IS NOT NULL)";

const DROP_ARCHIVE_SQL: &str = "DELETE FROM kachat_denylist_archive WHERE pubkey = $1";

/// What a restore put back.
#[derive(Default)]
pub struct Restored {
    /// Rows put back, per RESTORE_TABLES table, in its order.
    pub rows: Vec<(&'static str, u64)>,
    /// Tombstones lifted.
    pub untombstoned: u64,
}

impl Restored {
    pub fn total(&self) -> u64 {
        self.rows.iter().map(|(_, n)| n).sum()
    }
}

/// In a transaction begun with `begin_change`, after the author's denylist entry is deleted: puts
/// everything archived for x-only key `xonly` back, lifts its tombstones and empties its archive.
/// None, with the archive kept, when another form of the key is still listed.
pub async fn restore(conn: &mut PgConnection, xonly: &[u8]) -> Result<Option<Restored>, sqlx::Error> {
    let listed: bool = sqlx::query_scalar(STILL_LISTED_SQL).bind(xonly).fetch_one(&mut *conn).await?;
    if listed {
        return Ok(None);
    }
    let mut restored = Restored::default();
    for table in RESTORE_TABLES {
        let n = sqlx::query(&restore_sql(table)).bind(xonly).execute(&mut *conn).await?.rows_affected();
        restored.rows.push((table, n));
    }
    restored.untombstoned = sqlx::query(UNTOMBSTONE_SQL).bind(xonly).execute(&mut *conn).await?.rows_affected();
    sqlx::query(DROP_ARCHIVE_SQL).bind(xonly).execute(&mut *conn).await?;
    Ok(Some(restored))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_archive_saves_every_row_the_purge_deletes() {
        let sql = archive_sql();
        let (ctes, _) = author_ctes();
        assert!(!sql.contains("DELETE") && !sql.contains("UPDATE"));
        assert_eq!(sql.matches("INSERT").count(), 1);
        assert!(sql.starts_with("WITH contents AS (SELECT * FROM k_contents WHERE sender_pubkey IN ("));
        // Each CTE's rows, whole, with the same filter as its delete, under its table's name.
        let purge = author_purge_sql();
        for c in &ctes {
            assert!(purge.contains(&c.sql(true)), "{}", c.name);
            assert!(sql.contains(&c.sql_rows()), "{}", c.name);
            assert!(sql.contains(&format!("'{}', to_jsonb(x), ", c.table)), "{}", c.name);
            assert!(sql.contains(&format!(" FROM {} x", c.name)), "{}", c.name);
        }
        assert_eq!(sql.matches(" UNION ALL ").count(), ctes.len() - 1);
        // The tombstoned id with exactly the rows the purge tombstones.
        assert!(sql.contains("to_jsonb(x), x.transaction_id, $2::bigint FROM contents x"));
        assert!(sql.contains("to_jsonb(x), x.transaction_id, $2::bigint FROM d1 x"));
        assert!(sql.contains("to_jsonb(x), NULL::bytea, $2::bigint FROM d0 x"));
        assert!(sql.contains("to_jsonb(x), NULL::bytea, $2::bigint FROM on_posts0 x"));
        let tombstoned = ctes.iter().filter(|c| c.tombstoned.is_some()).count();
        let (_, tx_ids) = author_ctes();
        assert_eq!(tombstoned, tx_ids.len());
        assert!(!sql.contains("$3"));
    }

    #[test]
    fn the_restore_whitelist_is_exactly_the_purged_tables() {
        let (ctes, _) = author_ctes();
        let mut purged: Vec<&str> = ctes.iter().map(|c| c.table).collect();
        purged.sort();
        purged.dedup();
        let mut restored = RESTORE_TABLES.to_vec();
        restored.sort();
        assert_eq!(purged, restored);
        // Posts first (k_hashtags references them), what hangs off them after.
        assert_eq!(RESTORE_TABLES[0], "k_contents");
        assert!(RESTORE_TABLES.iter().position(|t| *t == "k_hashtags") > Some(0));
    }

    #[test]
    fn a_restore_names_only_its_table() {
        let sql = restore_sql("k_votes");
        assert_eq!(
            sql,
            "INSERT INTO k_votes SELECT r.* FROM kachat_denylist_archive a \
             CROSS JOIN LATERAL jsonb_populate_record(NULL::k_votes, a.row_data) r \
             WHERE a.pubkey = $1 AND a.table_name = 'k_votes' ON CONFLICT DO NOTHING"
        );
        assert!(UNTOMBSTONE_SQL.contains("pubkey = $1 AND tx_id IS NOT NULL"));
        assert!(STILL_LISTED_SQL.contains("octet_length(pubkey) - 31) = $1"));
        // The lock comes before the snapshot: right after the isolation level.
        assert_eq!(BEGIN_SQL[0], "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ");
        assert!(BEGIN_SQL[1].starts_with("LOCK TABLE kachat_denylist_archive"));
    }
}

/// Add, archive, purge and restore against a real Postgres: `KACHAT_TEST_DB=postgres://… cargo
/// test denylist_archive -- --ignored`. Uses its own tables, shaped like the live ones, in a
/// fresh schema.
#[cfg(test)]
mod denylist_archive_tests {
    use super::*;
    use sqlx::Row;

    const AUTHOR: [u8; 32] = [0xaa; 32];
    const OTHER: [u8; 32] = [0xbb; 32];

    async fn pool() -> PgPool {
        let url = std::env::var("KACHAT_TEST_DB").expect("KACHAT_TEST_DB");
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .after_connect(|conn, _| {
                Box::pin(async move { sqlx::query("SET search_path TO denylist_archive_test").execute(conn).await.map(|_| ()) })
            })
            .connect(&url)
            .await
            .unwrap();
        for sql in [
            "DROP SCHEMA IF EXISTS denylist_archive_test CASCADE",
            "CREATE SCHEMA denylist_archive_test",
            "CREATE TABLE k_contents (id BIGSERIAL PRIMARY KEY, transaction_id BYTEA NOT NULL UNIQUE, \
             block_time BIGINT NOT NULL, sender_pubkey BYTEA NOT NULL, sender_signature BYTEA NOT NULL, \
             base64_encoded_message TEXT NOT NULL, content_type VARCHAR(10) NOT NULL, \
             referenced_content_id BYTEA, edited_at BIGINT, message_text TEXT, mentions BYTEA[], seen TIMESTAMPTZ)",
            "CREATE TABLE k_polls (post_id BYTEA PRIMARY KEY, options TEXT NOT NULL, closes_at BIGINT NOT NULL, block_time BIGINT NOT NULL)",
            "CREATE TABLE post_translations (post_id BYTEA NOT NULL, target_lang TEXT NOT NULL, source_lang TEXT NOT NULL, \
             text TEXT NOT NULL, created_at BIGINT NOT NULL, source_hash BYTEA, PRIMARY KEY (post_id, target_lang))",
            "CREATE TABLE k_votes (id BIGSERIAL PRIMARY KEY, transaction_id BYTEA NOT NULL UNIQUE, block_time BIGINT NOT NULL, \
             sender_pubkey BYTEA NOT NULL, sender_signature BYTEA NOT NULL, post_id BYTEA NOT NULL, vote VARCHAR(10) NOT NULL)",
            "CREATE UNIQUE INDEX kachat_votes_one_per_sender ON k_votes \
             (post_id, substring(sender_pubkey from octet_length(sender_pubkey) - 31))",
            "CREATE TABLE k_poll_votes (transaction_id BYTEA PRIMARY KEY, poll_id BYTEA NOT NULL, voter_pubkey BYTEA NOT NULL, \
             option_index INTEGER NOT NULL, block_time BIGINT NOT NULL, sender_signature BYTEA NOT NULL)",
            "CREATE TABLE k_mentions (id BIGSERIAL PRIMARY KEY, content_id BYTEA NOT NULL, content_type VARCHAR(10) NOT NULL, \
             mentioned_pubkey BYTEA NOT NULL, block_time BIGINT NOT NULL, sender_pubkey BYTEA)",
            "CREATE TABLE k_blocks (id BIGSERIAL PRIMARY KEY, transaction_id BYTEA NOT NULL UNIQUE, block_time BIGINT NOT NULL, \
             sender_pubkey BYTEA NOT NULL, sender_signature BYTEA NOT NULL, blocking_action VARCHAR(10) NOT NULL, \
             blocked_user_pubkey BYTEA NOT NULL)",
            "CREATE TABLE k_follows (id BIGSERIAL PRIMARY KEY, transaction_id BYTEA NOT NULL UNIQUE, block_time BIGINT NOT NULL, \
             sender_pubkey BYTEA NOT NULL, sender_signature BYTEA NOT NULL, following_action VARCHAR(10) NOT NULL, \
             followed_user_pubkey BYTEA NOT NULL)",
            "CREATE TABLE k_tips (id BIGSERIAL PRIMARY KEY, transaction_id BYTEA NOT NULL UNIQUE, block_time BIGINT NOT NULL, \
             sender_pubkey BYTEA NOT NULL, sender_signature BYTEA NOT NULL, post_id BYTEA NOT NULL, author_pubkey BYTEA NOT NULL, \
             amount BIGINT NOT NULL)",
            "CREATE TABLE k_edits (id BIGSERIAL PRIMARY KEY, transaction_id BYTEA NOT NULL UNIQUE, block_time BIGINT NOT NULL, \
             sender_pubkey BYTEA NOT NULL, sender_signature BYTEA NOT NULL, post_id BYTEA NOT NULL, base64_encoded_message TEXT NOT NULL)",
            "CREATE TABLE k_deletes (id BIGSERIAL PRIMARY KEY, transaction_id BYTEA NOT NULL UNIQUE, block_time BIGINT NOT NULL, \
             sender_pubkey BYTEA NOT NULL, post_id BYTEA NOT NULL)",
            "CREATE TABLE k_hashtags (id BIGSERIAL PRIMARY KEY, sender_pubkey BYTEA NOT NULL, content_id BYTEA NOT NULL \
             REFERENCES k_contents (transaction_id) ON DELETE CASCADE, block_time BIGINT NOT NULL, hashtag VARCHAR(30) NOT NULL)",
            "CREATE TABLE k_broadcasts (id BIGSERIAL PRIMARY KEY, transaction_id BYTEA NOT NULL UNIQUE, block_time BIGINT NOT NULL, \
             sender_pubkey BYTEA NOT NULL, sender_signature BYTEA NOT NULL, base64_encoded_nickname TEXT NOT NULL DEFAULT '', \
             base64_encoded_profile_image TEXT, base64_encoded_message TEXT NOT NULL, nickname_text TEXT)",
            "CREATE TABLE k_scheduled_posts (tx_id BYTEA PRIMARY KEY, pubkey BYTEA NOT NULL, not_before BIGINT NOT NULL, \
             transaction_json TEXT NOT NULL, post_content TEXT, status VARCHAR(16) NOT NULL DEFAULT 'scheduled', \
             submitted_at BIGINT, error TEXT, created_at BIGINT NOT NULL)",
            "CREATE TABLE kachat_removed_txs (transaction_id BYTEA PRIMARY KEY, removed_at BIGINT NOT NULL DEFAULT 0)",
            "CREATE TABLE kachat_kaposts_denylist (pubkey BYTEA PRIMARY KEY, kind VARCHAR(8) NOT NULL DEFAULT 'block', \
             added_at BIGINT NOT NULL DEFAULT 0)",
        ] {
            sqlx::query(sql).execute(&pool).await.unwrap();
        }
        pool
    }

    /// Every table's rows, whole and in a fixed order, as text.
    async fn snapshot(pool: &PgPool) -> Vec<(String, Vec<String>)> {
        let mut all = Vec::new();
        for table in RESTORE_TABLES.iter().chain(["kachat_removed_txs"].iter()) {
            let rows: Vec<String> = sqlx::query_scalar(&format!("SELECT t::text FROM {table} t ORDER BY t::text"))
                .fetch_all(pool)
                .await
                .unwrap();
            all.push((table.to_string(), rows));
        }
        all
    }

    async fn count(pool: &PgPool, sql: &str) -> i64 {
        sqlx::query_scalar(sql).fetch_one(pool).await.unwrap()
    }

    #[tokio::test]
    #[ignore]
    async fn denylist_archive_round_trip() {
        let pool = pool().await;
        ensure_archive(&pool).await.unwrap();
        ensure_archive(&pool).await.unwrap();
        let author = |form: u8| -> Vec<u8> {
            if form == 0 { AUTHOR.to_vec() } else { [vec![form], AUTHOR.to_vec()].concat() }
        };
        let seed = [
            // Two posts (one under the 03 form of the key, one bare), with arrays, a timestamp
            // and NULLs; a post by someone else.
            ("INSERT INTO k_contents (transaction_id, block_time, sender_pubkey, sender_signature, base64_encoded_message, \
              content_type, referenced_content_id, edited_at, message_text, mentions, seen) VALUES \
              ('\\x01', 10, $1, '\\xdead', 'aGk=', 'post', NULL, 12, 'hi #kas', ARRAY['\\x0102'::bytea, '\\x'::bytea], '2026-12-06 10:11:12.345678+00'), \
              ('\\x02', 11, $2, '\\xbeef', 'cG9sbA==', 'poll', '\\x09', NULL, NULL, NULL, NULL), \
              ('\\x03', 12, $3, '\\x00', 'b3RoZXI=', 'post', NULL, NULL, 'other', NULL, NULL)", true),
            ("INSERT INTO k_polls VALUES ('\\x02', '[\"a\",\"b\"]', 99, 11)", false),
            ("INSERT INTO post_translations VALUES ('\\x01', 'de', 'en', 'hallo', 5, '\\xff'), ('\\x03', 'de', 'en', 'x', 5, NULL)", false),
            // Others' votes and poll votes on the posts, and the author's own vote on the other post.
            ("INSERT INTO k_votes (transaction_id, block_time, sender_pubkey, sender_signature, post_id, vote) VALUES \
              ('\\x11', 13, $3, '\\x01', '\\x01', 'upvote'), ('\\x12', 14, $1, '\\x02', '\\x03', 'downvote')", true),
            ("INSERT INTO k_poll_votes VALUES ('\\x21', '\\x02', $3, 1, 15, '\\x03')", true),
            ("INSERT INTO k_mentions (content_id, content_type, mentioned_pubkey, block_time, sender_pubkey) VALUES \
              ('\\x11', 'vote', $1, 13, $3), ('\\x01', 'post', $3, 10, $1), ('\\x03', 'post', $1, 12, $3)", true),
            ("INSERT INTO k_blocks (transaction_id, block_time, sender_pubkey, sender_signature, blocking_action, blocked_user_pubkey) \
              VALUES ('\\x31', 16, $1, '\\x04', 'block', $3)", true),
            ("INSERT INTO k_follows (transaction_id, block_time, sender_pubkey, sender_signature, following_action, followed_user_pubkey) \
              VALUES ('\\x32', 17, $2, '\\x05', 'follow', $3)", true),
            ("INSERT INTO k_tips (transaction_id, block_time, sender_pubkey, sender_signature, post_id, author_pubkey, amount) \
              VALUES ('\\x33', 18, $1, '\\x06', '\\x03', $3, 123456789012)", true),
            ("INSERT INTO k_edits (transaction_id, block_time, sender_pubkey, sender_signature, post_id, base64_encoded_message) \
              VALUES ('\\x34', 19, $1, '\\x07', '\\x01', 'aGkh')", true),
            ("INSERT INTO k_deletes (transaction_id, block_time, sender_pubkey, post_id) VALUES ('\\x35', 20, $1, '\\x09')", true),
            ("INSERT INTO k_hashtags (sender_pubkey, content_id, block_time, hashtag) VALUES ($1, '\\x01', 10, 'kas')", true),
            ("INSERT INTO k_broadcasts (transaction_id, block_time, sender_pubkey, sender_signature, base64_encoded_message, nickname_text) \
              VALUES ('\\x36', 21, $1, '\\x08', 'cHJvZmlsZQ==', 'Ann')", true),
            ("INSERT INTO k_scheduled_posts (tx_id, pubkey, not_before, transaction_json, created_at) \
              VALUES ('\\x37', $2, 99, '{}', 1)", true),
            // A tombstone from elsewhere stays.
            ("INSERT INTO kachat_removed_txs VALUES ('\\x99', 1)", false),
        ];
        for (sql, binds) in seed {
            let q = sqlx::query(sql);
            let q = if binds { q.bind(author(3)).bind(author(0)).bind(OTHER.to_vec()) } else { q };
            q.execute(&pool).await.unwrap();
        }
        let before = snapshot(&pool).await;

        // Add: the entry, the archive and the purge in one transaction.
        let mut conn = begin_change(&pool).await.unwrap();
        sqlx::query("INSERT INTO kachat_kaposts_denylist (pubkey, kind, added_at) VALUES ($1, 'mute', 1)")
            .bind(author(2))
            .execute(&mut *conn)
            .await
            .unwrap();
        let (archived, purged) = archive_and_purge(&mut conn, &AUTHOR, 1000).await.unwrap();
        conn.commit().await.unwrap();
        assert_eq!(archived as i64, purged);
        // 2 posts, poll, translation, others' vote, poll vote and vote mention, the author's
        // mention, vote, block, follow, tip, edit, delete, hashtag, profile, queued post.
        assert_eq!(archived, 17);
        assert_eq!(count(&pool, "SELECT COUNT(*) FROM k_contents").await, 1);
        assert_eq!(count(&pool, "SELECT COUNT(*) FROM k_mentions").await, 1);
        assert_eq!(count(&pool, "SELECT COUNT(*) FROM post_translations").await, 1);
        // Tombstoned: the posts and the author's own transactions, not others' votes.
        let tombstones: Vec<Vec<u8>> =
            sqlx::query_scalar("SELECT transaction_id FROM kachat_removed_txs ORDER BY 1").fetch_all(&pool).await.unwrap();
        let ids: Vec<Vec<u8>> = [1u8, 2, 0x12, 0x31, 0x32, 0x33, 0x34, 0x35, 0x36, 0x99].iter().map(|b| vec![*b]).collect();
        assert_eq!(tombstones, ids);
        assert_eq!(count(&pool, "SELECT COUNT(*) FROM kachat_denylist_archive WHERE tx_id IS NOT NULL").await, 9);

        // Removing one form of the key while another is listed restores nothing.
        sqlx::query("INSERT INTO kachat_kaposts_denylist (pubkey, kind, added_at) VALUES ($1, 'block', 1)")
            .bind(author(0))
            .execute(&pool)
            .await
            .unwrap();
        let mut conn = begin_change(&pool).await.unwrap();
        sqlx::query("DELETE FROM kachat_kaposts_denylist WHERE pubkey = $1").bind(author(2)).execute(&mut *conn).await.unwrap();
        assert!(restore(&mut conn, &AUTHOR).await.unwrap().is_none());
        conn.commit().await.unwrap();
        assert_eq!(count(&pool, "SELECT COUNT(*) FROM kachat_denylist_archive").await, 17);

        // Removing the last one puts every row back as it was, and lifts its tombstones.
        let mut conn = begin_change(&pool).await.unwrap();
        sqlx::query("DELETE FROM kachat_kaposts_denylist WHERE pubkey = $1").bind(author(0)).execute(&mut *conn).await.unwrap();
        let restored = restore(&mut conn, &AUTHOR).await.unwrap().unwrap();
        conn.commit().await.unwrap();
        assert_eq!(restored.total(), 17);
        assert_eq!(restored.untombstoned, 9);
        assert_eq!(restored.rows[0], ("k_contents", 2));
        assert_eq!(snapshot(&pool).await, before);
        assert_eq!(count(&pool, "SELECT COUNT(*) FROM kachat_denylist_archive").await, 0);
        // The ids are the old ones, and the sequences go on past them.
        let ids: Vec<i64> = sqlx::query_scalar("SELECT id FROM k_contents ORDER BY id").fetch_all(&pool).await.unwrap();
        assert_eq!(ids, vec![1, 2, 3]);

        // Again: a row taken since (the same post stored again) is left as it is.
        let mut conn = begin_change(&pool).await.unwrap();
        archive_and_purge(&mut conn, &AUTHOR, 2000).await.unwrap();
        conn.commit().await.unwrap();
        sqlx::query(
            "INSERT INTO k_contents (transaction_id, block_time, sender_pubkey, sender_signature, base64_encoded_message, content_type) \
             VALUES ('\\x02', 11, $1, '\\xbeef', 'cG9sbA==', 'poll')",
        )
        .bind(author(0))
        .execute(&pool)
        .await
        .unwrap();
        let mut conn = begin_change(&pool).await.unwrap();
        let restored = restore(&mut conn, &AUTHOR).await.unwrap().unwrap();
        conn.commit().await.unwrap();
        assert_eq!(restored.rows[0], ("k_contents", 1));
        assert_eq!(restored.total(), 16);
        let row = sqlx::query("SELECT COUNT(*) AS n, MAX(id) AS id FROM k_contents").fetch_one(&pool).await.unwrap();
        assert_eq!(row.get::<i64, _>("n"), 3);
        assert_eq!(row.get::<i64, _>("id"), 4);

        // An author with nothing stored: nothing archived, nothing restored.
        let mut conn = begin_change(&pool).await.unwrap();
        assert_eq!(archive_and_purge(&mut conn, &[0xcc; 32], 3000).await.unwrap(), (0, 0));
        let restored = restore(&mut conn, &[0xcc; 32]).await.unwrap().unwrap();
        conn.commit().await.unwrap();
        assert_eq!((restored.total(), restored.untombstoned), (0, 0));
    }
}
