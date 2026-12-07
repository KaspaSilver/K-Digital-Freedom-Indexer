//! Purging everything a posts author sent, and the posts denylist's archive of it
//! (docs/ADDRESS_BLOCKLIST.md).
//!
//! kachat-admin compiles this file too (`#[path]`), so the panel's denylist, remove-author and
//! address blocklist purge with the same statement as the processor's operator on-chain block,
//! and the denylist's archive and restore have one copy. It uses std and sqlx only.
//!
//! Only the denylist archives. Adding an author to it (the panel's block or mute, or the
//! operator's on-chain block in personal mode) saves every row the purge deletes in
//! `kachat_denylist_archive`, in the purge's transaction; removing the author puts those rows back,
//! deletes again what was taken back meanwhile (`retract`), and lifts their tombstones.
//! Remove-author, the address blocklist and timeouts purge for good; remove-author and the word
//! filter's purge also drop what they remove from the archive.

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

/// Begins a denylist add: a REPEATABLE READ transaction holding the archive's lock, so one
/// add or removal at a time, and a removal never restores while an add purges. The lock is taken
/// before the transaction's snapshot (LOCK takes none), so each change sees what the last one
/// wrote. The archive must exist (`ensure_archive`).
pub async fn begin_change(pool: &PgPool) -> Result<sqlx::Transaction<'static, sqlx::Postgres>, sqlx::Error> {
    begin_with(pool, &BEGIN_SQL).await
}

/// Begins a denylist removal (`restore`): the same lock, at READ COMMITTED. Each statement then
/// sees what is committed when it runs, so a row stored again since the archive was written
/// (the same post, a newer vote) is skipped by `ON CONFLICT DO NOTHING` instead of failing the
/// whole restore with a serialization error.
pub async fn begin_restore(pool: &PgPool) -> Result<sqlx::Transaction<'static, sqlx::Postgres>, sqlx::Error> {
    begin_with(pool, &BEGIN_RESTORE_SQL).await
}

async fn begin_with(pool: &PgPool, sqls: &[&str]) -> Result<sqlx::Transaction<'static, sqlx::Postgres>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    for sql in sqls {
        sqlx::query(sql).execute(&mut *tx).await?;
    }
    Ok(tx)
}

const BEGIN_SQL: [&str; 2] = [
    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
    "LOCK TABLE kachat_denylist_archive IN SHARE ROW EXCLUSIVE MODE",
];

const BEGIN_RESTORE_SQL: [&str; 2] = [
    "SET TRANSACTION ISOLATION LEVEL READ COMMITTED",
    "LOCK TABLE kachat_denylist_archive IN SHARE ROW EXCLUSIVE MODE",
];

/// How often a denylist add is tried when a concurrent write fails its REPEATABLE READ
/// transaction (an unvote or a delete of one of the author's rows while it purges).
pub const TRIES: u32 = 3;

/// A serialization failure or a deadlock: the transaction can simply be tried again.
pub fn retryable(e: &sqlx::Error) -> bool {
    e.as_database_error().and_then(|d| d.code()).is_some_and(|code| code == "40001" || code == "40P01")
}

/// In a transaction begun with `begin_change`: archives, then purges and tombstones, everything
/// x-only key `xonly` sent on posts. Answers (rows archived, rows purged).
pub async fn archive_and_purge(conn: &mut PgConnection, xonly: &[u8], now_ms: i64) -> Result<(u64, i64), sqlx::Error> {
    let archived = sqlx::query(&archive_sql()).bind(xonly).bind(now_ms).execute(&mut *conn).await?.rows_affected();
    let purged = sqlx::query(&author_purge_sql()).bind(xonly).bind(now_ms).fetch_one(&mut *conn).await?;
    Ok((archived, sqlx::Row::get::<i64, _>(&purged, "total")))
}

/// The x-only key of a listed pubkey (`02x`, `03x` or bare `x`): its last 32 bytes.
fn xonly_of(pubkey: &[u8]) -> &[u8] {
    &pubkey[pubkey.len().saturating_sub(32)..]
}

/// The panel's denylist add: lists `pubkey` (as given) as `kind`, and archives and purges
/// everything its key sent, all or nothing. Tried `TRIES` times when a concurrent write fails
/// the transaction. Answers (rows archived, rows purged).
pub async fn add(pool: &PgPool, pubkey: &[u8], kind: &str, now_ms: i64) -> Result<(u64, i64), sqlx::Error> {
    let mut tries = 1;
    loop {
        let done = async {
            let mut tx = begin_change(pool).await?;
            sqlx::query(
                "INSERT INTO kachat_kaposts_denylist (pubkey, kind, added_at) VALUES ($1, $2, $3) \
                 ON CONFLICT (pubkey) DO UPDATE SET kind = EXCLUDED.kind",
            )
            .bind(pubkey)
            .bind(kind)
            .bind(now_ms)
            .execute(&mut *tx)
            .await?;
            let counts = archive_and_purge(&mut tx, xonly_of(pubkey), now_ms).await?;
            tx.commit().await?;
            Ok::<_, sqlx::Error>(counts)
        }
        .await;
        match done {
            Err(e) if tries < TRIES && retryable(&e) => tries += 1,
            done => return done,
        }
    }
}

/// The denylist entry `$1` (as listed), held until the change commits.
const ENTRY_LISTED_SQL: &str = "SELECT 1 FROM kachat_kaposts_denylist WHERE pubkey = $1 FOR SHARE";

/// While entry `pubkey` (as listed) is still on the denylist: archives and purges what its key
/// sent since the last pass. The second pass after an add (the processes reread the list about
/// every 15 s, and a post committed after the add's snapshot is not in it), and the retry of an
/// operator's on-chain block whose purge failed. None, and nothing done, once the entry is gone.
/// Tried `TRIES` times when a concurrent write fails the transaction.
pub async fn purge_if_listed(pool: &PgPool, pubkey: &[u8], now_ms: i64) -> Result<Option<(u64, i64)>, sqlx::Error> {
    let mut tries = 1;
    loop {
        let done = async {
            let mut tx = begin_change(pool).await?;
            if sqlx::query(ENTRY_LISTED_SQL).bind(pubkey).fetch_optional(&mut *tx).await?.is_none() {
                return Ok(None);
            }
            let counts = archive_and_purge(&mut tx, xonly_of(pubkey), now_ms).await?;
            tx.commit().await?;
            Ok::<_, sqlx::Error>(Some(counts))
        }
        .await;
        match done {
            Err(e) if tries < TRIES && retryable(&e) => tries += 1,
            done => return done,
        }
    }
}

/// `purge_if_listed` for every listed entry: at the processor's start, for a pass that a restart
/// cut short (an operator's on-chain block whose purge failed, a second pass not run yet).
/// Answers the entries and the rows purged.
pub async fn purge_listed(pool: &PgPool, now_ms: i64) -> Result<(usize, i64), sqlx::Error> {
    let listed: Vec<Vec<u8>> = sqlx::query_scalar("SELECT pubkey FROM kachat_kaposts_denylist").fetch_all(pool).await?;
    let mut purged = 0;
    for pubkey in &listed {
        if let Some((_, n)) = purge_if_listed(pool, pubkey, now_ms).await? {
            purged += n;
        }
    }
    Ok((listed.len(), purged))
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

/// The column a restore answers for each row it put back, for the tables whose rows can have
/// been taken back while the author was listed (`retract`).
fn restored_key(table: &str) -> Option<&'static str> {
    match table {
        "k_contents" | "k_votes" | "k_blocks" | "k_follows" => Some("transaction_id"),
        "k_scheduled_posts" => Some("tx_id"),
        _ => None,
    }
}

/// A column name as an SQL identifier.
fn quoted(column: &str) -> String {
    format!("\"{}\"", column.replace('"', "\"\""))
}

/// Puts key `$1`'s archived rows of `table` (one of RESTORE_TABLES) back, those whose JSON has
/// exactly the keys `$2` (sorted), into `columns`: the table's columns among those keys. A
/// column the row has no key for (added to the table after the archive) is left out and takes
/// its default; a key the table no longer has is dropped. A row whose key is taken again since
/// is left out, and so is a hashtag whose post is not there (its foreign key). One row at a time,
/// not one JSON array of them all: a prolific author's posts with pictures can be larger than a
/// JSON value may be. `columns` come from the catalog, never from the archive.
fn restore_sql(table: &str, columns: &[String]) -> String {
    let names: Vec<String> = columns.iter().map(|c| quoted(c)).collect();
    let values: Vec<String> = columns.iter().map(|c| format!("r.{}", quoted(c))).collect();
    let parent = if table == "k_hashtags" {
        " AND EXISTS (SELECT 1 FROM k_contents c WHERE c.transaction_id = r.content_id)"
    } else {
        ""
    };
    let returning = restored_key(table).map_or(String::new(), |key| format!(" RETURNING {key}"));
    format!(
        "INSERT INTO {table} ({}) SELECT {} FROM kachat_denylist_archive a \
         CROSS JOIN LATERAL jsonb_populate_record(NULL::{table}, a.row_data) r \
         WHERE a.pubkey = $1 AND a.table_name = '{table}' \
         AND ARRAY(SELECT jsonb_object_keys(a.row_data) ORDER BY 1) = $2::text[]{parent} \
         ON CONFLICT DO NOTHING{returning}",
        names.join(", "),
        values.join(", "),
    )
}

/// The key sets of key `$1`'s archived rows of table `$2`, each sorted: one unless the table
/// changed between two archives.
const KEY_SETS_SQL: &str = "SELECT DISTINCT ARRAY(SELECT jsonb_object_keys(row_data) ORDER BY 1) \
     FROM kachat_denylist_archive WHERE pubkey = $1 AND table_name = $2";

/// Table `$1`'s columns a row can be written to, in order (generated ones are computed).
const COLUMNS_SQL: &str = "SELECT attname::text FROM pg_attribute WHERE attrelid = $1::regclass \
     AND attnum > 0 AND NOT attisdropped AND attgenerated = '' ORDER BY attnum";

/// Another form of the key (`02x`, `03x`, bare `x`) still on the denylist: nothing is restored.
const STILL_LISTED_SQL: &str = "SELECT EXISTS (SELECT 1 FROM kachat_kaposts_denylist \
     WHERE substring(pubkey from octet_length(pubkey) - 31) = $1)";

/// The tombstones the purge wrote for the archived rows.
const UNTOMBSTONE_SQL: &str = "DELETE FROM kachat_removed_txs WHERE transaction_id IN \
     (SELECT tx_id FROM kachat_denylist_archive WHERE pubkey = $1 AND tx_id IS NOT NULL)";

const DROP_ARCHIVE_SQL: &str = "DELETE FROM kachat_denylist_archive WHERE pubkey = $1";

/// Whether post `$1`'s own author `$2` (as stored) signed a delete for it (IDX-039). The
/// processor's `drop_if_deleted` asks it of a post it just saved, a restore of the posts it put
/// back: a post deleted while its author was listed stays deleted.
pub const DELETED_BY_AUTHOR_SQL: &str =
    "SELECT 1 FROM kachat_delete_tombstones WHERE post_id = $1 AND sender_pubkey = $2 LIMIT 1";

/// The restored posts `$1` whose own author signed a delete for them (`DELETED_BY_AUTHOR_SQL`'s
/// rule, for many at once), with that author.
const DELETED_POSTS_SQL: &str = "SELECT c.transaction_id, c.sender_pubkey FROM k_contents c \
     JOIN kachat_delete_tombstones t ON t.post_id = c.transaction_id AND t.sender_pubkey = c.sender_pubkey \
     WHERE c.transaction_id = ANY($1)";

/// A K delete's hard delete of a post and everything that hangs off it (`hard_delete_content`,
/// `drop_if_deleted`, and a restore applying a delete sent while the author was listed): $1 =
/// the post id, $2 = its author. A vote's notification row is keyed by the vote's own
/// transaction id, so it goes by the votes deleted here. k_hashtags cascade.
pub const HARD_DELETE_CONTENT_SQL: &str = r#"
    WITH del_content AS (
        DELETE FROM k_contents
        WHERE transaction_id = $1 AND sender_pubkey = $2
        RETURNING transaction_id
    ),
    del_votes AS (
        DELETE FROM k_votes WHERE post_id = $1 RETURNING transaction_id
    ),
    del_polls AS (
        DELETE FROM k_polls WHERE post_id = $1
    ),
    del_poll_votes AS (
        DELETE FROM k_poll_votes WHERE poll_id = $1
    ),
    del_translations AS (
        DELETE FROM post_translations WHERE post_id = $1
    ),
    del_edits AS (
        DELETE FROM k_edits WHERE post_id = $1
    )
    DELETE FROM k_mentions
    WHERE content_id = $1
       OR (content_type = 'vote' AND content_id IN (SELECT transaction_id FROM del_votes))
"#;

/// Deletes the restored rows `$1` of `table` that a newer or same-time opposing action by the
/// same key (`kachat_relation_last`, kachat-audits IDX-035) takes back: an unvote, unfollow or
/// unblock sent while the author was listed. They found nothing to delete then; the processor
/// would have deleted them (`block_time <= ` the action's), so the restore does. `action` is the
/// row's own action column, `target` the pair's other side as the processor records it, and
/// `mentions` the notification rows that go with the row. Answers the rows deleted.
fn retract_sql(table: &str, kind: &str, action: &str, target: &str, mentions: Option<&str>) -> String {
    let xonly = "substring(x.sender_pubkey from octet_length(x.sender_pubkey) - 31)";
    let mentions = mentions.map_or(String::new(), |t| {
        format!(", m AS (DELETE FROM k_mentions WHERE content_type = '{t}' AND content_id IN (SELECT transaction_id FROM gone))")
    });
    format!(
        "WITH gone AS (DELETE FROM {table} x WHERE x.transaction_id = ANY($1) AND EXISTS (\
         SELECT 1 FROM kachat_relation_last l WHERE l.kind = '{kind}' AND l.target_xonly = {target} \
         AND l.sender_pubkey IN ('\\x02'::bytea || {xonly}, '\\x03'::bytea || {xonly}, {xonly}) \
         AND l.block_time >= x.block_time AND l.action <> x.{action}) RETURNING x.transaction_id){mentions} \
         SELECT COUNT(*) FROM gone"
    )
}

/// The restored relations `retract_sql` checks: table, `kachat_relation_last` kind, action
/// column, target, notification kind.
const RETRACTABLE: [(&str, &str, &str, &str, Option<&str>); 3] = [
    ("k_votes", "vote", "vote", "x.post_id", Some("vote")),
    ("k_follows", "follow", "following_action", "substring(x.followed_user_pubkey from 2)", Some("follow")),
    ("k_blocks", "block", "blocking_action", "substring(x.blocked_user_pubkey from 2)", None),
];

/// What a restored queued post becomes: never relayed late, shown to its author as failed.
pub const HELD_ERROR: &str = "held while the author was listed";

/// The restored queued posts `$1` still waiting, failed with `$2`, their transaction dropped as
/// for any finished one.
const FAIL_SCHEDULED_SQL: &str = "UPDATE k_scheduled_posts SET status = 'failed', error = $2, transaction_json = '' \
     WHERE tx_id = ANY($1) AND status IN ('scheduled', 'submitting')";

/// What a restore put back.
#[derive(Default)]
pub struct Restored {
    /// Rows put back, per RESTORE_TABLES table, in its order.
    pub rows: Vec<(&'static str, u64)>,
    /// Tombstones lifted.
    pub untombstoned: u64,
    /// Of the rows put back, those taken back while the author was listed, deleted again: posts
    /// its author deleted or unquoted (with what hangs off them), and votes, follows and blocks
    /// a later unvote, unfollow or unblock withdrew.
    pub retracted: u64,
    /// Queued posts put back as failed (`HELD_ERROR`), never relayed.
    pub held_scheduled: u64,
}

impl Restored {
    pub fn total(&self) -> u64 {
        self.rows.iter().map(|(_, n)| n).sum()
    }
}

/// In a transaction begun with `begin_restore`, after the author's denylist entry is deleted:
/// puts everything archived for x-only key `xonly` back, applies what was taken back while the
/// author was listed, lifts the archive's tombstones and empties its archive. None, with the
/// archive kept, when another form of the key is still listed.
pub async fn restore(conn: &mut PgConnection, xonly: &[u8]) -> Result<Option<Restored>, sqlx::Error> {
    let listed: bool = sqlx::query_scalar(STILL_LISTED_SQL).bind(xonly).fetch_one(&mut *conn).await?;
    if listed {
        return Ok(None);
    }
    let mut restored = Restored::default();
    let mut keys: Vec<(&str, Vec<Vec<u8>>)> = Vec::new();
    for table in RESTORE_TABLES {
        let key_sets: Vec<Vec<String>> =
            sqlx::query_scalar(KEY_SETS_SQL).bind(xonly).bind(table).fetch_all(&mut *conn).await?;
        let mut n = 0;
        let mut ids = Vec::new();
        if !key_sets.is_empty() {
            let columns: Vec<String> = sqlx::query_scalar(COLUMNS_SQL).bind(table).fetch_all(&mut *conn).await?;
            for key_set in key_sets {
                let present: Vec<String> = columns.iter().filter(|c| key_set.contains(c)).cloned().collect();
                if present.is_empty() {
                    continue;
                }
                let sql = restore_sql(table, &present);
                if restored_key(table).is_some() {
                    let put: Vec<Vec<u8>> =
                        sqlx::query_scalar(&sql).bind(xonly).bind(&key_set).fetch_all(&mut *conn).await?;
                    n += put.len() as u64;
                    ids.extend(put);
                } else {
                    n += sqlx::query(&sql).bind(xonly).bind(&key_set).execute(&mut *conn).await?.rows_affected();
                }
            }
        }
        restored.rows.push((table, n));
        keys.push((table, ids));
    }
    let ids = |table: &str| keys.iter().find(|(t, _)| *t == table).map(|(_, ids)| ids.clone()).unwrap_or_default();
    restored.retracted = retract(conn, &ids("k_contents"), |table| ids(table)).await?;
    restored.held_scheduled = sqlx::query(FAIL_SCHEDULED_SQL)
        .bind(ids("k_scheduled_posts"))
        .bind(HELD_ERROR)
        .execute(&mut *conn)
        .await?
        .rows_affected();
    restored.untombstoned = sqlx::query(UNTOMBSTONE_SQL).bind(xonly).execute(&mut *conn).await?.rows_affected();
    sqlx::query(DROP_ARCHIVE_SQL).bind(xonly).execute(&mut *conn).await?;
    Ok(Some(restored))
}

/// Applies to the rows a restore put back what was taken back while they sat in the archive.
/// The posts (`posts`) whose author deleted (or unquoted) them go as a K delete removes them;
/// the votes, follows and blocks (`ids` of each table) a later opposing action withdrew go with
/// their notifications. Answers the posts and rows deleted.
async fn retract(
    conn: &mut PgConnection,
    posts: &[Vec<u8>],
    ids: impl Fn(&str) -> Vec<Vec<u8>>,
) -> Result<u64, sqlx::Error> {
    let mut retracted = 0;
    if !posts.is_empty() {
        let deleted: Vec<(Vec<u8>, Vec<u8>)> =
            sqlx::query_as(DELETED_POSTS_SQL).bind(posts).fetch_all(&mut *conn).await?;
        for (post_id, author) in &deleted {
            sqlx::query(HARD_DELETE_CONTENT_SQL).bind(post_id).bind(author).execute(&mut *conn).await?;
        }
        retracted += deleted.len() as u64;
    }
    for (table, kind, action, target, mentions) in RETRACTABLE {
        let restored = ids(table);
        if restored.is_empty() {
            continue;
        }
        let gone: i64 = sqlx::query_scalar(&retract_sql(table, kind, action, target, mentions))
            .bind(&restored)
            .fetch_one(&mut *conn)
            .await?;
        retracted += gone as u64;
    }
    Ok(retracted)
}

/// An unquote by x-only key `$5`, sent while the key is listed: its quotes and reposts of `$1`
/// signed by `$2` sit in the archive, where the unquote's delete can't reach them. Each gets the
/// author's delete tombstone (`$3` the unquote, `$4` its block time), so the restore deletes it
/// again (`DELETED_POSTS_SQL`) and a reindex never stores it.
pub const UNQUOTE_ARCHIVED_SQL: &str = "INSERT INTO kachat_delete_tombstones (post_id, sender_pubkey, transaction_id, block_time) \
     SELECT (a.row_data->>'transaction_id')::bytea, (a.row_data->>'sender_pubkey')::bytea, $3, $4 \
     FROM kachat_denylist_archive a WHERE a.pubkey = $5 AND a.table_name = 'k_contents' \
     AND (a.row_data->>'referenced_content_id')::bytea = $1 AND (a.row_data->>'sender_pubkey')::bytea = $2 \
     AND a.row_data->>'content_type' IN ('quote', 'repost') \
     ON CONFLICT DO NOTHING";

/// Drops, from every author's archive, archived posts and profile broadcasts `$1` (transaction
/// ids) with everything archived that hangs off a post: a purge for good (the word filter's) of
/// content that sits in the archive while its author is listed, so removing the author doesn't
/// bring it back. Their tombstones stay: the restore only lifts those of rows still archived.
/// Answers the archived rows dropped.
pub const FORGET_ARCHIVED_SQL: &str = "WITH ids AS (SELECT unnest($1::bytea[]) AS id), \
     votes AS (SELECT (a.row_data->>'transaction_id')::bytea AS id FROM kachat_denylist_archive a \
         WHERE a.table_name = 'k_votes' AND (a.row_data->>'post_id')::bytea IN (SELECT id FROM ids)), \
     gone AS (DELETE FROM kachat_denylist_archive a WHERE CASE a.table_name \
         WHEN 'k_contents' THEN (a.row_data->>'transaction_id')::bytea IN (SELECT id FROM ids) \
         WHEN 'k_broadcasts' THEN (a.row_data->>'transaction_id')::bytea IN (SELECT id FROM ids) \
         WHEN 'k_polls' THEN (a.row_data->>'post_id')::bytea IN (SELECT id FROM ids) \
         WHEN 'post_translations' THEN (a.row_data->>'post_id')::bytea IN (SELECT id FROM ids) \
         WHEN 'k_votes' THEN (a.row_data->>'post_id')::bytea IN (SELECT id FROM ids) \
         WHEN 'k_poll_votes' THEN (a.row_data->>'poll_id')::bytea IN (SELECT id FROM ids) \
         WHEN 'k_edits' THEN (a.row_data->>'post_id')::bytea IN (SELECT id FROM ids) \
         WHEN 'k_tips' THEN (a.row_data->>'post_id')::bytea IN (SELECT id FROM ids) \
         WHEN 'k_hashtags' THEN (a.row_data->>'content_id')::bytea IN (SELECT id FROM ids) \
         WHEN 'k_mentions' THEN (a.row_data->>'content_id')::bytea IN (SELECT id FROM ids) \
             OR (a.row_data->>'content_type' = 'vote' AND (a.row_data->>'content_id')::bytea IN (SELECT id FROM votes)) \
         ELSE false END RETURNING 1) \
     SELECT COUNT(*) FROM gone";

/// Drops x-only key `$1`'s whole archive (remove-author purges it for good). Its tombstones stay.
/// Answers the rows dropped.
pub const FORGET_AUTHOR_SQL: &str = "WITH gone AS (DELETE FROM kachat_denylist_archive WHERE pubkey = $1 RETURNING 1) \
     SELECT COUNT(*) FROM gone";

/// x-only key `$1`'s archived rows (remove-author's preview).
pub const ARCHIVED_COUNT_SQL: &str = "SELECT COUNT(*) FROM kachat_denylist_archive WHERE pubkey = $1";

/// Taken first by a purge for good that also drops archived rows (remove-author, the word
/// filter), so it waits for a denylist change instead of deadlocking with it on the rows both
/// delete.
pub const LOCK_FOR_FORGET_SQL: &str = "LOCK TABLE kachat_denylist_archive IN ROW EXCLUSIVE MODE";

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
        let columns = vec!["id".to_string(), "transaction_id".to_string(), "we\"ird".to_string()];
        let sql = restore_sql("k_votes", &columns);
        assert_eq!(
            sql,
            "INSERT INTO k_votes (\"id\", \"transaction_id\", \"we\"\"ird\") \
             SELECT r.\"id\", r.\"transaction_id\", r.\"we\"\"ird\" FROM kachat_denylist_archive a \
             CROSS JOIN LATERAL jsonb_populate_record(NULL::k_votes, a.row_data) r \
             WHERE a.pubkey = $1 AND a.table_name = 'k_votes' \
             AND ARRAY(SELECT jsonb_object_keys(a.row_data) ORDER BY 1) = $2::text[] \
             ON CONFLICT DO NOTHING RETURNING transaction_id"
        );
        // A hashtag only with its post; tables nothing is retracted from answer nothing.
        assert!(restore_sql("k_hashtags", &columns).ends_with(
            "= $2::text[] AND EXISTS (SELECT 1 FROM k_contents c WHERE c.transaction_id = r.content_id) ON CONFLICT DO NOTHING"
        ));
        assert!(restore_sql("k_mentions", &columns).ends_with("$2::text[] ON CONFLICT DO NOTHING"));
        assert!(restore_sql("k_scheduled_posts", &columns).ends_with(" RETURNING tx_id"));
        assert!(UNTOMBSTONE_SQL.contains("pubkey = $1 AND tx_id IS NOT NULL"));
        assert!(STILL_LISTED_SQL.contains("octet_length(pubkey) - 31) = $1"));
        // The lock comes before the snapshot: right after the isolation level. A restore reads
        // what is committed, statement by statement.
        assert_eq!(BEGIN_SQL[0], "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ");
        assert!(BEGIN_SQL[1].starts_with("LOCK TABLE kachat_denylist_archive"));
        assert_eq!(BEGIN_RESTORE_SQL[0], "SET TRANSACTION ISOLATION LEVEL READ COMMITTED");
        assert_eq!(BEGIN_RESTORE_SQL[1], BEGIN_SQL[1]);
    }

    #[test]
    fn a_restore_applies_what_was_taken_back_as_the_processor_does() {
        // Posts: the processor's tombstone rule (post id and its own author), then its hard delete.
        assert!(DELETED_BY_AUTHOR_SQL.contains("post_id = $1 AND sender_pubkey = $2"));
        assert!(DELETED_POSTS_SQL.contains("t.post_id = c.transaction_id AND t.sender_pubkey = c.sender_pubkey"));
        assert!(HARD_DELETE_CONTENT_SQL.contains("WHERE transaction_id = $1 AND sender_pubkey = $2"));
        // Relations: a newer or same-time opposing action by any form of the key, on the target
        // as the processor records it; the notification goes with the row.
        let votes = retract_sql("k_votes", "vote", "vote", "x.post_id", Some("vote"));
        assert!(votes.contains("l.kind = 'vote' AND l.target_xonly = x.post_id"));
        assert!(votes.contains("l.block_time >= x.block_time AND l.action <> x.vote)"));
        assert!(votes.contains("IN ('\\x02'::bytea || substring(x.sender_pubkey from octet_length(x.sender_pubkey) - 31), "));
        assert!(votes.contains("m AS (DELETE FROM k_mentions WHERE content_type = 'vote' AND content_id IN (SELECT transaction_id FROM gone))"));
        let (table, kind, action, target, mentions) = RETRACTABLE[2];
        assert!(!retract_sql(table, kind, action, target, mentions).contains("k_mentions"));
        for (table, ..) in RETRACTABLE {
            assert_eq!(restored_key(table), Some("transaction_id"), "{table}");
            assert!(RESTORE_TABLES.contains(&table));
        }
        // Queued posts are never relayed late.
        assert!(FAIL_SCHEDULED_SQL.contains("status = 'failed'") && FAIL_SCHEDULED_SQL.contains("status IN ('scheduled', 'submitting')"));
    }

    #[test]
    fn a_purge_for_good_reaches_into_the_archive() {
        // Everything that hangs off an archived post, as the purge took it with the post.
        for table in RESTORE_TABLES {
            let named = FORGET_ARCHIVED_SQL.contains(&format!("WHEN '{table}' THEN"));
            assert_eq!(named, !["k_blocks", "k_follows", "k_deletes", "k_scheduled_posts"].contains(&table), "{table}");
        }
        assert!(!FORGET_ARCHIVED_SQL.contains("tombstone") && !FORGET_ARCHIVED_SQL.contains("kachat_removed_txs"));
        assert!(FORGET_AUTHOR_SQL.contains("WHERE pubkey = $1"));
        assert!(UNQUOTE_ARCHIVED_SQL.contains("a.pubkey = $5 AND a.table_name = 'k_contents'"));
        assert!(UNQUOTE_ARCHIVED_SQL.contains("IN ('quote', 'repost')"));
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

    /// A fresh schema `schema` with the live tables' shapes, and a pool of one connection to it.
    async fn pool(schema: &'static str) -> PgPool {
        let url = std::env::var("KACHAT_TEST_DB").expect("KACHAT_TEST_DB");
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .after_connect(move |conn, _| {
                Box::pin(async move { sqlx::query(&format!("SET search_path TO {schema}")).execute(conn).await.map(|_| ()) })
            })
            .connect(&url)
            .await
            .unwrap();
        for sql in [
            format!("DROP SCHEMA IF EXISTS {schema} CASCADE"),
            format!("CREATE SCHEMA {schema}"),
        ] {
            sqlx::query(&sql).execute(&pool).await.unwrap();
        }
        for sql in [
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
            "CREATE TABLE kachat_delete_tombstones (post_id BYTEA NOT NULL, sender_pubkey BYTEA NOT NULL, \
             transaction_id BYTEA NOT NULL, block_time BIGINT NOT NULL, PRIMARY KEY (post_id, sender_pubkey))",
            "CREATE TABLE kachat_relation_last (kind TEXT NOT NULL, sender_pubkey BYTEA NOT NULL, target_xonly BYTEA NOT NULL, \
             action TEXT NOT NULL, block_time BIGINT NOT NULL, PRIMARY KEY (kind, sender_pubkey, target_xonly))",
        ] {
            sqlx::query(sql).execute(&pool).await.unwrap();
        }
        // In this schema: `ensure_archive` creates it once per process, and the tests share one.
        for sql in CREATE_ARCHIVE {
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
        let pool = pool("denylist_archive_test").await;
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
            // A queued post already sent: back as it was (a waiting one comes back failed, below).
            ("INSERT INTO k_scheduled_posts (tx_id, pubkey, not_before, transaction_json, status, created_at) \
              VALUES ('\\x37', $2, 99, '{}', 'submitted', 1)", true),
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

    #[tokio::test]
    #[ignore]
    async fn denylist_restore_applies_what_was_taken_back() {
        let pool = pool("denylist_restore_test").await;
        ensure_archive(&pool).await.unwrap();
        let a3 = [vec![3u8], AUTHOR.to_vec()].concat();
        let other2 = [vec![2u8], OTHER.to_vec()].concat();
        let third = [vec![2u8], [0xee; 32].to_vec()].concat();
        for sql in [
            // Posts: one the author deletes while listed, one kept, a quote it unquotes; someone
            // else's post.
            "INSERT INTO k_contents (transaction_id, block_time, sender_pubkey, sender_signature, base64_encoded_message, \
             content_type, referenced_content_id) VALUES ('\\x41', 10, $1, '\\x00', 'YQ==', 'post', NULL), \
             ('\\x42', 11, $1, '\\x00', 'Yg==', 'post', NULL), ('\\x43', 12, $1, '\\x00', 'Yw==', 'quote', '\\x99'), \
             ('\\x99', 1, $2, '\\x00', 'eA==', 'post', NULL)",
            "INSERT INTO k_hashtags (sender_pubkey, content_id, block_time, hashtag) VALUES ($1, '\\x41', 10, 'gone'), ($1, '\\x42', 11, 'kept')",
            "INSERT INTO k_mentions (content_id, content_type, mentioned_pubkey, block_time, sender_pubkey) VALUES \
             ('\\x41', 'post', $2, 10, $1), ('\\x44', 'follow', $2, 13, $1), ('\\x47', 'vote', $1, 16, $2)",
            // The author's follow and block, taken back while listed; its vote and tip, kept.
            "INSERT INTO k_follows (transaction_id, block_time, sender_pubkey, sender_signature, following_action, followed_user_pubkey) \
             VALUES ('\\x44', 13, $1, '\\x01', 'follow', $2)",
            "INSERT INTO k_blocks (transaction_id, block_time, sender_pubkey, sender_signature, blocking_action, blocked_user_pubkey) \
             VALUES ('\\x45', 14, $1, '\\x02', 'block', $2)",
            // Others' votes on the kept post: one unvoted while listed, one unvoted before it.
            "INSERT INTO k_votes (transaction_id, block_time, sender_pubkey, sender_signature, post_id, vote) VALUES \
             ('\\x46', 15, $1, '\\x03', '\\x99', 'upvote'), ('\\x47', 16, $2, '\\x04', '\\x42', 'upvote'), \
             ('\\x4a', 16, $3, '\\x05', '\\x42', 'downvote')",
            "INSERT INTO k_tips (transaction_id, block_time, sender_pubkey, sender_signature, post_id, author_pubkey, amount) \
             VALUES ('\\x49', 17, $1, '\\x06', '\\x99', $2, 5)",
            "INSERT INTO k_broadcasts (transaction_id, block_time, sender_pubkey, sender_signature, base64_encoded_nickname, \
             base64_encoded_message) VALUES ('\\x4b', 18, $1, '\\x07', 'QQ==', 'cA==')",
            // A queued post still waiting.
            "INSERT INTO k_scheduled_posts (tx_id, pubkey, not_before, transaction_json, created_at) VALUES ('\\x48', $1, 20, '{\"tx\":1}', 1)",
        ] {
            sqlx::query(sql).bind(&a3).bind(&other2).bind(&third).execute(&pool).await.unwrap();
        }

        let mut conn = begin_change(&pool).await.unwrap();
        sqlx::query("INSERT INTO kachat_kaposts_denylist (pubkey, kind, added_at) VALUES ($1, 'mute', 1)")
            .bind(&a3)
            .execute(&mut *conn)
            .await
            .unwrap();
        let (archived, _) = archive_and_purge(&mut conn, &AUTHOR, 1000).await.unwrap();
        conn.commit().await.unwrap();
        assert_eq!(archived, 16);

        // While listed: the author deletes a post and unquotes the quote (the processor's
        // statements), unfollows (under the bare key) and unblocks (same block time); someone
        // unvotes. Older or same-action records take nothing back.
        sqlx::query(
            "INSERT INTO kachat_delete_tombstones (post_id, sender_pubkey, transaction_id, block_time) VALUES ('\\x41', $1, '\\x51', 30)",
        )
        .bind(&a3)
        .execute(&pool)
        .await
        .unwrap();
        let unquoted = sqlx::query(UNQUOTE_ARCHIVED_SQL)
            .bind(vec![0x99u8])
            .bind(&a3)
            .bind(vec![0x52u8])
            .bind(31i64)
            .bind(AUTHOR.to_vec())
            .execute(&pool)
            .await
            .unwrap()
            .rows_affected();
        assert_eq!(unquoted, 1);
        for (kind, sender, target, action, time) in [
            ("follow", AUTHOR.to_vec(), OTHER.to_vec(), "unfollow", 32i64),
            ("block", a3.clone(), OTHER.to_vec(), "unblock", 14),
            ("vote", other2.clone(), vec![0x42], "unvote", 33),
            ("vote", a3.clone(), vec![0x99], "upvote", 15),
            ("vote", third.clone(), vec![0x42], "unvote", 5),
        ] {
            sqlx::query("INSERT INTO kachat_relation_last VALUES ($1, $2, $3, $4, $5)")
                .bind(kind)
                .bind(sender)
                .bind(target)
                .bind(action)
                .bind(time)
                .execute(&pool)
                .await
                .unwrap();
        }
        // The tables change after the archive: a new NOT NULL DEFAULT column, and a key the
        // archived JSON lacks: both take the column's default.
        sqlx::query("ALTER TABLE k_tips ADD COLUMN extra INTEGER NOT NULL DEFAULT 7").execute(&pool).await.unwrap();
        sqlx::query("UPDATE kachat_denylist_archive SET row_data = row_data - 'base64_encoded_nickname' WHERE table_name = 'k_broadcasts'")
            .execute(&pool)
            .await
            .unwrap();

        // The removal, with a row stored again by another connection after it began: skipped,
        // not a serialization failure.
        let url = std::env::var("KACHAT_TEST_DB").unwrap();
        let mut other = <sqlx::PgConnection as sqlx::Connection>::connect(&url).await.unwrap();
        sqlx::query("SET search_path TO denylist_restore_test").execute(&mut other).await.unwrap();
        let mut conn = begin_restore(&pool).await.unwrap();
        sqlx::query("DELETE FROM kachat_kaposts_denylist WHERE pubkey = $1").bind(&a3).execute(&mut *conn).await.unwrap();
        sqlx::query(
            "INSERT INTO k_votes (transaction_id, block_time, sender_pubkey, sender_signature, post_id, vote) \
             VALUES ('\\x46', 15, $1, '\\x03', '\\x99', 'upvote')",
        )
        .bind(&a3)
        .execute(&mut other)
        .await
        .unwrap();
        let restored = restore(&mut conn, &AUTHOR).await.unwrap().unwrap();
        conn.commit().await.unwrap();
        // The deleted post, the unquoted quote, the follow, the block and the unvoted vote.
        assert_eq!(restored.retracted, 5);
        assert_eq!(restored.held_scheduled, 1);
        assert_eq!(restored.total(), 15, "every archived row but the vote stored again");
        let ids = |sql: &'static str| {
            let pool = pool.clone();
            async move { sqlx::query_scalar::<_, Vec<u8>>(sql).fetch_all(&pool).await.unwrap() }
        };
        assert_eq!(ids("SELECT transaction_id FROM k_contents ORDER BY 1").await, vec![vec![0x42], vec![0x99]]);
        assert_eq!(ids("SELECT transaction_id FROM k_votes ORDER BY 1").await, vec![vec![0x46], vec![0x4a]]);
        assert!(ids("SELECT transaction_id FROM k_follows UNION ALL SELECT transaction_id FROM k_blocks").await.is_empty());
        assert!(ids("SELECT content_id FROM k_mentions").await.is_empty(), "the post's, follow's and vote's notifications");
        let tags: Vec<String> = sqlx::query_scalar("SELECT hashtag FROM k_hashtags").fetch_all(&pool).await.unwrap();
        assert_eq!(tags, vec!["kept".to_string()]);
        assert_eq!(count(&pool, "SELECT extra::bigint FROM k_tips WHERE transaction_id = '\\x49'").await, 7);
        let nickname: String =
            sqlx::query_scalar("SELECT base64_encoded_nickname FROM k_broadcasts").fetch_one(&pool).await.unwrap();
        assert_eq!(nickname, "");
        let (status, error, json): (String, Option<String>, String) =
            sqlx::query_as("SELECT status, error, transaction_json FROM k_scheduled_posts").fetch_one(&pool).await.unwrap();
        assert_eq!((status.as_str(), error.as_deref(), json.as_str()), ("failed", Some(HELD_ERROR), ""));
        assert_eq!(count(&pool, "SELECT COUNT(*) FROM kachat_delete_tombstones WHERE post_id = '\\x43'").await, 1);
        assert_eq!(count(&pool, "SELECT COUNT(*) FROM kachat_denylist_archive").await, 0);

        // The word filter's purge drops an archived post, with what hangs off it, for good.
        let mut conn = begin_change(&pool).await.unwrap();
        archive_and_purge(&mut conn, &AUTHOR, 2000).await.unwrap();
        conn.commit().await.unwrap();
        let dropped: i64 = sqlx::query_scalar(FORGET_ARCHIVED_SQL).bind(vec![vec![0x42u8]]).fetch_one(&pool).await.unwrap();
        // The post, its hashtag and the other's vote on it.
        assert_eq!(dropped, 3);
        let mut conn = begin_restore(&pool).await.unwrap();
        restore(&mut conn, &AUTHOR).await.unwrap().unwrap();
        conn.commit().await.unwrap();
        assert_eq!(ids("SELECT transaction_id FROM k_contents").await, vec![vec![0x99]]);
        assert_eq!(count(&pool, "SELECT COUNT(*) FROM kachat_removed_txs WHERE transaction_id = '\\x42'").await, 1);

        // Remove-author drops the whole archive; its tombstones stay.
        let mut conn = begin_change(&pool).await.unwrap();
        archive_and_purge(&mut conn, &AUTHOR, 3000).await.unwrap();
        conn.commit().await.unwrap();
        let in_archive = count(&pool, "SELECT COUNT(*) FROM kachat_denylist_archive").await;
        assert!(in_archive > 0);
        let dropped: i64 = sqlx::query_scalar(FORGET_AUTHOR_SQL).bind(AUTHOR.to_vec()).fetch_one(&pool).await.unwrap();
        assert_eq!(dropped, in_archive);
        let mut conn = begin_restore(&pool).await.unwrap();
        assert_eq!(restore(&mut conn, &AUTHOR).await.unwrap().unwrap().total(), 0);
        conn.commit().await.unwrap();
        assert_eq!(count(&pool, "SELECT COUNT(*) FROM kachat_removed_txs WHERE transaction_id = '\\x46'").await, 1);

        // A later pass purges only while the entry is listed.
        sqlx::query(
            "INSERT INTO k_votes (transaction_id, block_time, sender_pubkey, sender_signature, post_id, vote) \
             VALUES ('\\x4c', 40, $1, '\\x08', '\\x99', 'upvote')",
        )
        .bind(&a3)
        .execute(&pool)
        .await
        .unwrap();
        assert_eq!(purge_if_listed(&pool, &a3, 4000).await.unwrap(), None);
        assert!(add(&pool, &a3, "block", 4000).await.unwrap().1 >= 1);
        sqlx::query(
            "INSERT INTO k_votes (transaction_id, block_time, sender_pubkey, sender_signature, post_id, vote) \
             VALUES ('\\x4d', 41, $1, '\\x09', '\\x99', 'downvote')",
        )
        .bind(AUTHOR.to_vec())
        .execute(&pool)
        .await
        .unwrap();
        assert_eq!(purge_if_listed(&pool, &a3, 5000).await.unwrap(), Some((1, 1)));
        assert_eq!(purge_listed(&pool, 6000).await.unwrap(), (1, 0));
    }
}
