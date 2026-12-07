//! Address profiles follower (docs/KACHAT_PROFILES.md): `--profiles` mode.
//!
//! Profiles are stamped to an address by a `kchat:1:profile:<json>` self-send and need no
//! registry, so this runs on every network, always on, whether or not a names manifest is
//! loaded. It is the **only writer** of `names_profiles` (the names follower no longer
//! touches it), plus `profile_saves` (one row per accepted record, for the panel's stats)
//! and its own `profiles_state` checkpoint row.
//!
//! The rules are the engine's (`Registry::apply_profile_only`): v1 JSON ≤ 2 KB, a real
//! self-send, newest wins by (accepting DAA, txid), reorgs roll back.

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use kachat_names::follower::Follower;
use kaspa_addresses::Prefix;
use kaspa_rpc_core::api::rpc::RpcApi;
use kaspa_rpc_core::model::RpcHash;
use sqlx::{PgPool, Row};
use tracing::{error, info, warn};

use crate::node::Node;
use crate::{Args, Prefetched, Window, address_spk, spk_address};

/// How often the operator's settings are reread.
const SETTINGS_REFRESH: Duration = Duration::from_secs(15);
/// How often every stored profile is compared with memory anyway, in case a purge raised no
/// counter (its count failed to save). Between these, only the addresses whose counter rose.
const FULL_PURGE_CHECK: Duration = Duration::from_secs(60 * 60);

/// What the operator lets this follower store, reread every `SETTINGS_REFRESH`:
/// `k_vars['feature_profiles']` (`off` stops saving new profiles; default on) and the address
/// blocklist (`kachat_address_blocklist`, kept by the admin API; no profile is saved for these),
/// with the addresses in a timeout (`kachat_address_timeouts`) until it ends.
/// A read that fails keeps what was read last.
///
/// It also watches the `purged` counters of both tables, which kachat-admin raises once a purge
/// that removed rows has committed: an address whose counter rose (or that is new) may have lost
/// its profile, so only its rows are compared with memory (`purge_scope`).
struct Settings {
    profiles_on: bool,
    blocked: HashSet<String>,
    read_at: Option<Instant>,
    /// The last `purged` counters read, by (table, address); `None` before the first read.
    purge_marks: Option<HashMap<(&'static str, String), i64>>,
    /// Addresses to check for purged profiles at the next `purge_scope`.
    purge_pending: HashSet<String>,
    /// The counters could not be read: compare every stored profile instead.
    purge_unknown: bool,
    /// A full comparison failed: done again at the next refresh.
    full_due: bool,
    /// When every stored profile was last compared (memory is loaded from the table at start).
    full_at: Instant,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            profiles_on: true,
            blocked: HashSet::new(),
            read_at: None,
            purge_marks: None,
            purge_pending: HashSet::new(),
            purge_unknown: false,
            full_due: false,
            full_at: Instant::now(),
        }
    }
}

/// Which stored profiles `drop_purged` compares with memory.
#[derive(Debug, PartialEq, Eq)]
enum PurgeScope {
    All,
    Addresses(Vec<String>),
}

impl Settings {
    /// Rereads the settings when they are due; true when it did.
    async fn refresh(&mut self, pool: &PgPool) -> bool {
        if self.read_at.is_some_and(|at| at.elapsed() < SETTINGS_REFRESH) {
            return false;
        }
        self.read_at = Some(Instant::now());
        match sqlx::query_scalar::<_, String>("SELECT value FROM k_vars WHERE key = 'feature_profiles'")
            .fetch_optional(pool)
            .await
        {
            Ok(value) => {
                let on = value.is_none_or(|v| v.trim().to_lowercase() != "off");
                if on != self.profiles_on {
                    info!("[profiles] saving new profiles is now {}", if on { "on" } else { "off" });
                }
                self.profiles_on = on;
            }
            Err(e) => warn!("[profiles] could not read feature_profiles ({e})"),
        }
        // The blocklist and the timeouts still running (docs/ADDRESS_TIMEOUTS.md). Both tables are
        // created by the transaction processor and the admin; until then the read fails and is retried.
        match sqlx::query_scalar::<_, String>(
            "SELECT address FROM kachat_address_blocklist UNION SELECT address FROM kachat_address_timeouts \
             WHERE expires_at > (extract(epoch FROM clock_timestamp()) * 1000)::BIGINT",
        )
        .fetch_all(pool)
        .await
        {
            Ok(rows) => self.blocked = rows.into_iter().map(|a| a.trim().to_ascii_lowercase()).collect(),
            Err(e) => warn!("[profiles] could not read the address blocklist ({e})"),
        }
        match sqlx::query_as::<_, (String, String, i64)>(
            "SELECT 'blocklist', address, purged FROM kachat_address_blocklist \
             UNION ALL SELECT 'timeouts', address, purged FROM kachat_address_timeouts",
        )
        .fetch_all(pool)
        .await
        {
            Ok(rows) => self.note_purge_marks(
                rows.into_iter().map(|(t, a, n)| ((if t == "blocklist" { "blocklist" } else { "timeouts" }, a), n)).collect(),
            ),
            // No such tables (an image without kachat-admin): nothing is ever purged.
            Err(e) if undefined_table(&e) => self.note_purge_marks(HashMap::new()),
            Err(e) => {
                if !self.purge_unknown {
                    warn!("[profiles] could not read the purge counters ({e}); comparing every profile");
                }
                self.purge_unknown = true;
            }
        }
        true
    }

    /// Takes a fresh read of the purge counters: every address whose counter changed, or that
    /// is new, is to be checked. The first read is the baseline (memory was just loaded).
    fn note_purge_marks(&mut self, marks: HashMap<(&'static str, String), i64>) {
        if let Some(old) = &self.purge_marks {
            for (key, n) in &marks {
                if old.get(key) != Some(n) {
                    self.purge_pending.insert(key.1.trim().to_ascii_lowercase());
                }
            }
        }
        self.purge_marks = Some(marks);
        self.purge_unknown = false;
    }

    /// What `drop_purged` should compare now, if anything; taken, so a failed check must be
    /// handed back with `purge_retry`.
    fn purge_scope(&mut self) -> Option<PurgeScope> {
        if self.purge_unknown || self.full_due || self.full_at.elapsed() >= FULL_PURGE_CHECK {
            self.full_at = Instant::now();
            self.full_due = false;
            self.purge_pending.clear();
            return Some(PurgeScope::All);
        }
        if self.purge_pending.is_empty() {
            return None;
        }
        let mut addresses: Vec<String> = self.purge_pending.drain().collect();
        addresses.sort();
        Some(PurgeScope::Addresses(addresses))
    }

    /// A check that failed: asked again at the next refresh.
    fn purge_retry(&mut self, scope: PurgeScope) {
        match scope {
            PurgeScope::All => self.full_due = true,
            PurgeScope::Addresses(a) => self.purge_pending.extend(a),
        }
    }

    /// Whether a profile stamped to `address` is saved.
    fn takes(&self, address: Option<&str>) -> bool {
        self.profiles_on && address.is_some_and(|a| !self.is_blocked(a))
    }

    /// Whether `address` is blocked or in a timeout.
    fn is_blocked(&self, address: &str) -> bool {
        self.blocked.contains(&address.to_ascii_lowercase())
    }
}

/// Postgres "undefined_table": a table this image doesn't have (`kachat_removed_txs` in the
/// names-only image, which runs no transaction processor).
fn undefined_table(e: &sqlx::Error) -> bool {
    matches!(e, sqlx::Error::Database(db) if db.code().as_deref() == Some("42P01"))
}

/// A profile as the follower holds it: (json, (accepting DAA, txid)).
type Profile = (String, (u64, [u8; 32]));

/// Brings the follower's memory in line with profiles the operator purged (a blocklist add or a
/// timeout, in kachat-admin) since it last looked. The follower is the only other writer of
/// `names_profiles`, and every write of its own commits before this runs, so a row that differs
/// from memory was purged: memory takes the row (a timeout puts back an earlier record) or drops
/// the profile (none left). The undo journal is fixed the same way, so a reorg can't restore a
/// purged record and write it back. `scope` limits it to the addresses that may have lost
/// something (an index lookup each); `All` reads the whole table.
async fn drop_purged(pool: &PgPool, follower: &mut Follower, scope: &PurgeScope) -> Result<()> {
    let differs: Vec<Vec<u8>> = match scope {
        PurgeScope::All => {
            let stored: HashMap<Vec<u8>, Vec<u8>> = sqlx::query_as::<_, (Vec<u8>, Vec<u8>)>("SELECT spk, tx_id FROM names_profiles")
                .fetch_all(pool)
                .await?
                .into_iter()
                .collect();
            follower
                .registry
                .profiles
                .iter()
                .filter(|(spk, (_, (_, txid)))| stored.get(*spk).is_none_or(|t| t.as_slice() != txid.as_slice()))
                .map(|(spk, _)| spk.clone())
                .collect()
        }
        PurgeScope::Addresses(addresses) => {
            let spks: Vec<Vec<u8>> = addresses
                .iter()
                .filter_map(|a| address_spk(a))
                .filter(|spk| follower.registry.profiles.contains_key(spk))
                .collect();
            if spks.is_empty() {
                return Ok(());
            }
            let stored: HashMap<Vec<u8>, Vec<u8>> =
                sqlx::query_as::<_, (Vec<u8>, Vec<u8>)>("SELECT spk, tx_id FROM names_profiles WHERE spk = ANY($1)")
                    .bind(&spks)
                    .fetch_all(pool)
                    .await?
                    .into_iter()
                    .collect();
            spks.into_iter()
                .filter(|spk| {
                    let held = follower.registry.profiles.get(spk).map(|(_, (_, txid))| txid.as_slice());
                    stored.get(spk).map(Vec::as_slice) != held
                })
                .collect()
        }
    };
    if differs.is_empty() {
        return Ok(());
    }
    let mut now: HashMap<Vec<u8>, Profile> = HashMap::new();
    for r in sqlx::query("SELECT spk, profile, daa, tx_id FROM names_profiles WHERE spk = ANY($1)")
        .bind(&differs)
        .fetch_all(pool)
        .await?
    {
        let txid: [u8; 32] = r.get::<Vec<u8>, _>("tx_id").try_into().unwrap_or_default();
        now.insert(r.get("spk"), (r.get("profile"), (r.get::<i64, _>("daa") as u64, txid)));
    }
    let mut purged: HashSet<[u8; 32]> = HashSet::new();
    for spk in &differs {
        let held = match now.get(spk) {
            Some(row) => follower.registry.profiles.insert(spk.clone(), row.clone()),
            None => follower.registry.profiles.remove(spk),
        };
        if let Some((_, (_, txid))) = held {
            purged.insert(txid);
        }
    }
    let journal = scrub_journal(follower.registry.journal(), &purged, &now);
    follower.registry.restore_journal(journal);
    info!("[profiles] dropped {} profile(s) the operator purged", purged.len());
    Ok(())
}

/// The undo journal with every purged record (`purged`, by txid) replaced, as a prior value, by
/// what is stored for that address now (`now`; none: no profile).
fn scrub_journal(
    journal: &[kachat_names::ingest::UndoEntry],
    purged: &HashSet<[u8; 32]>,
    now: &HashMap<Vec<u8>, Profile>,
) -> Vec<kachat_names::ingest::UndoEntry> {
    journal
        .iter()
        .cloned()
        .map(|mut e| {
            if let Some((spk, prior)) = e.profile.as_mut()
                && prior.as_ref().is_some_and(|(_, (_, txid))| purged.contains(txid))
            {
                *prior = now.get(spk).cloned();
            }
            e
        })
        .collect()
}

/// Before a reorg undoes `undone` (chain blocks): every prior those blocks' undo entries would
/// restore (not only the record held in memory) that the operator purged, tombstoned in
/// `kachat_removed_txs` or stamped to an address blocked or timed out now, is replaced by the
/// newest earlier record still saved for its address (`profile_saves`, not tombstoned), or by
/// none. So an undone block can't bring back a purged record. An error leaves the journal as it
/// was (the caller retries the batch).
async fn scrub_purged_priors(
    pool: &PgPool,
    follower: &mut Follower,
    undone: &[[u8; 32]],
    settings: &Settings,
    prefix: Prefix,
) -> Result<()> {
    let restored = restored_priors(follower.registry.journal(), undone);
    if restored.is_empty() {
        return Ok(());
    }
    let ids: Vec<Vec<u8>> = restored.iter().map(|(_, _, txid)| txid.to_vec()).collect();
    let tombstoned: HashSet<[u8; 32]> =
        match sqlx::query_scalar::<_, Vec<u8>>("SELECT transaction_id FROM kachat_removed_txs WHERE transaction_id = ANY($1)")
            .bind(&ids)
            .fetch_all(pool)
            .await
        {
            Ok(ids) => ids.into_iter().filter_map(|id| id.try_into().ok()).collect(),
            // The names-only image has no transaction processor and so no tombstones.
            Err(e) if undefined_table(&e) => HashSet::new(),
            Err(e) => return Err(e.into()),
        };
    let blocked = |spk: &[u8]| spk_address(prefix, spk).is_some_and(|a| settings.is_blocked(&a));
    let mut replaced: HashMap<(Vec<u8>, [u8; 32]), Option<Profile>> = HashMap::new();
    for (spk, daa, txid) in restored {
        if blocked(&spk) {
            replaced.insert((spk, txid), None);
            continue;
        }
        if !tombstoned.contains(&txid) {
            continue;
        }
        let earlier = sqlx::query(
            "SELECT profile, daa, tx_id FROM profile_saves s \
             WHERE spk = $1 AND profile IS NOT NULL AND (daa, tx_id) < ($2, $3) \
               AND NOT EXISTS (SELECT 1 FROM kachat_removed_txs r WHERE r.transaction_id = s.tx_id) \
             ORDER BY daa DESC, tx_id DESC LIMIT 1",
        )
        .bind(&spk)
        .bind(daa as i64)
        .bind(txid.to_vec())
        .fetch_optional(pool)
        .await?
        .and_then(|r| {
            let id: [u8; 32] = r.get::<Vec<u8>, _>("tx_id").try_into().ok()?;
            Some((r.get::<String, _>("profile"), (r.get::<i64, _>("daa") as u64, id)))
        });
        replaced.insert((spk, txid), earlier);
    }
    if replaced.is_empty() {
        return Ok(());
    }
    let journal = replace_priors(follower.registry.journal(), &replaced);
    follower.registry.restore_journal(journal);
    info!("[profiles] reorg: {} purged record(s) kept out of the undo journal", replaced.len());
    Ok(())
}

/// The records undoing `undone` would restore: each distinct (address, accepting DAA, txid)
/// prior of their undo entries.
fn restored_priors(journal: &[kachat_names::ingest::UndoEntry], undone: &[[u8; 32]]) -> Vec<(Vec<u8>, u64, [u8; 32])> {
    let mut seen = HashSet::new();
    journal
        .iter()
        .filter(|e| undone.contains(&e.block))
        .filter_map(|e| {
            let (spk, prior) = e.profile.as_ref()?;
            let (_, (daa, txid)) = prior.as_ref()?;
            seen.insert((spk.clone(), *txid)).then(|| (spk.clone(), *daa, *txid))
        })
        .collect()
}

/// The undo journal with each prior found in `replaced` (by address and txid) swapped for its
/// replacement.
fn replace_priors(
    journal: &[kachat_names::ingest::UndoEntry],
    replaced: &HashMap<(Vec<u8>, [u8; 32]), Option<Profile>>,
) -> Vec<kachat_names::ingest::UndoEntry> {
    journal
        .iter()
        .cloned()
        .map(|mut e| {
            if let Some((spk, prior)) = e.profile.as_mut()
                && let Some((_, (_, txid))) = prior.as_ref()
                && let Some(with) = replaced.get(&(spk.clone(), *txid))
            {
                *prior = with.clone();
            }
            e
        })
        .collect()
}

/// Where the profiles follower stands (one row).
#[derive(Debug, Default)]
struct State {
    checkpoint: Option<[u8; 32]>,
    indexed_daa: u64,
    virtual_daa: u64,
    synced: bool,
}

async fn create_schema(pool: &PgPool) -> Result<()> {
    for stmt in [
        r#"CREATE TABLE IF NOT EXISTS profiles_state (
            id SMALLINT PRIMARY KEY DEFAULT 1 CHECK (id = 1),
            network TEXT NOT NULL,
            scan_from BYTEA,
            checkpoint BYTEA,
            indexed_daa BIGINT NOT NULL DEFAULT 0,
            virtual_daa BIGINT NOT NULL DEFAULT 0,
            synced BOOLEAN NOT NULL DEFAULT FALSE,
            updated_at BIGINT NOT NULL DEFAULT 0
        )"#,
        r#"CREATE TABLE IF NOT EXISTS names_profiles (
            spk BYTEA PRIMARY KEY,
            address TEXT NOT NULL,
            profile TEXT NOT NULL,
            daa BIGINT NOT NULL,
            tx_id BYTEA NOT NULL,
            updated_at BIGINT NOT NULL
        )"#,
        "CREATE INDEX IF NOT EXISTS names_profiles_address ON names_profiles (address)",
        // First accepted record's block time, kept across later saves ("new profiles").
        "ALTER TABLE names_profiles ADD COLUMN IF NOT EXISTS created_at BIGINT",
        "UPDATE names_profiles SET created_at = updated_at WHERE created_at IS NULL",
        "CREATE INDEX IF NOT EXISTS names_profiles_created ON names_profiles (created_at)",
        r#"CREATE TABLE IF NOT EXISTS profile_saves (
            tx_id BYTEA PRIMARY KEY,
            spk BYTEA NOT NULL,
            address TEXT NOT NULL,
            block BYTEA NOT NULL,
            daa BIGINT NOT NULL,
            block_time BIGINT NOT NULL
        )"#,
        "CREATE INDEX IF NOT EXISTS profile_saves_time ON profile_saves (block_time)",
        "CREATE INDEX IF NOT EXISTS profile_saves_block ON profile_saves (block)",
        "CREATE INDEX IF NOT EXISTS profile_saves_spk ON profile_saves (spk)",
        // The record itself, for the panel's all-time history (/profiles/history). Saves
        // indexed before this column existed get it back where it is still the current one.
        "ALTER TABLE profile_saves ADD COLUMN IF NOT EXISTS profile TEXT",
        r#"UPDATE profile_saves s SET profile = p.profile FROM names_profiles p
           WHERE s.profile IS NULL AND s.tx_id = p.tx_id"#,
        // IDX-023: the last history gap (checkpoint pruned while the follower was off; the
        // follower re-anchored at the node's pruning point), and the current fetch error.
        "ALTER TABLE profiles_state ADD COLUMN IF NOT EXISTS gap_from_daa BIGINT",
        "ALTER TABLE profiles_state ADD COLUMN IF NOT EXISTS gap_to_daa BIGINT",
        "ALTER TABLE profiles_state ADD COLUMN IF NOT EXISTS gap_from_block BYTEA",
        "ALTER TABLE profiles_state ADD COLUMN IF NOT EXISTS gap_to_block BYTEA",
        "ALTER TABLE profiles_state ADD COLUMN IF NOT EXISTS gap_at BIGINT",
        "ALTER TABLE profiles_state ADD COLUMN IF NOT EXISTS last_error TEXT",
    ] {
        sqlx::query(stmt).execute(pool).await?;
    }
    Ok(())
}

/// The stored state, if it belongs to `network`. Otherwise (first run, or another
/// network's data) the profile tables are wiped and the follower starts from scratch, so
/// `profile_saves` and `created_at` count from the same scan as the profiles themselves.
async fn load_state(pool: &PgPool, network: &str) -> Result<State> {
    let row = sqlx::query("SELECT network, checkpoint, indexed_daa, virtual_daa FROM profiles_state WHERE id = 1")
        .fetch_optional(pool)
        .await?;
    if let Some(r) = row
        && r.get::<String, _>("network") == network
    {
        return Ok(State {
            checkpoint: r.get::<Option<Vec<u8>>, _>("checkpoint").and_then(|b| b.try_into().ok()),
            indexed_daa: r.get::<i64, _>("indexed_daa") as u64,
            virtual_daa: r.get::<i64, _>("virtual_daa") as u64,
            synced: false,
        });
    }
    let mut tx = pool.begin().await?;
    for t in ["names_profiles", "profile_saves", "profiles_state"] {
        sqlx::query(&format!("DELETE FROM {t}")).execute(&mut *tx).await?;
    }
    sqlx::query("INSERT INTO profiles_state (id, network) VALUES (1, $1)").bind(network).execute(&mut *tx).await?;
    tx.commit().await?;
    info!("[profiles] fresh profile tables for {network}");
    Ok(State::default())
}

async fn write_state(tx: &mut sqlx::Transaction<'_, sqlx::Postgres>, s: &State, scan_from: Option<[u8; 32]>) -> Result<()> {
    sqlx::query(
        r#"UPDATE profiles_state SET checkpoint = $1, indexed_daa = $2, virtual_daa = $3, synced = $4,
               scan_from = COALESCE(scan_from, $5), last_error = NULL,
               updated_at = (EXTRACT(EPOCH FROM now()) * 1000)::BIGINT
           WHERE id = 1"#,
    )
    .bind(s.checkpoint.map(|c| c.to_vec()))
    .bind(s.indexed_daa as i64)
    .bind(s.virtual_daa as i64)
    .bind(s.synced)
    .bind(scan_from.map(|c| c.to_vec()))
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Heartbeat while fetches fail (IDX-023): the API keeps seeing a live follower (503
/// "syncing" with the reason) rather than a dead one.
async fn write_failing(pool: &PgPool, virtual_daa: u64, error: &str) -> Result<()> {
    sqlx::query(
        r#"UPDATE profiles_state SET virtual_daa = $1, synced = FALSE, last_error = $2,
               updated_at = (EXTRACT(EPOCH FROM now()) * 1000)::BIGINT
           WHERE id = 1"#,
    )
    .bind(virtual_daa as i64)
    .bind(error)
    .execute(pool)
    .await?;
    Ok(())
}

/// Record a history gap and the new anchor (IDX-023). The profile tables are kept: they are
/// still right up to the old checkpoint; only what was saved inside the gap is missed.
async fn write_gap(pool: &PgPool, s: &State, gap: &Gap) -> Result<()> {
    sqlx::query(
        r#"UPDATE profiles_state SET checkpoint = $1, indexed_daa = $2, virtual_daa = $3, synced = FALSE,
               gap_from_daa = $4, gap_to_daa = $5, gap_from_block = $6, gap_to_block = $7,
               gap_at = (EXTRACT(EPOCH FROM now()) * 1000)::BIGINT, last_error = NULL,
               updated_at = (EXTRACT(EPOCH FROM now()) * 1000)::BIGINT
           WHERE id = 1"#,
    )
    .bind(s.checkpoint.map(|c| c.to_vec()))
    .bind(s.indexed_daa as i64)
    .bind(s.virtual_daa as i64)
    .bind(gap.from_daa as i64)
    .bind(gap.to_daa as i64)
    .bind(gap.from_block.to_vec())
    .bind(gap.to_block.to_vec())
    .execute(pool)
    .await?;
    Ok(())
}

/// A stretch of chain the follower could not read: from its old checkpoint to the node's
/// pruning point.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Gap {
    from_block: [u8; 32],
    from_daa: u64,
    to_block: [u8; 32],
    to_daa: u64,
}

/// How many fetch failures in a row, each with the checkpoint found pruned, before
/// re-anchoring: one odd answer (a node restarting mid-check) must not drop history.
const PRUNED_CONFIRMATIONS: u32 = 3;

/// The decision (pure, tested): is the checkpoint below the node's pruning point, so the
/// chain can never be followed from it again? `from_daa` is the checkpoint block's DAA
/// score if the node still knows it (`None`: header gone). A node that is unreachable never
/// gets here (the caller needs its pruning point first).
fn checkpoint_pruned(from: [u8; 32], from_daa: Option<u64>, pruning: [u8; 32], pruning_daa: u64) -> bool {
    if from == pruning {
        return false;
    }
    match from_daa {
        // The header is gone: pruned (an archival node keeps every header).
        None => true,
        Some(d) => d < pruning_daa,
    }
}

/// After a fetch error: `Some(gap)` when the checkpoint is pruned on this node. Any RPC
/// failure in the check itself answers `None` (retry as a transient error).
async fn pruned_gap(node: &Node, from: [u8; 32], indexed_daa: u64) -> Option<Gap> {
    let info = node.client.get_block_dag_info().await.ok()?;
    let pruning = info.pruning_point_hash;
    let pruning_daa = node.client.get_block(pruning, false).await.ok()?.header.daa_score;
    let from_daa = match node.client.get_block(RpcHash::from_bytes(from), false).await {
        Ok(b) => Some(b.header.daa_score),
        // Only a "not there" answer (kaspad: "cannot find header|full block") means pruned;
        // anything else (a dropped connection) is transient.
        Err(e) if e.to_string().contains("cannot find") => None,
        Err(_) => return None,
    };
    checkpoint_pruned(from, from_daa, pruning.as_bytes(), pruning_daa).then(|| Gap {
        from_block: from,
        from_daa: from_daa.unwrap_or(indexed_daa),
        to_block: pruning.as_bytes(),
        to_daa: pruning_daa,
    })
}

/// Where a first run starts: `KACHAT_PROFILES_SCAN_FROM`, else the names manifest's
/// `genesis.scanFrom` (testnet: profiles have existed since the names work began), else the
/// node's pruning point. A pruned node can only follow the chain from its pruning point, so
/// a configured block older than that (or unknown to the node) falls back to it.
async fn scan_start(node: &Node, args: &Args) -> Result<[u8; 32]> {
    let mut wanted: Option<([u8; 32], &str)> = None;
    if let Some(hash) = args.profiles_scan_from.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        let h = hex::decode(hash)?.try_into().map_err(|_| anyhow!("KACHAT_PROFILES_SCAN_FROM is not a 32-byte hash"))?;
        wanted = Some((h, "KACHAT_PROFILES_SCAN_FROM"));
    } else if let Some(path) = args.manifest.as_deref().filter(|p| std::path::Path::new(p).is_file()) {
        let raw: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(path)?)?;
        if let Some(hash) = raw["genesis"]["scanFrom"].as_str() {
            let h = hex::decode(hash)?.try_into().map_err(|_| anyhow!("manifest scanFrom is not a 32-byte hash"))?;
            wanted = Some((h, "the names manifest's scanFrom"));
        }
    }
    let info = node.client.get_block_dag_info().await.map_err(|e| anyhow!("getBlockDagInfo: {e}"))?;
    let pruning = info.pruning_point_hash;
    if let Some((hash, source)) = wanted {
        let pruning_score = node.client.get_block(pruning, false).await.map(|b| b.header.blue_score).ok();
        match node.client.get_block(RpcHash::from_bytes(hash), false).await {
            Ok(b) if pruning_score.is_none_or(|p| b.header.blue_score >= p) => {
                info!("[profiles] starting from {source} {}", hex::encode(hash));
                return Ok(hash);
            }
            Ok(_) => warn!("[profiles] {source} {} is older than the node's pruning point", hex::encode(hash)),
            Err(e) => warn!("[profiles] the node does not have {source} {} ({e})", hex::encode(hash)),
        }
    }
    info!("[profiles] starting from the node's pruning point {}", hex::encode(pruning.as_bytes()));
    Ok(pruning.as_bytes())
}

pub async fn run(args: &Args) -> Result<()> {
    let network = args.network.clone();
    let prefix = if network == "mainnet" { Prefix::Mainnet } else { Prefix::Testnet };
    info!("[profiles] following address profiles on {network}");

    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&format!(
            "postgres://{}:{}@{}:{}/{}",
            args.db_user, args.db_password, args.db_host, args.db_port, args.db_name
        ))
        .await
        .context("connecting to Postgres")?;
    create_schema(&pool).await?;
    let mut state = load_state(&pool, &network).await?;

    let mut follower = Follower::new(args.journal_keep);
    for r in sqlx::query("SELECT spk, profile, daa, tx_id FROM names_profiles").fetch_all(&pool).await? {
        let txid: [u8; 32] = r.get::<Vec<u8>, _>("tx_id").try_into().unwrap_or_default();
        follower.registry.profiles.insert(r.get("spk"), (r.get("profile"), (r.get::<i64, _>("daa") as u64, txid)));
    }

    let node = Node::connect(&args.node_url, &network).await?;
    info!("[profiles] connected to {}", args.node_url);
    let mut scan_from = None;
    match state.checkpoint {
        Some(cp) => {
            follower.checkpoint = Some(cp);
            info!("[profiles] resuming from {} ({} profiles)", hex::encode(cp), follower.registry.profiles.len());
        }
        None => {
            let start = scan_start(&node, args).await?;
            follower.checkpoint = Some(start);
            scan_from = Some(start);
        }
    }

    let mut window = Window::default();
    let mut last_heartbeat = Instant::now() - Duration::from_secs(60);
    let mut pruned_streak = 0u32;
    let mut settings = Settings::default();
    loop {
        if settings.refresh(&pool).await
            && let Some(scope) = settings.purge_scope()
            && let Err(e) = drop_purged(&pool, &mut follower, &scope).await
        {
            warn!("[profiles] could not check for purged profiles ({e:#})");
            settings.purge_retry(scope);
        }
        let from = follower.checkpoint.ok_or_else(|| anyhow!("lost the checkpoint"))?;
        let (batch, last_daa) = match node.next_batch(from, args.min_confirmations, window.0).await {
            Ok(b) => {
                window.succeeded();
                b
            }
            Err(e) => {
                window.failed();
                warn!("[profiles] fetch failed ({e:#}); next batch capped to {:?} blue score", window.0);
                // IDX-023: a checkpoint below the node's pruning point (follower or node off
                // for longer than the pruning depth) never comes back: re-anchor there.
                let gap = pruned_gap(&node, from, state.indexed_daa).await;
                pruned_streak = if gap.is_some() { pruned_streak + 1 } else { 0 };
                if pruned_streak >= PRUNED_CONFIRMATIONS
                    && let Some(gap) = gap
                {
                    pruned_streak = 0;
                    error!(
                        "[profiles] checkpoint {} (DAA {}) is below the node's pruning point: re-anchoring at {} (DAA {}); profile saves in between are missed",
                        hex::encode(gap.from_block),
                        gap.from_daa,
                        hex::encode(gap.to_block),
                        gap.to_daa
                    );
                    follower.checkpoint = Some(gap.to_block);
                    state.checkpoint = Some(gap.to_block);
                    state.indexed_daa = gap.to_daa;
                    state.virtual_daa = node.virtual_daa().await.unwrap_or(state.virtual_daa);
                    state.synced = false;
                    window = Window::default();
                    write_gap(&pool, &state, &gap).await?;
                    continue;
                }
                state.virtual_daa = node.virtual_daa().await.unwrap_or(state.virtual_daa);
                state.synced = false;
                let reason = if pruned_streak > 0 {
                    format!("checkpoint below the node's pruning point (confirming): {e:#}")
                } else {
                    format!("{e:#}")
                };
                if let Err(e) = write_failing(&pool, state.virtual_daa, &reason).await {
                    warn!("[profiles] could not write the heartbeat ({e:#})");
                }
                tokio::time::sleep(Duration::from_millis(args.poll_ms * 5)).await;
                continue;
            }
        };
        // Profiles switched off, or stamped to a blocked address: the follower never sees them,
        // so nothing is saved, and the chain is still followed. A record removed by the operator
        // (`kachat_removed_txs`) is never saved again either: one dropped for a block or a
        // timeout is marked there, so a rescan after it ends doesn't bring it back.
        let mut batch = batch;
        let profile_address = |t: &kachat_names::ingest::Tx| {
            t.outputs.first().and_then(|o| spk_address(prefix, &o.script_public_key))
        };
        let is_profile = |t: &kachat_names::ingest::Tx| t.payload.starts_with(b"kchat:1:profile:");
        let blocked_ids: Vec<Vec<u8>> = batch
            .accepted
            .iter()
            .filter(|t| is_profile(t) && profile_address(t).is_some_and(|a| settings.is_blocked(&a)))
            .map(|t| t.id.to_vec())
            .collect();
        if !blocked_ids.is_empty()
            && let Err(e) = sqlx::query(
                "INSERT INTO kachat_removed_txs (transaction_id, removed_at) \
                 SELECT id, (EXTRACT(EPOCH FROM now()) * 1000)::BIGINT FROM unnest($1::bytea[]) AS id \
                 ON CONFLICT (transaction_id) DO NOTHING",
            )
            .bind(&blocked_ids)
            .execute(&pool)
            .await
            // The names-only image keeps no tombstones.
            && !undefined_table(&e)
        {
            warn!("[profiles] could not mark blocked records removed ({e})");
        }
        let profile_ids: Vec<Vec<u8>> = batch.accepted.iter().filter(|t| is_profile(t)).map(|t| t.id.to_vec()).collect();
        let removed: HashSet<Vec<u8>> = if profile_ids.is_empty() {
            HashSet::new()
        } else {
            match sqlx::query_scalar::<_, Vec<u8>>(
                "SELECT transaction_id FROM kachat_removed_txs WHERE transaction_id = ANY($1)",
            )
            .bind(&profile_ids)
            .fetch_all(&pool)
            .await
            {
                Ok(ids) => ids.into_iter().collect(),
                // The names-only image has no transaction processor, so no such table and nothing
                // removed.
                Err(e) if undefined_table(&e) => HashSet::new(),
                // Anything else fails closed: the batch is not applied (a removed record would be
                // saved again) and is fetched again from the same checkpoint.
                Err(e) => {
                    warn!("[profiles] could not read removed records ({e}); retrying the batch");
                    tokio::time::sleep(Duration::from_millis(args.poll_ms * 5)).await;
                    continue;
                }
            }
        };
        // A reorg can bring back a record the operator purged (from the undo journal, any of its
        // records, not only the one held in memory): scrub every purged prior first, and retry
        // the batch if that can't be checked.
        if !batch.removed_blocks.is_empty()
            && let Err(e) = scrub_purged_priors(&pool, &mut follower, &batch.removed_blocks, &settings, prefix).await
        {
            warn!("[profiles] could not check the undo journal for purged profiles ({e:#}); retrying the batch");
            tokio::time::sleep(Duration::from_millis(args.poll_ms * 5)).await;
            continue;
        }
        batch.accepted.retain(|t| {
            !is_profile(t) || (settings.takes(profile_address(t).as_deref()) && !removed.contains(t.id.as_slice()))
        });
        let fetched_blocks = batch.tip.is_some();
        let has_profile_tx = batch.accepted.iter().any(|t| t.payload.starts_with(b"kchat:1:profile:"));
        let touches = !batch.removed_blocks.is_empty() || has_profile_tx;
        // Only diffed when something could have changed: the map can be large on mainnet.
        let before = touches.then(|| follower.registry.profiles.clone());
        let (batch, applied) = follower.step_profiles(&mut Prefetched(Some(batch)))?;

        if let Some(d) = last_daa {
            state.indexed_daa = d;
        }
        state.checkpoint = follower.checkpoint;
        state.virtual_daa = node.virtual_daa().await.unwrap_or(state.virtual_daa);
        let was_synced = state.synced;
        state.synced = state.virtual_daa.saturating_sub(state.indexed_daa)
            <= args.synced_within_daa + args.min_confirmations * 10;

        let mut tx = pool.begin().await?;
        if let Some(before) = before {
            for block in &batch.removed_blocks {
                sqlx::query("DELETE FROM profile_saves WHERE block = $1").bind(block.to_vec()).execute(&mut *tx).await?;
            }
            let applied_set: HashSet<[u8; 32]> = applied.iter().copied().collect();
            for t in batch.accepted.iter().filter(|t| applied_set.contains(&t.id)) {
                let spk = &t.outputs[0].script_public_key;
                let Some(address) = spk_address(prefix, spk) else { continue };
                sqlx::query(
                    r#"INSERT INTO profile_saves (tx_id, spk, address, block, daa, block_time, profile)
                       VALUES ($1,$2,$3,$4,$5,$6,$7) ON CONFLICT (tx_id) DO NOTHING"#,
                )
                .bind(t.id.to_vec())
                .bind(spk)
                .bind(&address)
                .bind(t.accepting_block.to_vec())
                .bind(t.accepting_daa as i64)
                .bind(t.block_time)
                .bind(std::str::from_utf8(&t.payload).ok().and_then(|p| p.strip_prefix("kchat:1:profile:")))
                .execute(&mut *tx)
                .await?;
                info!("[profiles] saved {address} tx {}", hex::encode(t.id));
            }
            let changed: HashSet<&Vec<u8>> = before
                .keys()
                .chain(follower.registry.profiles.keys())
                .filter(|spk| before.get(*spk) != follower.registry.profiles.get(*spk))
                .collect();
            for spk in changed {
                match follower.registry.profiles.get(spk) {
                    Some((json, (daa, txid))) => {
                        let Some(address) = spk_address(prefix, spk) else { continue };
                        // updated_at = the record's own block time (also right after a reorg
                        // restores an older record); created_at only on the first insert.
                        sqlx::query(
                            r#"INSERT INTO names_profiles (spk, address, profile, daa, tx_id, updated_at, created_at)
                               SELECT $1, $2, $3, $4, $5, t.at,
                                      COALESCE((SELECT MIN(block_time) FROM profile_saves WHERE spk = $1), t.at)
                               FROM (SELECT COALESCE((SELECT block_time FROM profile_saves WHERE tx_id = $5), 0) AS at) t
                               ON CONFLICT (spk) DO UPDATE SET address = EXCLUDED.address, profile = EXCLUDED.profile,
                                   daa = EXCLUDED.daa, tx_id = EXCLUDED.tx_id, updated_at = EXCLUDED.updated_at"#,
                        )
                        .bind(spk)
                        .bind(address)
                        .bind(json)
                        .bind(*daa as i64)
                        .bind(txid.to_vec())
                        .execute(&mut *tx)
                        .await?;
                    }
                    None => {
                        sqlx::query("DELETE FROM names_profiles WHERE spk = $1").bind(spk).execute(&mut *tx).await?;
                    }
                }
            }
            if !batch.removed_blocks.is_empty() {
                info!("[profiles] reorg: undid {} chain block(s)", batch.removed_blocks.len());
            }
        }
        write_state(&mut tx, &state, scan_from).await?;
        tx.commit().await?;

        // Progress heartbeat, so a long catch-up is not silent (KACHAT_NAMES_PANEL_LOGS.md style).
        if state.synced != was_synced || last_heartbeat.elapsed() >= Duration::from_secs(60) {
            last_heartbeat = Instant::now();
            info!(
                "[profiles] at DAA {} (tip {}, {} behind, synced={}, {} profiles)",
                state.indexed_daa,
                state.virtual_daa,
                state.virtual_daa.saturating_sub(state.indexed_daa),
                state.synced,
                follower.registry.profiles.len()
            );
        }
        if batch.accepted.is_empty() && !fetched_blocks {
            tokio::time::sleep(Duration::from_millis(args.poll_ms)).await;
        }
        if follower.checkpoint.is_none() {
            bail!("lost the checkpoint");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: [u8; 32] = [1; 32];
    const P: [u8; 32] = [2; 32];

    #[test]
    fn purged_records_leave_the_undo_journal() {
        use kachat_names::ingest::UndoEntry;
        let (alice, bob) = (b"alice".to_vec(), b"bob".to_vec());
        let rec = |json: &str, daa: u64, id: u8| (json.to_string(), (daa, [id; 32]));
        let entry = |spk: &Vec<u8>, prior: Option<Profile>| UndoEntry {
            block: [9; 32],
            added: Vec::new(),
            removed: Vec::new(),
            profile: Some((spk.clone(), prior)),
        };
        let journal = vec![
            entry(&alice, Some(rec("a1", 1, 1))), // purged prior, an earlier record stored now
            entry(&bob, Some(rec("b1", 2, 2))),   // purged prior, nothing stored now
            entry(&bob, Some(rec("b0", 1, 3))),   // a prior that was not purged
            entry(&alice, None),
        ];
        let purged: HashSet<[u8; 32]> = [[1; 32], [2; 32]].into();
        let now = std::collections::HashMap::from([(alice.clone(), rec("a0", 0, 4))]);
        let scrubbed = scrub_journal(&journal, &purged, &now);
        let priors: Vec<_> = scrubbed.iter().map(|e| e.profile.clone().unwrap().1).collect();
        assert_eq!(priors, vec![Some(rec("a0", 0, 4)), None, Some(rec("b0", 1, 3)), None]);
    }

    #[test]
    fn a_reorg_restores_no_purged_prior() {
        use kachat_names::ingest::UndoEntry;
        let (alice, bob) = (b"alice".to_vec(), b"bob".to_vec());
        let rec = |json: &str, daa: u64, id: u8| (json.to_string(), (daa, [id; 32]));
        let entry = |block: u8, spk: &Vec<u8>, prior: Option<Profile>| UndoEntry {
            block: [block; 32],
            added: Vec::new(),
            removed: Vec::new(),
            profile: Some((spk.clone(), prior)),
        };
        // Alice saved a1 then a2 (blocks 5, 6), both purged; memory holds a3 (block 7).
        let journal = vec![
            entry(4, &bob, Some(rec("b0", 1, 9))),
            entry(5, &alice, Some(rec("a0", 2, 1))),
            entry(6, &alice, Some(rec("a1", 3, 2))),
            entry(7, &alice, Some(rec("a2", 4, 3))),
            entry(7, &bob, None),
        ];
        // Undoing 6 and 7 restores a1 and a2 (an older record than the one in memory) and bob's
        // none; block 4's and 5's priors stay.
        let undone = [[6; 32], [7; 32]];
        let restored = restored_priors(&journal, &undone);
        assert_eq!(restored, vec![(alice.clone(), 3, [2; 32]), (alice.clone(), 4, [3; 32])]);
        // Both purged: a1 falls back to the earlier save a0, a2 to none left.
        let replaced = HashMap::from([
            ((alice.clone(), [2; 32]), Some(rec("a0", 2, 1))),
            ((alice.clone(), [3; 32]), None),
        ]);
        let scrubbed = replace_priors(&journal, &replaced);
        let priors: Vec<_> = scrubbed.iter().map(|e| e.profile.clone().unwrap().1).collect();
        assert_eq!(priors, vec![Some(rec("b0", 1, 9)), Some(rec("a0", 2, 1)), Some(rec("a0", 2, 1)), None, None]);
    }

    #[test]
    fn only_addresses_whose_purge_counter_moved_are_checked() {
        let marks = |v: &[(&'static str, &str, i64)]| v.iter().map(|(t, a, n)| ((*t, a.to_string()), *n)).collect();
        let mut s = Settings::default();
        // The first read is the baseline: memory was just loaded from the table.
        s.note_purge_marks(marks(&[("blocklist", "kaspa:a", 3)]));
        assert_eq!(s.purge_scope(), None);
        // Unchanged: nothing to read.
        s.note_purge_marks(marks(&[("blocklist", "kaspa:a", 3)]));
        assert_eq!(s.purge_scope(), None);
        // A purge raised a's counter, and b was timed out (new).
        s.note_purge_marks(marks(&[("blocklist", "kaspa:a", 5), ("timeouts", "kaspa:B", 0)]));
        assert_eq!(s.purge_scope(), Some(PurgeScope::Addresses(vec!["kaspa:a".into(), "kaspa:b".into()])));
        assert_eq!(s.purge_scope(), None, "taken");
        // A failed check is asked again.
        s.purge_retry(PurgeScope::Addresses(vec!["kaspa:a".into()]));
        assert_eq!(s.purge_scope(), Some(PurgeScope::Addresses(vec!["kaspa:a".into()])));
        // Counters that can't be read: every profile, until they can.
        s.purge_unknown = true;
        assert_eq!(s.purge_scope(), Some(PurgeScope::All));
        s.note_purge_marks(marks(&[("blocklist", "kaspa:a", 5)]));
        assert_eq!(s.purge_scope(), None);
        // A full comparison that failed is done again, even once the counters read fine.
        s.purge_retry(PurgeScope::All);
        s.note_purge_marks(marks(&[("blocklist", "kaspa:a", 5)]));
        assert_eq!(s.purge_scope(), Some(PurgeScope::All));
        assert_eq!(s.purge_scope(), None);
        // And every profile once an hour anyway.
        s.full_at = Instant::now() - FULL_PURGE_CHECK;
        assert_eq!(s.purge_scope(), Some(PurgeScope::All));
        assert_eq!(s.purge_scope(), None);
    }

    #[test]
    fn checkpoint_pruned_decision() {
        // The pruning point itself can always be followed from.
        assert!(!checkpoint_pruned(P, Some(500), P, 500));
        assert!(!checkpoint_pruned(P, None, P, 500));
        // Header gone: pruned.
        assert!(checkpoint_pruned(A, None, P, 500));
        // Still known: pruned only below the pruning point.
        assert!(checkpoint_pruned(A, Some(499), P, 500));
        assert!(!checkpoint_pruned(A, Some(500), P, 500));
        assert!(!checkpoint_pruned(A, Some(10_000), P, 500));
    }
}
