//! Postgres persistence for the registry (KACHAT_NAMES_INDEXER.md §B5 / app contract §2).
//!
//! After a batch that changed the live set (one row per gap / name / offer UTXO), only the rows
//! it touched are upserted or deleted, in one transaction together with the checkpoint (the whole
//! set is rewritten only on the first write after a start, a bootstrap or a rewind); a crash
//! between batches resumes from the last committed checkpoint with matching rows.
//! The reorg undo journal is written in the same transaction (IDX-014), so a reorg that reaches
//! below the checkpoint after a restart can still be undone.
//! Index names deliberately avoid `idx_k_` (the KaPosts schema verifier counts those).

use std::collections::{HashMap, HashSet};

use anyhow::Result;
use kachat_names::ingest::{Event, Outpoint, Registry, Tracked, UndoEntry};
use kachat_names::{GapState, NameState, OfferState, PriceState};
use sqlx::{PgPool, Row};

/// What the engine doesn't keep about a tracked UTXO but the API serves: its value and when
/// it was created.
#[derive(Debug, Clone, Copy)]
pub struct UtxoMeta {
    pub value: u64,
    pub created_at: i64,
    pub created_daa: u64,
}

/// Sync status row (one per database).
#[derive(Debug, Clone, Default)]
pub struct Status {
    pub checkpoint: Option<[u8; 32]>,
    pub indexed_daa: u64,
    pub virtual_daa: u64,
    pub synced: bool,
    pub self_test_ok: bool,
    pub self_test_at: i64,
    /// Why the follower cannot progress (`start_block_pruned`), for /names/status.
    pub fatal_reason: Option<String>,
    /// The block it cannot start from.
    pub start_block: Option<[u8; 32]>,
    /// The virtual DAA at which the registry was rebuilt from the REST API (0 = never).
    /// Offers created before it may be missing until they are spent (PRUNED_START.md §3).
    pub bootstrapped_at: i64,
}

pub async fn create_schema(pool: &PgPool) -> Result<()> {
    for stmt in [
        r#"CREATE TABLE IF NOT EXISTS names_state (
            id SMALLINT PRIMARY KEY DEFAULT 1 CHECK (id = 1),
            registry_covenant_id TEXT NOT NULL,
            network TEXT,
            genesis_txid TEXT,
            checkpoint BYTEA,
            indexed_daa BIGINT NOT NULL DEFAULT 0,
            virtual_daa BIGINT NOT NULL DEFAULT 0,
            synced BOOLEAN NOT NULL DEFAULT FALSE,
            self_test_ok BOOLEAN NOT NULL DEFAULT FALSE,
            self_test_at BIGINT NOT NULL DEFAULT 0,
            grace_ms BIGINT NOT NULL DEFAULT 0,
            updated_at BIGINT NOT NULL DEFAULT 0
        )"#,
        r#"CREATE TABLE IF NOT EXISTS names_utxos (
            txid BYTEA NOT NULL,
            idx INTEGER NOT NULL,
            kind TEXT NOT NULL,
            value BIGINT NOT NULL,
            lo BYTEA, hi BYTEA,
            key BYTEA, name TEXT, owner BYTEA, price BIGINT, period_start BIGINT, expires_at BIGINT,
            buyer BYTEA, refund_after BIGINT,
            created_at BIGINT NOT NULL,
            created_daa BIGINT NOT NULL,
            refuted BOOLEAN NOT NULL DEFAULT FALSE,
            PRIMARY KEY (txid, idx)
        )"#,
        // Registry v2 added periodStart; tables created before it get the column here.
        "ALTER TABLE names_utxos ADD COLUMN IF NOT EXISTS period_start BIGINT",
        // Registry v3 (docs/KACHAT_NAMES_REGISTRY_V3.md): offers name their seller, and price
        // shards are tracked rows (kind 'shard': shard, authority, prices "p1,..,p5").
        "ALTER TABLE names_utxos ADD COLUMN IF NOT EXISTS seller BYTEA",
        "ALTER TABLE names_utxos ADD COLUMN IF NOT EXISTS shard BIGINT",
        "ALTER TABLE names_utxos ADD COLUMN IF NOT EXISTS authority BYTEA",
        "ALTER TABLE names_utxos ADD COLUMN IF NOT EXISTS prices TEXT",
        "ALTER TABLE names_state ADD COLUMN IF NOT EXISTS price_covenant_id TEXT",
        "ALTER TABLE names_state ADD COLUMN IF NOT EXISTS registry_version INTEGER",
        "ALTER TABLE names_state ADD COLUMN IF NOT EXISTS period_ms BIGINT",
        // KACHAT_NAMES_PRUNED_START.md §2: a follower that cannot reach its start block says so.
        "ALTER TABLE names_state ADD COLUMN IF NOT EXISTS fatal_reason TEXT",
        "ALTER TABLE names_state ADD COLUMN IF NOT EXISTS start_block BYTEA",
        "ALTER TABLE names_state ADD COLUMN IF NOT EXISTS bootstrapped_at BIGINT NOT NULL DEFAULT 0",
        // IDX-014: the registry's reorg undo journal (JSON, see `encode_journal`).
        "ALTER TABLE names_state ADD COLUMN IF NOT EXISTS undo_journal TEXT",
        "CREATE INDEX IF NOT EXISTS names_utxos_key ON names_utxos (key)",
        "CREATE INDEX IF NOT EXISTS names_utxos_owner ON names_utxos (owner)",
        "CREATE INDEX IF NOT EXISTS names_utxos_buyer ON names_utxos (buyer)",
        r#"CREATE TABLE IF NOT EXISTS names_history (
            id BIGSERIAL PRIMARY KEY,
            block BYTEA NOT NULL,
            tx_id BYTEA NOT NULL,
            op TEXT NOT NULL,
            key BYTEA NOT NULL,
            name TEXT,
            at BIGINT NOT NULL,
            daa BIGINT NOT NULL,
            from_key BYTEA,
            to_key BYTEA,
            price BIGINT,
            years BIGINT
        )"#,
        "CREATE INDEX IF NOT EXISTS names_history_key ON names_history (key, id)",
        // What each transaction paid miners (sompi; the registry's price is paid as fee): from
        // the node's spent amounts as it indexes, or filled in later from the Kaspa REST API for
        // rows indexed before (`backfill_fees`). -1 = could not be worked out.
        "ALTER TABLE names_history ADD COLUMN IF NOT EXISTS fee BIGINT",
        "CREATE INDEX IF NOT EXISTS names_history_block ON names_history (block)",
        r#"CREATE TABLE IF NOT EXISTS names_profiles (
            spk BYTEA PRIMARY KEY,
            address TEXT NOT NULL,
            profile TEXT NOT NULL,
            daa BIGINT NOT NULL,
            tx_id BYTEA NOT NULL,
            updated_at BIGINT NOT NULL
        )"#,
        "CREATE INDEX IF NOT EXISTS names_profiles_address ON names_profiles (address)",
        // Part E reminders sent: one row per (name key, expiry, kind) so each is sent once,
        // and a renewal (new expiresAt) starts a fresh schedule.
        r#"CREATE TABLE IF NOT EXISTS names_reminders (
            key BYTEA NOT NULL,
            expires_at BIGINT NOT NULL,
            kind TEXT NOT NULL,
            sent_at BIGINT NOT NULL,
            PRIMARY KEY (key, expires_at, kind)
        )"#,
    ] {
        sqlx::query(stmt).execute(pool).await?;
    }
    Ok(())
}

/// The registry id the stored rows belong to (`None` = empty database).
pub async fn stored_registry(pool: &PgPool) -> Result<Option<String>> {
    Ok(sqlx::query_scalar("SELECT registry_covenant_id FROM names_state WHERE id = 1")
        .fetch_optional(pool)
        .await?)
}

/// What a reset records about the registry the tables follow.
pub struct RegistryInfo<'a> {
    pub registry: &'a str,
    pub network: &'a str,
    pub genesis_txid: &'a str,
    pub grace_ms: i64,
    /// Registry v3: the price covenant id.
    pub price_covenant_id: Option<&'a str>,
    pub version: i32,
    pub period_ms: i64,
}

/// Wipe everything and record which registry the tables now follow.
pub async fn reset(pool: &PgPool, info: &RegistryInfo<'_>) -> Result<()> {
    let mut tx = pool.begin().await?;
    // names_profiles is not ours: the profiles follower owns it (docs/KACHAT_PROFILES.md).
    for t in ["names_utxos", "names_history", "names_reminders", "names_state"] {
        sqlx::query(&format!("DELETE FROM {t}")).execute(&mut *tx).await?;
    }
    sqlx::query(
        r#"INSERT INTO names_state (id, registry_covenant_id, network, genesis_txid, grace_ms, price_covenant_id,
               registry_version, period_ms)
           VALUES (1, $1, $2, $3, $4, $5, $6, $7)"#,
    )
    .bind(info.registry)
    .bind(info.network)
    .bind(info.genesis_txid)
    .bind(info.grace_ms)
    .bind(info.price_covenant_id)
    .bind(info.version)
    .bind(info.period_ms)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

fn b32(v: Option<Vec<u8>>) -> Option<[u8; 32]> {
    v.and_then(|b| b.try_into().ok())
}

/// Start over from the manifest after a reorg the journal cannot undo: the live set, its
/// history and the checkpoint go; the registry id and the reminders already sent stay.
pub async fn rewind(pool: &PgPool) -> Result<()> {
    let mut tx = pool.begin().await?;
    for t in ["names_utxos", "names_history"] {
        sqlx::query(&format!("DELETE FROM {t}")).execute(&mut *tx).await?;
    }
    sqlx::query(
        r#"UPDATE names_state SET checkpoint = NULL, undo_journal = NULL, indexed_daa = 0, synced = FALSE,
               self_test_ok = FALSE, bootstrapped_at = 0 WHERE id = 1"#,
    )
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

/// Whether any history row was written for this chain block (it changed the registry).
pub async fn history_has_block(pool: &PgPool, block: &[u8; 32]) -> Result<bool> {
    Ok(sqlx::query_scalar::<_, bool>("SELECT EXISTS (SELECT 1 FROM names_history WHERE block = $1)")
        .bind(block.to_vec())
        .fetch_one(pool)
        .await?)
}

fn tracked_encode(t: &Tracked) -> (&'static str, String) {
    match t {
        Tracked::Gap(g) => ("gap", hex::encode(g.encode())),
        Tracked::Name(n) => ("name", hex::encode(n.encode())),
        Tracked::Offer(o) => ("offer", hex::encode(o.encode())),
        Tracked::Shard(p) => ("shard", hex::encode(p.encode())),
    }
}

fn tracked_decode(kind: &str, state: &str) -> Option<Tracked> {
    let b = hex::decode(state).ok()?;
    Some(match kind {
        "gap" => Tracked::Gap(GapState::decode(&b)?),
        "name" => Tracked::Name(NameState::decode(&b)?),
        "offer" => Tracked::Offer(OfferState::decode(&b)?),
        "shard" => Tracked::Shard(PriceState::decode(&b)?),
        _ => return None,
    })
}

/// The undo journal as stored: `[{"b": block, "d": daa, "a": [[txid, idx]], "r": [[txid, idx, kind, state]]}]`,
/// oldest first, each state in its on-chain encoding. Profile undo is left out: this follower
/// does not keep profiles (the profiles follower does), and entries with nothing else go too.
pub fn encode_journal(journal: &[UndoEntry]) -> String {
    let entries: Vec<serde_json::Value> = journal
        .iter()
        .filter(|e| !e.added.is_empty() || !e.removed.is_empty())
        .map(|e| {
            serde_json::json!({
                "b": hex::encode(e.block),
                "d": e.daa,
                "a": e.added.iter().map(|op| serde_json::json!([hex::encode(op.0), op.1])).collect::<Vec<_>>(),
                "r": e.removed.iter().map(|(op, t)| {
                    let (kind, state) = tracked_encode(t);
                    serde_json::json!([hex::encode(op.0), op.1, kind, state])
                }).collect::<Vec<_>>(),
            })
        })
        .collect();
    serde_json::Value::Array(entries).to_string()
}

/// [`encode_journal`] read back. `None` if any entry does not decode: a journal that is only
/// partly readable would undo a reorg only partly, which is worse than knowing it can't.
/// Entries stored before they carried their DAA score (`"d"`) get `default_daa` (the stored
/// indexed DAA, never below their own), so they are pruned one finality depth after it.
pub fn decode_journal(text: &str, default_daa: u64) -> Option<Vec<UndoEntry>> {
    let b32 = |v: &serde_json::Value| -> Option<[u8; 32]> { hex::decode(v.as_str()?).ok()?.try_into().ok() };
    let op = |v: &serde_json::Value| -> Option<Outpoint> { Some((b32(&v[0])?, u32::try_from(v[1].as_u64()?).ok()?)) };
    let mut out = Vec::new();
    for e in serde_json::from_str::<serde_json::Value>(text).ok()?.as_array()? {
        let added = e["a"].as_array()?.iter().map(op).collect::<Option<Vec<_>>>()?;
        let removed = e["r"]
            .as_array()?
            .iter()
            .map(|r| Some((op(r)?, tracked_decode(r[2].as_str()?, r[3].as_str()?)?)))
            .collect::<Option<Vec<_>>>()?;
        let daa = match e.get("d") {
            None => default_daa,
            Some(d) => d.as_u64()?,
        };
        out.push(UndoEntry { block: b32(&e["b"])?, daa, added, removed, profile: None });
    }
    Some(out)
}

/// Load the persisted registry, per-UTXO metadata, profile times and checkpoint.
pub async fn load(pool: &PgPool) -> Result<(Registry, HashMap<Outpoint, UtxoMeta>, Status)> {
    let mut reg = Registry::new();
    let mut meta = HashMap::new();
    for r in sqlx::query("SELECT * FROM names_utxos").fetch_all(pool).await? {
        let op: Outpoint = (b32(r.get("txid")).unwrap_or_default(), r.get::<i32, _>("idx") as u32);
        let kind: String = r.get("kind");
        let tracked = match kind.as_str() {
            "gap" => Tracked::Gap(GapState {
                lo: b32(r.get("lo")).unwrap_or_default(),
                hi: b32(r.get("hi")).unwrap_or_default(),
            }),
            "name" => Tracked::Name(NameState {
                key: b32(r.get("key")).unwrap_or_default(),
                name: kachat_names::pad_name(r.get::<Option<String>, _>("name").unwrap_or_default().as_bytes()),
                owner: b32(r.get("owner")).unwrap_or_default(),
                price: r.get::<Option<i64>, _>("price").unwrap_or(0),
                period_start: r.get::<Option<i64>, _>("period_start").unwrap_or(0),
                expires_at: r.get::<Option<i64>, _>("expires_at").unwrap_or(0),
            }),
            "offer" => Tracked::Offer(OfferState {
                key: b32(r.get("key")).unwrap_or_default(),
                buyer: b32(r.get("buyer")).unwrap_or_default(),
                seller: b32(r.get("seller")),
                refund_after: r.get::<Option<i64>, _>("refund_after").unwrap_or(0),
            }),
            "shard" => {
                let prices: Vec<i64> = r
                    .get::<Option<String>, _>("prices")
                    .unwrap_or_default()
                    .split(',')
                    .filter_map(|p| p.parse().ok())
                    .collect();
                let Ok(prices) = <[i64; 5]>::try_from(prices) else { continue };
                Tracked::Shard(PriceState {
                    shard: r.get::<Option<i64>, _>("shard").unwrap_or(0),
                    authority: b32(r.get("authority")).unwrap_or_default(),
                    prices,
                })
            }
            _ => continue,
        };
        reg.utxos.insert(op, tracked);
        meta.insert(
            op,
            UtxoMeta {
                value: r.get::<i64, _>("value") as u64,
                created_at: r.get("created_at"),
                created_daa: r.get::<i64, _>("created_daa") as u64,
            },
        );
    }
    let state = sqlx::query("SELECT * FROM names_state WHERE id = 1").fetch_optional(pool).await?;
    if let Some(text) = state.as_ref().and_then(|r| r.try_get::<Option<String>, _>("undo_journal").ok().flatten()) {
        let indexed_daa = state.as_ref().and_then(|r| r.try_get::<i64, _>("indexed_daa").ok()).unwrap_or(0).max(0) as u64;
        match decode_journal(&text, indexed_daa) {
            Some(journal) => reg.restore_journal(journal),
            None => tracing::warn!("[names] the stored undo journal does not decode; a reorg below the checkpoint will rebuild"),
        }
    }
    let status = match state {
        Some(r) => Status {
            checkpoint: b32(r.get("checkpoint")),
            indexed_daa: r.get::<i64, _>("indexed_daa") as u64,
            virtual_daa: r.get::<i64, _>("virtual_daa") as u64,
            synced: r.get("synced"),
            self_test_ok: r.get("self_test_ok"),
            self_test_at: r.get("self_test_at"),
            fatal_reason: None,
            start_block: None,
            bootstrapped_at: r.try_get::<i64, _>("bootstrapped_at").unwrap_or(0),
        },
        None => Status::default(),
    };
    Ok((reg, meta, status))
}

/// Which rows of the live set a [`persist`] writes.
pub enum LiveSet<'a> {
    /// The whole set, rewritten (the first write after a start, a bootstrap or a rewind, when
    /// the table may not match memory).
    All,
    /// Only these outpoints, the ones the batch added, spent or changed: each is upserted when
    /// the registry still tracks it and deleted when it does not. The table ends exactly as
    /// `All` would leave it, without rewriting thousands of untouched rows (permissionless
    /// offers) on every batch.
    Only(&'a HashSet<Outpoint>),
}

/// The outpoints whose tracked state differs between `before` and `after` (added, spent or
/// changed): what [`LiveSet::Only`] writes.
pub fn changed_outpoints(before: &HashMap<Outpoint, Tracked>, after: &HashMap<Outpoint, Tracked>) -> HashSet<Outpoint> {
    let gone_or_changed = before.iter().filter(|(op, t)| after.get(*op) != Some(*t)).map(|(op, _)| *op);
    let added = after.keys().filter(|op| !before.contains_key(*op)).copied();
    gone_or_changed.chain(added).collect()
}

/// One committed write after a batch: the live set rows `live` names, the history rows of
/// removed blocks dropped, the new events appended, and the checkpoint advanced.
#[allow(clippy::too_many_arguments)]
pub async fn persist(
    pool: &PgPool,
    reg: &Registry,
    meta: &HashMap<Outpoint, UtxoMeta>,
    refuted: &HashSet<Outpoint>,
    removed_blocks: &[[u8; 32]],
    events: &[(Event, Option<String>)],
    live: LiveSet<'_>,
    status: &Status,
) -> Result<()> {
    let mut tx = pool.begin().await?;
    match live {
        LiveSet::All => {
            sqlx::query("DELETE FROM names_utxos").execute(&mut *tx).await?;
            for (op, tracked) in &reg.utxos {
                write_utxo(&mut tx, op, tracked, meta, refuted).await?;
            }
        }
        LiveSet::Only(ops) => {
            let mut gone: (Vec<Vec<u8>>, Vec<i32>) = (Vec::new(), Vec::new());
            for op in ops {
                match reg.utxos.get(op) {
                    Some(tracked) => write_utxo(&mut tx, op, tracked, meta, refuted).await?,
                    None => {
                        gone.0.push(op.0.to_vec());
                        gone.1.push(op.1 as i32);
                    }
                }
            }
            if !gone.0.is_empty() {
                sqlx::query(
                    "DELETE FROM names_utxos WHERE (txid, idx) IN (SELECT * FROM unnest($1::bytea[], $2::int[]))",
                )
                .bind(&gone.0)
                .bind(&gone.1)
                .execute(&mut *tx)
                .await?;
            }
        }
    }
    for block in removed_blocks {
        sqlx::query("DELETE FROM names_history WHERE block = $1").bind(block.to_vec()).execute(&mut *tx).await?;
    }
    for (e, name) in events {
        sqlx::query(
            r#"INSERT INTO names_history (block, tx_id, op, key, name, at, daa, from_key, to_key, price, years, fee)
               VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)"#,
        )
        .bind(e.block.to_vec())
        .bind(e.tx_id.to_vec())
        .bind(e.op)
        .bind(e.key.to_vec())
        .bind(name)
        .bind(e.at)
        .bind(e.daa as i64)
        .bind(e.from.map(|k| k.to_vec()))
        .bind(e.to.map(|k| k.to_vec()))
        .bind(e.price)
        .bind(e.years)
        .bind(e.fee)
        .execute(&mut *tx)
        .await?;
    }
    // The undo journal with the state it undoes (IDX-014).
    sqlx::query("UPDATE names_state SET undo_journal = $1 WHERE id = 1")
        .bind(encode_journal(reg.journal()))
        .execute(&mut *tx)
        .await?;
    write_status(&mut tx, status).await?;
    tx.commit().await?;
    Ok(())
}

/// Write one tracked UTXO's row, replacing any row at that outpoint. The columns a kind does not
/// use stay NULL.
async fn write_utxo(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    op: &Outpoint,
    tracked: &Tracked,
    meta: &HashMap<Outpoint, UtxoMeta>,
    refuted: &HashSet<Outpoint>,
) -> Result<()> {
    let m = meta.get(op).copied().unwrap_or(UtxoMeta { value: 0, created_at: 0, created_daa: 0 });
    let (mut lo, mut hi, mut key, mut name, mut owner) = (None, None, None, None, None);
    let (mut price, mut period_start, mut expires_at, mut buyer, mut refund_after) = (None, None, None, None, None);
    let (mut seller, mut shard, mut authority, mut prices) = (None, None, None, None);
    let kind = match tracked {
        Tracked::Gap(g) => {
            lo = Some(g.lo.to_vec());
            hi = Some(g.hi.to_vec());
            "gap"
        }
        Tracked::Name(n) => {
            key = Some(n.key.to_vec());
            name = Some(n.name_str());
            owner = Some(n.owner.to_vec());
            price = Some(n.price);
            period_start = Some(n.period_start);
            expires_at = Some(n.expires_at);
            "name"
        }
        Tracked::Offer(o) => {
            key = Some(o.key.to_vec());
            buyer = Some(o.buyer.to_vec());
            refund_after = Some(o.refund_after);
            seller = o.seller.map(|k| k.to_vec());
            "offer"
        }
        Tracked::Shard(p) => {
            shard = Some(p.shard);
            authority = Some(p.authority.to_vec());
            prices = Some(p.prices.iter().map(i64::to_string).collect::<Vec<_>>().join(","));
            "shard"
        }
    };
    let q = sqlx::query(
        r#"INSERT INTO names_utxos (txid, idx, kind, value, lo, hi, key, name, owner, price, period_start,
               expires_at, buyer, refund_after, created_at, created_daa, refuted, seller, shard, authority, prices)
           VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21)
           ON CONFLICT (txid, idx) DO UPDATE SET kind = EXCLUDED.kind, value = EXCLUDED.value, lo = EXCLUDED.lo,
               hi = EXCLUDED.hi, key = EXCLUDED.key, name = EXCLUDED.name, owner = EXCLUDED.owner,
               price = EXCLUDED.price, period_start = EXCLUDED.period_start, expires_at = EXCLUDED.expires_at,
               buyer = EXCLUDED.buyer, refund_after = EXCLUDED.refund_after, created_at = EXCLUDED.created_at,
               created_daa = EXCLUDED.created_daa, refuted = EXCLUDED.refuted, seller = EXCLUDED.seller,
               shard = EXCLUDED.shard, authority = EXCLUDED.authority, prices = EXCLUDED.prices"#,
    )
    .bind(op.0.to_vec())
    .bind(op.1 as i32)
    .bind(kind)
    .bind(m.value as i64)
    .bind(lo)
    .bind(hi)
    .bind(key)
    .bind(name)
    .bind(owner)
    .bind(price)
    .bind(period_start)
    .bind(expires_at)
    .bind(buyer)
    .bind(refund_after);
    q.bind(m.created_at)
        .bind(m.created_daa as i64)
        .bind(refuted.contains(op))
        .bind(seller)
        .bind(shard)
        .bind(authority)
        .bind(prices)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

async fn write_status(tx: &mut sqlx::Transaction<'_, sqlx::Postgres>, s: &Status) -> Result<()> {
    sqlx::query(
        r#"UPDATE names_state SET checkpoint = $1, indexed_daa = $2, virtual_daa = $3, synced = $4,
               self_test_ok = $5, self_test_at = $6, fatal_reason = $7, start_block = $8, bootstrapped_at = $9,
               updated_at = (EXTRACT(EPOCH FROM now()) * 1000)::BIGINT
           WHERE id = 1"#,
    )
    .bind(s.checkpoint.map(|c| c.to_vec()))
    .bind(s.indexed_daa as i64)
    .bind(s.virtual_daa as i64)
    .bind(s.synced)
    .bind(s.self_test_ok)
    .bind(s.self_test_at)
    .bind(&s.fatal_reason)
    .bind(s.start_block.map(|b| b.to_vec()))
    .bind(s.bootstrapped_at)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Claim a reminder; true only the first time (so it is pushed exactly once).
pub async fn claim_reminder(pool: &PgPool, key: &[u8; 32], expires_at: i64, kind: &str, now: i64) -> Result<bool> {
    let r = sqlx::query(
        "INSERT INTO names_reminders (key, expires_at, kind, sent_at) VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING",
    )
    .bind(key.to_vec())
    .bind(expires_at)
    .bind(kind)
    .bind(now)
    .execute(pool)
    .await?;
    Ok(r.rows_affected() == 1)
}

/// Status-only write (no registry change in this batch).
pub async fn save_status(pool: &PgPool, s: &Status) -> Result<()> {
    let mut tx = pool.begin().await?;
    write_status(&mut tx, s).await?;
    tx.commit().await?;
    Ok(())
}

/// Mark which live rows the self-test found missing from the node's UTXO set.
pub async fn set_refuted(pool: &PgPool, refuted: &HashSet<Outpoint>) -> Result<()> {
    let mut tx = pool.begin().await?;
    sqlx::query("UPDATE names_utxos SET refuted = FALSE").execute(&mut *tx).await?;
    for op in refuted {
        sqlx::query("UPDATE names_utxos SET refuted = TRUE WHERE txid = $1 AND idx = $2")
            .bind(op.0.to_vec())
            .bind(op.1 as i32)
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_undo_journal_round_trips() {
        let (key, owner, buyer, seller) = ([1u8; 32], [2u8; 32], [3u8; 32], [4u8; 32]);
        let name = NameState {
            key,
            name: kachat_names::pad_name(b"alice"),
            owner,
            price: 5,
            period_start: 1_790_000_000_000,
            expires_at: 1_821_536_000_000,
        };
        let journal = vec![
            UndoEntry {
                block: [0xa0; 32],
                daa: 10,
                added: vec![([0x11; 32], 0), ([0x11; 32], 1), ([0x11; 32], 2)],
                removed: vec![(([0x9a; 32], 0), Tracked::Gap(GapState { lo: [0; 32], hi: [0xff; 32] }))],
                profile: None,
            },
            UndoEntry {
                block: [0xb0; 32],
                daa: 11,
                added: vec![([0x12; 32], 0)],
                removed: vec![
                    (([0x11; 32], 2), Tracked::Name(name)),
                    (([0x13; 32], 0), Tracked::Offer(OfferState { key, buyer, seller: Some(seller), refund_after: -7 })),
                    (([0x14; 32], 0), Tracked::Offer(OfferState { key, buyer, seller: None, refund_after: 9 })),
                    (([0x15; 32], 3), Tracked::Shard(PriceState { shard: 2, authority: [5; 32], prices: [1, 2, 3, 4, 5] })),
                ],
                profile: None,
            },
        ];
        // A profile-only entry is not this follower's to keep.
        let mut with_profile = journal.clone();
        with_profile.insert(1, UndoEntry { block: [0xc0; 32], daa: 10, added: vec![], removed: vec![], profile: Some((vec![1], None)) });
        assert_eq!(decode_journal(&encode_journal(&with_profile), 0), Some(journal));
        assert_eq!(decode_journal("[]", 0), Some(vec![]));
        assert_eq!(decode_journal(r#"[{"b":"00","a":[],"r":[]}]"#, 0), None, "a bad entry fails the whole journal");
        // A journal stored before entries carried their DAA takes the stored indexed DAA.
        let old = format!(r#"[{{"b":"{}","a":[["{}",0]],"r":[]}}]"#, "a0".repeat(32), "11".repeat(32));
        assert_eq!(decode_journal(&old, 77).unwrap()[0].daa, 77);
    }

    #[test]
    fn a_restored_journal_undoes_a_reorg_after_a_restart() {
        // Before the restart: block A spent the genesis gap into two gaps.
        let genesis = ([0x9a; 32], 0u32);
        let gap = GapState { lo: [0; 32], hi: [0xff; 32] };
        let (left, right) = (GapState { lo: [0; 32], hi: [0x80; 32] }, GapState { lo: [0x80; 32], hi: [0xff; 32] });
        let journal = vec![UndoEntry {
            block: [0xa0; 32],
            daa: 5,
            added: vec![([0x11; 32], 0), ([0x11; 32], 1)],
            removed: vec![(genesis, Tracked::Gap(gap))],
            profile: None,
        }];
        let stored = encode_journal(&journal);
        // After it: the live set as `load` reads it, plus the stored journal.
        let mut reg = Registry::new();
        reg.utxos.insert(([0x11; 32], 0), Tracked::Gap(left));
        reg.utxos.insert(([0x11; 32], 1), Tracked::Gap(right));
        reg.restore_journal(decode_journal(&stored, 0).unwrap());
        assert!(reg.journal_has_block(&[0xa0; 32]));
        reg.undo_block(&[0xa0; 32]);
        assert_eq!(reg.utxos.len(), 1);
        assert_eq!(reg.utxos.get(&genesis), Some(&Tracked::Gap(gap)), "block A undone from the restored journal");
    }

    #[test]
    fn only_added_spent_or_changed_outpoints_are_written() {
        let gap = |b: u8| Tracked::Gap(GapState { lo: [b; 32], hi: [0xff; 32] });
        let before = HashMap::from([(([1; 32], 0), gap(1)), (([2; 32], 0), gap(2)), (([3; 32], 0), gap(3))]);
        // 1 untouched, 2 spent, 3 changed in place, 4 added.
        let after = HashMap::from([(([1; 32], 0), gap(1)), (([3; 32], 0), gap(9)), (([4; 32], 1), gap(4))]);
        let changed = changed_outpoints(&before, &after);
        assert_eq!(changed, HashSet::from([([2; 32], 0), ([3; 32], 0), ([4; 32], 1)]));
        assert!(changed_outpoints(&after, &after).is_empty());
    }

    /// Against a real Postgres (`NAMES_TEST_DATABASE_URL`): writing only the changed rows leaves
    /// `names_utxos` exactly as rewriting the whole set does.
    #[tokio::test]
    #[ignore = "needs NAMES_TEST_DATABASE_URL"]
    async fn writing_only_changed_rows_matches_a_full_rewrite() {
        let url = std::env::var("NAMES_TEST_DATABASE_URL").expect("NAMES_TEST_DATABASE_URL");
        let pool = sqlx::postgres::PgPoolOptions::new().max_connections(2).connect(&url).await.unwrap();
        create_schema(&pool).await.unwrap();
        let info = RegistryInfo {
            registry: "test", network: "testnet-10", genesis_txid: "00", grace_ms: 0, price_covenant_id: None, version: 4, period_ms: 1,
        };
        let name = |owner: u8, price: i64| {
            Tracked::Name(NameState { key: [7; 32], name: kachat_names::pad_name(b"alice"), owner: [owner; 32], price, period_start: 1, expires_at: 2 })
        };
        let offer = |b: u8| Tracked::Offer(OfferState { key: [7; 32], buyer: [b; 32], seller: Some([2; 32]), refund_after: 9 });
        let gap = Tracked::Gap(GapState { lo: [0; 32], hi: [0xff; 32] });
        let mut reg = Registry::new();
        reg.utxos = HashMap::from([(([1; 32], 0), gap.clone()), (([1; 32], 1), name(1, 0)), (([2; 32], 0), offer(3))]);
        let mut meta: HashMap<Outpoint, UtxoMeta> =
            reg.utxos.keys().map(|op| (*op, UtxoMeta { value: op.0[0] as u64 * 100, created_at: 5, created_daa: 6 })).collect();
        let refuted = HashSet::from([([2; 32], 0)]);
        let status = Status::default();
        let snapshot = || async {
            sqlx::query_as::<_, (Vec<u8>, i32, String, i64, Option<Vec<u8>>, Option<i64>, Option<Vec<u8>>, i64, bool)>(
                "SELECT txid, idx, kind, value, owner, price, buyer, created_daa, refuted FROM names_utxos ORDER BY txid, idx",
            )
            .fetch_all(&pool)
            .await
            .unwrap()
        };

        reset(&pool, &info).await.unwrap();
        persist(&pool, &reg, &meta, &refuted, &[], &[], LiveSet::All, &status).await.unwrap();
        // The batch: the offer is spent, the name changes hands to a new outpoint, a new offer.
        let before = reg.utxos.clone();
        reg.utxos.remove(&([2; 32], 0));
        reg.utxos.remove(&([1; 32], 1));
        reg.utxos.insert(([5; 32], 0), name(4, 0));
        reg.utxos.insert(([6; 32], 2), offer(8));
        for op in [([5; 32], 0), ([6; 32], 2)] {
            meta.insert(op, UtxoMeta { value: 42, created_at: 7, created_daa: 8 });
        }
        let changed = changed_outpoints(&before, &reg.utxos);
        persist(&pool, &reg, &meta, &refuted, &[], &[], LiveSet::Only(&changed), &status).await.unwrap();
        let incremental = snapshot().await;
        persist(&pool, &reg, &meta, &refuted, &[], &[], LiveSet::All, &status).await.unwrap();
        assert_eq!(incremental, snapshot().await);
        assert_eq!(incremental.len(), 3);
        reset(&pool, &info).await.unwrap();
    }
}
