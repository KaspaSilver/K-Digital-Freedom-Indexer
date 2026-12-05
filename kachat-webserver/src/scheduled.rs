//! §5.10 Scheduled posts. The indexer holds a phone-signed transaction and broadcasts it at the
//! chosen time. It stores BYTES only — never a private key, never funds. The transaction is a
//! self-send the user already signed; this service just forwards it at `notBefore`. Submission is
//! relayed to the chat indexer's `/internal/push/submit-tx` (the only service on a node-compatible
//! wRPC version). See the KaPosts handoff §5.10.

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::str::FromStr;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use axum::{
    extract::{ConnectInfo, Query, State, rejection::JsonRejection},
    http::StatusCode,
    Json,
};
use kaspa_addresses::{Address, Prefix, Version};
use kaspa_rpc_core::api::rpc::RpcApi;
use kaspa_wrpc_client::client::{ConnectOptions, ConnectStrategy};
use kaspa_wrpc_client::{KaspaRpcClient, WrpcEncoding};
use serde::{Deserialize, Serialize};
use sqlx::Row;

use crate::models::ApiError;
use crate::web_server::AppState;

/// Farthest ahead a post may be scheduled (§5.10): 30 days.
const MAX_SCHEDULE_AHEAD_MS: i64 = 30 * 24 * 60 * 60 * 1000;
/// Farthest ahead for a key that has never posted on KaPosts (kachat-audits IDX-019): 48 h, so
/// a fresh key cannot park a row for a month.
const MAX_SCHEDULE_AHEAD_NEW_KEY_MS: i64 = 48 * 60 * 60 * 1000;
/// How many due posts to submit per scheduler tick.
const TICK_BATCH: i64 = 50;
/// Largest transaction accepted, as JSON. A post is at most a few KB of payload; this is the
/// KaPosts budget with room for many inputs.
const MAX_TRANSACTION_JSON: usize = 100 * 1024;
/// Posts one key may have waiting (`scheduled`) at once. There is no global cap (IDX-019): every
/// waiting row is backed by its own unspent coin of the key's address (checked at submission,
/// and no two waiting rows may spend the same coin), so rows cost real funds to hold.
const MAX_SCHEDULED_PER_PUBKEY: usize = 50;
/// Longest a single node call may take before the request answers 503 / the tick moves on.
const NODE_CALL_TIMEOUT: Duration = Duration::from_secs(10);
/// Finished rows (`submitted`, `failed`, `cancelled`) are kept this long for the owner's list.
const KEEP_FINISHED_MS: i64 = 7 * 24 * 60 * 60 * 1000;
/// Most refusals of /schedule-post logged per minute; the rest are counted in the next line.
const REFUSALS_LOGGED_PER_MIN: u32 = 30;

fn now_ms() -> i64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Verify a schnorr signature over Kaspa's PersonalMessageSigningHash — the exact path the
/// processor uses (no reimplemented crypto). `pubkey_hex` may be 66-hex compressed or 64-hex x-only.
fn verify_kaspa_signature(message: &str, signature_hex: &str, pubkey_hex: &str) -> bool {
    use kaspa_wallet_core::message::{verify_message, PersonalMessage};
    use secp256k1::XOnlyPublicKey;
    let Ok(sig) = hex::decode(signature_hex.trim()) else {
        return false;
    };
    if sig.len() != 64 {
        return false;
    }
    let Ok(pk) = hex::decode(pubkey_hex.trim()) else {
        return false;
    };
    let xonly = if pk.len() == 33 {
        pk[1..].to_vec()
    } else if pk.len() == 32 {
        pk
    } else {
        return false;
    };
    let Ok(pubkey) = XOnlyPublicKey::from_slice(&xonly) else {
        return false;
    };
    verify_message(&PersonalMessage(message), &sig, &pubkey).is_ok()
}

/// The inner RpcTransaction object of a stored request (accepts both `{transaction:{…}}` and a
/// bare `{…}`), so we relay `{transaction: <inner>}` regardless of how the phone nested it.
fn inner_tx(transaction: &serde_json::Value) -> serde_json::Value {
    transaction
        .get("transaction")
        .cloned()
        .unwrap_or_else(|| transaction.clone())
}

/// Decode the transaction's `payload` (hex) to its UTF-8 kchat action string, if present.
fn payload_string(transaction: &serde_json::Value) -> Option<String> {
    let payload_hex = inner_tx(transaction)
        .get("payload")
        .and_then(|v| v.as_str())?
        .to_string();
    let bytes = hex::decode(payload_hex).ok()?;
    String::from_utf8(bytes).ok()
}

/// The author pubkey embedded in a `kchat:1:<action>:<pubkey>:…` payload.
fn payload_pubkey(payload: &str) -> Option<String> {
    let body = payload.strip_prefix("kchat:1:")?;
    body.split(':').nth(1).map(|s| s.to_string())
}

/// Best-effort base64 message extracted from a kchat action, for the list preview (§5.10).
fn payload_preview(payload: &str) -> Option<String> {
    let body = payload.strip_prefix("kchat:1:")?;
    let parts: Vec<&str> = body.split(':').collect();
    let idx = match *parts.first()? {
        "post" | "quote" | "poll" => 3,
        "reply" | "edit" => 4,
        _ => return None,
    };
    parts.get(idx).map(|s| s.to_string())
}

/// The transaction JSON the phones send (§5.10: the Kaspa REST `POST /transactions` shape,
/// `amount` + `{version, scriptPublicKey}`), or the RPC one (`value`, `"<version><script>"`),
/// read just far enough to compute its id.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TxJson {
    version: u16,
    inputs: Vec<TxInputJson>,
    outputs: Vec<TxOutputJson>,
    lock_time: u64,
    subnetwork_id: String,
    #[serde(default)]
    gas: u64,
    #[serde(default)]
    payload: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TxInputJson {
    previous_outpoint: TxOutpointJson,
    #[serde(default)]
    signature_script: String,
    sequence: u64,
    #[serde(default)]
    sig_op_count: u8,
    #[serde(default)]
    compute_budget: u16,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TxOutpointJson {
    transaction_id: String,
    index: u32,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TxOutputJson {
    #[serde(alias = "value")]
    amount: u64,
    script_public_key: ScriptJson,
    #[serde(default)]
    covenant: Option<CovenantJson>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum ScriptJson {
    Object {
        version: u16,
        #[serde(rename = "scriptPublicKey", alias = "script")]
        script: String,
    },
    /// Two big-endian version bytes, then the script.
    Hex(String),
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CovenantJson {
    authorizing_input: u16,
    covenant_id: String,
}

/// The id of a stored transaction, hex, exactly as consensus computes it; `None` if it does
/// not decode as a transaction.
fn transaction_id(transaction: &serde_json::Value) -> Option<String> {
    use kaspa_consensus_core::{
        Hash,
        subnets::SubnetworkId,
        tx::{CovenantBinding, ScriptPublicKey, Transaction, TransactionInput, TransactionOutpoint, TransactionOutput},
    };
    let tx: TxJson = serde_json::from_value(inner_tx(transaction)).ok()?;
    let mut inputs = Vec::with_capacity(tx.inputs.len());
    for i in tx.inputs {
        let outpoint = TransactionOutpoint::new(Hash::from_str(&i.previous_outpoint.transaction_id).ok()?, i.previous_outpoint.index);
        let script = hex::decode(&i.signature_script).ok()?;
        inputs.push(if tx.version >= 1 {
            TransactionInput::new_with_compute_budget(outpoint, script, i.sequence, i.compute_budget)
        } else {
            TransactionInput::new(outpoint, script, i.sequence, i.sig_op_count)
        });
    }
    let mut outputs = Vec::with_capacity(tx.outputs.len());
    for o in tx.outputs {
        let (version, script) = match o.script_public_key {
            ScriptJson::Object { version, script } => (version, hex::decode(&script).ok()?),
            ScriptJson::Hex(h) => {
                let bytes = hex::decode(&h).ok()?;
                if bytes.len() < 2 {
                    return None;
                }
                (u16::from_be_bytes([bytes[0], bytes[1]]), bytes[2..].to_vec())
            }
        };
        let covenant = match o.covenant {
            Some(c) => Some(CovenantBinding::new(c.authorizing_input, Hash::from_str(&c.covenant_id).ok()?)),
            None => None,
        };
        outputs.push(TransactionOutput::with_covenant(o.amount, ScriptPublicKey::from_vec(version, script), covenant));
    }
    let subnetwork = SubnetworkId::from_str(&tx.subnetwork_id).ok()?;
    let payload = hex::decode(&tx.payload).ok()?;
    let tx = Transaction::new(tx.version, inputs, outputs, tx.lock_time, subnetwork, tx.gas, payload);
    Some(tx.id().to_string())
}

// ------------------------------------------------------------------ node (IDX-019) ---

static NODE: OnceLock<Option<KaspaRpcClient>> = OnceLock::new();

/// The node's wRPC Borsh endpoint (`KASPA_NODE_WBORSH_URL`, as the processor and chat indexer).
fn node_url() -> String {
    std::env::var("KASPA_NODE_WBORSH_URL")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "ws://127.0.0.1:17110".to_string())
}

/// The node client, created on first use and connected in the background (retrying forever).
/// Must be called inside the tokio runtime.
fn node() -> Option<&'static KaspaRpcClient> {
    NODE.get_or_init(|| {
        let url = node_url();
        let client = match KaspaRpcClient::new(WrpcEncoding::Borsh, Some(&url), None, None, None) {
            Ok(c) => c,
            Err(e) => {
                tracing::warn!("[scheduled] bad node URL {url}: {e}; /schedule-post answers 503");
                return None;
            }
        };
        let connecting = client.clone();
        tokio::spawn(async move {
            let options = ConnectOptions {
                block_async_connect: false,
                connect_timeout: Some(Duration::from_secs(15)),
                strategy: ConnectStrategy::Retry,
                ..Default::default()
            };
            match connecting.connect(Some(options)).await {
                Ok(_) => tracing::info!("[scheduled] node wRPC at {url}"),
                Err(e) => tracing::warn!("[scheduled] connecting to node {url}: {e}"),
            }
        });
        Some(client)
    })
    .as_ref()
}

/// Address prefix from `NETWORK` (`mainnet` | `testnet-10` | …), as the processor and names
/// follower read it; unset means mainnet.
pub(crate) fn network_prefix() -> Prefix {
    prefix_for(&std::env::var("NETWORK").unwrap_or_default())
}

fn prefix_for(network: &str) -> Prefix {
    let n = network.trim().to_ascii_lowercase();
    if n.starts_with("testnet") {
        Prefix::Testnet
    } else if n.starts_with("devnet") {
        Prefix::Devnet
    } else if n.starts_with("simnet") {
        Prefix::Simnet
    } else {
        Prefix::Mainnet
    }
}

/// The schnorr P2PK address of a 66-hex compressed or 64-hex x-only pubkey: the wallet address
/// whose coins a KaChat self-send spends.
fn pubkey_address(prefix: Prefix, pubkey_hex: &str) -> Option<Address> {
    let pk = hex::decode(pubkey_hex.trim()).ok()?;
    let xonly = match pk.len() {
        33 if pk[0] == 2 || pk[0] == 3 => &pk[1..],
        32 => &pk[..],
        _ => return None,
    };
    Some(Address::new(prefix, Version::PubKey, xonly))
}

/// A coin: (previous transaction id, lowercase hex; output index).
type Outpoint = (String, u32);

/// The outpoints a stored transaction spends; `None` if it does not decode.
fn tx_outpoints(transaction: &serde_json::Value) -> Option<Vec<Outpoint>> {
    let tx: TxJson = serde_json::from_value(inner_tx(transaction)).ok()?;
    Some(
        tx.inputs
            .into_iter()
            .map(|i| (i.previous_outpoint.transaction_id.trim().to_lowercase(), i.previous_outpoint.index))
            .collect(),
    )
}

/// The first input that is not in `unspent` (spent, never existed, or someone else's coin).
fn first_missing<'a>(inputs: &'a [Outpoint], unspent: &HashSet<Outpoint>) -> Option<&'a Outpoint> {
    inputs.iter().find(|o| !unspent.contains(*o))
}

/// The first input of `inputs` that another waiting row already spends, with that row's txId.
fn first_reserved<'a>(inputs: &'a [Outpoint], others: &[(String, Vec<Outpoint>)]) -> Option<(&'a Outpoint, String)> {
    inputs.iter().find_map(|o| others.iter().find(|(_, theirs)| theirs.contains(o)).map(|(tid, _)| (o, tid.clone())))
}

/// The unspent coins of `address`, per the node's UTXO index. `Err` when the node is not
/// configured, not connected (yet), slow, or fails: callers must not treat that as "spent".
async fn unspent_outpoints(address: &Address) -> Result<HashSet<Outpoint>, String> {
    let node = node().ok_or("no node client")?;
    if !node.is_connected() {
        return Err("node not connected".to_string());
    }
    // A node still syncing lists coins it hasn't caught up on: a due post could be failed as
    // "already spent" against it.
    let synced = tokio::time::timeout(NODE_CALL_TIMEOUT, node.get_sync_status())
        .await
        .map_err(|_| "getSyncStatus timed out".to_string())?
        .map_err(|e| format!("getSyncStatus: {e}"))?;
    if !synced {
        return Err("node is not synced".to_string());
    }
    let entries = tokio::time::timeout(NODE_CALL_TIMEOUT, node.get_utxos_by_addresses(vec![address.clone()]))
        .await
        .map_err(|_| "getUtxosByAddresses timed out".to_string())?
        .map_err(|e| format!("getUtxosByAddresses: {e}"))?;
    Ok(entries
        .into_iter()
        .map(|e| (e.outpoint.transaction_id.to_string().to_lowercase(), e.outpoint.index))
        .collect())
}

/// Whether transaction `tid` already reached the node: in its mempool, or accepted (an output of
/// it is an unspent coin of the key's address, where a post pays its change). A relay that timed
/// out after the node took the post left it waiting, and its spent coins then failed it.
async fn already_sent(tid: &str, unspent: &HashSet<Outpoint>) -> bool {
    if unspent.iter().any(|(t, _)| t == tid) {
        return true;
    }
    let (Some(node), Ok(id)) = (node(), kaspa_rpc_core::RpcTransactionId::from_str(tid)) else {
        return false;
    };
    matches!(
        tokio::time::timeout(NODE_CALL_TIMEOUT, node.get_mempool_entry(id, false, false)).await,
        Ok(Ok(_))
    )
}

/// The three byte forms one key posts under (x, 02‖x, 03‖x). The processor treats them as one
/// author, so the quota and the one-row-per-coin rule count them together.
fn key_forms(pubkey_bytes: &[u8]) -> Vec<Vec<u8>> {
    let x = if pubkey_bytes.len() == 33 { &pubkey_bytes[1..] } else { pubkey_bytes };
    vec![x.to_vec(), [&[2u8][..], x].concat(), [&[3u8][..], x].concat()]
}

fn node_unavailable() -> (StatusCode, Json<ApiError>) {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(ApiError {
            error: "cannot check the transaction's coins right now; try again later".to_string(),
            code: "NODE_UNAVAILABLE".to_string(),
        }),
    )
}

fn too_many(msg: &str) -> (StatusCode, Json<ApiError>) {
    (
        StatusCode::TOO_MANY_REQUESTS,
        Json(ApiError {
            error: msg.to_string(),
            code: "RATE_LIMIT_EXCEEDED".to_string(),
        }),
    )
}

fn storage_error(e: sqlx::Error) -> (StatusCode, Json<ApiError>) {
    tracing::warn!("schedule-post storage error: {e}");
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(ApiError {
            error: "storage error".to_string(),
            code: "INTERNAL_ERROR".to_string(),
        }),
    )
}

fn internal_base() -> String {
    std::env::var("PUSH_INTERNAL_URL")
        .unwrap_or_else(|_| "http://127.0.0.1:8600/internal/push".to_string())
        .trim_end_matches('/')
        .to_string()
}

fn internal_secret() -> Option<String> {
    std::env::var("INTERNAL_PUSH_SECRET")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn bad_request(msg: &str) -> (StatusCode, Json<ApiError>) {
    (
        StatusCode::BAD_REQUEST,
        Json(ApiError {
            error: msg.to_string(),
            code: "BAD_REQUEST".to_string(),
        }),
    )
}

// ------------------------------------------------------------------ endpoints ---

#[derive(Deserialize)]
pub struct SchedulePostRequest {
    pub pubkey: String,
    #[serde(rename = "txId")]
    pub tx_id: String,
    #[serde(rename = "notBefore")]
    pub not_before: i64,
    pub signature: String,
    pub transaction: serde_json::Value,
}

#[derive(Serialize)]
pub struct ScheduleAck {
    #[serde(rename = "txId")]
    pub tx_id: String,
    #[serde(rename = "notBefore")]
    pub not_before: i64,
    pub status: String,
}

/// POST /schedule-post — validate + store a phone-signed transaction for later submission.
/// Every refusal is logged with the reason the caller gets (never the transaction).
pub async fn handle_schedule_post(
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    State(state): State<Arc<AppState>>,
    req: Result<Json<SchedulePostRequest>, JsonRejection>,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let req = match req {
        Ok(Json(req)) => req,
        Err(e) => {
            log_refusal("?", "?", e.status(), &e.body_text());
            return e.into_response();
        }
    };
    let res = schedule_post(addr, &state, &req).await;
    if let Err((status, Json(err))) = &res {
        log_refusal(&req.tx_id, &req.pubkey, *status, &err.error);
    }
    res.into_response()
}

/// `[scheduled] refused <txId> from <pubkey>: <status> <reason>`, both ids shortened, at most
/// `REFUSALS_LOGGED_PER_MIN` a minute.
fn log_refusal(tx_id: &str, pubkey: &str, status: StatusCode, reason: &str) {
    static WINDOW: std::sync::Mutex<Option<(std::time::Instant, u32, u32)>> = std::sync::Mutex::new(None);
    let Ok(mut w) = WINDOW.lock() else { return };
    let (start, logged, skipped) = w.get_or_insert((std::time::Instant::now(), 0, 0));
    if start.elapsed() >= Duration::from_secs(60) {
        if *skipped > 0 {
            tracing::warn!("[scheduled] {skipped} more refusal(s) in the last minute not logged");
        }
        (*start, *logged, *skipped) = (std::time::Instant::now(), 0, 0);
    }
    if *logged >= REFUSALS_LOGGED_PER_MIN {
        *skipped += 1;
        return;
    }
    *logged += 1;
    let short = |s: &str| s.trim().chars().take(16).collect::<String>();
    tracing::warn!("[scheduled] refused {} from {}: {} {reason}", short(tx_id), short(pubkey), status.as_u16());
}

async fn schedule_post(
    addr: SocketAddr,
    state: &Arc<AppState>,
    req: &SchedulePostRequest,
) -> Result<Json<ScheduleAck>, (StatusCode, Json<ApiError>)> {
    crate::web_server::check_rate_limit(state, addr).await?;
    let tx_id = req.tx_id.trim().to_lowercase();
    let pubkey = req.pubkey.trim().to_lowercase();
    if tx_id.is_empty() || pubkey.is_empty() {
        return Err(bad_request("missing txId or pubkey"));
    }

    // 1) The schedule request itself must be signed by pubkey (anti-spam / ownership).
    let signing_string = format!("schedule:{}:{}", tx_id, req.not_before);
    if !verify_kaspa_signature(&signing_string, &req.signature, &pubkey) {
        return Err(bad_request("invalid schedule signature"));
    }

    // 2) notBefore must be in the future and within 30 days (48 h for a key with no KaPosts
    //    history, checked below once the key is known to be well-formed).
    let now = now_ms();
    if req.not_before <= now || req.not_before > now + MAX_SCHEDULE_AHEAD_MS {
        return Err(bad_request("notBefore must be within (now, now+30d]"));
    }

    // 3) The transaction's payload must be a kchat:1: action by the same pubkey.
    let payload = payload_string(&req.transaction)
        .ok_or_else(|| bad_request("transaction has no decodable payload"))?;
    if !payload.starts_with("kchat:1:") {
        return Err(bad_request("transaction payload is not a kchat:1: action"));
    }
    match payload_pubkey(&payload) {
        Some(pk) if pk.eq_ignore_ascii_case(&pubkey) => {}
        _ => return Err(bad_request("transaction payload pubkey does not match")),
    }

    // 4) A real transaction of bounded size, and txId is its id (the row key and what the
    //    owner cancels by), not whatever the caller claims.
    let transaction_json = req.transaction.to_string();
    if transaction_json.len() > MAX_TRANSACTION_JSON {
        return Err(bad_request("transaction is too large"));
    }
    match transaction_id(&req.transaction) {
        Some(id) if id == tx_id => {}
        Some(_) => return Err(bad_request("txId is not the transaction's id")),
        None => return Err(bad_request("transaction does not decode")),
    }

    let tx_id_bytes = hex::decode(&tx_id).map_err(|_| bad_request("txId is not hex"))?;
    let pubkey_bytes = hex::decode(&pubkey).map_err(|_| bad_request("pubkey is not hex"))?;
    // A txId seen before: a retry of a waiting post is answered as before; a finished one is
    // refused, never answered "scheduled" (SCHEDULED_POST_EDITS.md).
    if let Some((status, stored_not_before)) = existing_status(state, &tx_id_bytes).await? {
        return answer_existing(tx_id, stored_not_before, &status);
    }
    let preview = payload_preview(&payload);
    let address = pubkey_address(network_prefix(), &pubkey).ok_or_else(|| bad_request("pubkey is not a public key"))?;
    let inputs = tx_outpoints(&req.transaction).ok_or_else(|| bad_request("transaction does not decode"))?;
    if inputs.is_empty() {
        return Err(bad_request("transaction has no inputs"));
    }

    // 5) A key that has never posted may only schedule 48 h ahead (IDX-019).
    if req.not_before > now + MAX_SCHEDULE_AHEAD_NEW_KEY_MS {
        let seen: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM k_contents WHERE sender_pubkey = ANY($1))")
            .bind(key_forms(&pubkey_bytes))
            .fetch_one(&state.scheduled_pool)
            .await
            .map_err(storage_error)?;
        if !seen {
            return Err(bad_request("a key with no KaPosts yet may schedule at most 48 hours ahead"));
        }
    }

    // 6) Every input must be an unspent coin of the key's own address (IDX-019): a waiting
    //    row then costs real funds. No node, no row: unverified rows are never accepted.
    let unspent = match unspent_outpoints(&address).await {
        Ok(u) => u,
        Err(e) => {
            tracing::warn!("schedule-post: cannot check coins of {address}: {e}");
            return Err(node_unavailable());
        }
    };
    if let Some((txid, index)) = first_missing(&inputs, &unspent) {
        return Err(bad_request(&format!("input {txid}:{index} is not an unspent coin of {address}")));
    }

    // 7) Quota: a key's waiting posts (a retry of the same txId is not counted), and no coin
    //    may back two waiting posts. Checked and stored in one transaction, under a lock on the
    //    key, so two requests at once can't both pass.
    let mut db = state.scheduled_pool.begin().await.map_err(storage_error)?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('k_scheduled_posts:' || $1, 0))")
        .bind(hex::encode(&key_forms(&pubkey_bytes)[0]))
        .execute(&mut *db)
        .await
        .map_err(storage_error)?;
    let waiting = sqlx::query(
        "SELECT encode(tx_id, 'hex') AS tid, transaction_json FROM k_scheduled_posts \
         WHERE pubkey = ANY($1) AND status IN ('scheduled', 'submitting') AND tx_id <> $2",
    )
    .bind(key_forms(&pubkey_bytes))
    .bind(&tx_id_bytes)
    .fetch_all(&mut *db)
    .await
    .map_err(storage_error)?;
    if waiting.len() >= MAX_SCHEDULED_PER_PUBKEY {
        return Err(too_many("too many scheduled posts for this key (50)"));
    }
    let others: Vec<(String, Vec<Outpoint>)> = waiting
        .iter()
        .filter_map(|r| {
            let tx: serde_json::Value = serde_json::from_str(r.get::<&str, _>("transaction_json")).ok()?;
            Some((r.get::<String, _>("tid"), tx_outpoints(&tx)?))
        })
        .collect();
    if let Some(((txid, index), other)) = first_reserved(&inputs, &others) {
        return Err((
            StatusCode::CONFLICT,
            Json(ApiError {
                error: format!("input {txid}:{index} already backs scheduled post {other}"),
                code: "INPUT_RESERVED".to_string(),
            }),
        ));
    }

    // Idempotent on txId.
    let res = sqlx::query(
        r#"
        INSERT INTO k_scheduled_posts
            (tx_id, pubkey, not_before, transaction_json, post_content, status, created_at)
        VALUES ($1, $2, $3, $4, $5, 'scheduled', $6)
        ON CONFLICT (tx_id) DO NOTHING
        "#,
    )
    .bind(&tx_id_bytes)
    .bind(&pubkey_bytes)
    .bind(req.not_before)
    .bind(&transaction_json)
    .bind(&preview)
    .bind(now)
    .execute(&mut *db)
    .await;

    match res {
        Err(e) => return Err(storage_error(e)),
        // Stored by another request since the check above.
        Ok(r) if r.rows_affected() == 0 => {
            drop(db);
            let (status, stored_not_before) = existing_status(state, &tx_id_bytes)
                .await?
                .unwrap_or_else(|| ("scheduled".to_string(), req.not_before));
            return answer_existing(tx_id, stored_not_before, &status);
        }
        Ok(_) => {}
    }
    db.commit().await.map_err(storage_error)?;

    Ok(Json(ScheduleAck {
        tx_id,
        not_before: req.not_before,
        status: "scheduled".to_string(),
    }))
}

/// A stored txId's status and time. The stored time is the one answered: a retry with another
/// notBefore doesn't move the post.
async fn existing_status(
    state: &Arc<AppState>,
    tx_id: &[u8],
) -> Result<Option<(String, i64)>, (StatusCode, Json<ApiError>)> {
    sqlx::query_as("SELECT status, not_before FROM k_scheduled_posts WHERE tx_id = $1")
        .bind(tx_id)
        .fetch_optional(&state.scheduled_pool)
        .await
        .map_err(storage_error)
}

/// The answer for a txId that already has a row: 200 `scheduled` while it still waits (the
/// same request again), else 409 `ALREADY_FINISHED`.
fn answer_existing(
    tx_id: String,
    not_before: i64,
    status: &str,
) -> Result<Json<ScheduleAck>, (StatusCode, Json<ApiError>)> {
    if status == "scheduled" {
        return Ok(Json(ScheduleAck { tx_id, not_before, status: "scheduled".to_string() }));
    }
    Err((
        StatusCode::CONFLICT,
        Json(ApiError {
            error: format!("a scheduled post with this txId was already {status}"),
            code: "ALREADY_FINISHED".to_string(),
        }),
    ))
}

#[derive(Deserialize)]
pub struct ScheduledListQuery {
    pub pubkey: Option<String>,
    /// Optional proof of ownership: `ts` (ms) and a signature over `list-scheduled:<pubkey>:<ts>`.
    pub ts: Option<i64>,
    pub signature: Option<String>,
}

/// How far a signed list request's `ts` may be from now.
const LIST_SIGNATURE_WINDOW_MS: i64 = 5 * 60 * 1000;

/// Whether a list request proves it comes from the key's owner.
fn list_signed(pubkey: &str, ts: Option<i64>, signature: Option<&str>, now: i64) -> bool {
    let (Some(ts), Some(signature)) = (ts, signature) else {
        return false;
    };
    ts.abs_diff(now) <= LIST_SIGNATURE_WINDOW_MS as u64
        && verify_kaspa_signature(&format!("list-scheduled:{pubkey}:{ts}"), signature, pubkey)
}

#[derive(Serialize)]
struct ScheduledItem {
    #[serde(rename = "txId")]
    tx_id: String,
    #[serde(rename = "notBefore")]
    not_before: i64,
    status: String,
    #[serde(rename = "submittedAt", skip_serializing_if = "Option::is_none")]
    submitted_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
    #[serde(rename = "postContent", skip_serializing_if = "Option::is_none")]
    post_content: Option<String>,
}

#[derive(Serialize)]
pub struct ScheduledListResponse {
    posts: Vec<ScheduledItem>,
}

/// GET /scheduled-posts?pubkey= — the owner's scheduled posts. Never serves the transaction bytes.
/// Every author's key is public, so without the owner's signature (`ts`, `signature`) the text
/// of a post not published yet is left out: the apps read only each row's outcome.
pub async fn handle_scheduled_posts(
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    State(state): State<Arc<AppState>>,
    Query(q): Query<ScheduledListQuery>,
) -> Result<Json<ScheduledListResponse>, (StatusCode, Json<ApiError>)> {
    crate::web_server::check_rate_limit(&state, addr).await?;
    let pubkey = q.pubkey.unwrap_or_default().trim().to_lowercase();
    if pubkey.is_empty() {
        return Err(bad_request("missing pubkey"));
    }
    let pubkey_bytes = hex::decode(&pubkey).map_err(|_| bad_request("pubkey is not hex"))?;
    let signed = list_signed(&pubkey, q.ts, q.signature.as_deref(), now_ms());
    let rows = sqlx::query(
        r#"
        SELECT encode(tx_id, 'hex') as tid, not_before, status, submitted_at, error, post_content
        FROM k_scheduled_posts WHERE pubkey = ANY($1) ORDER BY not_before DESC LIMIT 500
        "#,
    )
    .bind(key_forms(&pubkey_bytes))
    .fetch_all(&state.scheduled_pool)
    .await
    .map_err(|e| {
        tracing::warn!("scheduled-posts list failed: {e}");
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiError {
                error: "storage error".to_string(),
                code: "INTERNAL_ERROR".to_string(),
            }),
        )
    })?;

    let posts = rows
        .into_iter()
        .map(|r| {
            let status: String = r.get("status");
            let published = status == "submitted";
            ScheduledItem {
                tx_id: r.get("tid"),
                not_before: r.get("not_before"),
                submitted_at: r.get("submitted_at"),
                error: r.get("error"),
                post_content: if signed || published { r.get("post_content") } else { None },
                status,
            }
        })
        .collect();
    Ok(Json(ScheduledListResponse { posts }))
}

#[derive(Deserialize)]
pub struct CancelRequest {
    pub pubkey: String,
    #[serde(rename = "txId")]
    pub tx_id: String,
    pub signature: String,
}

#[derive(Serialize)]
pub struct CancelAck {
    #[serde(rename = "txId")]
    tx_id: String,
    status: String,
}

/// POST /cancel-scheduled-post — drop a still-`scheduled` entry. A submitted one can't be cancelled.
pub async fn handle_cancel_scheduled_post(
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    State(state): State<Arc<AppState>>,
    Json(req): Json<CancelRequest>,
) -> Result<Json<CancelAck>, (StatusCode, Json<ApiError>)> {
    crate::web_server::check_rate_limit(&state, addr).await?;
    let tx_id = req.tx_id.trim().to_lowercase();
    let pubkey = req.pubkey.trim().to_lowercase();
    let signing_string = format!("cancel-schedule:{}", tx_id);
    if !verify_kaspa_signature(&signing_string, &req.signature, &pubkey) {
        return Err(bad_request("invalid cancel signature"));
    }
    let tx_id_bytes = hex::decode(&tx_id).map_err(|_| bad_request("txId is not hex"))?;
    let pubkey_bytes = hex::decode(&pubkey).map_err(|_| bad_request("pubkey is not hex"))?;
    let res = sqlx::query(
        "UPDATE k_scheduled_posts SET status='cancelled' \
         WHERE tx_id=$1 AND pubkey=$2 AND status='scheduled'",
    )
    .bind(&tx_id_bytes)
    .bind(&pubkey_bytes)
    .execute(&state.scheduled_pool)
    .await
    .map_err(|e| {
        tracing::warn!("cancel-scheduled-post failed: {e}");
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiError {
                error: "storage error".to_string(),
                code: "INTERNAL_ERROR".to_string(),
            }),
        )
    })?;
    if res.rows_affected() == 0 {
        return Err((
            StatusCode::NOT_FOUND,
            Json(ApiError {
                error: "no cancellable scheduled post with that txId".to_string(),
                code: "NOT_FOUND".to_string(),
            }),
        ));
    }
    Ok(Json(CancelAck {
        tx_id,
        status: "cancelled".to_string(),
    }))
}

// ------------------------------------------------------------------ scheduler ---

/// Start the per-minute scheduler that broadcasts due scheduled posts. Each due `scheduled` row
/// is claimed as `submitting` before it is relayed, so a cancel can no longer succeed after the
/// relay (SCHEDULED_POST_EDITS.md); then `submitted` on success. A transient relay/network
/// error puts the row back to `scheduled` so the next tick retries; a node rejection is terminal
/// (`failed`, no retry) per §5.10.
pub fn spawn_scheduler(state: Arc<AppState>) {
    tokio::spawn(async move {
        // Start connecting to the node now, not on the first /schedule-post.
        let _ = node();
        // A claim outlives its tick only if the process stopped mid-relay: retry it. Had it
        // reached the node, the retry fails (its coins are spent) instead of sending it twice.
        match sqlx::query("UPDATE k_scheduled_posts SET status='scheduled' WHERE status='submitting'")
            .execute(&state.scheduled_pool)
            .await
        {
            Ok(r) if r.rows_affected() > 0 => {
                tracing::warn!("[scheduled] {} post(s) left submitting by a restart are due again", r.rows_affected())
            }
            Ok(_) => {}
            Err(e) => tracing::warn!("[scheduled] cannot reset submitting posts: {e}"),
        }
        // Small initial delay so the API + node connection settle after startup.
        tokio::time::sleep(Duration::from_secs(20)).await;
        loop {
            if let Err(e) = tick(&state).await {
                tracing::warn!("[scheduled] tick error: {e}");
            }
            tokio::time::sleep(Duration::from_secs(60)).await;
        }
    });
}

async fn tick(state: &Arc<AppState>) -> anyhow::Result<()> {
    let now = now_ms();
    prune(state, now).await;
    // Round-robin per key (IDX-019): every key's first due post, then every key's second, …,
    // so one key's backlog cannot starve the others.
    let due = sqlx::query(
        r#"
        SELECT tid, pk, transaction_json FROM (
            SELECT encode(tx_id, 'hex') AS tid, encode(pubkey, 'hex') AS pk, transaction_json, not_before,
                   ROW_NUMBER() OVER (PARTITION BY pubkey ORDER BY not_before, created_at) AS turn
            FROM k_scheduled_posts
            WHERE status = 'scheduled' AND not_before <= $1
        ) due
        ORDER BY turn, not_before
        LIMIT $2
        "#,
    )
    .bind(now)
    .bind(TICK_BATCH)
    .fetch_all(&state.scheduled_pool)
    .await?;

    if due.is_empty() {
        return Ok(());
    }
    let base = internal_base();
    let secret = internal_secret();
    let submit_url = format!("{base}/submit-tx");
    let prefix = network_prefix();
    // Each key's unspent coins, asked once per tick; `None` = node unavailable (relay anyway,
    // the node is the final judge).
    let mut coins: HashMap<String, Option<HashSet<Outpoint>>> = HashMap::new();

    for row in due {
        let tid: String = row.get("tid");
        let pk: String = row.get("pk");
        let tx_json_str: String = row.get("transaction_json");
        let transaction: serde_json::Value = match serde_json::from_str(&tx_json_str) {
            Ok(v) => v,
            Err(e) => {
                mark_failed(state, &tid, &format!("stored transaction not JSON: {e}")).await;
                continue;
            }
        };
        // IDX-019: a post whose coins are already spent fails here, without bothering the
        // node; a failed row no longer counts against its key's quota.
        let inputs = tx_outpoints(&transaction).unwrap_or_default();
        if !coins.contains_key(&pk) {
            let unspent = match pubkey_address(prefix, &pk) {
                Some(address) => match unspent_outpoints(&address).await {
                    Ok(u) => Some(u),
                    Err(e) => {
                        tracing::warn!("[scheduled] cannot check coins of {address}: {e}; relaying unchecked");
                        None
                    }
                },
                None => None,
            };
            coins.insert(pk.clone(), unspent);
        }
        if let Some(Some(unspent)) = coins.get(&pk) {
            if let Some((txid, index)) = first_missing(&inputs, unspent) {
                if already_sent(&tid, unspent).await {
                    mark_submitted(state, &tid).await;
                    tracing::info!("[scheduled] {tid} was already on the node; submitted");
                } else {
                    mark_failed(state, &tid, &format!("input {txid}:{index} is already spent")).await;
                }
                continue;
            }
        }
        // Claim it: a cancel that landed since the select wins, and none can win after this.
        let claimed = sqlx::query(
            "UPDATE k_scheduled_posts SET status='submitting' WHERE tx_id=$1 AND status='scheduled'",
        )
        .bind(hex::decode(&tid).unwrap_or_default())
        .execute(&state.scheduled_pool)
        .await?;
        if claimed.rows_affected() == 0 {
            continue;
        }
        let body = serde_json::json!({ "transaction": inner_tx(&transaction) });
        let mut rb = state.http.post(&submit_url).json(&body);
        if let Some(s) = &secret {
            rb = rb.header("x-internal-secret", s);
        }
        match rb.send().await {
            Ok(resp) if resp.status().is_success() => {
                mark_submitted(state, &tid).await;
                tracing::info!("[scheduled] submitted {tid}");
                // Its coins are spent now, for this key's later rows in the same tick.
                if let Some(Some(unspent)) = coins.get_mut(&pk) {
                    for o in &inputs {
                        unspent.remove(o);
                    }
                }
            }
            Ok(resp) if relay_rejected(resp.status()) => {
                // The node refused the transaction itself (e.g. inputs already spent): terminal,
                // no retry (§5.10).
                let msg = resp.text().await.unwrap_or_default();
                mark_failed(state, &tid, &format!("submit rejected: {msg}")).await;
            }
            Ok(resp) => {
                // The node or the relay couldn't take it now (a node restart answers 503): its
                // coins are unspent, so the next tick tries again.
                let status = resp.status();
                let msg = resp.text().await.unwrap_or_default();
                unclaim(state, &tid).await;
                tracing::warn!("[scheduled] relay answered {status} for {tid}, will retry: {msg}");
            }
            Err(e) => {
                // Relay unreachable — transient; back to 'scheduled' so the next tick retries.
                unclaim(state, &tid).await;
                tracing::warn!("[scheduled] relay unreachable for {tid}, will retry: {e}");
            }
        }
    }
    Ok(())
}

/// Retention: finished rows go after `KEEP_FINISHED_MS` (by when they were submitted, else
/// when they were due), and a finished row's transaction bytes are dropped at once: only a
/// `scheduled` row is ever sent (claimed as `submitting` first). `transaction_json` is NOT NULL,
/// so it is emptied.
async fn prune(state: &Arc<AppState>, now: i64) {
    let deleted = sqlx::query(
        "DELETE FROM k_scheduled_posts WHERE status NOT IN ('scheduled', 'submitting') \
         AND COALESCE(submitted_at, not_before) < $1",
    )
    .bind(now - KEEP_FINISHED_MS)
    .execute(&state.scheduled_pool)
    .await;
    match deleted {
        Ok(r) if r.rows_affected() > 0 => tracing::info!("[scheduled] pruned {} finished row(s)", r.rows_affected()),
        Ok(_) => {}
        Err(e) => tracing::warn!("[scheduled] prune failed: {e}"),
    }
    if let Err(e) = sqlx::query(
        "UPDATE k_scheduled_posts SET transaction_json = '' \
         WHERE status NOT IN ('scheduled', 'submitting') AND transaction_json <> ''",
    )
    .execute(&state.scheduled_pool)
    .await
    {
        tracing::warn!("[scheduled] clearing finished transactions failed: {e}");
    }
}

/// The relay's answers that end a post: the transaction itself was refused (400 bad transaction
/// JSON, 422 refused by the node). Every other one (5xx, a node restart, a bad secret) leaves it
/// to be tried again.
fn relay_rejected(status: StatusCode) -> bool {
    matches!(status, StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY)
}

async fn unclaim(state: &Arc<AppState>, tid_hex: &str) {
    let _ = sqlx::query("UPDATE k_scheduled_posts SET status='scheduled' WHERE tx_id=$1 AND status='submitting'")
        .bind(hex::decode(tid_hex).unwrap_or_default())
        .execute(&state.scheduled_pool)
        .await;
}

async fn mark_submitted(state: &Arc<AppState>, tid_hex: &str) {
    let _ = sqlx::query(
        "UPDATE k_scheduled_posts SET status='submitted', submitted_at=$2, error=NULL \
         WHERE tx_id=$1 AND status IN ('scheduled', 'submitting')",
    )
    .bind(hex::decode(tid_hex).unwrap_or_default())
    .bind(now_ms())
    .execute(&state.scheduled_pool)
    .await;
}

async fn mark_failed(state: &Arc<AppState>, tid_hex: &str, error: &str) {
    let truncated: String = error.chars().take(400).collect();
    let _ = sqlx::query(
        "UPDATE k_scheduled_posts SET status='failed', error=$2 \
         WHERE tx_id=$1 AND status IN ('scheduled', 'submitting')",
    )
    .bind(hex::decode(tid_hex).unwrap_or_default())
    .bind(truncated)
    .execute(&state.scheduled_pool)
    .await;
    tracing::info!("[scheduled] failed {tid_hex}: {error}");
}

#[cfg(test)]
mod tests {
    use super::*;
    use kaspa_consensus_core::{
        subnets::SUBNETWORK_ID_NATIVE,
        tx::{ScriptPublicKey, Transaction, TransactionInput, TransactionOutpoint, TransactionOutput},
    };

    fn sample() -> (Transaction, String) {
        let payload = b"kchat:1:post:02aa:aGk=".to_vec();
        let prev = kaspa_consensus_core::Hash::from_str(&"ab".repeat(32)).unwrap();
        let tx = Transaction::new(
            0,
            vec![TransactionInput::new(TransactionOutpoint::new(prev, 1), vec![0x41, 0x01], 0, 1)],
            vec![TransactionOutput::new(123_456, ScriptPublicKey::from_vec(0, vec![0x20, 0xaa, 0xac]))],
            0,
            SUBNETWORK_ID_NATIVE,
            0,
            payload,
        );
        let id = tx.id().to_string();
        (tx, id)
    }

    #[test]
    fn one_key_counts_once_in_all_its_forms() {
        let x = vec![7u8; 32];
        let forms = key_forms(&x);
        assert_eq!(forms, key_forms(&[&[3u8][..], &x].concat()));
        assert_eq!(forms, key_forms(&[&[2u8][..], &x].concat()));
        assert_eq!(forms[0], x);
        assert_eq!(forms[1][0], 2);
        assert_eq!(forms[2][0], 3);
    }

    #[test]
    fn only_a_refused_transaction_ends_a_post() {
        assert!(relay_rejected(StatusCode::BAD_REQUEST));
        assert!(relay_rejected(StatusCode::UNPROCESSABLE_ENTITY));
        for retry in [
            StatusCode::BAD_GATEWAY,
            StatusCode::SERVICE_UNAVAILABLE,
            StatusCode::UNAUTHORIZED,
            StatusCode::INTERNAL_SERVER_ERROR,
        ] {
            assert!(!relay_rejected(retry), "{retry}");
        }
    }

    #[test]
    fn a_list_request_is_signed_only_by_the_owner_and_only_now() {
        use kaspa_wallet_core::message::{sign_message, PersonalMessage, SignMessageOptions};
        let secp = secp256k1::Secp256k1::new();
        let secret = secp256k1::SecretKey::from_slice(&[0x11; 32]).unwrap();
        let (xonly, _) = secp256k1::Keypair::from_secret_key(&secp, &secret).x_only_public_key();
        let pubkey = hex::encode(xonly.serialize());
        let now = 1_000_000_000;
        let sign = |text: String| {
            hex::encode(sign_message(&PersonalMessage(&text), &secret.secret_bytes(), &SignMessageOptions { no_aux_rand: true }).unwrap())
        };
        let good = sign(format!("list-scheduled:{pubkey}:{now}"));
        assert!(list_signed(&pubkey, Some(now), Some(&good), now + 1000));
        assert!(!list_signed(&pubkey, Some(now), Some(&good), now + LIST_SIGNATURE_WINDOW_MS + 1));
        assert!(!list_signed(&pubkey, Some(now + 1), Some(&good), now));
        assert!(!list_signed(&pubkey, None, Some(&good), now));
        let other = hex::encode([0x22; 32]);
        assert!(!list_signed(&other, Some(now), Some(&good), now));
    }

    #[test]
    fn a_seen_tx_id_is_scheduled_only_while_it_waits() {
        let ok = answer_existing("aa".into(), 5, "scheduled").unwrap();
        assert_eq!((ok.0.status.as_str(), ok.0.not_before), ("scheduled", 5));
        for status in ["submitting", "submitted", "failed", "cancelled"] {
            let (code, Json(err)) = answer_existing("aa".into(), 5, status).err().unwrap();
            assert_eq!(code, StatusCode::CONFLICT);
            assert_eq!(err.code, "ALREADY_FINISHED");
            assert_eq!(err.error, format!("a scheduled post with this txId was already {status}"));
        }
    }

    #[test]
    fn computes_the_id_of_the_phones_rest_shape() {
        // What KaPostsAPIClient.restJSON sends: amount, {version, scriptPublicKey}, no gas.
        let (_, id) = sample();
        let body = serde_json::json!({ "transaction": {
            "version": 0,
            "inputs": [{
                "previousOutpoint": { "transactionId": "ab".repeat(32), "index": 1 },
                "signatureScript": "4101", "sequence": 0, "sigOpCount": 1
            }],
            "outputs": [{ "amount": 123456, "scriptPublicKey": { "version": 0, "scriptPublicKey": "20aaac" } }],
            "lockTime": 0,
            "subnetworkId": "0000000000000000000000000000000000000000",
            "payload": hex::encode(b"kchat:1:post:02aa:aGk="),
        }});
        assert_eq!(transaction_id(&body).as_deref(), Some(id.as_str()));
        // Pinned: kasia-indexer's /internal/push/submit-tx test converts this same JSON to this id.
        assert_eq!(id, "639d84551894db9a2c8260d462c9dbd173e9b0490d467fb419ada153b7f160b2");
        // The signature script is not part of the id; the payload is.
        let mut other = body.clone();
        other["transaction"]["inputs"][0]["signatureScript"] = serde_json::json!("ff");
        assert_eq!(transaction_id(&other).as_deref(), Some(id.as_str()));
        other["transaction"]["payload"] = serde_json::json!("00");
        assert_ne!(transaction_id(&other).as_deref(), Some(id.as_str()));
    }

    #[test]
    fn computes_the_id_of_the_rpc_shape() {
        let (_, id) = sample();
        let body = serde_json::json!({
            "version": 0,
            "inputs": [{
                "previousOutpoint": { "transactionId": "ab".repeat(32), "index": 1 },
                "signatureScript": "4101", "sequence": 0, "sigOpCount": 1
            }],
            "outputs": [{ "value": 123456, "scriptPublicKey": "000020aaac" }],
            "lockTime": 0, "gas": 0,
            "subnetworkId": "0000000000000000000000000000000000000000",
            "payload": hex::encode(b"kchat:1:post:02aa:aGk="),
        });
        assert_eq!(transaction_id(&body).as_deref(), Some(id.as_str()));
    }

    #[test]
    fn network_prefix_and_pubkey_address() {
        assert_eq!(prefix_for("mainnet"), Prefix::Mainnet);
        assert_eq!(prefix_for(""), Prefix::Mainnet);
        assert_eq!(prefix_for("testnet-10"), Prefix::Testnet);
        // One x-only key, given compressed and bare.
        let xonly = "6de5e929bd243cb85763b3cbd0bec2c1d3d97f9ba11dfde2df58d1003a20c09d";
        let want = Address::new(Prefix::Testnet, Version::PubKey, &hex::decode(xonly).unwrap());
        assert_eq!(pubkey_address(Prefix::Testnet, &format!("02{xonly}")), Some(want.clone()));
        assert_eq!(pubkey_address(Prefix::Testnet, xonly), Some(want));
        assert!(pubkey_address(Prefix::Mainnet, xonly).unwrap().to_string().starts_with("kaspa:q"));
        assert_eq!(pubkey_address(Prefix::Mainnet, "04aa"), None);
        assert_eq!(pubkey_address(Prefix::Mainnet, &format!("04{xonly}")), None);
    }

    #[test]
    fn inputs_must_be_unspent_and_not_reserved() {
        let body = serde_json::json!({ "transaction": {
            "version": 0,
            "inputs": [{
                "previousOutpoint": { "transactionId": "AB".repeat(32), "index": 1 },
                "signatureScript": "4101", "sequence": 0, "sigOpCount": 1
            }],
            "outputs": [{ "amount": 1, "scriptPublicKey": { "version": 0, "scriptPublicKey": "20aaac" } }],
            "lockTime": 0, "subnetworkId": "0000000000000000000000000000000000000000", "payload": "",
        }});
        let inputs = tx_outpoints(&body).unwrap();
        assert_eq!(inputs, vec![("ab".repeat(32), 1)]);
        let mut unspent = HashSet::new();
        assert_eq!(first_missing(&inputs, &unspent), Some(&inputs[0]));
        unspent.insert(("ab".repeat(32), 0));
        assert_eq!(first_missing(&inputs, &unspent), Some(&inputs[0]), "same tx, other index");
        unspent.insert(("ab".repeat(32), 1));
        assert_eq!(first_missing(&inputs, &unspent), None);

        let others = vec![("t1".to_string(), vec![("cd".repeat(32), 1)])];
        assert_eq!(first_reserved(&inputs, &others), None);
        let others = vec![("t2".to_string(), vec![("ab".repeat(32), 1)])];
        assert_eq!(first_reserved(&inputs, &others).map(|(_, t)| t), Some("t2".to_string()));
    }

    #[test]
    fn junk_is_not_a_transaction() {
        assert_eq!(transaction_id(&serde_json::json!({ "payload": "6b" })), None);
        assert_eq!(transaction_id(&serde_json::json!({ "transaction": "x" })), None);
    }
}
