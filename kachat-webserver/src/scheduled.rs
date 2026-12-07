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

/// Whether transaction `tid` already reached the node: in its mempool, accepted with an output
/// still an unspent coin of the key's address (where a post pays its change), accepted and
/// stored by the indexer, or accepted per the node's virtual chain. The last two hold after the
/// wallet spent that change: a relay that timed out after the node took the post, and a coin
/// check that came after that spend, would otherwise fail a published post. The node's answer
/// covers what the processor accepted on chain but stored nowhere (an unfollow or unblock, a
/// denylisted author's post, dropped without a tombstone since e166f6e).
async fn landed(state: &Arc<AppState>, tid: &str, unspent: Option<&HashSet<Outpoint>>) -> bool {
    if unspent.is_some_and(|u| u.iter().any(|(t, _)| t == tid)) {
        return true;
    }
    if indexed(state, tid).await {
        return true;
    }
    let (Some(node), Ok(id)) = (node(), kaspa_rpc_core::RpcTransactionId::from_str(tid)) else {
        return false;
    };
    if !node.is_connected() {
        return false;
    }
    if matches!(
        tokio::time::timeout(NODE_CALL_TIMEOUT, node.get_mempool_entry(id, false, false)).await,
        Ok(Ok(_))
    ) {
        return true;
    }
    match accepted_on_node(state, node, id).await {
        Ok(accepted) => accepted,
        Err(e) => {
            tracing::warn!("[scheduled] cannot ask the node whether {tid} was accepted: {e}");
            false
        }
    }
}

/// Blue-score windows past the transaction's block in which its acceptance is looked for, as the
/// processor's broadcast check does (bcast_sender.rs): a small one first, then a wider one.
const ACCEPTANCE_WINDOWS: [u64; 2] = [30, 300];

/// Whether the node accepted transaction `id`: the block the ingester saw it in (`transactions`,
/// kept an hour, or a reindex's copy), then the virtual chain from that block, held back to a
/// window past it so the answer stays small. `Ok(false)` when the tx was never seen in a block,
/// or is not accepted within the windows.
async fn accepted_on_node(
    state: &Arc<AppState>,
    node: &KaspaRpcClient,
    id: kaspa_rpc_core::RpcTransactionId,
) -> Result<bool, String> {
    use kaspa_rpc_core::model::{RpcDataVerbosityLevel, RpcHash};
    let block: Option<Vec<u8>> = sqlx::query_scalar(
        "SELECT block_hash FROM transactions WHERE transaction_id = $1 AND block_hash IS NOT NULL \
         UNION ALL SELECT block_hash FROM kachat_recovered_transactions WHERE transaction_id = $1 AND block_hash IS NOT NULL \
         LIMIT 1",
    )
    .bind(id.as_bytes().to_vec())
    .fetch_optional(&state.scheduled_pool)
    .await
    .map_err(|e| format!("block lookup: {e}"))?;
    let Some(block) = block else { return Ok(false) };
    let start: [u8; 32] = block.as_slice().try_into().map_err(|_| "block hash is not 32 bytes".to_string())?;
    let start = RpcHash::from_bytes(start);
    let start_score = timed("getBlock", node.get_block(start, false)).await?.header.blue_score;
    for window in ACCEPTANCE_WINDOWS {
        let sink_score = timed("getSinkBlueScore", node.get_sink_blue_score()).await?;
        let hold_back = sink_score.saturating_sub(start_score + window);
        let resp = timed(
            "getVirtualChainFromBlockV2",
            node.get_virtual_chain_from_block_v2(start, Some(RpcDataVerbosityLevel::Low), Some(hold_back)),
        )
        .await?;
        let found = resp
            .chain_block_accepted_transactions
            .iter()
            .flat_map(|b| b.accepted_transactions.iter())
            .any(|tx| tx.verbose_data.as_ref().and_then(|v| v.transaction_id.as_ref()) == Some(&id));
        if found {
            return Ok(true);
        }
        // The chain has not reached past this window yet: not accepted (yet).
        if sink_score < start_score + window {
            break;
        }
    }
    Ok(false)
}

/// A node call within `NODE_CALL_TIMEOUT`, its failure as text.
async fn timed<T, E: std::fmt::Display>(
    what: &str,
    call: impl std::future::Future<Output = Result<T, E>>,
) -> Result<T, String> {
    match tokio::time::timeout(NODE_CALL_TIMEOUT, call).await {
        Ok(Ok(v)) => Ok(v),
        Ok(Err(e)) => Err(format!("{what}: {e}")),
        Err(_) => Err(format!("{what} timed out")),
    }
}

/// The indexer's tables that store an accepted K action by its transaction id (all indexed on
/// it), and the moderation tombstones of removed ones: every kind /schedule-post accepts (any
/// `kchat:1:` action) that leaves a row, as the processor's reindex "already stored" check reads
/// them (reindex.rs), each with any condition of its own. A recovered copy counts once a worker
/// consumed it.
const LANDED_TABLES: [(&str, &str); 14] = [
    ("k_contents", ""),
    ("k_edits", ""),
    ("k_poll_votes", ""),
    ("k_votes", ""),
    ("k_broadcasts", ""),
    ("k_follows", ""),
    ("k_blocks", ""),
    ("k_deletes", ""),
    ("k_tips", ""),
    ("kachat_broadcasts", ""),
    ("kachat_room_deletes", ""),
    ("kachat_delete_tombstones", ""),
    ("kachat_removed_txs", ""),
    ("kachat_recovered_transactions", "consumed_at IS NOT NULL AND "),
];

/// Whether the indexer stored transaction `tid`: it was accepted on chain. One query per table,
/// so an image without one of them still checks the rest.
async fn indexed(state: &Arc<AppState>, tid: &str) -> bool {
    let Ok(bytes) = hex::decode(tid) else { return false };
    for (table, also) in LANDED_TABLES {
        let found = sqlx::query_scalar::<_, bool>(&format!("SELECT EXISTS (SELECT 1 FROM {table} WHERE {also}transaction_id = $1)"))
            .bind(&bytes)
            .fetch_one(&state.scheduled_pool)
            .await;
        if let Ok(true) = found {
            return true;
        }
    }
    false
}

/// A key's 32-byte x-only form: one author whether stored as x, 02‖x or 03‖x.
fn x_only(pubkey_bytes: &[u8]) -> &[u8] {
    if pubkey_bytes.len() == 33 { &pubkey_bytes[1..] } else { pubkey_bytes }
}

/// The three byte forms one key posts under (x, 02‖x, 03‖x). The processor treats them as one
/// author, so the quota and the one-row-per-coin rule count them together.
fn key_forms(pubkey_bytes: &[u8]) -> Vec<Vec<u8>> {
    let x = x_only(pubkey_bytes);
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
/// same request again), 200 `submitting` while it is being sent (the post is going out; the
/// same transaction again changes nothing), else 409 `ALREADY_FINISHED`.
fn answer_existing(
    tx_id: String,
    not_before: i64,
    status: &str,
) -> Result<Json<ScheduleAck>, (StatusCode, Json<ApiError>)> {
    if status == "scheduled" || status == "submitting" {
        return Ok(Json(ScheduleAck { tx_id, not_before, status: status.to_string() }));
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
    /// Better sent as the headers `LIST_TS_HEADER` / `LIST_SIGNATURE_HEADER`, which stay out of
    /// URLs and so out of proxy logs; the query form is kept for the apps that send it.
    pub ts: Option<i64>,
    pub signature: Option<String>,
}

/// The list proof as headers (`ts` in ms, and the signature hex). Either half falls back to the
/// query string when its header is absent.
const LIST_TS_HEADER: &str = "x-scheduled-list-ts";
const LIST_SIGNATURE_HEADER: &str = "x-scheduled-list-signature";

/// The list proof (`ts`, `signature`): from the headers, else from the query string.
fn list_proof(headers: &axum::http::HeaderMap, q: &ScheduledListQuery) -> (Option<i64>, Option<String>) {
    let header = |name: &str| {
        headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
    };
    let ts = header(LIST_TS_HEADER).and_then(|v| v.parse().ok()).or(q.ts);
    let signature = header(LIST_SIGNATURE_HEADER).or_else(|| q.signature.clone());
    (ts, signature)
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
/// Every author's key is public, so without the owner's signature (`ts`, `signature`, as headers
/// or in the query string) the text of a post not published yet is left out: the apps read only
/// each row's outcome. Nothing here logs the request's URL.
pub async fn handle_scheduled_posts(
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    State(state): State<Arc<AppState>>,
    headers: axum::http::HeaderMap,
    Query(q): Query<ScheduledListQuery>,
) -> Result<Json<ScheduledListResponse>, (StatusCode, Json<ApiError>)> {
    crate::web_server::check_rate_limit(&state, addr).await?;
    let (ts, signature) = list_proof(&headers, &q);
    let pubkey = q.pubkey.unwrap_or_default().trim().to_lowercase();
    if pubkey.is_empty() {
        return Err(bad_request("missing pubkey"));
    }
    let pubkey_bytes = hex::decode(&pubkey).map_err(|_| bad_request("pubkey is not hex"))?;
    let signed = list_signed(&pubkey, ts, signature.as_deref(), now_ms());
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

/// POST /cancel-scheduled-post — drop a still-`scheduled` entry. A submitted one can't be
/// cancelled, nor a `submitting` one: it is being sent, or was sent with no answer yet. The key
/// may be given in any of its forms (x, 02‖x, 03‖x), whichever the post was scheduled under.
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
         WHERE tx_id=$1 AND pubkey = ANY($2) AND status='scheduled'",
    )
    .bind(&tx_id_bytes)
    .bind(key_forms(&pubkey_bytes))
    .execute(&state.scheduled_pool)
    .await
    .map_err(storage_error)?;
    if res.rows_affected() == 0 {
        // Still 404 NOT_FOUND (what the apps read), with the reason when it is being sent.
        let sending: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM k_scheduled_posts \
             WHERE tx_id=$1 AND pubkey = ANY($2) AND status='submitting')",
        )
        .bind(&tx_id_bytes)
        .bind(key_forms(&pubkey_bytes))
        .fetch_one(&state.scheduled_pool)
        .await
        .unwrap_or(false);
        let error = if sending {
            "the scheduled post with that txId is being sent and can no longer be cancelled"
        } else {
            "no cancellable scheduled post with that txId"
        };
        return Err((
            StatusCode::NOT_FOUND,
            Json(ApiError {
                error: error.to_string(),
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

/// First wait after a relay answer that leaves a post to be tried again; doubled after each
/// such answer in a row, up to `RETRY_MAX_WAIT_MS`.
const RETRY_FIRST_WAIT_MS: i64 = 60 * 1000;
const RETRY_MAX_WAIT_MS: i64 = 30 * 60 * 1000;
/// A post still not sent this long after it was due fails, once it was tried at least
/// `RETRY_MIN_TRIES` times since the process started (so a restart after a long outage still
/// tries it a few times first). A wrong internal secret no longer retries forever.
const GIVE_UP_AFTER_MS: i64 = 24 * 60 * 60 * 1000;
const RETRY_MIN_TRIES: u32 = 5;
/// A post sent with no clear answer whose coins are now spent is waited on this long for the
/// indexer to store its transaction, before it is failed as spent by another one.
const LANDING_GRACE_MS: i64 = 10 * 60 * 1000;

/// What a relay attempt says about the post.
#[derive(Debug, PartialEq)]
enum Relayed {
    /// The node has it.
    Sent,
    /// The node refused the transaction itself (400 bad transaction JSON, 422 refused).
    Refused,
    /// It never reached the node: the relay could not be connected to, or refused the request
    /// before submitting it (401 a wrong secret, 404, 413, 429 …). Safe to cancel.
    NotSent,
    /// It may have reached the node: a 5xx (the relay answers 503 for a submit that timed out
    /// or a node that went away mid-call), or the request failed after it was sent.
    Unknown,
}

fn relay_status(status: StatusCode) -> Relayed {
    if status.is_success() {
        Relayed::Sent
    } else if relay_rejected(status) {
        Relayed::Refused
    } else if status.is_client_error() {
        Relayed::NotSent
    } else {
        Relayed::Unknown
    }
}

/// Wait before the next try after `tries` failed ones in a row.
fn backoff_ms(tries: u32) -> i64 {
    let doublings = tries.saturating_sub(1).min(20);
    (RETRY_FIRST_WAIT_MS << doublings).min(RETRY_MAX_WAIT_MS)
}

/// Whether a post due at `not_before`, tried `tries` times without being sent, is given up.
fn gives_up(tries: u32, not_before: i64, now: i64) -> bool {
    tries >= RETRY_MIN_TRIES && now - not_before >= GIVE_UP_AFTER_MS
}

/// One post's tries that did not send it, in this process.
#[derive(Default)]
struct Retry {
    tries: u32,
    /// Not tried again before this (ms).
    next_ms: i64,
    /// When it was last sent with no clear answer (ms): the send that may still land. A
    /// `submitting` row found after a restart counts from when it is first seen.
    unclear_send: Option<i64>,
}

/// The scheduler's memory of posts not sent at the first try, by txId hex.
#[derive(Default)]
struct Retries(HashMap<String, Retry>);

impl Retries {
    /// The posts waiting for their next try, to leave out of the due list.
    fn waiting(&self, now: i64) -> Vec<Vec<u8>> {
        self.0
            .iter()
            .filter(|(_, r)| r.next_ms > now)
            .filter_map(|(tid, _)| hex::decode(tid).ok())
            .collect()
    }

    /// A try that did not send the post: the next one waits longer. Returns the tries so far.
    fn failed(&mut self, tid: &str, now: i64) -> u32 {
        let r = self.0.entry(tid.to_string()).or_default();
        r.tries += 1;
        r.next_ms = now + backoff_ms(r.tries);
        r.tries
    }

    /// When the post was last sent with no clear answer (now, if none is known: a restart).
    fn unclear_since(&mut self, tid: &str, now: i64) -> i64 {
        *self.0.entry(tid.to_string()).or_default().unclear_send.get_or_insert(now)
    }

    /// A send just now that got no clear answer: the landing grace counts from here.
    fn sent_unclear(&mut self, tid: &str, now: i64) {
        self.0.entry(tid.to_string()).or_default().unclear_send = Some(now);
    }

    /// Whether a post sent with no clear answer may still land: its latest such send is less
    /// than `LANDING_GRACE_MS` old.
    fn may_still_land(&mut self, tid: &str, now: i64) -> bool {
        now - self.unclear_since(tid, now) < LANDING_GRACE_MS
    }

    /// Look again at the next tick.
    fn recheck(&mut self, tid: &str, now: i64) {
        self.0.entry(tid.to_string()).or_default().next_ms = now + RETRY_FIRST_WAIT_MS;
    }

    fn done(&mut self, tid: &str) {
        self.0.remove(tid);
    }

    /// Forget posts gone from the due list (cancelled, or finished elsewhere) once their wait
    /// is long over.
    fn forget_stale(&mut self, now: i64) {
        self.0.retain(|_, r| r.next_ms > now - GIVE_UP_AFTER_MS);
    }
}

/// Start the per-minute scheduler that broadcasts due scheduled posts. Each due `scheduled` row
/// is claimed as `submitting` before it is relayed, so a cancel can no longer succeed after the
/// relay (SCHEDULED_POST_EDITS.md); then `submitted` on success. A row stays `submitting` while
/// the outcome is unknown (a 5xx or a request lost after it was sent: the node may have it), and
/// the next tries first check whether the transaction landed. Only an answer that proves the
/// post never reached the node puts it back to `scheduled` (cancellable). A node rejection is
/// terminal (`failed`, no retry) per §5.10. Tries back off, and a post still not sent a day after
/// it was due fails with the last reason.
pub fn spawn_scheduler(state: Arc<AppState>) {
    tokio::spawn(async move {
        // Start connecting to the node now, not on the first /schedule-post.
        let _ = node();
        // A claim that outlived its tick (the process stopped mid-relay) may have reached the
        // node: it stays `submitting`, so it can't be cancelled, and the tick checks whether it
        // landed before sending it again.
        match sqlx::query_scalar::<_, i64>("SELECT count(*) FROM k_scheduled_posts WHERE status='submitting'")
            .fetch_one(&state.scheduled_pool)
            .await
        {
            Ok(n) if n > 0 => tracing::warn!("[scheduled] {n} post(s) left submitting by a restart are checked again"),
            Ok(_) => {}
            Err(e) => tracing::warn!("[scheduled] cannot count submitting posts: {e}"),
        }
        // Small initial delay so the API + node connection settle after startup.
        tokio::time::sleep(Duration::from_secs(20)).await;
        let mut retries = Retries::default();
        loop {
            if let Err(e) = tick(&state, &mut retries).await {
                tracing::warn!("[scheduled] tick error: {e}");
            }
            tokio::time::sleep(Duration::from_secs(60)).await;
        }
    });
}

async fn tick(state: &Arc<AppState>, retries: &mut Retries) -> anyhow::Result<()> {
    let now = now_ms();
    prune(state, now).await;
    retries.forget_stale(now);
    // Round-robin per key (IDX-019): every key's first due post, then every key's second, …,
    // so one key's backlog cannot starve the others. A key is its x-only form, so one author
    // posting under x, 02‖x and 03‖x gets one turn, not three. Posts waiting for their next try
    // are left out, so they can't fill the batch.
    let due = sqlx::query(
        r#"
        SELECT tid, pk, status, not_before, transaction_json FROM (
            SELECT encode(tx_id, 'hex') AS tid, encode(xk, 'hex') AS pk, status, transaction_json, not_before,
                   ROW_NUMBER() OVER (PARTITION BY xk ORDER BY not_before, created_at) AS turn
            FROM (
                SELECT *, CASE WHEN length(pubkey) = 33 THEN substring(pubkey from 2) ELSE pubkey END AS xk
                FROM k_scheduled_posts
                WHERE status IN ('scheduled', 'submitting') AND not_before <= $1 AND NOT (tx_id = ANY($3))
            ) waiting
        ) due
        ORDER BY turn, not_before
        LIMIT $2
        "#,
    )
    .bind(now)
    .bind(TICK_BATCH)
    .bind(retries.waiting(now))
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
        let not_before: i64 = row.get("not_before");
        // Sent before with no clear answer (or a restart cut it short): the node may have it.
        let unknown = row.get::<String, _>("status") == "submitting";
        let tx_json_str: String = row.get("transaction_json");
        let transaction: serde_json::Value = match serde_json::from_str(&tx_json_str) {
            Ok(v) => v,
            Err(e) => {
                mark_failed(state, &tid, &format!("stored transaction not JSON: {e}")).await;
                retries.done(&tid);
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
                let reason = format!("input {txid}:{index} is already spent");
                if landed(state, &tid, Some(unspent)).await {
                    mark_submitted(state, &tid).await;
                    retries.done(&tid);
                    tracing::info!("[scheduled] {tid} was already on the node; submitted");
                } else if unknown && retries.may_still_land(&tid, now) {
                    // Likely spent by this very post, not stored by the indexer yet.
                    retries.recheck(&tid, now);
                } else {
                    mark_failed(state, &tid, &reason).await;
                    retries.done(&tid);
                }
                continue;
            }
        }
        if unknown {
            // Its coins are unspent (or can't be checked): not accepted. Sent again below; a
            // node that still holds it in its mempool answers that it has it.
            retries.unclear_since(&tid, now);
        } else {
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
        }
        let body = serde_json::json!({ "transaction": inner_tx(&transaction) });
        let mut rb = state.http.post(&submit_url).json(&body);
        if let Some(s) = &secret {
            rb = rb.header("x-internal-secret", s);
        }
        let (outcome, reason) = match rb.send().await {
            Ok(resp) => {
                let status = resp.status();
                let msg = resp.text().await.unwrap_or_default();
                match relay_status(status) {
                    // The node's own words, as the row's error has always read.
                    Relayed::Refused => (Relayed::Refused, msg),
                    outcome => (outcome, format!("relay answered {status}: {msg}")),
                }
            }
            // Never connected: the request did not go out.
            Err(e) if e.is_connect() => (Relayed::NotSent, format!("relay unreachable: {e}")),
            // Timed out or cut off after it was sent.
            Err(e) => (Relayed::Unknown, format!("relay gave no answer: {e}")),
        };
        match outcome {
            Relayed::Sent => {
                mark_submitted(state, &tid).await;
                retries.done(&tid);
                tracing::info!("[scheduled] submitted {tid}");
                // Its coins are spent now, for this key's later rows in the same tick.
                if let Some(Some(unspent)) = coins.get_mut(&pk) {
                    for o in &inputs {
                        unspent.remove(o);
                    }
                }
            }
            Relayed::Refused => {
                // The node refused the transaction itself: terminal, no retry (§5.10). Unless an
                // earlier send already landed it (its coins spent by itself).
                if landed(state, &tid, None).await {
                    mark_submitted(state, &tid).await;
                    retries.done(&tid);
                    tracing::info!("[scheduled] {tid} was already on the node; submitted");
                } else if unknown && retries.may_still_land(&tid, now) {
                    // The grace counts from the latest unclear send, not this refused one.
                    retries.recheck(&tid, now);
                    tracing::warn!("[scheduled] {tid} refused after an unanswered send, checking again: {reason}");
                } else {
                    mark_failed(state, &tid, &format!("submit rejected: {reason}")).await;
                    retries.done(&tid);
                }
            }
            Relayed::NotSent | Relayed::Unknown => {
                if outcome == Relayed::NotSent && !unknown {
                    // Never reached the node, nor did an earlier try: cancellable again.
                    unclaim(state, &tid).await;
                } else if outcome == Relayed::Unknown {
                    // The node may have it: stays `submitting`, so a cancel can't claim it unsent,
                    // and the landing grace starts again from this send.
                    retries.sent_unclear(&tid, now);
                } else {
                    // This try never went out; an earlier one may still land.
                    retries.unclear_since(&tid, now);
                }
                let tries = retries.failed(&tid, now);
                if gives_up(tries, not_before, now) {
                    if landed(state, &tid, None).await {
                        mark_submitted(state, &tid).await;
                    } else {
                        mark_failed(state, &tid, &format!("not sent after {tries} tries since it was due: {reason}")).await;
                    }
                    retries.done(&tid);
                } else {
                    tracing::warn!("[scheduled] {tid} not sent (try {tries}), will retry: {reason}");
                }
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
/// to be tried again, with a growing wait, for up to `GIVE_UP_AFTER_MS` past its time.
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
    fn an_answer_that_may_have_reached_the_node_is_not_unsent() {
        assert_eq!(relay_status(StatusCode::OK), Relayed::Sent);
        assert_eq!(relay_status(StatusCode::BAD_REQUEST), Relayed::Refused);
        assert_eq!(relay_status(StatusCode::UNPROCESSABLE_ENTITY), Relayed::Refused);
        // Refused by the relay before it submits: never reached the node.
        for unsent in [StatusCode::UNAUTHORIZED, StatusCode::NOT_FOUND, StatusCode::PAYLOAD_TOO_LARGE, StatusCode::TOO_MANY_REQUESTS] {
            assert_eq!(relay_status(unsent), Relayed::NotSent, "{unsent}");
        }
        // A 503 is also a submit that timed out: the node may have it.
        for unknown in [StatusCode::SERVICE_UNAVAILABLE, StatusCode::BAD_GATEWAY, StatusCode::INTERNAL_SERVER_ERROR, StatusCode::GATEWAY_TIMEOUT] {
            assert_eq!(relay_status(unknown), Relayed::Unknown, "{unknown}");
        }
    }

    #[test]
    fn retries_back_off_and_give_up() {
        assert_eq!(backoff_ms(1), RETRY_FIRST_WAIT_MS);
        assert_eq!(backoff_ms(2), 2 * RETRY_FIRST_WAIT_MS);
        assert_eq!(backoff_ms(3), 4 * RETRY_FIRST_WAIT_MS);
        assert_eq!(backoff_ms(40), RETRY_MAX_WAIT_MS);
        assert_eq!(backoff_ms(u32::MAX), RETRY_MAX_WAIT_MS);
        let due = 1_000_000;
        assert!(!gives_up(RETRY_MIN_TRIES, due, due + GIVE_UP_AFTER_MS - 1));
        assert!(!gives_up(RETRY_MIN_TRIES - 1, due, due + 10 * GIVE_UP_AFTER_MS), "a restart still tries a few times");
        assert!(gives_up(RETRY_MIN_TRIES, due, due + GIVE_UP_AFTER_MS));

        let tid = "ab".repeat(32);
        let mut r = Retries::default();
        let now = 5_000_000;
        assert!(r.waiting(now).is_empty());
        assert_eq!(r.failed(&tid, now), 1);
        assert_eq!(r.waiting(now), vec![hex::decode(&tid).unwrap()]);
        assert!(r.waiting(now + RETRY_FIRST_WAIT_MS).is_empty(), "due again after its wait");
        assert_eq!(r.failed(&tid, now), 2);
        assert_eq!(r.unclear_since(&tid, now), now);
        assert_eq!(r.unclear_since(&tid, now + 99), now, "kept until the next unclear send");
        assert!(r.may_still_land(&tid, now + LANDING_GRACE_MS - 1));
        assert!(!r.may_still_land(&tid, now + LANDING_GRACE_MS));
        // Sent again later with no clear answer: the grace counts from that send.
        r.sent_unclear(&tid, now + LANDING_GRACE_MS);
        assert_eq!(r.unclear_since(&tid, now + LANDING_GRACE_MS + 5), now + LANDING_GRACE_MS);
        assert!(r.may_still_land(&tid, now + 2 * LANDING_GRACE_MS - 1));
        r.forget_stale(now);
        assert_eq!(r.0.len(), 1);
        r.forget_stale(now + 2 * GIVE_UP_AFTER_MS);
        assert!(r.0.is_empty());
        r.failed(&tid, now);
        r.done(&tid);
        assert!(r.waiting(now).is_empty());
    }

    #[test]
    fn a_key_is_one_author_in_every_form() {
        let x = vec![9u8; 32];
        assert_eq!(x_only(&x), &x[..]);
        assert_eq!(x_only(&[&[2u8][..], &x].concat()), &x[..]);
        assert_eq!(x_only(&[&[3u8][..], &x].concat()), &x[..]);
        // Cancel matches every stored form of the key it is given.
        for given in [x.clone(), [&[2u8][..], &x].concat(), [&[3u8][..], &x].concat()] {
            let forms = key_forms(&given);
            for stored in [x.clone(), [&[2u8][..], &x].concat(), [&[3u8][..], &x].concat()] {
                assert!(forms.contains(&stored));
            }
        }
    }

    #[test]
    fn the_list_proof_may_come_as_headers() {
        let q = ScheduledListQuery { pubkey: None, ts: Some(1), signature: Some("q".into()) };
        let mut headers = axum::http::HeaderMap::new();
        assert_eq!(list_proof(&headers, &q), (Some(1), Some("q".to_string())), "the query form still works");
        headers.insert(LIST_TS_HEADER, "22".parse().unwrap());
        headers.insert(LIST_SIGNATURE_HEADER, " ab ".parse().unwrap());
        assert_eq!(list_proof(&headers, &q), (Some(22), Some("ab".to_string())));
        let bare = ScheduledListQuery { pubkey: None, ts: None, signature: None };
        assert_eq!(list_proof(&headers, &bare), (Some(22), Some("ab".to_string())));
        assert_eq!(list_proof(&axum::http::HeaderMap::new(), &bare), (None, None));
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
        // Being sent: not "already finished", the post is going out.
        let sending = answer_existing("aa".into(), 5, "submitting").unwrap();
        assert_eq!((sending.0.status.as_str(), sending.0.not_before), ("submitting", 5));
        for status in ["submitted", "failed", "cancelled"] {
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
