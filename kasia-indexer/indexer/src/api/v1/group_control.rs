use crate::api::to_rpc_address;
use crate::api::v1::paging;
use crate::context::IndexerContext;
use anyhow::bail;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use indexer_actors::metrics::SharedMetrics;
use indexer_db::{AddressPayload, SharedImmutable};
use indexer_db::messages::group_control::{
    GroupControlByRecipientPartition, GroupControlBySenderPartition, GroupControlKeyByRecipient,
    GroupControlKeyBySender, TxIdToGroupControlPartition,
};
use indexer_db::processing::tx_id_to_acceptance::TxIDToAcceptancePartition;
use indexer_db::{IntoBytes, TryFromBytes};
use serde::{Deserialize, Serialize};
use std::mem::size_of;
use tokio::task::spawn_blocking;
use utoipa::{IntoParams, ToSchema};

#[derive(Clone)]
pub struct GroupControlApi {
    tx_keyspace: fjall::TxKeyspace,
    group_control_by_sender_partition: GroupControlBySenderPartition,
    group_control_by_recipient_partition: GroupControlByRecipientPartition,
    tx_id_to_acceptance_partition: TxIDToAcceptancePartition,
    tx_id_to_group_control_partition: TxIdToGroupControlPartition,
    metrics: SharedMetrics,
    context: IndexerContext,
}

impl GroupControlApi {
    pub fn new(
        tx_keyspace: fjall::TxKeyspace,
        group_control_by_sender_partition: GroupControlBySenderPartition,
        group_control_by_recipient_partition: GroupControlByRecipientPartition,
        tx_id_to_acceptance_partition: TxIDToAcceptancePartition,
        tx_id_to_group_control_partition: TxIdToGroupControlPartition,
        metrics: SharedMetrics,
        context: IndexerContext,
    ) -> Self {
        Self {
            tx_keyspace,
            group_control_by_sender_partition,
            group_control_by_recipient_partition,
            tx_id_to_acceptance_partition,
            tx_id_to_group_control_partition,
            metrics,
            context,
        }
    }

    pub fn router() -> Router<Self> {
        Router::new()
            .route("/by-sender", get(get_group_control_by_sender))
            .route("/by-recipient", get(get_group_control_by_recipient))
            // Live polling: the union of controls from any sender OR to a recipient, since a time.
            .route("/since", post(post_group_control_since))
    }
}

#[derive(Debug, Deserialize, IntoParams)]
pub struct GroupControlPaginationParams {
    pub limit: Option<usize>,
    pub block_time: Option<u64>,
    pub cursor: Option<String>,
    pub sender: String,
}

#[derive(Debug, Deserialize, IntoParams)]
pub struct GroupControlByRecipientPaginationParams {
    pub limit: Option<usize>,
    pub block_time: Option<u64>,
    pub cursor: Option<String>,
    pub recipient: String,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct GroupControlResponse {
    pub tx_id: String,
    pub sender: String,
    pub recipient: Option<String>,
    pub block_time: u64,
    pub cursor: String,
    pub accepting_block: Option<String>,
    pub accepting_daa_score: Option<u64>,
    pub message_payload: String,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct ErrorResponse {
    pub error: String,
}

#[utoipa::path(
    get,
    path = "/group-control/by-sender",
    params(GroupControlPaginationParams),
    responses(
        (status = 200, description = "Get group control messages by sender", body = [GroupControlResponse]),
        (status = 400, description = "Bad request", body = ErrorResponse),
        (status = 500, description = "Internal server error", body = ErrorResponse)
    )
)]
async fn get_group_control_by_sender(
    State(state): State<GroupControlApi>,
    Query(params): Query<GroupControlPaginationParams>,
) -> impl IntoResponse {
    let limit = params.limit.unwrap_or(10).min(50);

    let sender_rpc = match kaspa_rpc_core::RpcAddress::try_from(params.sender) {
        Ok(addr) => addr,
        Err(e) => {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    error: format!("Invalid address: {e}"),
                }),
            ));
        }
    };
    let sender = match AddressPayload::try_from(&sender_rpc) {
        Ok(payload) => payload,
        Err(e) => {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    error: format!("Invalid address payload: {e}"),
                }),
            ));
        }
    };

    let cursor_key = match params.cursor.as_deref() {
        Some(cursor) => {
            let mut bytes = vec![0u8; size_of::<GroupControlKeyBySender>()];
            if cursor.len() != bytes.len() * 2
                || faster_hex::hex_decode(cursor.as_bytes(), &mut bytes).is_err()
            {
                return Err((
                    StatusCode::BAD_REQUEST,
                    Json(ErrorResponse {
                        error: "Invalid group control cursor".to_string(),
                    }),
                ));
            }
            let Ok(key) = GroupControlKeyBySender::try_read_from_bytes(&bytes) else {
                return Err((
                    StatusCode::BAD_REQUEST,
                    Json(ErrorResponse {
                        error: "Invalid group control cursor".to_string(),
                    }),
                ));
            };
            if key.sender != sender {
                return Err((
                    StatusCode::BAD_REQUEST,
                    Json(ErrorResponse {
                        error: "Cursor does not belong to sender".to_string(),
                    }),
                ));
            }
            Some(key)
        }
        None => None,
    };
    // A recent cursor also looks a little before itself for rows indexed late (`paging`).
    let (from_block_time, late_from) = paging::cursor_read_start(
        cursor_key.map(|key| key.block_time.get()),
        params.block_time,
        paging::now_ms(),
    );

    let metrics = state.metrics.clone();
    let db_read_started = std::time::Instant::now();
    let result = spawn_blocking(move || {
        let rtx = state.tx_keyspace.read_tx();
        let rows = state
            .group_control_by_sender_partition
            .get_by_sender_from_block_time(&rtx, &sender, from_block_time);
        // A row whose payload is gone is skipped, not a 500 for the whole page, and the page
        // still fills.
        paging::cursor_page(
            rows,
            limit,
            late_from,
            |key| key.block_time.get(),
            |key| key.tx_id,
            |key| {
                cursor_key
                    .as_ref()
                    .is_none_or(|cursor| key.as_bytes() > cursor.as_bytes())
            },
            |key| control_row_by_sender(&state, &rtx, key),
        )
    })
    .await;
    metrics.increment_db_read_ops_total(1);
    metrics.increment_db_read_time_ms_total(
        db_read_started.elapsed().as_millis().min(u64::MAX as u128) as u64,
    );
    if result.as_ref().is_err() || matches!(&result, Ok(Err(_))) {
        metrics.increment_db_errors_total();
    }

    match result {
        Ok(Ok(messages)) => Ok(Json(messages)),
        Ok(Err(e)) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: e.to_string(),
            }),
        )),
        Err(join_err) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: format!("Task error: {join_err}"),
            }),
        )),
    }
}

#[utoipa::path(
    get,
    path = "/group-control/by-recipient",
    params(GroupControlByRecipientPaginationParams),
    responses(
        (status = 200, description = "Get addressed group control messages by recipient", body = [GroupControlResponse]),
        (status = 400, description = "Bad request", body = ErrorResponse),
        (status = 500, description = "Internal server error", body = ErrorResponse)
    )
)]
async fn get_group_control_by_recipient(
    State(state): State<GroupControlApi>,
    Query(params): Query<GroupControlByRecipientPaginationParams>,
) -> impl IntoResponse {
    let limit = params.limit.unwrap_or(10).min(50);
    let recipient_rpc = match kaspa_rpc_core::RpcAddress::try_from(params.recipient) {
        Ok(address) => address,
        Err(error) => {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    error: format!("Invalid address: {error}"),
                }),
            ));
        }
    };
    let recipient = match AddressPayload::try_from(&recipient_rpc) {
        Ok(payload) => payload,
        Err(error) => {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    error: format!("Invalid address payload: {error}"),
                }),
            ));
        }
    };

    let cursor_key = match params.cursor.as_deref() {
        Some(cursor) => {
            let mut bytes = vec![0u8; size_of::<GroupControlKeyByRecipient>()];
            if cursor.len() != bytes.len() * 2
                || faster_hex::hex_decode(cursor.as_bytes(), &mut bytes).is_err()
            {
                return Err((
                    StatusCode::BAD_REQUEST,
                    Json(ErrorResponse {
                        error: "Invalid group control cursor".to_string(),
                    }),
                ));
            }
            let Ok(key) = GroupControlKeyByRecipient::try_read_from_bytes(&bytes) else {
                return Err((
                    StatusCode::BAD_REQUEST,
                    Json(ErrorResponse {
                        error: "Invalid group control cursor".to_string(),
                    }),
                ));
            };
            if key.recipient != recipient {
                return Err((
                    StatusCode::BAD_REQUEST,
                    Json(ErrorResponse {
                        error: "Cursor does not belong to recipient".to_string(),
                    }),
                ));
            }
            Some(key)
        }
        None => None,
    };
    // A recent cursor also looks a little before itself for rows indexed late (`paging`).
    let (from_block_time, late_from) = paging::cursor_read_start(
        cursor_key.map(|key| key.block_time.get()),
        params.block_time,
        paging::now_ms(),
    );

    let metrics = state.metrics.clone();
    let db_read_started = std::time::Instant::now();
    let result = spawn_blocking(move || {
        let rtx = state.tx_keyspace.read_tx();
        let rows = state
            .group_control_by_recipient_partition
            .get_by_recipient_from_block_time(&rtx, &recipient, from_block_time);
        // A row whose payload is gone is skipped, not a 500 for the whole page, and the page
        // still fills.
        paging::cursor_page(
            rows,
            limit,
            late_from,
            |(key, _)| key.block_time.get(),
            |(key, _)| key.tx_id,
            |(key, _)| {
                cursor_key
                    .as_ref()
                    .is_none_or(|cursor| key.as_bytes() > cursor.as_bytes())
            },
            |(key, sender)| control_row_by_recipient(&state, &rtx, key, sender),
        )
    })
    .await;
    metrics.increment_db_read_ops_total(1);
    metrics.increment_db_read_time_ms_total(
        db_read_started.elapsed().as_millis().min(u64::MAX as u128) as u64,
    );
    if result.as_ref().is_err() || matches!(&result, Ok(Err(_))) {
        metrics.increment_db_errors_total();
    }

    match result {
        Ok(Ok(messages)) => Ok(Json(messages)),
        Ok(Err(error)) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: error.to_string(),
            }),
        )),
        Err(join_error) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: format!("Task error: {join_error}"),
            }),
        )),
    }
}

/// Up to this many senders per `since` request.
const MAX_SINCE_SENDERS: usize = 256;

fn parse_address(s: &str) -> Result<AddressPayload, String> {
    let rpc = kaspa_rpc_core::RpcAddress::try_from(s.to_string())
        .map_err(|e| format!("Invalid address: {e}"))?;
    AddressPayload::try_from(&rpc).map_err(|e| format!("Invalid address payload: {e}"))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ControlSinceRequest {
    #[serde(default)]
    pub senders: Vec<String>,
    #[serde(default)]
    pub recipient: Option<String>,
    pub since_block_time: u64,
    #[serde(default)]
    pub limit: Option<usize>,
}

#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ControlSinceResponse {
    pub controls: Vec<GroupControlResponse>,
    pub latest_block_time: u64,
}

/// POST /group-control/since — the union of controls from any of `senders` OR addressed to
/// `recipient`, with blockTime > sinceBlockTime, oldest first, capped at limit. Deduped by txId.
/// The cap is applied to the merged lanes before any row is built, a cut inside one block time
/// sends the rest of it, and rows indexed late just before `since` are sent again (`paging`).
async fn post_group_control_since(
    State(state): State<GroupControlApi>,
    Json(request): Json<ControlSinceRequest>,
) -> impl IntoResponse {
    if request.senders.len() > MAX_SINCE_SENDERS {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ErrorResponse {
                error: format!("at most {MAX_SINCE_SENDERS} senders per request"),
            }),
        ));
    }
    let limit = request.limit.unwrap_or(200).min(500);
    let since = request.since_block_time;

    let mut sender_payloads: Vec<AddressPayload> = Vec::with_capacity(request.senders.len());
    for s in &request.senders {
        let payload = parse_address(s)
            .map_err(|error| (StatusCode::BAD_REQUEST, Json(ErrorResponse { error })))?;
        sender_payloads.push(payload);
    }
    let recipient_payload = match request.recipient.as_deref() {
        Some(r) => Some(
            parse_address(r)
                .map_err(|error| (StatusCode::BAD_REQUEST, Json(ErrorResponse { error })))?,
        ),
        None => None,
    };

    let metrics = state.metrics.clone();
    let db_read_started = std::time::Instant::now();
    let result = spawn_blocking(move || {
        let rtx = state.tx_keyspace.read_tx();
        let read_from = since.saturating_sub(paging::LATE_ROW_MARGIN_MS);
        // Controls authored by any of the given senders, then those addressed to the recipient
        // (first-invite discovery, self-stash), as one stream in block time order.
        let mut lanes: Vec<Box<dyn Iterator<Item = anyhow::Result<ControlRow>> + '_>> = sender_payloads
            .iter()
            .map(|sender| {
                let rows = state
                    .group_control_by_sender_partition
                    .get_by_sender_from_block_time(&rtx, sender, read_from)
                    .map(|row| row.map(ControlRow::BySender));
                Box::new(rows) as Box<dyn Iterator<Item = anyhow::Result<ControlRow>> + '_>
            })
            .collect();
        if let Some(recipient) = &recipient_payload {
            let rows = state
                .group_control_by_recipient_partition
                .get_by_recipient_from_block_time(&rtx, recipient, read_from)
                .map(|row| row.map(|(key, sender)| ControlRow::ByRecipient(key, sender)));
            lanes.push(Box::new(rows));
        }
        let merged = paging::merge_by_block_time(lanes, ControlRow::block_time);
        let reply = paging::since_rows(
            merged,
            since,
            limit,
            ControlRow::block_time,
            ControlRow::tx_id,
            |row| match row {
                ControlRow::BySender(key) => control_row_by_sender(&state, &rtx, key),
                ControlRow::ByRecipient(key, sender) => {
                    control_row_by_recipient(&state, &rtx, key, sender)
                }
            },
            // Oldest first by (blockTime, txId), as before.
            |a, b| a.block_time.cmp(&b.block_time).then_with(|| a.tx_id.cmp(&b.tx_id)),
        )?;
        Ok::<_, anyhow::Error>(ControlSinceResponse {
            controls: reply.rows,
            latest_block_time: reply.latest_block_time,
        })
    })
    .await;
    metrics.increment_db_read_ops_total(1);
    metrics.increment_db_read_time_ms_total(
        db_read_started.elapsed().as_millis().min(u64::MAX as u128) as u64,
    );
    if result.as_ref().is_err() || matches!(&result, Ok(Err(_))) {
        metrics.increment_db_errors_total();
    }

    match result {
        Ok(Ok(response)) => Ok(Json(response)),
        Ok(Err(e)) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: e.to_string(),
            }),
        )),
        Err(join_err) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: format!("Task error: {join_err}"),
            }),
        )),
    }
}

/// One row of a `/since` read, from either index.
enum ControlRow {
    BySender(SharedImmutable<GroupControlKeyBySender>),
    ByRecipient(SharedImmutable<GroupControlKeyByRecipient>, SharedImmutable<AddressPayload>),
}

impl ControlRow {
    fn block_time(&self) -> u64 {
        match self {
            ControlRow::BySender(key) => key.block_time.get(),
            ControlRow::ByRecipient(key, _) => key.block_time.get(),
        }
    }

    fn tx_id(&self) -> [u8; 32] {
        match self {
            ControlRow::BySender(key) => key.tx_id,
            ControlRow::ByRecipient(key, _) => key.tx_id,
        }
    }
}

/// The acceptance of a control's tx, as the reply shows it.
fn acceptance_fields(
    state: &GroupControlApi,
    rtx: &fjall::ReadTransaction,
    tx_id: &[u8; 32],
) -> anyhow::Result<(Option<String>, Option<u64>)> {
    Ok(state
        .tx_id_to_acceptance_partition
        .acceptance_by_tx_id_rtx(rtx, tx_id)?
        .map(|acceptance| {
            (
                Some(faster_hex::hex_string(&acceptance.header.accepting_block_hash)),
                Some(acceptance.header.accepting_daa.into()),
            )
        })
        .unwrap_or((None, None)))
}

/// One reply row from the by-sender index. None when its payload is gone (the row is skipped).
fn control_row_by_sender(
    state: &GroupControlApi,
    rtx: &fjall::ReadTransaction,
    key: &GroupControlKeyBySender,
) -> anyhow::Result<Option<GroupControlResponse>> {
    let sender = match to_rpc_address(&key.sender, state.context.network_type) {
        Ok(Some(addr)) => addr.to_string(),
        Ok(None) => String::new(),
        Err(e) => bail!("Address conversion error: {}", e),
    };
    let recipient =
        to_rpc_address(&key.recipient, state.context.network_type)?.map(|address| address.to_string());
    control_row(state, rtx, &key.tx_id, key.block_time.get(), key.as_bytes(), sender, recipient)
}

/// One reply row from the by-recipient index. None when its payload is gone.
fn control_row_by_recipient(
    state: &GroupControlApi,
    rtx: &fjall::ReadTransaction,
    key: &GroupControlKeyByRecipient,
    sender: &AddressPayload,
) -> anyhow::Result<Option<GroupControlResponse>> {
    let sender = to_rpc_address(sender, state.context.network_type)?
        .map(|address| address.to_string())
        .unwrap_or_default();
    let recipient =
        to_rpc_address(&key.recipient, state.context.network_type)?.map(|address| address.to_string());
    control_row(state, rtx, &key.tx_id, key.block_time.get(), key.as_bytes(), sender, recipient)
}

fn control_row(
    state: &GroupControlApi,
    rtx: &fjall::ReadTransaction,
    tx_id: &[u8; 32],
    block_time: u64,
    key_bytes: &[u8],
    sender: String,
    recipient: Option<String>,
) -> anyhow::Result<Option<GroupControlResponse>> {
    let (accepting_block, accepting_daa_score) = acceptance_fields(state, rtx, tx_id)?;
    let Some(payload) = state.tx_id_to_group_control_partition.get_rtx(rtx, tx_id)? else {
        tracing::debug!(tx_id = %faster_hex::hex_string(tx_id), "group control: skipping a row whose payload is missing");
        return Ok(None);
    };
    Ok(Some(GroupControlResponse {
        tx_id: faster_hex::hex_string(tx_id),
        sender,
        recipient,
        block_time,
        cursor: faster_hex::hex_string(key_bytes),
        accepting_block,
        accepting_daa_score,
        message_payload: faster_hex::hex_string(payload.as_ref()),
    }))
}
