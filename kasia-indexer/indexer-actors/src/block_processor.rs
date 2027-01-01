mod message;

use crate::BlockGap;
use crate::block_gap_filler::BlockGapFiller;
use crate::data_source::{Command, SenderLookup};
use crate::metrics::SharedMetrics;
use crate::push::{
    FundsPushEvent, GiftOpenedEvent, GiftPushEvent, GiftRequestEvent, PushEvent, PushEventKind,
    parse_self_stash_alias,
};
use crate::util::{ToHex, ToHex64};
use crate::virtual_chain_processor::CompactHeader;
use fjall::{TxKeyspace, WriteTransaction};
use indexer_db::headers::block_compact_headers::BlockCompactHeaderPartition;
use indexer_db::headers::block_gaps::BlockGapsPartition;
use indexer_db::headers::daa_index::DaaIndexPartition;
use indexer_db::messages::contextual_message::{
    ContextualMessageByInboxKey, ContextualMessageByInboxPartition, ContextualMessageBySenderKey,
    ContextualMessageBySenderPartition, INBOX_TAG_LEN, TxIdToContextualMessagePartition,
};
use indexer_db::messages::group_control::{
    GroupControlByRecipientPartition, GroupControlBySenderPartition, GroupControlKeyByRecipient,
    GroupControlKeyBySender, TxIdToGroupControlPartition,
};
use indexer_db::messages::group_message::{
    BLINDED_GROUP_ID_LEN, GroupMessageByBlindedGroupIdPartition, GroupMessageKeyByBlindedGroupId,
    TxIdToGroupMessagePartition,
};
use indexer_db::messages::handshake::{
    HandshakeByReceiverPartition, HandshakeBySenderPartition, HandshakeKeyByReceiver,
    HandshakeKeyBySender, TxIdToHandshakePartition,
};
use indexer_db::messages::payment::{
    PaymentByReceiverPartition, PaymentBySenderPartition, PaymentKeyByReceiver, PaymentKeyBySender,
    TxIdToPaymentPartition,
};
use indexer_db::messages::self_stash::{
    SelfStashByOwnerPartition, SelfStashKeyByOwner, SelfStashScope, TxIdToSelfStashPartition,
};
use indexer_db::metadata::MetadataPartition;
use indexer_db::processing::alt_receiver::{AltReceiver, TxAltReceiverPartition};
use indexer_db::processing::output0_owner::TxOutput0OwnerPartition;
use indexer_db::processing::pending_senders::{
    PendingResolutionKey, PendingSenderResolutionPartition,
};
use indexer_db::processing::tx_id_to_acceptance::{
    AcceptanceKey, Action, InsertionEntry, TxIDToAcceptancePartition,
};
use indexer_db::processing::gift_outpoints::{GiftCoin, GiftOutpointPartition};
use indexer_db::processing::watched_outpoints::{
    WatchedOutpointKey, WatchedOutpointPartition, WatchedOutpointSpendKey,
    WatchedOutpointSpendPartition,
};
use indexer_db::{AddressPayload, IntoBytes, PartitionId};
use kaspa_consensus_core::tx::Transaction;
use kaspa_rpc_core::{RpcBlock, RpcHeader, RpcTransaction, RpcTransactionId, RpcTransactionOutput};
pub use message::*;
use protocol::operation::deserializer::parse_sealed_operation;
use protocol::operation::{
    SealedContextualMessageV1, SealedGroupControlV1, SealedGroupMessageV1, SealedHandshakeV2,
    SealedMessageOrSealedHandshakeVNone, SealedOperation, SealedPaymentV1, SealedSelfStashV1,
};
use smallvec::SmallVec;
use std::collections::HashMap;
use std::iter;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tracing::{debug, error, info, info_span, trace, warn};

#[derive(bon::Builder)]
pub struct BlockProcessor {
    notification_rx: flume::Receiver<BlockNotification>,
    gap_result_rx: flume::Receiver<GapFillingProgress>,
    gap_result_tx: flume::Sender<GapFillingProgress>,
    processed_block_tx: flume::Sender<CompactHeader>,
    command_tx: workflow_core::channel::Sender<Command>,
    /// Sender lookups for the data source. Unbounded (see `sender_lookup_channel`): a lookup is
    /// never dropped and the send never blocks.
    sender_lookup_tx: flume::Sender<SenderLookup>,
    tx_keyspace: TxKeyspace,
    blocks_gap_partition: BlockGapsPartition,
    runtime_handle: tokio::runtime::Handle,
    metadata_partition: MetadataPartition,
    block_compact_header_partition: BlockCompactHeaderPartition,
    daa_index_partition: DaaIndexPartition,
    handshake_by_receiver_partition: HandshakeByReceiverPartition,
    handshake_by_sender_partition: HandshakeBySenderPartition,
    tx_id_to_handshake_partition: TxIdToHandshakePartition,
    contextual_message_by_sender_partition: ContextualMessageBySenderPartition,
    contextual_message_by_inbox_partition: ContextualMessageByInboxPartition,
    tx_id_to_contextual_message_partition: TxIdToContextualMessagePartition,
    tx_id_to_self_stash_partition: TxIdToSelfStashPartition,
    self_stash_by_owner_partition: SelfStashByOwnerPartition,
    payment_by_receiver_partition: PaymentByReceiverPartition,
    payment_by_sender_partition: PaymentBySenderPartition,
    tx_id_to_payment_partition: TxIdToPaymentPartition,
    group_message_by_blinded_group_id_partition: GroupMessageByBlindedGroupIdPartition,
    tx_id_to_group_message_partition: TxIdToGroupMessagePartition,
    group_control_by_sender_partition: GroupControlBySenderPartition,
    group_control_by_recipient_partition: GroupControlByRecipientPartition,
    tx_id_to_group_control_partition: TxIdToGroupControlPartition,
    tx_id_to_acceptance_partition: TxIDToAcceptancePartition,
    // Who owns output 0 of a tx when that isn't its receiver, so sender resolution is exact; and
    // the sender a tx takes from its parent's output 0, held until the tx is accepted.
    tx_output0_owner_partition: TxOutput0OwnerPartition,
    // Where a tx indexed with an unknown sender is moved if output 0 turns out to be the sender's.
    tx_alt_receiver_partition: TxAltReceiverPartition,
    pending_sender_resolution_partition: PendingSenderResolutionPartition,
    shared_metrics: SharedMetrics,
    push_tx: Option<flume::Sender<PushEvent>>,
    // Address Activity: accepted txs crediting a watched (owned) address are forwarded here.
    push_funds_tx: Option<flume::Sender<FundsPushEvent>>,
    // Address Activity self-send filter: which watched address each output paid, and when it was
    // spent (pruned after WATCHED_SPEND_RETENTION).
    watched_outpoint_partition: WatchedOutpointPartition,
    watched_outpoint_spend_partition: WatchedOutpointSpendPartition,
    last_watched_prune: Option<Instant>,
    /// Where the sweep of watched outpoints whose address nobody watches any more resumes.
    watched_gc_cursor: Option<WatchedOutpointKey>,
    /// The prune state before a pass whose block isn't committed yet. A retry after a conflict
    /// puts it back, so the prune runs again instead of waiting out WATCHED_PRUNE_INTERVAL.
    watched_prune_undo: Option<WatchedPruneState>,
    /// Kaspa gift and invite links (GIFT_OPENED_PUSH.md): the coins on registered gift addresses.
    gift_outpoint_partition: GiftOutpointPartition,
    /// Where the sweep of gift coins whose address nobody lists any more resumes.
    gift_gc_cursor: Option<WatchedOutpointKey>,
    /// Coins the push API found in the node's UTXO index, written with the next block. Kept
    /// until that block commits, so a retry writes them again.
    #[builder(default)]
    found_gift_coins: Vec<crate::GiftCoinFound>,
    /// Gift coins written by the block being handled (tx id, output index): a spend in the same
    /// block reads them through the write transaction, every other input only the committed state.
    #[builder(default)]
    gift_coins_written: std::cell::RefCell<std::collections::HashSet<([u8; 32], u32)>>,
    /// Sender lookups for the block being written, sent once it commits: (accepting daa, tx id).
    #[builder(default)]
    sender_requests: Vec<(u64, [u8; 32])>,
    #[builder(default)]
    gaps_filling_in_progress: usize,
}

/// (last prune, watched sweep cursor, gift sweep cursor).
type WatchedPruneState = (Option<Instant>, Option<WatchedOutpointKey>, Option<WatchedOutpointKey>);

/// How long a spent watched outpoint stays resolvable: long enough for every parallel block
/// carrying the spending tx to be processed, gap filling after a restart included.
const WATCHED_SPEND_RETENTION: Duration = Duration::from_secs(24 * 60 * 60);
/// How often expired spends are pruned, and at most how many per pass.
const WATCHED_PRUNE_INTERVAL: Duration = Duration::from_secs(10 * 60);
const WATCHED_PRUNE_BATCH: usize = 10_000;
/// Gift Requests (GIFT_REQUEST_PUSH.md): a request's payload starts with this, its input's
/// signature script with the push of the pot covenant's `ask` entry tag, and K caps its payload.
const GIFT_REQUEST_PAYLOAD_PREFIX: &[u8] = b"kchat:1:giftask:";
const GIFT_REQUEST_ASK_TAG: [u8; 5] = [0x04, 0x03, 0x0e, 0x31, 0x47];
const GIFT_REQUEST_MAX_PAYLOAD: usize = 700;

impl BlockProcessor {
    pub fn process(&mut self) -> anyhow::Result<()> {
        info!("Block worker started");
        let mut has_first_connect = false;
        let mut connected = false;
        // One filler per stored gap, by its target. An entry stays until its filler reports that
        // it stopped (finished, failed or interrupted), so a gap never has two at once; its
        // interrupt is taken when sent.
        let mut gaps_fillers: HashMap<[u8; 32], Option<tokio::sync::oneshot::Sender<()>>> =
            HashMap::new();
        // Failures in a row of each gap's fillers, for the retry backoff.
        let mut gap_failures: HashMap<[u8; 32], usize> = HashMap::new();
        let mut is_shutdown = false;
        let mut last_processed_block: Option<[u8; 32]> = None;
        // The sink at the last connect: where a reconnect's gap starts when no live block came.
        let mut last_connect_sink: Option<[u8; 32]> = None;
        loop {
            match self.select_input()? {
                NotificationOrGapResult::Notification(BlockNotification::Connected {
                    sink,
                    pp,
                }) => {
                    info!(sink = %sink.to_hex_64(), pp = %pp.to_hex_64(), "Received connection notification");
                    connected = true;
                    if !has_first_connect {
                        has_first_connect = true;
                        info!("Handling first connection");
                        self.handle_first_connect(sink, pp)?;
                    } else if let Some(from) = last_processed_block.take().or(last_connect_sink)
                        && from != sink
                    {
                        info!(from = %from.to_hex_64(), to = %sink.to_hex_64(), "Creating gap for reconnection");
                        self.insert_gap(from, sink)?;
                    }
                    last_connect_sink = Some(sink);
                    // Every stored gap gets a filler: the disconnect interrupted the ones that
                    // ran, and a failed one was dropped. One still stopping is started again when
                    // it reports (below).
                    let gaps = self
                        .blocks_gap_partition
                        .get_all_gaps()
                        .collect::<Result<Vec<_>, _>>()?;
                    info!(gap_count = gaps.len(), "Found gaps to fill");
                    for gap in gaps {
                        if !is_shutdown && !gaps_fillers.contains_key(&gap.to) {
                            let interrupt = self.spawn_gap_filler(gap.from, gap.to, Duration::ZERO);
                            gaps_fillers.insert(gap.to, Some(interrupt));
                        }
                    }
                    self.gaps_filling_in_progress = gaps_fillers.len();
                    info!(self.gaps_filling_in_progress, "Started gap filling tasks");
                }
                NotificationOrGapResult::Notification(BlockNotification::Disconnected) => {
                    info!("Received disconnection notification, stopping gap fillers");
                    connected = false;
                    interrupt_gap_fillers(&mut gaps_fillers);
                }
                NotificationOrGapResult::Notification(BlockNotification::Shutdown) => {
                    info!("Received shutdown notification");
                    is_shutdown = true;
                    interrupt_gap_fillers(&mut gaps_fillers);
                }
                NotificationOrGapResult::Notification(BlockNotification::Notification(block)) => {
                    let hash = block.header.hash.as_bytes();
                    let _span =
                        info_span!("Real-time Block notification", block = %hash.to_hex_64())
                            .entered();
                    debug!(hash = %hash.to_hex_64(), daa_score = block.header.daa_score, tx_count = block.transactions.len(), "Processing block notification");
                    loop {
                        let mut wtx = self.tx_keyspace.write_tx()?;
                        self.handle_block(&mut wtx, &block)?;
                        last_processed_block = Some(hash);
                        self.update_block(&mut wtx, hash);
                        if wtx.commit()?.is_ok() {
                            break;
                        } else {
                            warn!("conflict detected, retry handling block")
                        }
                    }
                    self.send_sender_requests();

                    if !is_shutdown {
                        _ = self
                            .processed_block_tx
                            .send(block.header.as_ref().into())
                            .inspect_err(|_err| warn!("Error sending block notification"));
                    }
                    trace!(hash = %hash.to_hex_64(), "Block processed successfully");
                }
                NotificationOrGapResult::GapFilling(GapFillingProgress::Interrupted {
                    target: to,
                }) => {
                    info!(to = %to.to_hex_64(), "Gap filler interrupted");
                    gaps_fillers.remove(&to);
                    // Reconnected before it stopped: the connect left this gap to it.
                    if connected
                        && !is_shutdown
                        && let Some(gap) = self.blocks_gap_partition.get_gap(&to)?
                    {
                        let interrupt = self.spawn_gap_filler(gap.from, gap.to, Duration::ZERO);
                        gaps_fillers.insert(to, Some(interrupt));
                    }
                    self.gaps_filling_in_progress = gaps_fillers.len();
                }
                NotificationOrGapResult::GapFilling(GapFillingProgress::Error {
                    target: to,
                    err,
                }) => {
                    gaps_fillers.remove(&to);
                    // Tried again with a growing wait. While disconnected the next connect
                    // starts it.
                    let failures = gap_failures.entry(to).or_default();
                    *failures += 1;
                    let delay = gap_retry_delay(*failures);
                    error!(to = %to.to_hex_64(), %err, failures = *failures, retry_in_secs = delay.as_secs(), "Error in block gap filler");
                    if connected
                        && !is_shutdown
                        && let Some(gap) = self.blocks_gap_partition.get_gap(&to)?
                    {
                        let interrupt = self.spawn_gap_filler(gap.from, gap.to, delay);
                        gaps_fillers.insert(to, Some(interrupt));
                    }
                    self.gaps_filling_in_progress = gaps_fillers.len();
                }
                NotificationOrGapResult::GapFilling(GapFillingProgress::Unfillable {
                    target: to,
                }) => {
                    // Older than the node keeps: retrying could never fill it.
                    loop {
                        let mut wtx = self.tx_keyspace.write_tx()?;
                        self.blocks_gap_partition.remove_gap_wtx(&mut wtx, &to);
                        if wtx.commit()?.is_ok() {
                            break;
                        }
                        warn!("conflict detected, retry removing gap");
                    }
                    gaps_fillers.remove(&to);
                    gap_failures.remove(&to);
                    self.gaps_filling_in_progress = gaps_fillers.len();
                    warn!(to = %to.to_hex_64(), self.gaps_filling_in_progress, "Dropped a gap the node no longer has");
                }
                NotificationOrGapResult::GapFilling(GapFillingProgress::Update {
                    target: to,
                    blocks,
                }) => {
                    let _span = info_span!("Gap Block Update", block = %to.to_hex_64()).entered();
                    debug!(to = %to.to_hex_64(), block_count = blocks.len(), "Processing gap filling update");
                    // It made progress: a later failure starts the backoff over.
                    gap_failures.remove(&to);
                    blocks.iter().try_for_each(|block| -> anyhow::Result<()> {
                        loop {
                            let mut wtx = self.tx_keyspace.write_tx()?;
                            self.handle_block(&mut wtx, block)?;
                            self.blocks_gap_partition.update_gap_wtx(
                                &mut wtx,
                                indexer_db::headers::block_gaps::BlockGap {
                                    from: block.header.hash.as_bytes(),
                                    to,
                                },
                            );
                            if wtx.commit()?.is_ok() {
                                break;
                            } else {
                                warn!("conflict detected, retry handling block")
                            }
                        }
                        self.send_sender_requests();

                        if !is_shutdown {
                            _ = self
                                .processed_block_tx
                                .send(block.header.as_ref().into())
                                .inspect_err(|_err| warn!("Error sending block notification"));
                        }
                        Ok(())
                    })?;
                }
                NotificationOrGapResult::GapFilling(GapFillingProgress::Finished {
                    target: to,
                    blocks,
                }) => {
                    let last_index = blocks.len() - 1; // todo is it possible that blocks are empty?
                    blocks.iter().enumerate().try_for_each(
                        |(idx, block)| -> anyhow::Result<()> {
                            if idx != last_index {
                                let _span = info_span!("Gap Block Update", block = %to.to_hex_64())
                                    .entered();
                                loop {
                                    let mut wtx = self.tx_keyspace.write_tx()?;
                                    self.handle_block(&mut wtx, block)?;
                                    self.blocks_gap_partition.update_gap_wtx(
                                        &mut wtx,
                                        indexer_db::headers::block_gaps::BlockGap {
                                            from: block.header.hash.as_bytes(),
                                            to,
                                        },
                                    );
                                    if wtx.commit()?.is_ok() {
                                        break;
                                    } else {
                                        warn!("conflict detected, retry handling block")
                                    }
                                }
                                self.send_sender_requests();
                                if !is_shutdown {
                                    _ = self
                                        .processed_block_tx
                                        .send(block.header.as_ref().into())
                                        .inspect_err(|_err| {
                                            warn!("Error sending block notification")
                                        });
                                }
                            } else {
                                let _span =
                                    info_span!("Gap Block Finishing", block = %to.to_hex_64())
                                        .entered();
                                loop {
                                    let mut wtx = self.tx_keyspace.write_tx()?;
                                    self.handle_block(&mut wtx, block)?;
                                    self.blocks_gap_partition.remove_gap_wtx(&mut wtx, &to);
                                    if wtx.commit()?.is_ok() {
                                        break;
                                    } else {
                                        warn!("conflict detected, retry handling block")
                                    }
                                }
                                self.send_sender_requests();
                                if !is_shutdown {
                                    _ = self
                                        .processed_block_tx
                                        .send(block.header.as_ref().into())
                                        .inspect_err(|_err| {
                                            warn!("Error sending block notification")
                                        });
                                }
                            }
                            Ok(())
                        },
                    )?;
                    gaps_fillers.remove(&to);
                    gap_failures.remove(&to);
                    self.gaps_filling_in_progress = gaps_fillers.len();
                    info!(
                        self.gaps_filling_in_progress,
                        "Gap filling finished successfully"
                    );
                }
            }
            if is_shutdown && gaps_fillers.is_empty() {
                info!("Block worker stopped");
                return Ok(());
            }
        }
    }

    pub fn handle_block(
        &mut self,
        wtx: &mut WriteTransaction,
        block: &RpcBlock,
    ) -> anyhow::Result<()> {
        // A retry after a conflict starts over.
        self.sender_requests.clear();
        self.gift_coins_written.get_mut().clear();
        if let Some((last_prune, cursor, gift_cursor)) = self.watched_prune_undo.take() {
            self.last_watched_prune = last_prune;
            self.watched_gc_cursor = cursor;
            self.gift_gc_cursor = gift_cursor;
        }
        let already_processed = self.block_compact_header_partition.insert_compact_header_wtx(
            wtx,
            block.header.hash.as_ref(),
            block.header.blue_work.to_le_bytes(),
            block.header.daa_score,
        )?;
        if already_processed {
            debug!(hash = %block.header.hash.as_bytes().to_hex_64(), "Skipping already processed block");
            return Ok(());
        }
        self.daa_index_partition.insert(
            block.header.daa_score,
            block.header.hash.as_bytes(),
            block.header.blue_work.to_be_bytes(),
        )?;
        debug!(hash = %block.header.hash.as_bytes().to_hex_64(), tx_count = block.transactions.len(), "Processing block transactions");
        self.prune_watched_spends(wtx)?;
        self.store_found_gift_coins(wtx);
        for tx in &block.transactions {
            self.handle_transaction(wtx, &block.header, tx)?;
        }
        self.shared_metrics.increment_blocks_processed();
        trace!(hash = %block.header.hash.as_bytes().to_hex_64(), "Block handled successfully");
        Ok(())
    }

    /// Ask for the senders that the block just committed is waiting on. Never blocks (the data
    /// source also waits on this thread) and drops nothing: the lookup channel is unbounded.
    fn send_sender_requests(&mut self) {
        // Called once the block committed: its prune pass and found gift coins stand.
        self.watched_prune_undo = None;
        self.found_gift_coins.clear();
        for (daa_score, tx_id) in self.sender_requests.drain(..) {
            if self
                .sender_lookup_tx
                .send(SenderLookup { daa_score, tx_id })
                .is_err()
            {
                // Only when the data source is gone (shutting down): the pending key stays, so
                // the next start asks again.
                warn!(tx_id = %tx_id.to_hex_64(), "Data source gone; sender lookup left for the next start");
            }
        }
    }

    /// Start a filler for the gap from `from` to `to`, after `delay`. Returns its interrupt.
    fn spawn_gap_filler(
        &self,
        from: [u8; 32],
        to: [u8; 32],
        delay: Duration,
    ) -> tokio::sync::oneshot::Sender<()> {
        let (interrupt_tx, interrupt_rx) = tokio::sync::oneshot::channel();
        let filler = BlockGapFiller::new(
            from,
            to,
            self.gap_result_tx.clone(),
            self.command_tx.clone(),
            interrupt_rx,
        )
        .with_start_delay(delay);
        self.runtime_handle.spawn(async move {
            _ = filler
                .sync()
                .await
                .inspect_err(|err| error!(%err, "Error in block gap filler"));
        });
        interrupt_tx
    }

    fn emit_push(&self, event: PushEvent) {
        if let Some(push_tx) = &self.push_tx
            && let Err(err) = push_tx.try_send(event)
        {
            warn!(?err, "Dropping push event; queue is full");
        }
    }

    /// Drop spent watched outpoints older than WATCHED_SPEND_RETENTION, at most once per
    /// WATCHED_PRUNE_INTERVAL.
    fn prune_watched_spends(&mut self, wtx: &mut WriteTransaction) -> anyhow::Result<()> {
        if self
            .last_watched_prune
            .is_some_and(|at| at.elapsed() < WATCHED_PRUNE_INTERVAL)
        {
            return Ok(());
        }
        self.watched_prune_undo = Some((
            self.last_watched_prune,
            self.watched_gc_cursor,
            self.gift_gc_cursor,
        ));
        self.last_watched_prune = Some(Instant::now());
        let cutoff_ms = unix_ms().saturating_sub(WATCHED_SPEND_RETENTION.as_millis() as u64);
        let expired = self
            .watched_outpoint_spend_partition
            .spent_before(cutoff_ms, WATCHED_PRUNE_BATCH)?;
        for spend in &expired {
            self.watched_outpoint_partition.remove_wtx(wtx, &spend.outpoint);
            self.watched_outpoint_spend_partition.remove_wtx(wtx, spend);
        }
        if !expired.is_empty() {
            debug!(count = expired.len(), "Pruned spent watched outpoints");
        }

        // Outputs paying an address no device watches any more are never needed: a spend from it
        // is no self-send for anyone. Swept a batch per pass, resuming where the last one stopped.
        let batch = self
            .watched_outpoint_partition
            .scan_after(self.watched_gc_cursor.as_ref(), WATCHED_PRUNE_BATCH)?;
        self.watched_gc_cursor = if batch.len() < WATCHED_PRUNE_BATCH {
            None
        } else {
            batch.last().map(|(key, _)| *key)
        };
        let mut unwatched = 0usize;
        for (key, address) in &batch {
            if !crate::watch_only_contains(address) && !crate::self_send_contains(address) {
                self.watched_outpoint_partition.remove_wtx(wtx, key);
                unwatched += 1;
            }
        }
        if unwatched > 0 {
            debug!(count = unwatched, "Removed watched outpoints of addresses no longer watched");
        }

        // Gift coins of links no device lists any more: opened, taken back, or forgotten.
        let batch = self
            .gift_outpoint_partition
            .scan_after(self.gift_gc_cursor.as_ref(), WATCHED_PRUNE_BATCH)?;
        self.gift_gc_cursor = if batch.len() < WATCHED_PRUNE_BATCH {
            None
        } else {
            batch.last().map(|(key, _)| *key)
        };
        let mut unlisted = 0usize;
        for (key, coin) in &batch {
            if !crate::gift_address_contains(&coin.address) {
                self.gift_outpoint_partition.remove_wtx(wtx, key);
                unlisted += 1;
            }
        }
        if unlisted > 0 {
            debug!(count = unlisted, "Removed gift coins of addresses no longer registered");
        }
        Ok(())
    }

    /// Writes the coins the push API found on newly registered gift addresses (paid before the
    /// device registered them), for the addresses still registered.
    fn store_found_gift_coins(&mut self, wtx: &mut WriteTransaction) {
        self.found_gift_coins.extend(crate::take_found_gift_coins());
        for (tx_id, index, address, amount) in &self.found_gift_coins {
            if crate::gift_address_contains(address) {
                self.gift_coins_written.get_mut().insert((*tx_id, *index));
                self.gift_outpoint_partition.insert_wtx(
                    wtx,
                    &WatchedOutpointKey {
                        tx_id: *tx_id,
                        index: (*index).into(),
                    },
                    &GiftCoin {
                        address: *address,
                        amount: (*amount).into(),
                    },
                );
            }
        }
    }

    /// Kaspa gift and invite links (GIFT_OPENED_PUSH.md): records each output paying a
    /// registered gift address, and holds a [`GiftOpenedEvent`] for a tx spending one of those
    /// coins until the tx is accepted (virtual_chain_processor `handle_vcc_addition` sends it).
    /// No-op while no device registered a gift address.
    fn note_gift_coins(
        &self,
        wtx: &mut WriteTransaction,
        tx: &RpcTransaction,
        tx_id: RpcTransactionId,
        daa: u64,
    ) -> anyhow::Result<()> {
        if crate::gift_addresses_empty()
            || tx.subnetwork_id == kaspa_consensus_core::subnets::SUBNETWORK_ID_COINBASE
        {
            return Ok(());
        }
        let tx_id_bytes = tx_id.as_bytes();
        let mut taken: Vec<(AddressPayload, u64)> = Vec::new();
        let mut spent: Vec<([u8; 32], u32)> = Vec::new();
        for input in &tx.inputs {
            let outpoint = WatchedOutpointKey {
                tx_id: input.previous_outpoint.transaction_id.as_bytes(),
                index: input.previous_outpoint.index.into(),
            };
            // Most inputs spend no gift coin: the committed state and this block's own coins say
            // so without a read through the write transaction (and its conflict tracking).
            if !self
                .gift_coins_written
                .borrow()
                .contains(&(outpoint.tx_id, outpoint.index.get()))
                && !self.gift_outpoint_partition.contains_committed(&outpoint)?
            {
                continue;
            }
            let Some(coin) = self.gift_outpoint_partition.get_wtx(wtx, &outpoint)? else {
                continue;
            };
            spent.push((outpoint.tx_id, outpoint.index.get()));
            match taken.iter_mut().find(|(address, _)| *address == coin.address) {
                Some((_, sum)) => *sum = sum.saturating_add(coin.amount.get()),
                None => taken.push((coin.address, coin.amount.get())),
            }
        }
        for (index, output) in tx.outputs.iter().enumerate() {
            let Ok(address) = AddressPayload::try_from(&output.script_public_key) else {
                continue;
            };
            if crate::gift_address_contains(&address) {
                self.gift_coins_written
                    .borrow_mut()
                    .insert((tx_id_bytes, index as u32));
                self.gift_outpoint_partition.insert_wtx(
                    wtx,
                    &WatchedOutpointKey {
                        tx_id: tx_id_bytes,
                        index: (index as u32).into(),
                    },
                    &GiftCoin {
                        address,
                        amount: output.value.into(),
                    },
                );
            }
        }
        if !taken.is_empty() {
            let outputs = tx
                .outputs
                .iter()
                .filter_map(|output| {
                    AddressPayload::try_from(&output.script_public_key)
                        .ok()
                        .map(|address| (address, output.value))
                })
                .collect();
            self.hold_gift_event(
                wtx,
                daa,
                GiftPushEvent::Opened(GiftOpenedEvent {
                    tx_id: tx_id_bytes,
                    taken,
                    spent,
                    outputs,
                }),
            );
        }
        Ok(())
    }

    /// Holds a gift push in the store, with the DAA score of the block it came in, until its tx
    /// is accepted (virtual_chain_processor `handle_vcc_addition` sends it). Another block
    /// carrying the same tx replaces it.
    fn hold_gift_event(&self, wtx: &mut WriteTransaction, daa: u64, event: GiftPushEvent) {
        let tx_id = event.tx_id();
        self.gift_outpoint_partition
            .hold_event_wtx(wtx, &tx_id, event.kind(), daa, &event.encode());
        crate::note_gift_pending(tx_id);
    }

    /// Gift Requests (GIFT_REQUEST_PUSH.md): holds a [`GiftRequestEvent`] for a tx asking a
    /// registered request pot for a gift, until the tx is accepted. A request spends one pot coin
    /// straight back to the pot through the covenant's `ask` entry, with a `kchat:1:giftask:`
    /// payload. The input's redeem script hashing to the pot's script proves the coin is the pot's.
    /// No-op while no device registered a pot.
    fn note_gift_request(
        &self,
        wtx: &mut WriteTransaction,
        tx: &RpcTransaction,
        tx_id: RpcTransactionId,
        daa: u64,
    ) {
        if crate::gift_request_pots_empty()
            || tx.inputs.len() != 1
            || tx.outputs.len() != 1
            || !tx.payload.starts_with(GIFT_REQUEST_PAYLOAD_PREFIX)
            || tx.payload.len() > GIFT_REQUEST_MAX_PAYLOAD
            || !tx.inputs[0].signature_script.starts_with(&GIFT_REQUEST_ASK_TAG)
        {
            return;
        }
        let script = &tx.outputs[0].script_public_key;
        let Ok(pot) = AddressPayload::try_from(script) else {
            return;
        };
        if !crate::gift_request_pot_contains(&pot) {
            return;
        }
        let Some(redeem_script) = last_push(&tx.inputs[0].signature_script) else {
            return;
        };
        if kaspa_txscript::pay_to_script_hash_script(redeem_script) != *script {
            return;
        }
        let tx_id_bytes = tx_id.as_bytes();
        self.hold_gift_event(
            wtx,
            daa,
            GiftPushEvent::Request(GiftRequestEvent {
                tx_id: tx_id_bytes,
                pot,
                payload: tx.payload.clone(),
            }),
        );
    }

    /// Address Activity: emit a [`FundsPushEvent`] when `tx` credits at least one watched (owned)
    /// address, and record each output paying one. The senders are the watched addresses whose
    /// outputs ANY input spends; a device watching one of them gets no push (a self-send,
    /// docs/KACHAT_WALLET_PUSH.md §1). An input missing from the map did not come from a watched
    /// address (or arrived before it was watched). The dispatcher does the per-device match,
    /// per-device summing and rate limiting. Cheap no-op when no device is watching
    /// (`watch_only_is_empty`).
    fn emit_funds_received(
        &self,
        wtx: &mut WriteTransaction,
        tx: &RpcTransaction,
        tx_id: RpcTransactionId,
        block_header: &RpcHeader,
    ) -> anyhow::Result<()> {
        let Some(funds_tx) = &self.push_funds_tx else {
            return Ok(());
        };
        if crate::watch_only_is_empty() {
            return Ok(());
        }
        let mut senders: Vec<AddressPayload> = Vec::new();
        let mut spent_at_ms = None;
        for input in &tx.inputs {
            let outpoint = WatchedOutpointKey {
                tx_id: input.previous_outpoint.transaction_id.as_bytes(),
                index: input.previous_outpoint.index.into(),
            };
            let Some(addr) = self.watched_outpoint_partition.get_wtx(wtx, &outpoint)? else {
                continue;
            };
            let spent_at_ms = *spent_at_ms.get_or_insert_with(unix_ms);
            self.watched_outpoint_spend_partition.insert_wtx(
                wtx,
                &WatchedOutpointSpendKey {
                    spent_at_ms: spent_at_ms.into(),
                    outpoint,
                },
            );
            if !senders.contains(&addr) {
                senders.push(addr);
            }
        }
        let tx_id_bytes = tx_id.as_bytes();
        let coinbase = tx.subnetwork_id == kaspa_consensus_core::subnets::SUBNETWORK_ID_COINBASE;
        let mut credited: Vec<(AddressPayload, u64)> = Vec::new();
        let mut coinbase_outpoints: Vec<(u32, AddressPayload)> = Vec::new();
        for (index, output) in tx.outputs.iter().enumerate() {
            let Ok(addr) = AddressPayload::try_from(&output.script_public_key) else {
                continue;
            };
            let credits = crate::watch_only_contains(&addr);
            // A chatting address of a watching device is recorded, not announced: spending it
            // later is a self-send (K_ALL_IN_ONE_PUSH.md §2). A coinbase's outputs are recorded
            // on acceptance: every merging block has one paying the miner, and only the accepted
            // one is ever spent, so the others' rows would never be pruned.
            if credits || crate::self_send_contains(&addr) {
                if coinbase {
                    coinbase_outpoints.push((index as u32, addr));
                } else {
                    self.watched_outpoint_partition.insert_wtx(
                        wtx,
                        &WatchedOutpointKey {
                            tx_id: tx_id_bytes,
                            index: (index as u32).into(),
                        },
                        &addr,
                    );
                }
            }
            if credits {
                credited.push((addr, output.value));
            }
        }
        let event = (!credited.is_empty()).then(|| FundsPushEvent {
            credited,
            senders,
            tx_id: tx_id_bytes,
            timestamp: block_header.timestamp,
            daa_score: block_header.daa_score,
            chat_tx: parse_sealed_operation(&tx.payload).is_some(),
        });
        // A coinbase is pushed and recorded when accepted, not on sighting
        // (RECEIVED_PUSH_COINBASE.md): virtual_chain_processor `handle_vcc_addition` does both.
        if coinbase {
            if event.is_some() || !coinbase_outpoints.is_empty() {
                crate::hold_coinbase_credit(
                    tx_id_bytes,
                    crate::HeldCoinbase {
                        event,
                        outpoints: coinbase_outpoints,
                    },
                );
            }
            return Ok(());
        }
        let Some(event) = event else {
            return Ok(());
        };
        if funds_tx.try_send(event).is_err() {
            warn!("Dropping funds push event; queue is full");
        }
        Ok(())
    }

    fn handle_transaction(
        &mut self,
        wtx: &mut WriteTransaction,
        block_header: &RpcHeader,
        tx: &RpcTransaction,
    ) -> anyhow::Result<()> {
        let tx_id = match &tx.verbose_data {
            Some(data) => data.transaction_id,
            None => Transaction::try_from(tx.clone())?.id(),
        };

        // Address Activity: notify on a tx crediting a watched (owned) address. Runs before the
        // sealed-operation gate so bare KAS transfers (no ciph_msg payload — they return just
        // below) are covered, and is fully inert when no device watches any owned address. NOTE:
        // this fires on block sighting (matching the message pushes here), not strictly on
        // acceptance; the dispatcher dedups by tx id, but a tx later reorged out of the selected
        // chain could yield a rare false "received" push.
        self.emit_funds_received(wtx, tx, tx_id, block_header)?;
        self.note_gift_coins(wtx, tx, tx_id, block_header.daa_score)?;
        self.note_gift_request(wtx, tx, tx_id, block_header.daa_score);

        // todo handle the case when tx has many operations
        let Some(op) = parse_sealed_operation(&tx.payload).inspect(|op| {
            trace!(%tx_id, kind = op.op_type_name(), "Parsed sealed operation");
        }) else {
            trace!(%tx_id, "No valid sealed operation found, skipping transaction");
            return Ok(());
        };

        let sender_outpoint = tx.inputs.first().unwrap().previous_outpoint;
        // The owner of the parent's output 0 this tx spends: its sender, if the tx is ever
        // accepted. A block can hold a tx that never is (a merged block's txs are only validated
        // when a chain block accepts them), so a forged spend would send as that owner. It only
        // picks the receiver and decides what is kept here; the records are written with the
        // sender unknown and resolved with it on acceptance (virtual_chain_processor
        // `ask_sender`), so nothing is pushed for a tx never accepted.
        let deferred_sender = if sender_outpoint.index == 0
            && let Some(acceptance_key) = self
                .tx_id_to_acceptance_partition
                .key_by_tx_id(sender_outpoint.transaction_id.as_ref())?
        {
            let parent_id = sender_outpoint.transaction_id.as_bytes();
            let owner = self.tx_output0_owner_partition.get_wtx(wtx, &parent_id)?;
            output0_owner(acceptance_key.receiver, owner)
        } else {
            None
        };
        // What the records are written with: the sender is never known at block sighting.
        let sender: Option<AddressPayload> = None;
        let (amount, receiver) = resolve_primary_receiver(&tx.outputs, deferred_sender)?;
        // A tx indexed again (another block holding it, or gap filling after a restart) keeps the
        // acceptance record of its first copy. The receiver is part of the acceptance key, and it
        // can differ the second time (the parent was indexed in between): two records for one tx
        // break every lookup by tx id. With the sender unknown now, the rows are filed under that
        // record's receiver too. With the sender known, the receiver computed now is the right
        // one; a first copy filed under the sender's change moves there when its sender resolves
        // (virtual_chain_processor `handle_sender_address`).
        let existing_receiver = self
            .tx_id_to_acceptance_partition
            .key_by_tx_id_wtx(wtx, &tx_id.as_bytes())?
            .map(|existing| existing.receiver);
        let (amount, receiver) = match existing_receiver {
            Some(existing) if deferred_sender.is_none() && existing != receiver => (
                output_amount(&tx.outputs, existing).unwrap_or(amount),
                existing,
            ),
            _ => (amount, receiver),
        };
        let acceptance_receiver = existing_receiver.unwrap_or(receiver);
        // The next tx spending our output 0 takes its owner as sender: note it when it isn't the
        // receiver (or isn't a standard address at all).
        let output0 = tx
            .outputs
            .first()
            .and_then(|output| AddressPayload::try_from(&output.script_public_key).ok());
        if output0 != Some(receiver) {
            self.tx_output0_owner_partition.insert_wtx(
                wtx,
                &tx_id.as_bytes(),
                &output0.unwrap_or_default(),
            );
        }
        debug!(receiver=?receiver, "Handling transaction");
        let mut entries: SmallVec<[_; 1]> = SmallVec::new();
        // Personal indexing mode: when an allowlist is configured, only store chat content that is
        // mine. Handshakes / 1:1 messages / payments / self-stash / group-control are matched by
        // address (sender or receiver). Group MESSAGES can't be matched by address — a group tx's
        // receiver is the sender's own change address — so they are matched by blinded group id OR
        // sender instead. With nothing configured, everything is stored (public default). The
        // acceptance record below is still written unconditionally so sender resolution for OTHER
        // (personal) transactions that spend these outputs keeps working.
        // With the sender not known yet, nothing can be checked: the record is stored, and the
        // sender resolution drops it if it isn't mine (virtual_chain_processor
        // `personal_keeps`). Checked against no sender, my own outgoing handshakes and payments
        // were never stored.
        // The sender taken from output 0 decides as the sender would: it is the sender of any
        // accepted copy of this tx (the tx id commits to the input it spends).
        let sender_pending = deferred_sender.is_none() && crate::personal_filtering_active();
        let store_content = sender_pending || match &op {
            SealedOperation::GroupMessageV1(gm) => {
                // Decode the blinded id for the allowlist check; if it's malformed, fall back to
                // the sender-is-mine half (the handler will reject the malformed id again at :896).
                let bid = decode_fixed_hex::<BLINDED_GROUP_ID_LEN>(gm.blinded_group_id).ok();
                match &bid {
                    Some(bid) => crate::personal_group_message_allows(deferred_sender.as_ref(), bid),
                    None => {
                        !crate::personal_filtering_active()
                            || deferred_sender.as_ref().is_some_and(crate::is_personal_address)
                    }
                }
            }
            // No-handshake messaging: a `dm` goes back to the SENDER's own address, so in personal
            // mode `personal_allows` (which matches sender/receiver) would drop an incoming dm
            // addressed to me — its only link to me is the inbox tag. Also keep it when the tag is
            // one of my personal addresses', so a recipient's personal indexer still discovers
            // requests. (A plain `comm` has `inbox_tag = None`, so this reduces to the default.)
            SealedOperation::ContextualMessageV1(cm) => {
                crate::personal_allows(deferred_sender.as_ref(), &receiver)
                    || cm
                        .inbox_tag
                        .and_then(|hex| decode_fixed_hex::<INBOX_TAG_LEN>(hex).ok())
                        .is_some_and(|tag| crate::is_personal_inbox_tag(&tag))
            }
            _ => crate::personal_allows(deferred_sender.as_ref(), &receiver),
        };
        // Address blocklist: nothing a blocked address sends is stored. A group message names
        // its sender's key, so it is caught even before the sender's address is known; any other
        // record with an unknown sender is caught when the sender resolves
        // (virtual_chain_processor `handle_sender_address`).
        // A tx already dropped for its sender (blocked, or not kept in personal mode; it came in
        // another block) is caught too.
        let blocked = deferred_sender.as_ref().is_some_and(crate::is_blocked_address)
            || crate::is_blocked_tx(&tx_id.as_bytes())
            || matches!(&op, SealedOperation::GroupMessageV1(gm)
                if decode_fixed_hex::<32>(gm.sender_pub).is_ok_and(|pk| crate::is_blocked_xonly(&pk)));
        let store_content = store_content && !blocked;
        if store_content {
        iter::once(op).try_for_each(|op| match op {
            SealedOperation::SealedMessageOrSealedHandshakeVNone(hk) => {
                self.handle_handshake(&mut entries, wtx, block_header, tx_id, hk, receiver, sender)
            }
            SealedOperation::SealedHandshakeV2(hk) => self.handle_handshake_v2(
                &mut entries,
                wtx,
                block_header,
                tx_id,
                hk,
                receiver,
                sender,
            ),
            SealedOperation::ContextualMessageV1(cm) => {
                self.handle_contextual_message(
                    &mut entries,
                    wtx,
                    sender,
                    block_header,
                    tx_id,
                    cm,
                    receiver,
                );
                Ok(())
            }
            SealedOperation::PaymentV1(pm) => self.handle_payment(
                &mut entries,
                wtx,
                block_header,
                tx_id,
                receiver,
                amount,
                pm,
                sender,
            ),
            SealedOperation::SelfStashV1(sss) => {
                self.handle_self_stash(
                    &mut entries,
                    wtx,
                    sender,
                    block_header,
                    tx_id,
                    sss,
                    receiver,
                );
                Ok(())
            }
            SealedOperation::GroupMessageV1(gm) => self.handle_group_message(
                &mut entries,
                wtx,
                block_header,
                tx_id,
                gm,
                sender,
                deferred_sender,
            ),
            SealedOperation::GroupControlV1(gc) => {
                self.handle_group_control(&mut entries, wtx, sender, block_header, tx_id, gc)
            }
        })?;
        }
        let previous = self.tx_id_to_acceptance_partition.insert_wtx(
            wtx,
            &AcceptanceKey {
                tx_id: tx_id.as_bytes(),
                receiver: acceptance_receiver,
            },
            &entries,
        )?;
        // With the sender unknown, the receiver may be the sender's own change at output 0. Note
        // where the records go if so (virtual_chain_processor `handle_sender_address`). Not when
        // an earlier copy of the tx is already resolved: its rows stay where they are, and these
        // must join them. In personal mode a tx with no other output (a group message, a
        // self-stash) notes its own receiver, so the sender resolution can tell it from a later
        // copy of a resolved tx and check it (virtual_chain_processor `personal_keeps`).
        if sender.is_none() && !entries.is_empty() && crate::personal_filtering_active() {
            crate::note_unresolved(tx_id.as_bytes(), block_header.daa_score);
        }
        // Resolved with it on acceptance, without asking the node.
        if let Some(deferred) = deferred_sender
            && !entries.is_empty()
        {
            self.tx_output0_owner_partition
                .defer_sender_wtx(wtx, &tx_id.as_bytes(), &deferred);
        }
        if deferred_sender.is_none()
            && !entries.is_empty()
            && previous.is_none_or(|previous| previous.has_entries)
            && let Some(alt) = alt_receiver(&tx.outputs, receiver).or_else(|| {
                crate::personal_filtering_active().then(|| AltReceiver {
                    receiver,
                    amount: amount.into(),
                })
            })
        {
            self.tx_alt_receiver_partition
                .insert_wtx(wtx, &tx_id.as_bytes(), &alt);
        }
        // The virtual chain processor asks for the sender when the tx is accepted. Entries
        // appended after that (the tx came again in another block) would wait forever: ask now.
        if !entries.is_empty()
            && let Some(previous) = previous
            && previous.is_accepted()
        {
            let daa_score = previous.header.accepting_daa.get();
            self.pending_sender_resolution_partition.insert_wtx(
                wtx,
                &PendingResolutionKey {
                    accepting_daa_score: daa_score.into(),
                    tx_id: tx_id.as_bytes(),
                },
            );
            self.sender_requests.push((daa_score, tx_id.as_bytes()));
        }
        Ok(())
    }

    fn select_input(&self) -> anyhow::Result<NotificationOrGapResult> {
        trace!("Waiting for new blocks or shutdown signal");
        Ok(flume::Selector::new()
            .recv(&self.notification_rx, |r| {
                r.map(NotificationOrGapResult::from)
            })
            .recv(&self.gap_result_rx, |r| {
                r.map(NotificationOrGapResult::from)
            })
            .wait()?)
    }

    /// Store the gap from the last live block before this start (the pruning point on a fresh
    /// database) to the sink. The connect then starts a filler for it and every stored gap.
    fn handle_first_connect(&mut self, sink: [u8; 32], pp: [u8; 32]) -> anyhow::Result<()> {
        let gap = match self.last_real_time_block()? {
            None => Some(BlockGap {
                from_block: pp,
                to_block: sink,
            }),
            Some(block) if block != sink => Some(BlockGap {
                from_block: block,
                to_block: sink,
            }),
            Some(_block) => None,
        };
        if let Some(gap) = gap {
            self.insert_gap(gap.from_block, gap.to_block)?;
        }
        Ok(())
    }

    fn last_real_time_block(&self) -> anyhow::Result<Option<[u8; 32]>> {
        self.metadata_partition.get_latest_block_cursor()
    }

    fn insert_gap(&self, from: [u8; 32], to: [u8; 32]) -> anyhow::Result<()> {
        self.blocks_gap_partition
            .add_gap(indexer_db::headers::block_gaps::BlockGap { from, to })
    }

    fn update_block(&self, wtx: &mut WriteTransaction, hash: [u8; 32]) {
        self.metadata_partition.set_latest_block_cursor(wtx, hash)
    }

    fn handle_handshake<const ENTRIES_LEN: usize, const KEY_SIZE: usize>(
        &self,
        entries: &mut SmallVec<[InsertionEntry<KEY_SIZE>; ENTRIES_LEN]>,
        wtx: &mut WriteTransaction,
        block: &RpcHeader,
        tx_id: RpcTransactionId,
        op: SealedMessageOrSealedHandshakeVNone,
        receiver: AddressPayload,
        sender: Option<AddressPayload>,
    ) -> anyhow::Result<()> {
        debug!(%tx_id, sender = ?sender, receiver = ?receiver, "Handling handshake transaction");
        self.tx_id_to_handshake_partition
            .insert_wtx(wtx, tx_id.as_ref(), op.sealed_hex);
        let hs_key = HandshakeKeyByReceiver {
            receiver,
            block_time: block.timestamp.into(),
            block_hash: block.hash.as_bytes(),
            version: 0,
            tx_id: tx_id.as_bytes(),
        };

        self.handshake_by_receiver_partition
            .insert_wtx(wtx, &hs_key, sender)?;
        let by_sender_key = HandshakeKeyBySender {
            sender: sender.unwrap_or_default(),
            block_time: hs_key.block_time,
            block_hash: hs_key.block_hash,
            receiver,
            version: hs_key.version,
            tx_id: hs_key.tx_id,
        };
        if let Some(sender) = sender {
            trace!(sender = ?sender, "Inserting handshake by sender");
            self.handshake_by_sender_partition
                .insert_wtx(wtx, &by_sender_key);
            self.emit_push(PushEvent {
                kind: PushEventKind::Handshake,
                watched_address: receiver,
                sender,
                receiver,
                alias: None,
                tx_id: tx_id.as_bytes(),
                amount: None,
                payload: Some(String::from_utf8_lossy(op.sealed_hex).to_string()),
                timestamp: block.timestamp,
                daa_score: block.daa_score,
                blinded_group_id: None,
                group_control_recipient: None,
                inbox_tag: None,
            });
        } else {
            trace!("No sender resolved for handshake");
            entries.push(InsertionEntry {
                partition_id: PartitionId::HandshakeByReceiver,
                action: Action::UpdateValueSender,
                partition_key: SmallVec::from_slice(hs_key.as_bytes()),
            });
            entries.push(InsertionEntry {
                partition_id: PartitionId::HandshakeBySender,
                action: Action::InsertByKeySender,
                partition_key: SmallVec::from_slice(by_sender_key.as_bytes()),
            });
        }
        Ok(())
    }

    fn handle_handshake_v2<const ENTRIES_LEN: usize, const KEY_SIZE: usize>(
        &self,
        entries: &mut SmallVec<[InsertionEntry<KEY_SIZE>; ENTRIES_LEN]>,
        wtx: &mut WriteTransaction,
        block: &RpcHeader,
        tx_id: RpcTransactionId,
        op: SealedHandshakeV2,
        receiver: AddressPayload,
        sender: Option<AddressPayload>,
    ) -> anyhow::Result<()> {
        debug!(%tx_id, sender = ?sender, receiver = ?receiver, "Handling handshake v2 transaction");
        self.tx_id_to_handshake_partition
            .insert_wtx(wtx, tx_id.as_ref(), op.sealed_hex);
        let hs_key = HandshakeKeyByReceiver {
            receiver,
            block_time: block.timestamp.into(),
            block_hash: block.hash.as_bytes(),
            version: 2,
            tx_id: tx_id.as_bytes(),
        };
        self.handshake_by_receiver_partition
            .insert_wtx(wtx, &hs_key, sender)?;
        let by_sender_key = HandshakeKeyBySender {
            sender: sender.unwrap_or_default(),
            block_time: hs_key.block_time,
            block_hash: hs_key.block_hash,
            receiver,
            version: hs_key.version,
            tx_id: hs_key.tx_id,
        };
        if let Some(sender) = sender {
            trace!(sender = ?sender, "Inserting handshake v2 by sender");
            self.handshake_by_sender_partition
                .insert_wtx(wtx, &by_sender_key);
            self.emit_push(PushEvent {
                kind: PushEventKind::Handshake,
                watched_address: receiver,
                sender,
                receiver,
                alias: None,
                tx_id: tx_id.as_bytes(),
                amount: None,
                payload: Some(String::from_utf8_lossy(op.sealed_hex).to_string()),
                timestamp: block.timestamp,
                daa_score: block.daa_score,
                blinded_group_id: None,
                group_control_recipient: None,
                inbox_tag: None,
            });
        } else {
            trace!("No sender resolved for handshake v2");
            entries.push(InsertionEntry {
                partition_id: PartitionId::HandshakeBySender,
                action: Action::InsertByKeySender,
                partition_key: SmallVec::from_slice(by_sender_key.as_bytes()),
            });
            entries.push(InsertionEntry {
                partition_id: PartitionId::HandshakeByReceiver,
                action: Action::UpdateValueSender,
                partition_key: SmallVec::from_slice(hs_key.as_bytes()),
            });
        }
        Ok(())
    }

    fn handle_contextual_message<const ENTRIES_LEN: usize, const KEY_SIZE: usize>(
        &self,
        entries: &mut SmallVec<[InsertionEntry<KEY_SIZE>; ENTRIES_LEN]>,
        wtx: &mut WriteTransaction,
        sender: Option<AddressPayload>,
        header: &RpcHeader,
        tx_id: RpcTransactionId,
        cm: SealedContextualMessageV1,
        receiver: AddressPayload,
    ) {
        debug!(%tx_id, sender = ?sender, receiver = ?receiver, alias = %cm.alias.to_hex(), "Handling contextual message");
        let alias_string = String::from_utf8_lossy(cm.alias).to_string();
        let mut alias = [0u8; 16];
        let len = cm.alias.len().min(16);
        alias[..len].copy_from_slice(&cm.alias[..len]);
        self.tx_id_to_contextual_message_partition
            .insert_wtx(wtx, tx_id.as_ref(), cm.sealed_hex);
        let cmk = ContextualMessageBySenderKey {
            sender: sender.unwrap_or_default(),
            alias,
            block_time: header.timestamp.into(),
            block_hash: header.hash.as_bytes(),
            receiver,
            version: 1,
            tx_id: tx_id.as_bytes(),
        };
        if sender.is_some() {
            self.contextual_message_by_sender_partition
                .insert(wtx, &cmk);
            if let Some(sender) = sender {
                self.emit_push(PushEvent {
                    kind: PushEventKind::Contextual,
                    watched_address: sender,
                    sender,
                    receiver,
                    alias: Some(alias_string),
                    tx_id: tx_id.as_bytes(),
                    amount: None,
                    payload: Some(String::from_utf8_lossy(cm.sealed_hex).to_string()),
                    timestamp: header.timestamp,
                    daa_score: header.daa_score,
                    blinded_group_id: None,
                    group_control_recipient: None,
                    inbox_tag: None,
                });
            }
        } else {
            entries.push(InsertionEntry {
                partition_id: PartitionId::ContextualMessageBySender,
                action: Action::InsertByKeySender,
                partition_key: SmallVec::from_slice(cmk.as_bytes()),
            })
        }

        // No-handshake messaging (KaChat 5.2): a `dm` additionally files itself by the recipient's
        // inbox tag so the recipient can discover it without a handshake. The key is written now;
        // the sender value is filled now if resolved, otherwise deferred like HandshakeByReceiver.
        if let Some(tag_hex) = cm.inbox_tag {
            match decode_fixed_hex::<INBOX_TAG_LEN>(tag_hex) {
                Ok(inbox_tag) => {
                    let ik = ContextualMessageByInboxKey {
                        inbox_tag,
                        block_time: header.timestamp.into(),
                        tx_id: tx_id.as_bytes(),
                    };
                    if let Err(e) =
                        self.contextual_message_by_inbox_partition
                            .insert_wtx(wtx, &ik, sender)
                    {
                        warn!(%tx_id, error = %e, "Failed to index dm by inbox tag");
                    }
                    match sender {
                        // Sender known now: notify the recipient's devices (routed by inbox tag).
                        // When the sender is still unresolved the push is emitted at resolution, in
                        // the ContextualMessageByInbox arm of the virtual chain processor.
                        Some(sender) => self.emit_push(PushEvent {
                            kind: PushEventKind::Contextual,
                            watched_address: receiver,
                            sender,
                            receiver,
                            alias: None,
                            tx_id: tx_id.as_bytes(),
                            amount: None,
                            payload: Some(String::from_utf8_lossy(cm.sealed_hex).to_string()),
                            timestamp: header.timestamp,
                            daa_score: header.daa_score,
                            blinded_group_id: None,
                            group_control_recipient: None,
                            inbox_tag: Some(inbox_tag),
                        }),
                        None => entries.push(InsertionEntry {
                            partition_id: PartitionId::ContextualMessageByInbox,
                            action: Action::UpdateValueSender,
                            partition_key: SmallVec::from_slice(ik.as_bytes()),
                        }),
                    }
                }
                Err(e) => warn!(%tx_id, error = %e, "dm inbox tag failed to decode; skipping inbox index"),
            }
        }
    }

    fn handle_payment<const ENTRIES_LEN: usize, const KEY_SIZE: usize>(
        &self,
        entries: &mut SmallVec<[InsertionEntry<KEY_SIZE>; ENTRIES_LEN]>,
        wtx: &mut WriteTransaction,
        header: &RpcHeader,
        tx_id: RpcTransactionId,
        receiver: AddressPayload,
        amount: u64,
        pm: SealedPaymentV1,
        sender: Option<AddressPayload>,
    ) -> anyhow::Result<()> {
        debug!(%tx_id, sender = ?sender, receiver = ?receiver, amount, "Handling payment transaction");
        self.tx_id_to_payment_partition
            .insert_wtx(wtx, tx_id.as_ref(), amount, pm.sealed_hex)?;
        let pm_key = PaymentKeyByReceiver {
            receiver,
            block_time: header.timestamp.into(),
            block_hash: header.hash.as_bytes(),
            version: 0,
            tx_id: tx_id.as_bytes(),
        };
        self.payment_by_receiver_partition
            .insert_wtx(wtx, &pm_key, sender)?;
        let by_sender_key = PaymentKeyBySender {
            sender: sender.unwrap_or_default(),
            block_time: pm_key.block_time,
            block_hash: pm_key.block_hash,
            receiver,
            version: pm_key.version,
            tx_id: pm_key.tx_id,
        };
        if let Some(sender) = sender {
            trace!(sender = ?sender, "Inserting payment by sender");
            self.payment_by_sender_partition
                .insert_wtx(wtx, &by_sender_key);
            // A tip is pushed like any payment (KAPOSTS_INDEXER.md 5.11): the push service
            // gives it the tip's tx id as collapse id, so the KaPosts "tipped your post" push
            // replaces it on the phone, and it still arrives when that one never does (IDX-028).
            if sender != receiver {
                self.emit_push(PushEvent {
                    kind: PushEventKind::Payment,
                    watched_address: receiver,
                    sender,
                    receiver,
                    alias: None,
                    tx_id: tx_id.as_bytes(),
                    amount: Some(amount),
                    payload: Some(String::from_utf8_lossy(pm.sealed_hex).to_string()),
                    timestamp: header.timestamp,
                    daa_score: header.daa_score,
                    blinded_group_id: None,
                    group_control_recipient: None,
                    inbox_tag: None,
                });
            } else {
                trace!(sender = ?sender, "Skipping payment push: receiver matches sender");
            }
        } else {
            trace!("No sender resolved for payment");
            entries.push(InsertionEntry {
                partition_id: PartitionId::PaymentByReceiver,
                action: Action::UpdateValueSender,
                partition_key: SmallVec::from_slice(pm_key.as_bytes()),
            });
            entries.push(InsertionEntry {
                partition_id: PartitionId::PaymentBySender,
                action: Action::InsertByKeySender,
                partition_key: SmallVec::from_slice(by_sender_key.as_bytes()),
            });
        }
        Ok(())
    }

    fn handle_self_stash<const ENTRIES_LEN: usize, const KEY_SIZE: usize>(
        &self,
        entries: &mut SmallVec<[InsertionEntry<KEY_SIZE>; ENTRIES_LEN]>,
        wtx: &mut WriteTransaction,
        sender: Option<AddressPayload>,
        block_header: &RpcHeader,
        tx_id: RpcTransactionId,
        sss: SealedSelfStashV1,
        _receiver: AddressPayload,
    ) {
        let self_stash_alias = sss.key.and_then(parse_self_stash_alias);
        self.tx_id_to_self_stash_partition
            .insert_wtx(wtx, tx_id.as_ref(), sss.sealed_hex);
        let key = SelfStashKeyByOwner {
            owner: sender.unwrap_or_default(),
            scope: SelfStashScope::from(sss.key.unwrap_or_default()),
            block_time: block_header.timestamp.into(),
            block_hash: block_header.hash.as_bytes(),
            version: 1,
            tx_id: tx_id.as_bytes(),
        };
        if sender.is_some() {
            self.self_stash_by_owner_partition.insert_wtx(wtx, &key);
            if let Some(sender) = sender {
                self.emit_push(PushEvent {
                    kind: PushEventKind::SelfStash,
                    watched_address: sender,
                    sender,
                    receiver: AddressPayload::default(),
                    alias: self_stash_alias,
                    tx_id: tx_id.as_bytes(),
                    amount: None,
                    payload: Some(String::from_utf8_lossy(sss.sealed_hex).to_string()),
                    timestamp: block_header.timestamp,
                    daa_score: block_header.daa_score,
                    blinded_group_id: None,
                    group_control_recipient: None,
                    inbox_tag: None,
                });
            }
        } else {
            entries.push(InsertionEntry {
                partition_id: PartitionId::SelfStashByOwner,
                action: Action::InsertByKeySender,
                partition_key: SmallVec::from_slice(key.as_bytes()),
            });
        }
    }

    fn handle_group_message<const ENTRIES_LEN: usize, const KEY_SIZE: usize>(
        &self,
        entries: &mut SmallVec<[InsertionEntry<KEY_SIZE>; ENTRIES_LEN]>,
        wtx: &mut WriteTransaction,
        block: &RpcHeader,
        tx_id: RpcTransactionId,
        op: SealedGroupMessageV1,
        sender: Option<AddressPayload>,
        deferred_sender: Option<AddressPayload>,
    ) -> anyhow::Result<()> {
        debug!(%tx_id, sender = ?sender, "Handling group message transaction");
        let blinded_group_id = decode_fixed_hex::<BLINDED_GROUP_ID_LEN>(op.blinded_group_id)?;
        let sender_pubkey = decode_fixed_hex::<32>(op.sender_pub)?;
        let key = GroupMessageKeyByBlindedGroupId {
            blinded_group_id,
            block_time: block.timestamp.into(),
            block_hash: block.hash.as_bytes(),
            version: 1,
            tx_id: tx_id.as_bytes(),
        };

        // The sender the tx will have if accepted already tells a forged sender_pub. The blinded
        // id is bound to the sender on acceptance (virtual_chain_processor
        // `handle_sender_address`), never here: a copy of a fresh id in a block that is never
        // accepted locked its owner out.
        if let Some(sender) = sender.or(deferred_sender)
            && !sender.matches_xonly_pubkey(&sender_pubkey)
        {
            warn!(%tx_id, "Rejecting group message: embedded sender_pub does not match transaction sender");
            return Ok(());
        }

        self.tx_id_to_group_message_partition
            .insert_wtx(wtx, tx_id.as_ref(), op.sealed_hex);
        self.group_message_by_blinded_group_id_partition
            .insert_wtx(wtx, &key, sender)?;
        if let Some(sender) = sender {
            self.emit_push(PushEvent {
                kind: PushEventKind::GroupMessage,
                watched_address: AddressPayload::default(),
                sender,
                receiver: AddressPayload::default(),
                alias: None,
                tx_id: tx_id.as_bytes(),
                amount: None,
                payload: Some(String::from_utf8_lossy(op.sealed_hex).to_string()),
                timestamp: block.timestamp,
                daa_score: block.daa_score,
                blinded_group_id: Some(blinded_group_id),
                group_control_recipient: None,
                inbox_tag: None,
            });
        } else {
            trace!("No sender resolved for group message");
            entries.push(InsertionEntry {
                partition_id: PartitionId::GroupMessageByBlindedGroupId,
                action: Action::UpdateValueSender,
                partition_key: SmallVec::from_slice(key.as_bytes()),
            });
        }
        Ok(())
    }

    fn handle_group_control<const ENTRIES_LEN: usize, const KEY_SIZE: usize>(
        &self,
        entries: &mut SmallVec<[InsertionEntry<KEY_SIZE>; ENTRIES_LEN]>,
        wtx: &mut WriteTransaction,
        sender: Option<AddressPayload>,
        block_header: &RpcHeader,
        tx_id: RpcTransactionId,
        gc: SealedGroupControlV1,
    ) -> anyhow::Result<()> {
        debug!(%tx_id, sender = ?sender, "Handling group control transaction");
        let recipient = gc
            .recipient_pubkey
            .map(decode_fixed_hex::<32>)
            .transpose()?
            .map(AddressPayload::from_xonly_pubkey);
        self.tx_id_to_group_control_partition
            .insert_wtx(wtx, tx_id.as_ref(), gc.encrypted_payload);
        let key = GroupControlKeyBySender {
            sender: sender.unwrap_or_default(),
            block_time: block_header.timestamp.into(),
            block_hash: block_header.hash.as_bytes(),
            version: 1,
            tx_id: tx_id.as_bytes(),
            recipient: recipient.unwrap_or_default(),
        };
        if let Some(recipient) = recipient {
            let recipient_key = GroupControlKeyByRecipient {
                recipient,
                block_time: key.block_time,
                block_hash: key.block_hash,
                version: key.version,
                tx_id: key.tx_id,
            };
            self.group_control_by_recipient_partition
                .insert_wtx(wtx, &recipient_key, sender)?;
            if sender.is_none() {
                entries.push(InsertionEntry {
                    partition_id: PartitionId::GroupControlByRecipient,
                    action: Action::UpdateValueSender,
                    partition_key: SmallVec::from_slice(recipient_key.as_bytes()),
                });
            }
        }

        if let Some(sender) = sender {
            self.group_control_by_sender_partition.insert_wtx(wtx, &key);
            self.emit_push(PushEvent {
                kind: PushEventKind::GroupControl,
                watched_address: sender,
                sender,
                receiver: recipient.unwrap_or_default(),
                alias: None,
                tx_id: tx_id.as_bytes(),
                amount: None,
                payload: Some(String::from_utf8_lossy(gc.encrypted_payload).to_string()),
                timestamp: block_header.timestamp,
                daa_score: block_header.daa_score,
                blinded_group_id: None,
                group_control_recipient: recipient,
                inbox_tag: None,
            });
        } else {
            trace!("No sender resolved for group control");
            entries.push(InsertionEntry {
                partition_id: PartitionId::GroupControlBySender,
                action: Action::InsertByKeySender,
                partition_key: SmallVec::from_slice(key.as_bytes()),
            });
        }
        Ok(())
    }
}

/// Interrupt every running gap filler. Their entries stay until each reports that it stopped.
fn interrupt_gap_fillers(
    gaps_fillers: &mut HashMap<[u8; 32], Option<tokio::sync::oneshot::Sender<()>>>,
) {
    for interrupt_tx in gaps_fillers.values_mut().filter_map(Option::take) {
        info!("send interruption signal");
        let _ = interrupt_tx
            .send(())
            .inspect_err(|_err| error!("Error sending interrupt to block gap filler"));
    }
}

/// How long a gap waits before its filler starts again after `failures` errors in a row.
fn gap_retry_delay(failures: usize) -> Duration {
    const DELAYS: [Duration; 4] = [
        Duration::from_secs(5),
        Duration::from_secs(15),
        Duration::from_secs(60),
        Duration::from_secs(5 * 60),
    ];
    DELAYS[failures.saturating_sub(1).min(DELAYS.len() - 1)]
}

/// The data of a push-only script's last push: a P2SH signature script's redeem script. None when
/// the script is malformed, holds a non-push opcode, or ends with a small-number opcode.
fn last_push(script: &[u8]) -> Option<&[u8]> {
    let mut rest = script;
    let mut last = None;
    while let Some((&opcode, tail)) = rest.split_first() {
        let (len, tail) = match opcode {
            0x00 => (0, tail),
            0x01..=0x4b => (opcode as usize, tail),
            0x4c => (*tail.first()? as usize, &tail[1..]),
            0x4d => (u16::from_le_bytes(tail.get(..2)?.try_into().ok()?) as usize, &tail[2..]),
            0x4e => (u32::from_le_bytes(tail.get(..4)?.try_into().ok()?) as usize, &tail[4..]),
            0x4f | 0x51..=0x60 => {
                last = None;
                rest = tail;
                continue;
            }
            _ => return None,
        };
        last = Some(tail.get(..len)?);
        rest = &tail[len..];
    }
    last
}

fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn decode_fixed_hex<const N: usize>(hex_bytes: &[u8]) -> anyhow::Result<[u8; N]> {
    if hex_bytes.len() != N * 2 {
        anyhow::bail!(
            "unexpected hex field length: expected {}, got {}",
            N * 2,
            hex_bytes.len()
        );
    }
    let mut out = [0u8; N];
    faster_hex::hex_decode(hex_bytes, &mut out)?;
    Ok(out)
}

/// The owner of a parent tx's output 0: the recorded one when there is a record (empty = not a
/// standard address, so unknown), otherwise the parent's receiver.
fn output0_owner(
    parent_receiver: AddressPayload,
    recorded: Option<AddressPayload>,
) -> Option<AddressPayload> {
    match recorded {
        Some(owner) if owner == AddressPayload::default() => None,
        Some(owner) => Some(owner),
        None => Some(parent_receiver),
    }
}

/// What the first output paying `address` pays.
fn output_amount(outputs: &[RpcTransactionOutput], address: AddressPayload) -> Option<u64> {
    outputs.iter().find_map(|output| {
        AddressPayload::try_from(&output.script_public_key)
            .ok()
            .filter(|addr| *addr == address)
            .map(|_| output.value)
    })
}

/// The receiver if `receiver` turns out to be the sender: the first standard output paying
/// someone else, as `resolve_primary_receiver` would pick with the sender known.
fn alt_receiver(outputs: &[RpcTransactionOutput], receiver: AddressPayload) -> Option<AltReceiver> {
    outputs.iter().find_map(|output| {
        AddressPayload::try_from(&output.script_public_key)
            .ok()
            .filter(|addr| *addr != receiver)
            .map(|addr| AltReceiver {
                receiver: addr,
                amount: output.value.into(),
            })
    })
}

fn resolve_primary_receiver(
    outputs: &[RpcTransactionOutput],
    sender: Option<AddressPayload>,
) -> anyhow::Result<(u64, AddressPayload)> {
    let mut parsed = Vec::new();
    for output in outputs {
        if let Ok(addr) = AddressPayload::try_from(&output.script_public_key) {
            parsed.push((output.value, addr));
        }
    }

    if parsed.is_empty() {
        return Ok((0, AddressPayload::default()));
    }

    if let Some(sender_addr) = sender
        && let Some((amount, addr)) = parsed.iter().find(|(_, addr)| *addr != sender_addr)
    {
        return Ok((*amount, *addr));
    }

    Ok(parsed[0])
}

impl Drop for BlockProcessor {
    fn drop(&mut self) {
        debug!(self.gaps_filling_in_progress, "Dropping block processor");
        _ = self
            .command_tx
            .send_blocking(Command::MarkBlockSenderClosed)
            .inspect_err(|_| error!("Error sending command to mark block sender closed"));
    }
}

#[derive(Debug)]
enum NotificationOrGapResult {
    Notification(BlockNotification),
    GapFilling(GapFillingProgress),
}

impl From<BlockNotification> for NotificationOrGapResult {
    fn from(value: BlockNotification) -> Self {
        Self::Notification(value)
    }
}

impl From<GapFillingProgress> for NotificationOrGapResult {
    fn from(value: GapFillingProgress) -> Self {
        Self::GapFilling(value)
    }
}

#[cfg(test)]
mod sender_tests {
    use super::*;

    fn addr(byte: u8) -> AddressPayload {
        AddressPayload::from_xonly_pubkey([byte; 32])
    }

    #[test]
    fn spending_change_at_output_0_is_not_sent_by_the_receiver() {
        let (mallory, victim) = (addr(1), addr(2));
        // T1 paid [Mallory change, Victim dust]: its receiver is Victim, but output 0 is
        // Mallory's, and a tx spending it is Mallory's.
        assert_eq!(output0_owner(victim, Some(mallory)), Some(mallory));
        // Ordered [receiver, change], or indexed before the record existed: the receiver.
        assert_eq!(output0_owner(victim, None), Some(victim));
        // Output 0 pays no standard address: unknown, left to the node.
        assert_eq!(output0_owner(victim, Some(AddressPayload::default())), None);
    }
}

#[cfg(test)]
mod reindex_tests {
    use super::*;
    use indexer_db::processing::watched_outpoints::WatchedOutpointPartition;
    use kaspa_consensus_core::BlueWorkType;
    use kaspa_consensus_core::subnets::{SUBNETWORK_ID_COINBASE, SUBNETWORK_ID_NATIVE};
    use kaspa_consensus_core::tx::ScriptPublicKey;
    use kaspa_rpc_core::{
        RpcHash, RpcTransactionInput, RpcTransactionOutpoint, RpcTransactionVerboseData,
    };

    fn addr(byte: u8) -> AddressPayload {
        AddressPayload::from_xonly_pubkey([byte; 32])
    }

    /// Pay-to-pubkey script of `addr(byte)`.
    fn p2pk(byte: u8) -> ScriptPublicKey {
        let mut script = vec![0x20];
        script.extend_from_slice(&[byte; 32]);
        script.push(0xac);
        ScriptPublicKey::from_vec(0, script)
    }

    fn tx(id: u8, parent: (u8, u32), outputs: &[(u8, u64)], payload: &[u8]) -> RpcTransaction {
        RpcTransaction {
            version: 0,
            inputs: vec![RpcTransactionInput {
                previous_outpoint: RpcTransactionOutpoint {
                    transaction_id: RpcHash::from_bytes([parent.0; 32]),
                    index: parent.1,
                },
                signature_script: Vec::new(),
                sequence: 0,
                sig_op_count: 1,
                verbose_data: None,
            }],
            outputs: outputs
                .iter()
                .map(|(byte, value)| RpcTransactionOutput {
                    value: *value,
                    script_public_key: p2pk(*byte),
                    verbose_data: None,
                })
                .collect(),
            lock_time: 0,
            subnetwork_id: SUBNETWORK_ID_NATIVE,
            gas: 0,
            payload: payload.to_vec(),
            mass: 0,
            verbose_data: Some(RpcTransactionVerboseData {
                transaction_id: RpcHash::from_bytes([id; 32]),
                hash: RpcHash::from_bytes([id; 32]),
                compute_mass: 0,
                block_hash: RpcHash::from_bytes([0; 32]),
                block_time: 0,
            }),
        }
    }

    fn block(hash: u8, transactions: Vec<RpcTransaction>) -> RpcBlock {
        RpcBlock {
            header: RpcHeader {
                hash: RpcHash::from_bytes([hash; 32]),
                version: 1,
                parents_by_level: Vec::new(),
                hash_merkle_root: RpcHash::from_bytes([0; 32]),
                accepted_id_merkle_root: RpcHash::from_bytes([0; 32]),
                utxo_commitment: RpcHash::from_bytes([0; 32]),
                timestamp: 1_000 + hash as u64,
                bits: 0,
                nonce: 0,
                daa_score: 100 + hash as u64,
                blue_work: BlueWorkType::from_u64(hash as u64),
                blue_score: 0,
                pruning_point: RpcHash::from_bytes([0; 32]),
            },
            transactions,
            verbose_data: None,
        }
    }

    struct Harness {
        _dir: tempfile::TempDir,
        _runtime: tokio::runtime::Runtime,
        ks: TxKeyspace,
        processor: BlockProcessor,
        lookups: flume::Receiver<SenderLookup>,
        _commands: workflow_core::channel::Receiver<Command>,
        _funds_rx: flume::Receiver<FundsPushEvent>,
        _channels: (
            flume::Sender<BlockNotification>,
            flume::Receiver<CompactHeader>,
        ),
    }

    impl Harness {
        fn new() -> Self {
            let dir = tempfile::tempdir().expect("temporary database directory");
            let ks = fjall::Config::new(dir.path())
                .open_transactional()
                .expect("keyspace");
            let runtime = tokio::runtime::Builder::new_current_thread()
                .build()
                .expect("runtime");
            let (notification_tx, notification_rx) = flume::bounded(1);
            let (gap_result_tx, gap_result_rx) = flume::bounded(1);
            let (processed_block_tx, processed_block_rx) = flume::bounded(64);
            let (command_tx, commands) = workflow_core::channel::bounded(64);
            let (lookup_tx, lookups) = crate::data_source::sender_lookup_channel();
            let (funds_tx, funds_rx) = flume::bounded(64);
            let processor = BlockProcessor::builder()
                .notification_rx(notification_rx)
                .gap_result_rx(gap_result_rx)
                .gap_result_tx(gap_result_tx)
                .processed_block_tx(processed_block_tx)
                .command_tx(command_tx)
                .sender_lookup_tx(lookup_tx)
                .tx_keyspace(ks.clone())
                .blocks_gap_partition(BlockGapsPartition::new(&ks).unwrap())
                .runtime_handle(runtime.handle().clone())
                .metadata_partition(MetadataPartition::new(&ks).unwrap())
                .block_compact_header_partition(BlockCompactHeaderPartition::new(&ks).unwrap())
                .daa_index_partition(DaaIndexPartition::new(&ks).unwrap())
                .handshake_by_receiver_partition(HandshakeByReceiverPartition::new(&ks).unwrap())
                .handshake_by_sender_partition(HandshakeBySenderPartition::new(&ks).unwrap())
                .tx_id_to_handshake_partition(TxIdToHandshakePartition::new(&ks).unwrap())
                .contextual_message_by_sender_partition(
                    ContextualMessageBySenderPartition::new(&ks).unwrap(),
                )
                .contextual_message_by_inbox_partition(
                    ContextualMessageByInboxPartition::new(&ks).unwrap(),
                )
                .tx_id_to_contextual_message_partition(
                    TxIdToContextualMessagePartition::new(&ks).unwrap(),
                )
                .tx_id_to_self_stash_partition(TxIdToSelfStashPartition::new(&ks).unwrap())
                .self_stash_by_owner_partition(SelfStashByOwnerPartition::new(&ks).unwrap())
                .payment_by_receiver_partition(PaymentByReceiverPartition::new(&ks).unwrap())
                .payment_by_sender_partition(PaymentBySenderPartition::new(&ks).unwrap())
                .tx_id_to_payment_partition(TxIdToPaymentPartition::new(&ks).unwrap())
                .group_message_by_blinded_group_id_partition(
                    GroupMessageByBlindedGroupIdPartition::new(&ks).unwrap(),
                )
                .tx_id_to_group_message_partition(TxIdToGroupMessagePartition::new(&ks).unwrap())
                .group_control_by_sender_partition(GroupControlBySenderPartition::new(&ks).unwrap())
                .group_control_by_recipient_partition(
                    GroupControlByRecipientPartition::new(&ks).unwrap(),
                )
                .tx_id_to_group_control_partition(TxIdToGroupControlPartition::new(&ks).unwrap())
                .tx_id_to_acceptance_partition(TxIDToAcceptancePartition::new(&ks).unwrap())
                .tx_output0_owner_partition(TxOutput0OwnerPartition::new(&ks).unwrap())
                .tx_alt_receiver_partition(TxAltReceiverPartition::new(&ks).unwrap())
                .pending_sender_resolution_partition(
                    PendingSenderResolutionPartition::new(&ks).unwrap(),
                )
                .shared_metrics(crate::metrics::create_shared_metrics())
                .push_funds_tx(funds_tx)
                .watched_outpoint_partition(WatchedOutpointPartition::new(&ks).unwrap())
                .watched_outpoint_spend_partition(WatchedOutpointSpendPartition::new(&ks).unwrap())
                .gift_outpoint_partition(indexer_db::processing::gift_outpoints::GiftOutpointPartition::new(&ks).unwrap())
                .build();
            Self {
                _dir: dir,
                _runtime: runtime,
                ks,
                processor,
                lookups,
                _commands: commands,
                _funds_rx: funds_rx,
                _channels: (notification_tx, processed_block_rx),
            }
        }

        /// Write a block the way `process` does: one transaction, then the sender lookups.
        fn index(&mut self, block: &RpcBlock) {
            let mut wtx = self.ks.write_tx().unwrap();
            self.processor.handle_block(&mut wtx, block).unwrap();
            wtx.commit().unwrap().unwrap();
            self.processor.send_sender_requests();
        }

        fn acceptance_receivers(&self, tx_id: [u8; 32]) -> Vec<AddressPayload> {
            let part = self
                .ks
                .open_partition("tx_id_to_acceptance", Default::default())
                .unwrap();
            self.ks
                .read_tx()
                .prefix(&part, tx_id)
                .map(|kv| {
                    let (k, _) = kv.unwrap();
                    AddressPayload::read_from_bytes(&k[32..]).unwrap()
                })
                .collect()
        }

        fn payment_receivers(&self) -> Vec<AddressPayload> {
            let part = self
                .ks
                .open_partition("payment_by_receiver", Default::default())
                .unwrap();
            self.ks
                .read_tx()
                .keys(&part)
                .map(|k| AddressPayload::read_from_bytes(&k.unwrap()[..34]).unwrap())
                .collect()
        }
    }

    use indexer_db::FromBytes;

    const PAYMENT: &[u8] = b"ciph_msg:1:pay:abcd";

    #[test]
    fn a_tx_indexed_again_keeps_one_acceptance_record() {
        let mut h = Harness::new();
        let (change, recipient) = (1, 2);
        // Spends output 0 of a parent not indexed yet: the sender is unknown, so the receiver is
        // output 0, the sender's change.
        let t = tx(0x70, (0x50, 0), &[(change, 100), (recipient, 5_000)], PAYMENT);
        h.index(&block(1, vec![t.clone()]));
        assert_eq!(h.acceptance_receivers([0x70; 32]), vec![addr(change)]);
        let alt = TxAltReceiverPartition::new(&h.ks).unwrap();
        let mut wtx = h.ks.write_tx().unwrap();
        let noted = alt.get_wtx(&mut wtx, &[0x70; 32]).unwrap().expect("alt receiver");
        assert_eq!((noted.receiver, noted.amount.get()), (addr(recipient), 5_000));
        drop(wtx);

        // The parent is indexed in between (its receiver owns output 0): the second copy knows
        // its sender and files its rows under the recipient, on the same acceptance record.
        let mut wtx = h.ks.write_tx().unwrap();
        h.processor
            .tx_id_to_acceptance_partition
            .insert_wtx(
                &mut wtx,
                &AcceptanceKey {
                    tx_id: [0x50; 32],
                    receiver: addr(change),
                },
                &[],
            )
            .unwrap();
        wtx.commit().unwrap().unwrap();
        h.index(&block(2, vec![t.clone()]));
        assert_eq!(h.acceptance_receivers([0x70; 32]), vec![addr(change)]);
        let mut receivers = h.payment_receivers();
        receivers.sort_by_key(|a| a.payload);
        assert_eq!(receivers, vec![addr(change), addr(recipient)]);

        // A third copy with the sender unknown again (the parent's record is gone) joins the
        // first record's receiver.
        let mut wtx = h.ks.write_tx().unwrap();
        h.processor.tx_id_to_acceptance_partition.remove_wtx(
            &mut wtx,
            &AcceptanceKey {
                tx_id: [0x50; 32],
                receiver: addr(change),
            },
        );
        wtx.commit().unwrap().unwrap();
        h.index(&block(3, vec![t]));
        assert_eq!(h.acceptance_receivers([0x70; 32]), vec![addr(change)]);
        assert!(h.lookups.try_recv().is_err(), "not accepted: nothing to ask yet");
    }

    #[test]
    fn entries_appended_after_acceptance_ask_for_the_sender() {
        let mut h = Harness::new();
        let t = tx(0x71, (0x51, 1), &[(3, 100), (4, 5_000)], PAYMENT);
        h.index(&block(1, vec![t.clone()]));
        let key = AcceptanceKey {
            tx_id: [0x71; 32],
            receiver: addr(3),
        };
        // Accepted and resolved, as the virtual chain processor does.
        let mut wtx = h.ks.write_tx().unwrap();
        let acceptance = &h.processor.tx_id_to_acceptance_partition;
        acceptance.update_acceptance_wtx(&mut wtx, &key, [9; 32], 77).unwrap();
        acceptance.take_entries_wtx(&mut wtx, &key).unwrap();
        h.processor
            .tx_alt_receiver_partition
            .remove_wtx(&mut wtx, &[0x71; 32]);
        wtx.commit().unwrap().unwrap();
        assert!(h.lookups.try_recv().is_err());

        // Another block with the same tx: its new entries ask for the sender at once.
        h.index(&block(2, vec![t]));
        assert_eq!(
            h.lookups.try_recv().ok(),
            Some(SenderLookup {
                daa_score: 77,
                tx_id: [0x71; 32],
            })
        );
        let pending = PendingSenderResolutionPartition::new(&h.ks).unwrap();
        let keys: Vec<_> = pending
            .get_all_pending()
            .map(|k| (k.as_ref().unwrap().accepting_daa_score.get(), k.unwrap().tx_id))
            .collect();
        assert_eq!(keys, vec![(77, [0x71; 32])]);
        assert!(acceptance_has_entries(&h, [0x71; 32]));
        // The first copy is resolved, so its rows stay where they are: no move is noted.
        let mut wtx = h.ks.write_tx().unwrap();
        assert!(
            h.processor
                .tx_alt_receiver_partition
                .get_wtx(&mut wtx, &[0x71; 32])
                .unwrap()
                .is_none()
        );
    }

    fn acceptance_has_entries(h: &Harness, tx_id: [u8; 32]) -> bool {
        h.processor
            .tx_id_to_acceptance_partition
            .keys_with_entries()
            .any(|k| k.unwrap().tx_id == tx_id)
    }

    #[test]
    fn a_sender_taken_from_output_0_waits_for_acceptance() {
        let mut h = Harness::new();
        // The parent, indexed with its sender unknown: its receiver is output 0, addr(7).
        h.index(&block(1, vec![tx(0x60, (0x5f, 1), &[(7, 100), (8, 5_000)], PAYMENT)]));
        // The child spends that output 0: addr(7) sent it, if it is ever accepted. A block can
        // carry a forged spend that never is.
        h.index(&block(2, vec![tx(0x61, (0x60, 0), &[(7, 50), (9, 1_000)], PAYMENT)]));

        // The receiver is picked with that sender, and no move is noted.
        assert_eq!(h.acceptance_receivers([0x61; 32]), vec![addr(9)]);
        let alt = TxAltReceiverPartition::new(&h.ks).unwrap();
        let mut wtx = h.ks.write_tx().unwrap();
        assert!(alt.get_wtx(&mut wtx, &[0x61; 32]).unwrap().is_none());
        drop(wtx);
        // Written with the sender unknown: nothing filed under addr(7), the entries wait, and
        // the sender is held for the virtual chain processor.
        let by_sender = h
            .ks
            .open_partition("payment_by_sender", Default::default())
            .unwrap();
        let senders: Vec<_> = h
            .ks
            .read_tx()
            .keys(&by_sender)
            .map(|k| AddressPayload::read_from_bytes(&k.unwrap()[..34]).unwrap())
            .collect();
        assert!(senders.iter().all(|s| *s == AddressPayload::default()));
        assert!(acceptance_has_entries(&h, [0x61; 32]));
        assert_eq!(
            h.processor
                .tx_output0_owner_partition
                .deferred_sender(&[0x61; 32])
                .unwrap(),
            Some(addr(7))
        );
        assert!(h.lookups.try_recv().is_err(), "not accepted: nothing to ask yet");
    }

    #[test]
    fn a_tx_whose_sender_was_blocked_is_not_stored_again() {
        let mut h = Harness::new();
        crate::remember_blocked_tx([0x72; 32]);
        h.index(&block(1, vec![tx(0x72, (0x52, 1), &[(5, 100), (6, 5_000)], PAYMENT)]));
        assert!(h.payment_receivers().is_empty());
        assert!(!acceptance_has_entries(&h, [0x72; 32]));
    }

    /// The gift pushes held in the store for `tx_id`, taken.
    fn take_held(h: &Harness, tx_id: &[u8; 32]) -> Vec<GiftPushEvent> {
        let mut wtx = h.ks.write_tx().unwrap();
        let events = h
            .processor
            .gift_outpoint_partition
            .take_events_wtx(&mut wtx, tx_id, &[0, 1])
            .unwrap();
        wtx.commit().unwrap().unwrap();
        events
            .into_iter()
            .filter_map(|(kind, bytes)| GiftPushEvent::decode(kind, &bytes))
            .collect()
    }

    #[test]
    fn a_gift_spend_is_held_with_what_it_took_from_the_link() {
        let mut h = Harness::new();
        // Pay-to-script-hash script of a gift link.
        let p2sh = |byte: u8| {
            let mut script = vec![0xaa, 0x20];
            script.extend_from_slice(&[byte; 32]);
            script.push(0x87);
            ScriptPublicKey::from_vec(0, script)
        };
        let gift = AddressPayload::try_from(&p2sh(0x91)).unwrap();
        crate::set_gift_addresses(std::collections::HashSet::from([gift]));

        // The giver pays the link, and the push API found an older coin on it in the node.
        let mut fund = tx(0x81, (0x80, 0), &[(0x92, 500_000_000), (0x93, 5)], b"");
        fund.outputs[0].script_public_key = p2sh(0x91);
        h.processor
            .found_gift_coins
            .push(([0x82; 32], 1, gift, 20_000_000));
        h.index(&block(1, vec![fund]));
        assert!(h.processor.found_gift_coins.is_empty(), "cleared once committed");

        // Opened: both coins are spent to the opener.
        let mut open = tx(0x83, (0x81, 0), &[(0x94, 519_000_000)], b"");
        let mut second = open.inputs[0].clone();
        second.previous_outpoint.transaction_id = RpcHash::from_bytes([0x82; 32]);
        second.previous_outpoint.index = 1;
        open.inputs.push(second);
        // An ordinary payment spends nothing of the link.
        let other = tx(0x84, (0x81, 1), &[(0x95, 4)], b"");
        h.index(&block(2, vec![open, other]));

        assert!(take_held(&h, &[0x84; 32]).is_empty());
        let held = take_held(&h, &[0x83; 32]);
        let [GiftPushEvent::Opened(held)] = held.as_slice() else {
            panic!("held until accepted");
        };
        assert_eq!(held.taken, vec![(gift, 520_000_000)]);
        assert_eq!(held.spent, vec![([0x81; 32], 0), ([0x82; 32], 1)]);
        assert_eq!(held.outputs, vec![(addr(0x94), 519_000_000)]);
        crate::set_gift_addresses(std::collections::HashSet::new());
    }

    #[test]
    fn a_gift_request_through_a_registered_pot_is_held() {
        let mut h = Harness::new();
        // The pot's covenant (long enough for an OP_PUSHDATA1 push) and its P2SH script.
        let covenant = vec![0x51; 100];
        let pot_script = kaspa_txscript::pay_to_script_hash_script(&covenant);
        let pot = AddressPayload::try_from(&pot_script).unwrap();
        crate::set_gift_request_pots(std::collections::HashSet::from([pot]));
        let spend = |id: u8, tag: &[u8], redeem: &[u8], payload: &[u8]| {
            let mut t = tx(id, (0xb0, 0), &[(0, 99_990_000)], payload);
            t.outputs[0].script_public_key = pot_script.clone();
            let mut script = tag.to_vec();
            script.extend_from_slice(&[0x4c, redeem.len() as u8]);
            script.extend_from_slice(redeem);
            t.inputs[0].signature_script = script;
            t
        };
        let ask = [0x04, 0x03, 0x0e, 0x31, 0x47];
        let request = spend(0xb1, &ask, &covenant, b"kchat:1:giftask:sealed");
        let mut take_out = vec![0x41];
        take_out.extend_from_slice(&[7; 65]);
        take_out.extend_from_slice(&[0x04, 0x8e, 0x53, 0xbe, 0xf6]);
        let owner = spend(0xb2, &take_out, &covenant, b"kchat:1:giftask:sealed");
        // Someone else's script paying the pot, dressed as a request.
        let forged = spend(0xb3, &ask, &[0x52; 100], b"kchat:1:giftask:sealed");
        let no_note = spend(0xb4, &ask, &covenant, b"kchat:1:other");
        h.index(&block(1, vec![request, owner, forged, no_note]));

        let held = take_held(&h, &[0xb1; 32]);
        let [GiftPushEvent::Request(held)] = held.as_slice() else {
            panic!("held until accepted");
        };
        assert_eq!(held.pot, pot);
        assert_eq!(held.payload, b"kchat:1:giftask:sealed");
        for id in [0xb2, 0xb3, 0xb4] {
            assert!(take_held(&h, &[id; 32]).is_empty(), "{id:x} is no request");
        }
        crate::set_gift_request_pots(std::collections::HashSet::new());
    }

    #[test]
    fn the_last_push_of_a_signature_script_is_its_redeem_script() {
        assert_eq!(last_push(&[0x02, 1, 2, 0x4c, 3, 7, 8, 9]), Some(&[7, 8, 9][..]));
        assert_eq!(last_push(&[0x4d, 2, 0, 5, 6]), Some(&[5, 6][..]));
        assert_eq!(last_push(&[0x00]), Some(&[][..]));
        assert_eq!(last_push(&[0x02, 1, 2, 0x51]), None, "ends with a number");
        assert_eq!(last_push(&[0x03, 1, 2]), None, "cut short");
        assert_eq!(last_push(&[0x02, 1, 2, 0xac]), None, "not push only");
        assert_eq!(last_push(&[]), None);
    }

    #[test]
    fn coinbase_outputs_are_held_until_accepted_and_unwatched_outpoints_are_swept() {
        let mut h = Harness::new();
        let miner = 0x31;
        crate::set_watch_only_addresses(std::collections::HashSet::from([addr(miner)]));
        // A row left for an address nobody watches any more.
        let outpoints = WatchedOutpointPartition::new(&h.ks).unwrap();
        let stale = WatchedOutpointKey {
            tx_id: [0x40; 32],
            index: 0.into(),
        };
        let mut wtx = h.ks.write_tx().unwrap();
        outpoints.insert_wtx(&mut wtx, &stale, &addr(0x32));
        wtx.commit().unwrap().unwrap();

        let mut coinbase = tx(0x73, (0, 0), &[(miner, 50_000)], b"");
        coinbase.subnetwork_id = SUBNETWORK_ID_COINBASE;
        coinbase.inputs.clear();
        // An ordinary payment to the same address is recorded at once.
        let transfer = tx(0x74, (0x54, 0), &[(miner, 7)], b"");
        h.index(&block(1, vec![coinbase, transfer]));
        crate::set_watch_only_addresses(std::collections::HashSet::new());

        let rows: Vec<_> = outpoints
            .scan_after(None, 10)
            .unwrap()
            .into_iter()
            .map(|(key, _)| key.tx_id[0])
            .collect();
        assert_eq!(rows, vec![0x74], "no coinbase row, and the stale one swept");
        let held = crate::take_coinbase_credit(&[0x73; 32]).expect("held coinbase");
        assert_eq!(held.outpoints, vec![(0, addr(miner))]);
        assert!(held.event.is_some());
    }
}
