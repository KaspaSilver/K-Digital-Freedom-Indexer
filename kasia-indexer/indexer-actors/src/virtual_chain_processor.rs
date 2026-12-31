pub mod message;

use crate::data_source::{Command, SenderLookup};
use crate::push::{
    FundsPushEvent, GIFT_OPENED_KIND, GIFT_REQUEST_KIND, GiftPushEvent, PushEvent, PushEventKind,
    parse_self_stash_alias,
};
use crate::util::ToHex64;
use crate::virtual_chain_syncer::{NotificationAck, VirtualChainSyncer};
use fjall::{PartitionCreateOptions, TxKeyspace, WriteTransaction};
use indexer_db::messages::contextual_message::{
    ContextualMessageByInboxKey, ContextualMessageByInboxPartition, ContextualMessageBySenderKey,
    ContextualMessageBySenderPartition, TxIdToContextualMessagePartition,
};
use indexer_db::messages::group_control::{
    GroupControlByRecipientPartition, GroupControlBySenderPartition, GroupControlKeyByRecipient,
    GroupControlKeyBySender, TxIdToGroupControlPartition,
};
use indexer_db::messages::group_message::{
    GroupMessageByBlindedGroupIdPartition, GroupMessageKeyByBlindedGroupId,
    GroupSenderBindingPartition, TxIdToGroupMessagePartition,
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
    SelfStashByOwnerPartition, SelfStashKeyByOwner, TxIdToSelfStashPartition,
};
use indexer_db::metadata::{Cursor as DbCursor, MetadataPartition};
use indexer_db::processing::accepting_block_to_txs::AcceptingBlockToTxIDPartition;
use indexer_db::processing::alt_receiver::TxAltReceiverPartition;
use indexer_db::processing::output0_owner::TxOutput0OwnerPartition;
use indexer_db::processing::pending_senders::{
    PendingResolutionKey, PendingSenderResolutionPartition,
};
use indexer_db::processing::tx_id_to_acceptance::{
    AcceptanceKey, Action, LookupOutput, TxIDToAcceptancePartition,
};
use indexer_db::processing::gift_outpoints::{GiftCoin, GiftOutpointPartition};
use indexer_db::processing::watched_outpoints::{WatchedOutpointKey, WatchedOutpointPartition};
use indexer_db::{AddressPayload, IntoBytes, PartitionId, TryFromBytes};
use kaspa_consensus_core::BlueWorkType;
use kaspa_rpc_core::{
    GetVirtualChainFromBlockResponse, RpcAcceptedTransactionIds, RpcAddress, RpcHash,
    VirtualChainChangedNotification,
};
pub use message::*;
use protocol::operation::{SealedOperation, deserializer::parse_sealed_operation};
use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::time::Instant;
use tracing::{debug, error, info, info_span, trace, warn};
use workflow_core::channel::Sender;

#[derive(bon::Builder)]
pub struct VirtualProcessor {
    synced_capacity: usize,
    processed_block_tx: flume::Receiver<CompactHeader>,
    realtime_vcc_tx: flume::Receiver<RealTimeVccNotification>,

    syncer_rx: flume::Receiver<SyncVccNotification>,
    syncer_tx: flume::Sender<SyncVccNotification>,
    command_tx: workflow_core::channel::Sender<Command>,
    /// Sender lookups for the data source. Unbounded (see `sender_lookup_channel`): this thread
    /// never blocks on the data source, which waits on it to deliver each answer.
    sender_lookup_tx: flume::Sender<SenderLookup>,
    /// The senders the write transaction being built waits on (accepting daa, tx id), asked for
    /// once it commits. A retry after a conflict collects them again.
    #[builder(default)]
    sender_requests: RefCell<Vec<(u64, [u8; 32])>>,

    tx_keyspace: TxKeyspace,
    metadata_partition: MetadataPartition,
    tx_id_to_acceptance_partition: TxIDToAcceptancePartition,
    accepting_block_to_tx_id_partition: AcceptingBlockToTxIDPartition,
    pending_sender_resolution_partition: PendingSenderResolutionPartition,

    handshake_by_receiver_partition: HandshakeByReceiverPartition,
    handshake_by_sender_partition: HandshakeBySenderPartition,

    contextual_message_by_sender_partition: ContextualMessageBySenderPartition,
    contextual_message_by_inbox_partition: ContextualMessageByInboxPartition,
    self_stash_by_owner_partition: SelfStashByOwnerPartition,

    payment_by_receiver_partition: PaymentByReceiverPartition,
    payment_by_sender_partition: PaymentBySenderPartition,
    tx_id_to_payment_partition: TxIdToPaymentPartition,

    tx_id_to_handshake_partition: TxIdToHandshakePartition,
    tx_id_to_contextual_message_partition: TxIdToContextualMessagePartition,
    tx_id_to_self_stash_partition: TxIdToSelfStashPartition,

    group_message_by_blinded_group_id_partition: GroupMessageByBlindedGroupIdPartition,
    tx_id_to_group_message_partition: TxIdToGroupMessagePartition,
    group_sender_binding_partition: GroupSenderBindingPartition,
    group_control_by_sender_partition: GroupControlBySenderPartition,
    group_control_by_recipient_partition: GroupControlByRecipientPartition,
    tx_id_to_group_control_partition: TxIdToGroupControlPartition,

    /// Where a record filed under its own sender (change at output 0) moves on resolution.
    tx_alt_receiver_partition: TxAltReceiverPartition,
    tx_output0_owner_partition: TxOutput0OwnerPartition,
    /// Watched outputs of accepted coinbases (the block processor holds them until then).
    watched_outpoint_partition: WatchedOutpointPartition,

    runtime: tokio::runtime::Handle,
    push_tx: Option<flume::Sender<PushEvent>>,
    /// "Received" pushes for coinbases held by the block processor until accepted.
    push_funds_tx: Option<flume::Sender<FundsPushEvent>>,
    /// Coinbases taken from the held set by the write transaction being built. Kept until it
    /// commits: a conflict retries the transaction, which must find them again.
    #[builder(default)]
    taken_coinbase: RefCell<HashMap<[u8; 32], crate::HeldCoinbase>>,
    /// Kaspa gift and invite links (GIFT_OPENED_PUSH.md): a coin spent by an accepted tx is
    /// removed here.
    gift_outpoint_partition: GiftOutpointPartition,
    /// "Gift opened" and "gift request" pushes, sent once the tx is accepted.
    push_gift_tx: Option<flume::Sender<GiftPushEvent>>,
    /// Gift spends and requests taken from the store by the write transaction being built, sent
    /// once it commits.
    #[builder(default)]
    taken_gift_spends: RefCell<HashMap<[u8; 32], Vec<GiftPushEvent>>>,
    /// The gift coins removed for spends each recent chain block accepted, newest last: a reorg
    /// that removes the block puts them back, so the spend that wins finds its coin. In memory
    /// only; reorgs are shallow.
    #[builder(default)]
    removed_gift_coins: RefCell<VecDeque<([u8; 32], RemovedGifts)>>,
    /// When the held gift pushes and personal mode's unresolved records were last swept.
    #[builder(default)]
    last_sweep: std::cell::Cell<Option<Instant>>,
    /// Personal mode: the unresolved records still in the store were loaded at the first sweep.
    #[builder(default)]
    unresolved_loaded: std::cell::Cell<bool>,
}

/// How often the held gift pushes and personal mode's unresolved records are swept.
const SWEEP_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60);
/// How long a record with its sender unknown waits for its tx's acceptance before personal mode
/// decides on it, in DAA (a day at 10 per second) of the accepted chain.
const UNACCEPTED_GRACE_DAA: u64 = 864_000;

/// What a chain block's accepted gift spends took: the coins removed and the pushes taken (with
/// their block's DAA score), put back if a reorg removes the block.
type RemovedGifts = (Vec<(WatchedOutpointKey, GiftCoin)>, Vec<(u64, GiftPushEvent)>);

/// How many chain blocks' removed gift coins are kept for a reorg.
const REMOVED_GIFT_COINS_BLOCKS: usize = 1_000;

struct State {
    shared_state: StateShared,
    sync_state: SyncState,
}

impl State {
    fn new(processed_blocks: Vec<CompactHeader>, asc_order: bool) -> Self {
        Self {
            shared_state: StateShared::new(processed_blocks, asc_order),
            sync_state: SyncState::default(),
        }
    }
}

struct StateShared {
    shutting_down: bool,
    processed_blocks: ringmap::RingMap<[u8; 32], (DaaScore, BlueWorkType)>, // when we get synced keep only blocks in ~10 mins interval. realloc it
    realtime_queue_vcc: VecDeque<VirtualChainChangedNotification>, // perform realloc when sync is finished if queue is too big
    processed_time_or_warn: std::time::Instant,
}

impl StateShared {
    fn new(processed_blocks: Vec<CompactHeader>, asc_order: bool) -> Self {
        let mut latest_known_block = (Default::default(), Default::default());
        let mapper = |CompactHeader {
                          blue_work,
                          block_hash,
                          daa_score,
                      }| {
            if blue_work > latest_known_block.1 {
                latest_known_block = (block_hash, blue_work);
            }
            (block_hash, (daa_score, blue_work))
        };
        let processed_blocks = if asc_order {
            ringmap::RingMap::from_iter(processed_blocks.into_iter().map(mapper))
        } else {
            ringmap::RingMap::from_iter(processed_blocks.into_iter().rev().map(mapper))
        };

        Self {
            shutting_down: false,
            processed_blocks,
            realtime_queue_vcc: VecDeque::new(),
            processed_time_or_warn: Instant::now(),
        }
    }
}

#[derive(Default)]
enum SyncState {
    #[default]
    Initial,
    Synced {
        last_syncer_id: u64,
        last_accepting_block: ([u8; 32], BlueWorkType),
    },
    Syncing {
        last_accepting_block: ([u8; 32], BlueWorkType),
        syncer: workflow_core::channel::Sender<NotificationAck>,
        syncer_id: u64,
        target_block: ([u8; 32], BlueWorkType),
        sync_queue: Option<GetVirtualChainFromBlockResponse>, // when we get disconnect, push to that queue until resyncer finished the job. then move it to first queue, in case of another disconnect - remove it completely
    },
}

impl VirtualProcessor {
    pub fn process(
        &mut self,
        processed_blocks: Vec<CompactHeader>,
        asc_order: bool,
    ) -> anyhow::Result<()> {
        info!("Virtual chain processor started");
        let state = &mut State::new(processed_blocks, asc_order);
        loop {
            match self.select_input()? {
                ProcessedBlockOrVccOrSyncer::Vcc(RealTimeVccNotification::Connected {
                    sink,
                    sink_blue_work,
                    pp,
                }) => {
                    info!(sink = %sink.to_hex_64(), pp = %pp.to_hex_64(), "Received VCC connection notification");
                    self.handle_connect(state, sink, sink_blue_work, pp)?;
                }
                ProcessedBlockOrVccOrSyncer::Vcc(RealTimeVccNotification::Disconnected) => {
                    info!("Received VCC disconnection notification");
                    state.shared_state.realtime_queue_vcc.clear();
                }
                ProcessedBlockOrVccOrSyncer::Syncer(SyncVccNotification::VirtualChain {
                    syncer_id,
                    virtual_chain,
                }) => {
                    debug!(syncer_id, "Received syncer virtual chain notification");
                    self.handle_syncer_vc(state, syncer_id, virtual_chain)?;
                    // todo: process real time queue if get synced
                }
                ProcessedBlockOrVccOrSyncer::Vcc(RealTimeVccNotification::Shutdown) => {
                    info!("Received VCC shutdown notification");
                    let cont = self.handle_shutdown(state)?;
                    if cont {
                        continue;
                    } else {
                        return Ok(());
                    }
                }
                ProcessedBlockOrVccOrSyncer::Syncer(SyncVccNotification::Stopped { syncer_id }) => {
                    info!(syncer_id, "Syncer stopped notification received");
                    let cont = self.handle_syncer_stopped(state, syncer_id)?;
                    if cont {
                        continue;
                    } else {
                        info!("shutting down virtual chain processor");
                        return Ok(());
                    }
                }
                ProcessedBlockOrVccOrSyncer::Block(ch) => {
                    // trace!(hash = %ch.block_hash.to_hex_64(), daa_score = ch.daa_score, "Processing block header");
                    self.handle_processed_block(state, ch)?;
                    // todo: process real time queue if get synced
                }
                ProcessedBlockOrVccOrSyncer::Vcc(RealTimeVccNotification::Notification(vcc)) => {
                    self.handle_realtime_vcc(state, vcc)?;
                }
                ProcessedBlockOrVccOrSyncer::Vcc(RealTimeVccNotification::SenderResolution {
                    sender,
                    tx_id,
                    daa,
                }) => {
                    self.handle_sender_address(sender, tx_id, daa)?;
                }
            }
        }
    }

    fn select_input(&self) -> anyhow::Result<ProcessedBlockOrVccOrSyncer> {
        Ok(flume::Selector::new()
            .recv(&self.processed_block_tx, |r| {
                r.map(ProcessedBlockOrVccOrSyncer::from)
            })
            .recv(&self.realtime_vcc_tx, |r| {
                r.map(ProcessedBlockOrVccOrSyncer::from)
            })
            .recv(&self.syncer_rx, |r| {
                r.map(ProcessedBlockOrVccOrSyncer::from)
            })
            .wait()?)
    }

    fn handle_connect(
        &self,
        state: &mut State,
        sink: [u8; 32],
        sink_blue_work: BlueWorkType,
        pp: [u8; 32],
    ) -> anyhow::Result<()> {
        debug!("Handling virtual chain connection, requesting all pending senders");
        match &mut state.sync_state {
            SyncState::Initial => {
                // Read first: a sender held from the block resolves here, writing as it goes.
                let pending = self
                    .pending_sender_resolution_partition
                    .get_all_pending()
                    .map(|r| r.map(|key| (key.accepting_daa_score.get(), key.tx_id)))
                    .collect::<anyhow::Result<Vec<_>>>()?;
                info!(count = pending.len(), "Asking for the senders still pending");
                for (daa_score, tx_id) in pending {
                    self.ask_sender(daa_score, tx_id)?;
                }

                let last_accepting_block = self.last_accepting_block_db()?;
                debug!(last_accepting_block = ?last_accepting_block, "Checked last accepting block from database");
                match last_accepting_block {
                    None => {
                        info!(pp = %pp.to_hex_64(), "No last accepting block, starting sync from pruning point");
                        let syncer = self.spawn_syncer(0, pp);
                        state.sync_state = SyncState::Syncing {
                            last_accepting_block: (pp, Default::default()),
                            syncer,
                            syncer_id: 0,
                            target_block: (sink, sink_blue_work),
                            sync_queue: None,
                        };
                        Ok(())
                    }
                    Some(Cursor {
                        blue_work,
                        block_hash,
                        ..
                    }) => {
                        let syncer = self.spawn_syncer(0, block_hash);
                        state.sync_state = SyncState::Syncing {
                            last_accepting_block: (block_hash, blue_work),
                            syncer,
                            syncer_id: 0,
                            target_block: (sink, sink_blue_work),
                            sync_queue: None,
                        };
                        Ok(())
                    }
                }
            }
            SyncState::Syncing {
                target_block: (target_block, target_blue_work),
                ..
            } => {
                *target_block = sink;
                *target_blue_work = sink_blue_work;
                Ok(())
            }
            SyncState::Synced {
                last_syncer_id,
                last_accepting_block: (last_accepting_block, last_accepting_blue_work),
            } => {
                if last_accepting_block == &sink || *last_accepting_blue_work > sink_blue_work {
                    // log, do nothing, we are synced
                    Ok(())
                } else {
                    // that branch is possible only if we get disconnected right before synced state
                    let syncer = self.spawn_syncer(*last_syncer_id + 1, *last_accepting_block);
                    state.sync_state = SyncState::Syncing {
                        last_accepting_block: (*last_accepting_block, *last_accepting_blue_work),
                        syncer,
                        syncer_id: *last_syncer_id + 1,
                        target_block: (sink, sink_blue_work),
                        sync_queue: None,
                    };
                    Ok(())
                }
            }
        }
    }

    fn handle_shutdown(&self, state: &mut State) -> anyhow::Result<Continue> {
        state.shared_state.shutting_down = true;
        match &mut state.sync_state {
            SyncState::Initial => Ok(false),
            SyncState::Synced { .. } => Ok(false),
            SyncState::Syncing { syncer, .. } => {
                ack_syncer(syncer, NotificationAck::Stop);
                Ok(true)
            }
        }
    }

    fn handle_syncer_vc(
        &self,
        state: &mut State,
        notification_syncer_id: u64,
        vcc: GetVirtualChainFromBlockResponse,
    ) -> anyhow::Result<()> {
        let SyncState::Syncing {
            syncer,
            syncer_id,
            target_block: (target_block, target_blue_work),
            sync_queue,
            last_accepting_block,
        } = &mut state.sync_state
        else {
            unreachable!()
        };
        assert_eq!(notification_syncer_id, *syncer_id);
        if vcc.removed_chain_block_hashes.is_empty() && vcc.added_chain_block_hashes.is_empty() {
            // Nothing past the last accepting block. Already at the target (the sink when we
            // connected): synced, the realtime notifications take over. Asking again at once
            // looped on the node as long as the sink stayed; the syncer waits a moment first.
            if last_accepting_block.0 == *target_block {
                ack_syncer(syncer, NotificationAck::Stop);
                state.sync_state = SyncState::Synced {
                    last_syncer_id: *syncer_id,
                    last_accepting_block: *last_accepting_block,
                };
            } else {
                ack_syncer(syncer, NotificationAck::Continue);
            }
            return Ok(());
        }
        if vcc.added_chain_block_hashes.iter().any(|hash| {
            !state
                .shared_state
                .processed_blocks
                .contains_key(&hash.as_bytes())
        }) {
            if state
                .shared_state
                .processed_time_or_warn
                .elapsed()
                .as_secs()
                > 120
            {
                state.shared_state.processed_time_or_warn = Instant::now();
                warn!("We don't process syncer vcc for a long time");
                // todo force request required blocks
            }
            assert!(sync_queue.is_none());
            sync_queue.replace(vcc);
            return Ok(());
        }

        let last = vcc.added_chain_block_hashes.last().unwrap().as_bytes();
        if &last == target_block
            || state.shared_state.processed_blocks.get(&last).unwrap().1 > *target_blue_work
        {
            // todo shrink queues
            ack_syncer(syncer, NotificationAck::Stop);
            let last_accepting_block = self.handle_vc_resp(&state.shared_state, vcc)?;
            state.sync_state = SyncState::Synced {
                last_syncer_id: *syncer_id,
                last_accepting_block,
            };
        } else {
            let last = self.handle_vc_resp(&state.shared_state, vcc)?;
            state.shared_state.processed_time_or_warn = Instant::now();
            *last_accepting_block = last;
            ack_syncer(syncer, NotificationAck::Continue);
        }

        Ok(())
    }

    fn handle_realtime_vcc(
        &self,
        state: &mut State,
        vcc: VirtualChainChangedNotification,
    ) -> anyhow::Result<()> {
        match &mut state.sync_state {
            SyncState::Initial => unreachable!(),
            SyncState::Synced {
                last_accepting_block: (last_accepting_block, last_accepting_blue_work),
                ..
            } => {
                if vcc.removed_chain_block_hashes.is_empty()
                    && vcc.added_chain_block_hashes.is_empty()
                {
                    return Ok(());
                }
                if !state.shared_state.realtime_queue_vcc.is_empty()
                    || vcc.added_chain_block_hashes.iter().any(|hash| {
                        !state
                            .shared_state
                            .processed_blocks
                            .contains_key(&hash.as_bytes())
                    })
                {
                    if state
                        .shared_state
                        .processed_time_or_warn
                        .elapsed()
                        .as_secs()
                        > 120
                    {
                        state.shared_state.processed_time_or_warn = Instant::now();
                        warn!("We don't process real time vcc for a long time");
                        // todo force request required blocks
                    }
                    state.shared_state.realtime_queue_vcc.push_back(vcc);
                } else {
                    let (last_block, last_blue_work) =
                        self.handle_vcc(&state.shared_state, &vcc)?;
                    debug!(last_block = %last_block.to_hex_64(),"Realtime vcc is handled");
                    state.shared_state.processed_time_or_warn = Instant::now();
                    *last_accepting_block = last_block;
                    *last_accepting_blue_work = last_blue_work;
                }
            }
            SyncState::Syncing { .. } => {
                trace!("Queue realtime vcc because we are syncing");
                state.shared_state.realtime_queue_vcc.push_back(vcc);
            }
        }
        Ok(())
    }

    fn last_accepting_block_db(&self) -> anyhow::Result<Option<Cursor>> {
        self.metadata_partition
            .get_latest_accepting_block_cursor()
            .map(|opt| opt.map(Into::into))
    }

    fn handle_syncer_stopped(&self, state: &mut State, syncer_id: u64) -> anyhow::Result<Continue> {
        match &mut state.sync_state {
            SyncState::Initial => {
                unreachable!()
            }
            SyncState::Synced { last_syncer_id, .. }
                if syncer_id == *last_syncer_id && state.shared_state.shutting_down =>
            {
                Ok(false)
            }
            SyncState::Syncing {
                syncer_id: current_syncer_id,
                ..
            } if syncer_id == *current_syncer_id => {
                if state.shared_state.shutting_down {
                    Ok(false)
                } else {
                    anyhow::bail!("Syncer {} stopped but we are still syncing", syncer_id)
                }
            }
            // ignore previous syncers
            _ => Ok(true),
        }
    }

    fn spawn_syncer(&self, syncer_id: u64, from: [u8; 32]) -> Sender<NotificationAck> {
        // At most two acks wait: the one for the last reply and a shutdown's Stop (see
        // `ack_syncer`).
        let (ack_tx, ack_rx) = workflow_core::channel::bounded(SYNCER_ACK_CAPACITY);
        let syncer = VirtualChainSyncer::new(
            syncer_id,
            from,
            self.syncer_tx.clone(),
            ack_rx,
            self.command_tx.clone(),
        );
        // Cloned handles for the self-heal path below (both are cheap Arc-backed clones).
        let tx_keyspace = self.tx_keyspace.clone();
        let metadata_partition = self.metadata_partition.clone();
        self.runtime.spawn(async move {
            if let Err(err) = syncer.process().await {
                error!("Error in syncer: {err:#}");
                // Self-heal a pruned resume point: if the saved virtual-chain cursor points at a
                // block the node has pruned, `getVirtualChainFromBlock` fails with "cannot find
                // header ...". Without this, the process exits and supervisord restarts it straight
                // back onto the same dead cursor — an endless crash loop. Clear the cursor here,
                // BEFORE `syncer` is dropped (its Drop sends `Stopped`, which makes the processor
                // exit), so the commit is guaranteed to land first; the next start then takes the
                // existing "no cursor -> sync from pruning point" path and recovers on its own.
                if format!("{err:#}").contains("cannot find header") {
                    warn!(
                        "Virtual-chain resume block was pruned by the node; clearing \
                         LatestAcceptingBlockCursor to self-heal (next start resyncs from the \
                         pruning point)"
                    );
                    match tx_keyspace.write_tx() {
                        Ok(mut wtx) => {
                            if let Err(e) =
                                metadata_partition.remove_latest_accepting_block_cursor(&mut wtx)
                            {
                                error!("Self-heal: failed to remove accepting-block cursor: {e}");
                            } else {
                                match wtx.commit() {
                                    Ok(res) if res.is_ok() => info!(
                                        "Self-heal: cleared LatestAcceptingBlockCursor; restart \
                                         will resync from pruning point"
                                    ),
                                    Ok(_) => error!(
                                        "Self-heal: cursor-removal commit conflicted; will retry \
                                         next cycle"
                                    ),
                                    Err(e) => {
                                        error!("Self-heal: cursor-removal commit io error: {e}")
                                    }
                                }
                            }
                        }
                        Err(e) => error!("Self-heal: failed to open write tx to clear cursor: {e}"),
                    }
                }
            }
            // `syncer` drops here -> its Drop sends `Stopped` -> processor exits (now with the
            // cursor already cleared in the pruned case).
        });
        ack_tx
    }

    fn handle_vcc(
        &self,
        state: &StateShared,
        vcc: &VirtualChainChangedNotification,
    ) -> anyhow::Result<([u8; 32], BlueWorkType)> {
        let resp = loop {
            let mut wtx = self.tx_keyspace.write_tx()?;
            // A retry after a conflict takes the held gift pushes again.
            self.taken_gift_spends.borrow_mut().clear();
            self.sender_requests.borrow_mut().clear();
            for block in vcc.removed_chain_block_hashes.as_slice() {
                self.handle_vcc_removal(&mut wtx, block, state)?;
            }
            for block in vcc.accepted_transaction_ids.as_slice() {
                self.handle_vcc_addition(&mut wtx, block, state)?;
            }
            let last_block = vcc.added_chain_block_hashes.last().unwrap().as_bytes();
            let (last_daa, last_blue_work) = state.processed_blocks.get(&last_block).unwrap();
            self.metadata_partition.set_latest_accepting_block_cursor(
                &mut wtx,
                Cursor {
                    blue_work: *last_blue_work,
                    block_hash: last_block,
                    daa_score: *last_daa,
                }
                .into(),
            )?;
            if wtx.commit()?.is_ok() {
                break (last_block, *last_blue_work);
            } else {
                warn!("conflict detected, retry handling realtime vcc")
            }
        };
        self.send_coinbase_pushes();
        self.send_gift_pushes();
        self.ask_senders()?;
        if let Some((daa, _)) = state.processed_blocks.get(&resp.0) {
            self.sweep(*daa);
        }
        Ok(resp)
    }
    fn handle_vc_resp(
        &self,
        state: &StateShared,
        vcc: GetVirtualChainFromBlockResponse,
    ) -> anyhow::Result<([u8; 32], BlueWorkType)> {
        let resp = loop {
            let mut wtx = self.tx_keyspace.write_tx()?;
            // A retry after a conflict takes the held gift pushes again.
            self.taken_gift_spends.borrow_mut().clear();
            self.sender_requests.borrow_mut().clear();
            for block in vcc.removed_chain_block_hashes.as_slice() {
                self.handle_vcc_removal(&mut wtx, block, state)?;
            }
            for block in vcc.accepted_transaction_ids.as_slice() {
                self.handle_vcc_addition(&mut wtx, block, state)?;
            }
            let last_block = vcc.added_chain_block_hashes.last().unwrap().as_bytes();
            let (last_daa, last_blue_work) = state.processed_blocks.get(&last_block).unwrap();
            self.metadata_partition.set_latest_accepting_block_cursor(
                &mut wtx,
                Cursor {
                    blue_work: *last_blue_work,
                    block_hash: last_block,
                    daa_score: *last_daa,
                }
                .into(),
            )?;
            if wtx.commit()?.is_ok() {
                break (last_block, *last_blue_work);
            } else {
                warn!("conflict detected, retry handling sync vc")
            }
        };
        self.send_coinbase_pushes();
        self.send_gift_pushes();
        self.ask_senders()?;
        if let Some((daa, _)) = state.processed_blocks.get(&resp.0) {
            self.sweep(*daa);
        }
        Ok(resp)
    }

    fn handle_vcc_removal(
        &self,
        wtx: &mut WriteTransaction,
        block: &RpcHash,
        state_shared: &StateShared,
    ) -> anyhow::Result<()> {
        let block = block.as_bytes();
        let Some(tracked_tx_ids) = self
            .accepting_block_to_tx_id_partition
            .remove_wtx(wtx, &block)?
        else {
            warn!(
                "Block {} not found in accepting_block_to_tx_id_partition for removal",
                block.to_hex_64()
            );
            return Ok(());
        };
        let daa = state_shared.processed_blocks.get(&block).unwrap().0;
        // Kept in the list: a retried write transaction puts them back again. The pushes are
        // held again too, so the tx accepted again (the usual outcome) takes the coins once more;
        // its push goes to no device twice (each dropped the link with the first).
        if let Some((_, (coins, events))) = self
            .removed_gift_coins
            .borrow()
            .iter()
            .find(|(hash, _)| *hash == block)
        {
            for (key, coin) in coins {
                self.gift_outpoint_partition.insert_wtx(wtx, key, coin);
            }
            for (event_daa, event) in events {
                let tx_id = event.tx_id();
                self.gift_outpoint_partition.hold_event_wtx(
                    wtx,
                    &tx_id,
                    event.kind(),
                    *event_daa,
                    &event.encode(),
                );
                crate::note_gift_pending(tx_id);
            }
            debug!(count = coins.len(), "Put back the gift coins of a removed chain block");
        }

        for tx_id in tracked_tx_ids.as_ref() {
            let Some(key) = self.tx_id_to_acceptance_partition.key_by_tx_id(tx_id)? else {
                // Pruned since (periodic processor): nothing left to take back.
                warn!(tx_id = %tx_id.to_hex_64(), "Acceptance record of a removed chain block's tx is gone");
                continue;
            };
            // Not accepted any more: marking it accepted by the removed block (as before) made
            // the APIs name a block no longer on the chain until the tx was accepted again.
            let lookup_results = self
                .tx_id_to_acceptance_partition
                .clear_acceptance_wtx(wtx, &key, block)?;
            match lookup_results {
                LookupOutput::KeysExistsWithEntries => {
                    self.pending_sender_resolution_partition.remove_wtx(
                        wtx,
                        &PendingResolutionKey {
                            accepting_daa_score: daa.into(),
                            tx_id: *tx_id,
                        },
                    )
                }
                // Resolved: a group message's binding was made on this acceptance. Undone, so
                // the id is free for the sender whose tx is accepted instead; the same tx
                // accepted again binds it again (`handle_vcc_addition`).
                LookupOutput::KeyExistsNoEntries => {
                    if let Some((blinded_group_id, sender_pubkey)) =
                        self.stored_group_message(tx_id)?
                        && self.group_sender_binding_partition.unbind_tx_wtx(
                            wtx,
                            &blinded_group_id,
                            tx_id,
                        )?
                    {
                        debug!(tx_id = %tx_id.to_hex_64(), "Undid the group binding of a tx no longer accepted");
                        self.rebind_to_another_message(
                            wtx,
                            &blinded_group_id,
                            &sender_pubkey,
                            tx_id,
                            block,
                        )?;
                    }
                }
                LookupOutput::KeyDoesNotExist => {}
            }
        }
        Ok(())
    }

    /// The binding `tx_id` made was undone, but the same sender may have another message for
    /// the id that is still accepted (by a block other than `removed_block`): the binding moves
    /// to the newest such one instead of leaving the id free.
    fn rebind_to_another_message(
        &self,
        wtx: &mut WriteTransaction,
        blinded_group_id: &[u8; 32],
        sender_pubkey: &[u8; 32],
        tx_id: &[u8; 32],
        removed_block: [u8; 32],
    ) -> anyhow::Result<()> {
        let rtx = self.tx_keyspace.read_tx();
        for row in self
            .group_message_by_blinded_group_id_partition
            .iter_by_blinded_group_id_from_block_time_rtx(&rtx, blinded_group_id, 0)
            .rev()
        {
            let (key, sender) = row?;
            if key.tx_id == *tx_id || !sender.matches_xonly_pubkey(sender_pubkey) {
                continue;
            }
            let still_accepted = self
                .tx_id_to_acceptance_partition
                .acceptance_by_tx_id_rtx(&rtx, &key.tx_id)?
                .is_some_and(|acceptance| acceptance.accepting_block_hash != removed_block);
            if still_accepted {
                self.group_sender_binding_partition.check_or_bind_wtx(
                    wtx,
                    blinded_group_id,
                    sender_pubkey,
                    &key.tx_id,
                )?;
                return Ok(());
            }
        }
        Ok(())
    }

    /// The blinded group id and sender key of the group message `tx_id`, if one is stored.
    fn stored_group_message(&self, tx_id: &[u8; 32]) -> anyhow::Result<Option<([u8; 32], [u8; 32])>> {
        let Some(payload) = self.tx_id_to_group_message_partition.get(tx_id)? else {
            return Ok(None);
        };
        let wire_payload = format!("ciph_msg:1:gcomm:{}", String::from_utf8_lossy(payload.as_ref()));
        let Some(SealedOperation::GroupMessageV1(message)) =
            parse_sealed_operation(wire_payload.as_bytes())
        else {
            return Ok(None);
        };
        let (Ok(blinded_group_id), Ok(sender_pubkey)) = (
            decode_fixed_hex::<32>(message.blinded_group_id),
            decode_fixed_hex::<32>(message.sender_pub),
        ) else {
            return Ok(None);
        };
        Ok(Some((blinded_group_id, sender_pubkey)))
    }

    fn handle_vcc_addition(
        &self,
        wtx: &mut WriteTransaction,
        block: &RpcAcceptedTransactionIds,
        state: &StateShared,
    ) -> anyhow::Result<()> {
        let mut tracked_tx_ids = Vec::new();
        let mut removed_gift_coins = Vec::new();
        let mut taken_gift_events = Vec::new();
        let block_hash = block.accepting_block_hash.as_bytes();
        let daa = state.processed_blocks.get(&block_hash).unwrap().0;
        for tx in &block.accepted_transaction_ids {
            if let Some(held) = self.held_coinbase(&tx.as_bytes()) {
                for (index, address) in &held.outpoints {
                    self.watched_outpoint_partition.insert_wtx(
                        wtx,
                        &WatchedOutpointKey {
                            tx_id: tx.as_bytes(),
                            index: (*index).into(),
                        },
                        address,
                    );
                }
            }
            for held in self.held_gift_spend(wtx, &tx.as_bytes())? {
                taken_gift_events.push((daa, held.clone()));
                let GiftPushEvent::Opened(gift) = held else {
                    continue;
                };
                for (tx_id, index) in &gift.spent {
                    let key = WatchedOutpointKey {
                        tx_id: *tx_id,
                        index: (*index).into(),
                    };
                    if let Some(coin) = self.gift_outpoint_partition.get_wtx(wtx, &key)? {
                        removed_gift_coins.push((key, coin));
                    }
                    self.gift_outpoint_partition.remove_wtx(wtx, &key);
                }
            }
            let Some(key) = self
                .tx_id_to_acceptance_partition
                .key_by_tx_id(tx.as_ref())?
            else {
                continue;
            };
            let lookup_results = self
                .tx_id_to_acceptance_partition
                .update_acceptance_wtx(wtx, &key, block_hash, daa)?;
            match lookup_results {
                LookupOutput::KeyDoesNotExist => {}
                LookupOutput::KeyExistsNoEntries => {
                    tracked_tx_ids.push(key.tx_id);
                    // Resolved before: accepted again after a reorg took its acceptance away,
                    // which undid a group message's binding. Bound again.
                    if let Some((blinded_group_id, sender_pubkey)) =
                        self.stored_group_message(&key.tx_id)?
                        && !self.group_sender_binding_partition.check_or_bind_wtx(
                            wtx,
                            &blinded_group_id,
                            &sender_pubkey,
                            &key.tx_id,
                        )?
                    {
                        warn!(tx_id = %tx.to_string(), "Group id bound to another sender while its message was not accepted");
                    }
                }
                LookupOutput::KeysExistsWithEntries => {
                    tracked_tx_ids.push(key.tx_id);
                    debug!("request sender for: {} {}", daa, tx);
                    // Asked once the transaction commits (`ask_senders`): sent from here, a
                    // retried transaction asked twice, and a full queue blocked this thread
                    // while the data source waited on it.
                    self.sender_requests.borrow_mut().push((daa, tx.as_bytes()));
                    self.pending_sender_resolution_partition.insert_wtx(
                        wtx,
                        &PendingResolutionKey {
                            accepting_daa_score: daa.into(),
                            tx_id: tx.as_bytes(),
                        },
                    )
                }
            }
        }
        self.accepting_block_to_tx_id_partition
            .insert_wtx(wtx, &block_hash, &tracked_tx_ids);
        // A retried write transaction replaces the block's entry.
        let mut removed = self.removed_gift_coins.borrow_mut();
        removed.retain(|(hash, _)| *hash != block_hash);
        if !removed_gift_coins.is_empty() || !taken_gift_events.is_empty() {
            if removed.len() >= REMOVED_GIFT_COINS_BLOCKS {
                removed.pop_front();
            }
            removed.push_back((block_hash, (removed_gift_coins, taken_gift_events)));
        }

        Ok(())
    }

    /// What the block processor held for this accepted coinbase, if anything. Taken from the
    /// held set once; a retried write transaction finds it in `taken_coinbase`.
    fn held_coinbase(&self, tx_id: &[u8; 32]) -> Option<crate::HeldCoinbase> {
        let mut taken = self.taken_coinbase.borrow_mut();
        if let Some(held) = taken.get(tx_id) {
            return Some(held.clone());
        }
        let held = crate::take_coinbase_credit(tx_id)?;
        taken.insert(*tx_id, held.clone());
        Some(held)
    }

    /// The "Received" pushes of the coinbases accepted by the transaction just committed.
    fn send_coinbase_pushes(&self) {
        for (_, held) in self.taken_coinbase.borrow_mut().drain() {
            if let Some(event) = held.event
                && let Some(funds_tx) = &self.push_funds_tx
                && funds_tx.try_send(event).is_err()
            {
                warn!("Dropping funds push event; queue is full");
            }
        }
    }

    /// The gift spends and requests the block processor held for this accepted tx, taken from
    /// the store by `wtx`. Kept in `taken_gift_spends` until it commits; a retry takes them again.
    fn held_gift_spend(
        &self,
        wtx: &mut WriteTransaction,
        tx_id: &[u8; 32],
    ) -> anyhow::Result<Vec<GiftPushEvent>> {
        if !crate::gift_pending(tx_id) {
            return Ok(Vec::new());
        }
        let events: Vec<GiftPushEvent> = self
            .gift_outpoint_partition
            .take_events_wtx(wtx, tx_id, &[GIFT_OPENED_KIND, GIFT_REQUEST_KIND])?
            .into_iter()
            .filter_map(|(kind, bytes)| GiftPushEvent::decode(kind, &bytes))
            .collect();
        self.taken_gift_spends
            .borrow_mut()
            .insert(*tx_id, events.clone());
        Ok(events)
    }

    /// The gift pushes of the spends and requests accepted by the transaction just committed.
    fn send_gift_pushes(&self) {
        let taken: Vec<_> = self.taken_gift_spends.borrow_mut().drain().collect();
        for (tx_id, _) in &taken {
            crate::forget_gift_pending(tx_id);
        }
        for event in taken.into_iter().flat_map(|(_, events)| events) {
            if let Some(gift_tx) = &self.push_gift_tx
                && gift_tx.try_send(event).is_err()
            {
                warn!("Dropping gift push event; queue is full");
            }
        }
    }

    fn handle_processed_block(
        &self,
        state: &mut State,
        compact_header: CompactHeader,
    ) -> anyhow::Result<()> {
        match &mut state.sync_state {
            SyncState::Initial => {
                state.shared_state.processed_blocks.insert(
                    compact_header.block_hash,
                    (compact_header.daa_score, compact_header.blue_work),
                );
            }
            SyncState::Synced {
                last_accepting_block,
                ..
            } => {
                let need_to_delete = (state.shared_state.processed_blocks.len() + 1)
                    .saturating_sub(self.synced_capacity);
                (0..need_to_delete).for_each(|_| {
                    state.shared_state.processed_blocks.pop_front();
                });
                state.shared_state.processed_blocks.insert(
                    compact_header.block_hash,
                    (compact_header.daa_score, compact_header.blue_work),
                );
                while let Some(vcc) = state.shared_state.realtime_queue_vcc.pop_front() {
                    if vcc.removed_chain_block_hashes.is_empty()
                        && vcc.added_chain_block_hashes.is_empty()
                    {
                        continue;
                    }
                    if vcc.added_chain_block_hashes.iter().any(|hash| {
                        !state
                            .shared_state
                            .processed_blocks
                            .contains_key(&hash.as_bytes())
                    }) {
                        state.shared_state.realtime_queue_vcc.push_front(vcc);
                        break;
                    }
                    let (last_block, last_blue_work) =
                        self.handle_vcc(&state.shared_state, &vcc)?;
                    *last_accepting_block = (last_block, last_blue_work);
                }
            }
            SyncState::Syncing {
                last_accepting_block,
                syncer,
                syncer_id,
                target_block: (target_block, target_blue_work),
                sync_queue,
            } => {
                let need_to_delete = (state.shared_state.processed_blocks.len() + 1)
                    .saturating_sub(self.synced_capacity);
                (0..need_to_delete).for_each(|_| {
                    state.shared_state.processed_blocks.pop_front();
                });
                state.shared_state.processed_blocks.insert(
                    compact_header.block_hash,
                    (compact_header.daa_score, compact_header.blue_work),
                );
                let Some(vcc) = sync_queue.take() else {
                    return Ok(());
                };
                if vcc.added_chain_block_hashes.iter().any(|hash| {
                    !state
                        .shared_state
                        .processed_blocks
                        .contains_key(&hash.as_bytes())
                }) {
                    assert!(sync_queue.is_none());
                    sync_queue.replace(vcc);
                    return Ok(());
                }
                let last = vcc.added_chain_block_hashes.last().unwrap().as_bytes();
                if &last == target_block
                    || state.shared_state.processed_blocks.get(&last).unwrap().1 > *target_blue_work
                {
                    // todo shrink queues
                    ack_syncer(syncer, NotificationAck::Stop);
                    let last_accepting_block = self.handle_vc_resp(&state.shared_state, vcc)?;
                    state.sync_state = SyncState::Synced {
                        last_syncer_id: *syncer_id,
                        last_accepting_block,
                    };
                } else {
                    let last = self.handle_vc_resp(&state.shared_state, vcc)?;
                    *last_accepting_block = last;
                    ack_syncer(syncer, NotificationAck::Continue);
                }
            }
        }
        Ok(())
    }

    /// The resolved sender is blocked: drop what waited on it instead of completing it. Records
    /// still to be indexed by sender are never written; the ones already written under the
    /// receiver, inbox tag, group or recipient (with an unknown sender) are removed, along with
    /// the payload. No push.
    /// Personal mode, with the sender now known: whether the block processor would have stored
    /// this record (its `store_content`). A record whose sender was unknown is stored until then.
    fn personal_keeps(
        &self,
        key: &AcceptanceKey,
        sender: &AddressPayload,
        tx_id: &[u8; 32],
    ) -> anyhow::Result<bool> {
        let entries = self.tx_id_to_acceptance_partition.entries(key, entry_key_len)?;
        // Nothing waits: already resolved (a second answer for the tx). Its rows stand as decided.
        if entries.is_empty() {
            return Ok(true);
        }
        // The receiver the block processor picks with the sender known, as the rekey in
        // `handle_sender_address`: the alt one when the records sit on the sender's change.
        let alt = self.tx_alt_receiver_partition.get(tx_id)?;
        let receiver = match alt {
            Some(alt) if key.receiver == *sender && alt.receiver != *sender => alt.receiver,
            // On the sender's change with no alt noted: a later copy of a resolved tx (a tx with
            // no other output notes its own receiver). The real receiver is unknown here, so the
            // first copy's decision stands: dropped copies are remembered, kept ones stay kept.
            None if key.receiver == *sender => return Ok(!crate::is_blocked_tx(tx_id)),
            _ => key.receiver,
        };
        let address_allows = crate::personal_allows(Some(sender), &receiver);
        let mut inbox_tag_allows = false;
        for (partition_id, entry_key) in entries {
            match partition_id {
                PartitionId::GroupMessageByBlindedGroupId => {
                    let entry_key = GroupMessageKeyByBlindedGroupId::try_ref_from_bytes(&entry_key)
                        .map_err(|_| anyhow::anyhow!("Key conversion error"))?;
                    return Ok(crate::personal_group_message_allows(
                        Some(sender),
                        &entry_key.blinded_group_id,
                    ));
                }
                PartitionId::ContextualMessageByInbox => {
                    let entry_key = ContextualMessageByInboxKey::try_ref_from_bytes(&entry_key)
                        .map_err(|_| anyhow::anyhow!("Key conversion error"))?;
                    inbox_tag_allows |= crate::is_personal_inbox_tag(&entry_key.inbox_tag);
                }
                _ => {}
            }
        }
        Ok(address_allows || inbox_tag_allows)
    }

    /// After a committed change up to an accepting block with DAA score `daa`: ages out held
    /// gift pushes and, in personal mode, records whose tx was never accepted. At most once per
    /// `SWEEP_INTERVAL`. Both count the accepted chain's DAA, not wall time, so an outage or a
    /// lag behind the block processor uses none of their wait.
    fn sweep(&self, daa: u64) {
        if self
            .last_sweep
            .get()
            .is_some_and(|at| at.elapsed() < SWEEP_INTERVAL)
        {
            return;
        }
        self.last_sweep.set(Some(Instant::now()));
        if let Err(err) = self.expire_held_gifts(daa) {
            warn!(%err, "Sweep of held gift pushes failed");
        }
        if let Err(err) = self.sweep_unaccepted(daa) {
            warn!(%err, "Sweep of never-accepted records failed");
        }
    }

    /// Drops the gift pushes held for a tx not accepted within `PENDING_GIFT_EVENT_TTL_DAA` of
    /// its block.
    fn expire_held_gifts(&self, daa: u64) -> anyhow::Result<()> {
        let expired: Vec<_> = self
            .gift_outpoint_partition
            .held_events()?
            .into_iter()
            .filter(|(_, _, held_daa)| held_daa.saturating_add(crate::PENDING_GIFT_EVENT_TTL_DAA) < daa)
            .collect();
        if expired.is_empty() {
            return Ok(());
        }
        loop {
            let mut wtx = self.tx_keyspace.write_tx()?;
            for (tx_id, kind, _) in &expired {
                self.gift_outpoint_partition.remove_event_wtx(&mut wtx, tx_id, *kind);
            }
            if wtx.commit()?.is_ok() {
                break;
            }
            warn!("Conflict detected, retry dropping expired gift pushes");
        }
        for (tx_id, _, _) in &expired {
            crate::forget_gift_pending(tx_id);
        }
        debug!(count = expired.len(), "Dropped gift pushes whose tx was never accepted");
        Ok(())
    }

    /// Personal mode: a record waits on its sender until its tx is accepted. One whose tx is
    /// never accepted (a double-spend loser) never gets a sender; once the accepted chain is
    /// `UNACCEPTED_GRACE_DAA` past its block, it is kept only if it is mine without the sender
    /// (its receiver, inbox tag or group). The records are the block processor's
    /// `note_unresolved` ones, each looked up by tx id; the first sweep after a start loads the
    /// ones still waiting from the store (one full read).
    fn sweep_unaccepted(&self, daa: u64) -> anyhow::Result<()> {
        if !crate::personal_filtering_active() {
            return Ok(());
        }
        if !self.unresolved_loaded.replace(true) {
            for key in self.tx_id_to_acceptance_partition.unaccepted_keys_with_entries() {
                // Its block's score isn't kept: counted from now.
                crate::note_unresolved(key?.tx_id, daa);
            }
        }
        let mut done = Vec::new();
        let mut dropped = 0usize;
        let rtx = self.tx_keyspace.read_tx();
        for (tx_id, block_daa) in crate::unresolved_records() {
            let Some(key) = self.tx_id_to_acceptance_partition.key_by_tx_id(&tx_id)? else {
                done.push(tx_id);
                continue;
            };
            let accepted = self
                .tx_id_to_acceptance_partition
                .acceptance_by_tx_id_rtx(&rtx, &tx_id)?
                .is_some();
            let waiting = !self
                .tx_id_to_acceptance_partition
                .entries(&key, entry_key_len)?
                .is_empty();
            if accepted || !waiting {
                done.push(tx_id);
            } else if block_daa.saturating_add(UNACCEPTED_GRACE_DAA) < daa {
                if !self.personal_keeps_unsent(&key)? {
                    self.discard_sender_record(&key, tx_id, 0, false)?;
                    dropped += 1;
                }
                done.push(tx_id);
            }
        }
        crate::forget_unresolved(&done);
        if dropped > 0 {
            info!(dropped, "Personal mode dropped records whose tx was never accepted");
        }
        Ok(())
    }

    /// Personal mode, with no sender to go by: whether the record is mine by its receiver (or the
    /// receiver it would move to), its inbox tag or its group.
    fn personal_keeps_unsent(&self, key: &AcceptanceKey) -> anyhow::Result<bool> {
        let alt = self.tx_alt_receiver_partition.get(&key.tx_id)?;
        if crate::personal_allows(None, &key.receiver)
            || alt.is_some_and(|alt| crate::personal_allows(None, &alt.receiver))
        {
            return Ok(true);
        }
        for (partition_id, entry_key) in self.tx_id_to_acceptance_partition.entries(key, entry_key_len)? {
            match partition_id {
                PartitionId::GroupMessageByBlindedGroupId => {
                    let entry_key = GroupMessageKeyByBlindedGroupId::try_ref_from_bytes(&entry_key)
                        .map_err(|_| anyhow::anyhow!("Key conversion error"))?;
                    if crate::personal_group_message_allows(None, &entry_key.blinded_group_id) {
                        return Ok(true);
                    }
                }
                PartitionId::ContextualMessageByInbox => {
                    let entry_key = ContextualMessageByInboxKey::try_ref_from_bytes(&entry_key)
                        .map_err(|_| anyhow::anyhow!("Key conversion error"))?;
                    if crate::is_personal_inbox_tag(&entry_key.inbox_tag) {
                        return Ok(true);
                    }
                }
                _ => {}
            }
        }
        Ok(false)
    }

    /// Drop a record that waited on its sender: a blocked sender's (`blocked`), or one personal
    /// mode doesn't keep.
    fn discard_sender_record(
        &self,
        key: &AcceptanceKey,
        tx_id: [u8; 32],
        daa: DaaScore,
        blocked: bool,
    ) -> anyhow::Result<()> {
        let open = |name: &str| self.tx_keyspace.open_partition(name, PartitionCreateOptions::default());
        let payloads = crate::CHAT_TX_ID_PARTITIONS.map(open);
        loop {
            let mut wtx = self.tx_keyspace.write_tx()?;
            self.pending_sender_resolution_partition.remove_wtx(
                &mut wtx,
                &PendingResolutionKey {
                    accepting_daa_score: daa.into(),
                    tx_id,
                },
            );
            self.tx_id_to_acceptance_partition.resolve_entries_wtx(
                &mut wtx,
                key,
                entry_key_len,
                |wtx, entry| {
                    if !matches!(entry.action, Action::UpdateValueSender) {
                        return Ok(());
                    }
                    let name = match entry.partition_id {
                        PartitionId::HandshakeByReceiver => "handshake_by_receiver",
                        PartitionId::ContextualMessageByInbox => "contextual_message_by_inbox",
                        PartitionId::PaymentByReceiver => "payment_by_receiver",
                        PartitionId::GroupMessageByBlindedGroupId => "group_message_by_blinded_group_id",
                        PartitionId::GroupControlByRecipient => "group_control_by_recipient",
                        _ => return Ok(()),
                    };
                    wtx.remove(&open(name)?, entry.key);
                    Ok(())
                },
            )?;
            for payload in &payloads {
                wtx.remove(payload.as_ref().map_err(|e| anyhow::anyhow!("{e}"))?, tx_id);
            }
            self.tx_alt_receiver_partition.remove_wtx(&mut wtx, &tx_id);
            self.tx_output0_owner_partition
                .remove_deferred_sender_wtx(&mut wtx, &tx_id);
            if wtx.commit()?.is_ok() {
                // Another block can carry the same tx, with its sender unknown then.
                crate::remember_blocked_tx(tx_id);
                if blocked {
                    debug!(tx_id = %tx_id.to_hex_64(), "Dropped a blocked sender's record");
                } else {
                    debug!(tx_id = %tx_id.to_hex_64(), "Dropped a record personal mode doesn't keep");
                }
                return Ok(());
            }
            warn!("Conflict detected, retry dropping a record that waited on its sender");
        }
    }

    /// The senders the transaction just committed waits on.
    fn ask_senders(&self) -> anyhow::Result<()> {
        let requests = std::mem::take(&mut *self.sender_requests.borrow_mut());
        for (daa_score, tx_id) in requests {
            self.ask_sender(daa_score, tx_id)?;
        }
        Ok(())
    }

    /// Resolve the sender of an accepted tx: with the one the block processor took from the
    /// parent's output 0 (now that the tx is accepted it is the sender), otherwise by asking the
    /// node through the data source. Never blocks.
    fn ask_sender(&self, daa_score: u64, tx_id: [u8; 32]) -> anyhow::Result<()> {
        if let Some(sender) = self.tx_output0_owner_partition.deferred_sender(&tx_id)? {
            return self.resolve_sender(sender, tx_id, daa_score);
        }
        if self
            .sender_lookup_tx
            .send(SenderLookup { daa_score, tx_id })
            .is_err()
        {
            // Only when the data source is gone (shutting down): the pending key stays, so the
            // next start asks again.
            warn!(tx_id = %tx_id.to_hex_64(), "Data source gone; sender lookup left for the next start");
        }
        Ok(())
    }

    fn handle_sender_address(
        &self,
        sender: RpcAddress,
        tx_id: [u8; 32],
        daa: DaaScore,
    ) -> anyhow::Result<()> {
        let _span = info_span!("handle sender address", %sender).entered();
        self.resolve_sender(AddressPayload::try_from(&sender)?, tx_id, daa)
    }

    /// Complete the records waiting on `tx_id`'s sender, now known.
    fn resolve_sender(
        &self,
        sender: AddressPayload,
        tx_id: [u8; 32],
        daa: DaaScore,
    ) -> anyhow::Result<()> {
        let Some(key) = self.tx_id_to_acceptance_partition.key_by_tx_id(&tx_id)? else {
            // Pruned since (periodic processor), or a second answer: nothing waits.
            debug!(tx_id = %tx_id.to_hex_64(), "Sender resolved for a tx with no acceptance record");
            return Ok(());
        };
        if crate::is_blocked_address(&sender) {
            return self.discard_sender_record(&key, tx_id, daa, true);
        }
        if crate::personal_filtering_active() && !self.personal_keeps(&key, &sender, &tx_id)? {
            return self.discard_sender_record(&key, tx_id, daa, false);
        }
        loop {
            let mut wtx = self.tx_keyspace.write_tx()?;
            let push_events = std::cell::RefCell::new(Vec::new());
            let rtx = self.tx_keyspace.read_tx();
            self.pending_sender_resolution_partition.remove_wtx(
                &mut wtx,
                &PendingResolutionKey {
                    accepting_daa_score: daa.into(),
                    tx_id,
                },
            );
            self.tx_output0_owner_partition
                .remove_deferred_sender_wtx(&mut wtx, &tx_id);
            // Indexed with the sender unknown, the receiver was the first standard output. If
            // that is the sender (its change, ordered [change, recipient]), the records move to
            // the output the block processor would have picked with the sender known.
            let alt = self.tx_alt_receiver_partition.get_wtx(&mut wtx, &tx_id)?;
            self.tx_alt_receiver_partition.remove_wtx(&mut wtx, &tx_id);
            let rekey = alt.filter(|alt| key.receiver == sender && alt.receiver != sender);
            let new_receiver = rekey.map(|alt| alt.receiver);
            self.tx_id_to_acceptance_partition.resolve_entries_wtx(
                &mut wtx,
                &key,
                entry_key_len,
                |wtx, entry| match entry.partition_id {
                    PartitionId::Metadata
                    | PartitionId::BlockCompactHeaders
                    | PartitionId::BlockDaaIndex
                    | PartitionId::BlockGaps
                    | PartitionId::TxIdToHandshake
                    | PartitionId::TxIdToPayment
                    | PartitionId::AcceptingBlockToTxIds
                    | PartitionId::TxIdToAcceptance
                    | PartitionId::PendingSenders
                    | PartitionId::TxIDToSelfStash
                    | PartitionId::TxIdToGroupMessage
                    | PartitionId::GroupInviteByTag
                    | PartitionId::TxIdToGroupInvite
                    | PartitionId::TxIdToGroupControl => {
                        panic!("Unexpected partition id")
                    }
                    PartitionId::HandshakeByReceiver => {
                        if !matches!(entry.action, Action::UpdateValueSender) {
                            panic!("Unexpected action")
                        }
                        let mut key = HandshakeKeyByReceiver::try_read_from_bytes(entry.key)
                            .map_err(|_| anyhow::anyhow!("Key conversion error"))?;
                        if let Some(receiver) = new_receiver {
                            self.handshake_by_receiver_partition.remove_wtx(wtx, &key);
                            key.receiver = receiver;
                        }
                        let key = &key;
                        let payload = self
                            .tx_id_to_handshake_partition
                            .get_rtx(&rtx, &key.tx_id)
                            .ok()
                            .flatten()
                            .map(|bytes| String::from_utf8_lossy(bytes.as_ref()).to_string());
                        self.handshake_by_receiver_partition.insert_wtx(
                            wtx,
                            key,
                            Some(sender),
                        )?;
                        push_events.borrow_mut().push(PushEvent {
                            kind: PushEventKind::Handshake,
                            watched_address: key.receiver,
                            sender,
                            receiver: key.receiver,
                            alias: None,
                            tx_id: key.tx_id,
                            amount: None,
                            payload,
                            timestamp: key.block_time.into(),
                            daa_score: daa,
                            blinded_group_id: None,
                            group_control_recipient: None,
                            inbox_tag: None,
                        });
                        Ok(())
                    }
                    PartitionId::HandshakeBySender => {
                        if !matches!(entry.action, Action::InsertByKeySender) {
                            panic!("Unexpected action")
                        }
                        let mut key = HandshakeKeyBySender::try_read_from_bytes(entry.key)
                            .map_err(|_| anyhow::anyhow!("Key conversion error"))?;
                        key.sender = sender;
                        if let Some(receiver) = new_receiver {
                            key.receiver = receiver;
                        }
                        self.handshake_by_sender_partition.insert_wtx(wtx, &key);
                        Ok(())
                    }
                    PartitionId::ContextualMessageBySender => {
                        if !matches!(entry.action, Action::InsertByKeySender) {
                            panic!("Unexpected action")
                        }
                        let mut key = ContextualMessageBySenderKey::try_read_from_bytes(entry.key)
                            .map_err(|_| anyhow::anyhow!("Key conversion error"))?;
                        key.sender = sender;
                        if let Some(receiver) = new_receiver {
                            key.receiver = receiver;
                        }
                        self.contextual_message_by_sender_partition
                            .insert(wtx, &key);
                        let payload = self
                            .tx_id_to_contextual_message_partition
                            .get_rtx(&rtx, &key.tx_id)
                            .ok()
                            .flatten()
                            .map(|bytes| String::from_utf8_lossy(bytes.as_ref()).to_string());
                        let alias_len = key
                            .alias
                            .iter()
                            .position(|byte| *byte == 0)
                            .unwrap_or(key.alias.len());
                        let alias = String::from_utf8_lossy(&key.alias[..alias_len]).to_string();
                        push_events.borrow_mut().push(PushEvent {
                            kind: PushEventKind::Contextual,
                            watched_address: sender,
                            sender,
                            receiver: key.receiver,
                            alias: Some(alias),
                            tx_id: key.tx_id,
                            amount: None,
                            payload,
                            timestamp: key.block_time.into(),
                            daa_score: daa,
                            blinded_group_id: None,
                            group_control_recipient: None,
                            inbox_tag: None,
                        });
                        Ok(())
                    }
                    PartitionId::ContextualMessageByInbox => {
                        // No-handshake messaging: fill in the resolved sender for the inbox-tag
                        // index (same deferred shape as HandshakeByReceiver) and now that the sender
                        // is known, emit the recipient's discovery push routed by inbox tag.
                        if !matches!(entry.action, Action::UpdateValueSender) {
                            panic!("Unexpected action")
                        }
                        let key = ContextualMessageByInboxKey::try_ref_from_bytes(entry.key)
                            .map_err(|_| anyhow::anyhow!("Key conversion error"))?;
                        self.contextual_message_by_inbox_partition
                            .insert_wtx(wtx, key, Some(sender))?;
                        let payload = self
                            .tx_id_to_contextual_message_partition
                            .get_rtx(&rtx, &key.tx_id)
                            .ok()
                            .flatten()
                            .map(|bytes| String::from_utf8_lossy(bytes.as_ref()).to_string());
                        push_events.borrow_mut().push(PushEvent {
                            kind: PushEventKind::Contextual,
                            // Unused for inbox-tag routing (only logged); use the resolved sender so
                            // address stringification never sees a zero address.
                            watched_address: sender,
                            sender,
                            receiver: sender,
                            alias: None,
                            tx_id: key.tx_id,
                            amount: None,
                            payload,
                            timestamp: key.block_time.into(),
                            daa_score: daa,
                            blinded_group_id: None,
                            group_control_recipient: None,
                            inbox_tag: Some(key.inbox_tag),
                        });
                        Ok(())
                    }
                    PartitionId::PaymentByReceiver => {
                        if !matches!(entry.action, Action::UpdateValueSender) {
                            panic!("Unexpected action")
                        }
                        let mut key = PaymentKeyByReceiver::try_read_from_bytes(entry.key)
                            .map_err(|_| anyhow::anyhow!("Key conversion error"))?;
                        let payment = self
                            .tx_id_to_payment_partition
                            .get_rtx(&rtx, &key.tx_id)
                            .ok()
                            .flatten();
                        let mut amount = payment.as_ref().map(|data| data.amount());
                        if let Some(alt) = rekey {
                            self.payment_by_receiver_partition.remove_wtx(wtx, &key);
                            key.receiver = alt.receiver;
                            // The amount stored is what the receiver's output pays.
                            if let Some(data) = &payment {
                                self.tx_id_to_payment_partition.insert_wtx(
                                    wtx,
                                    &key.tx_id,
                                    alt.amount.get(),
                                    data.sealed_hex(),
                                )?;
                                amount = Some(alt.amount.get());
                            }
                        }
                        let key = &key;
                        let payload = payment
                            .as_ref()
                            .map(|data| String::from_utf8_lossy(data.sealed_hex()).to_string());
                        self.payment_by_receiver_partition.insert_wtx(
                            wtx,
                            key,
                            Some(sender),
                        )?;
                        // A tip is pushed like any payment; see block_processor (IDX-028).
                        if sender != key.receiver {
                            push_events.borrow_mut().push(PushEvent {
                                kind: PushEventKind::Payment,
                                watched_address: key.receiver,
                                sender,
                                receiver: key.receiver,
                                alias: None,
                                tx_id: key.tx_id,
                                amount,
                                payload,
                                timestamp: key.block_time.into(),
                                daa_score: daa,
                                blinded_group_id: None,
                                group_control_recipient: None,
                                inbox_tag: None,
                            });
                        } else {
                            trace!(sender = ?sender, "Skipping payment push: receiver matches sender");
                        }
                        Ok(())
                    }
                    PartitionId::PaymentBySender => {
                        if !matches!(entry.action, Action::InsertByKeySender) {
                            panic!("Unexpected action")
                        }
                        let mut key = PaymentKeyBySender::try_read_from_bytes(entry.key)
                            .map_err(|_| anyhow::anyhow!("Key conversion error"))?;
                        key.sender = sender;
                        if let Some(receiver) = new_receiver {
                            key.receiver = receiver;
                        }
                        self.payment_by_sender_partition.insert_wtx(wtx, &key);
                        Ok(())
                    }
                    PartitionId::SelfStashByOwner => {
                        if !matches!(entry.action, Action::InsertByKeySender) {
                            panic!("Unexpected action")
                        }
                        let mut key = SelfStashKeyByOwner::try_read_from_bytes(entry.key)
                            .map_err(|_| anyhow::anyhow!("Key conversion error"))?;
                        key.owner = sender;
                        let self_stash_alias = parse_self_stash_alias(key.scope.as_bytes());
                        self.self_stash_by_owner_partition.insert_wtx(wtx, &key);
                        let payload = self
                            .tx_id_to_self_stash_partition
                            .get_rtx(&rtx, &key.tx_id)
                            .ok()
                            .flatten()
                            .map(|bytes| String::from_utf8_lossy(bytes.as_ref()).to_string());
                        push_events.borrow_mut().push(PushEvent {
                            kind: PushEventKind::SelfStash,
                            watched_address: sender,
                            sender,
                            receiver: AddressPayload::default(),
                            alias: self_stash_alias,
                            tx_id: key.tx_id,
                            amount: None,
                            payload,
                            timestamp: key.block_time.into(),
                            daa_score: daa,
                            blinded_group_id: None,
                            group_control_recipient: None,
                            inbox_tag: None,
                        });
                        Ok(())
                    }
                    PartitionId::GroupMessageByBlindedGroupId => {
                        if !matches!(entry.action, Action::UpdateValueSender) {
                            panic!("Unexpected action")
                        }
                        let key = GroupMessageKeyByBlindedGroupId::try_ref_from_bytes(entry.key)
                            .map_err(|_| anyhow::anyhow!("Key conversion error"))?;
                        // The payload can be gone (POST /personal/purge-all, purge-sender): drop
                        // the row like an unparsable one instead of failing the resolution, which
                        // stopped this processor on every start.
                        let Some(payload) = self
                            .tx_id_to_group_message_partition
                            .get_rtx(&rtx, &key.tx_id)?
                        else {
                            debug!(tx_id = %key.tx_id.to_hex_64(), "Group message payload is gone; dropping its row");
                            self.group_message_by_blinded_group_id_partition
                                .remove_wtx(wtx, key);
                            return Ok(());
                        };
                        let wire_payload = format!(
                            "ciph_msg:1:gcomm:{}",
                            String::from_utf8_lossy(payload.as_ref())
                        );
                        let Some(SealedOperation::GroupMessageV1(message)) =
                            parse_sealed_operation(wire_payload.as_bytes())
                        else {
                            self.group_message_by_blinded_group_id_partition
                                .remove_wtx(wtx, key);
                            self.tx_id_to_group_message_partition
                                .remove_wtx(wtx, &key.tx_id);
                            return Ok(());
                        };
                        let sender_pubkey = decode_fixed_hex::<32>(message.sender_pub)?;
                        // Bound here, on acceptance (sender resolution runs only for accepted
                        // txs), and undone if a reorg takes the acceptance away.
                        if !sender.matches_xonly_pubkey(&sender_pubkey)
                            || !self.group_sender_binding_partition.check_or_bind_wtx(
                                wtx,
                                &key.blinded_group_id,
                                &sender_pubkey,
                                &key.tx_id,
                            )?
                        {
                            warn!(tx_id = %key.tx_id.to_hex_64(), "Rejecting group message after sender resolution");
                            self.group_message_by_blinded_group_id_partition
                                .remove_wtx(wtx, key);
                            self.tx_id_to_group_message_partition
                                .remove_wtx(wtx, &key.tx_id);
                            return Ok(());
                        }
                        self.group_message_by_blinded_group_id_partition
                            .insert_wtx(wtx, key, Some(sender))?;
                        push_events.borrow_mut().push(PushEvent {
                            kind: PushEventKind::GroupMessage,
                            watched_address: AddressPayload::default(),
                            sender,
                            receiver: AddressPayload::default(),
                            alias: None,
                            tx_id: key.tx_id,
                            amount: None,
                            payload: Some(String::from_utf8_lossy(payload.as_ref()).to_string()),
                            timestamp: key.block_time.into(),
                            daa_score: daa,
                            blinded_group_id: Some(key.blinded_group_id),
                            group_control_recipient: None,
                            inbox_tag: None,
                        });
                        Ok(())
                    }
                    PartitionId::GroupControlByRecipient => {
                        if !matches!(entry.action, Action::UpdateValueSender) {
                            panic!("Unexpected action")
                        }
                        self.group_control_by_recipient_partition.insert_wtx(
                            wtx,
                            GroupControlKeyByRecipient::try_ref_from_bytes(entry.key)
                                .map_err(|_| anyhow::anyhow!("Key conversion error"))?,
                            Some(sender),
                        )
                    }
                    PartitionId::GroupControlBySender => {
                        if !matches!(entry.action, Action::InsertByKeySender) {
                            panic!("Unexpected action")
                        }
                        let mut key = GroupControlKeyBySender::try_read_from_bytes(entry.key)
                            .map_err(|_| anyhow::anyhow!("Key conversion error"))?;
                        key.sender = sender;
                        self.group_control_by_sender_partition.insert_wtx(wtx, &key);
                        let payload = self
                            .tx_id_to_group_control_partition
                            .get_rtx(&rtx, &key.tx_id)?
                            .map(|bytes| String::from_utf8_lossy(bytes.as_ref()).to_string());
                        let recipient = (key.recipient != AddressPayload::default())
                            .then_some(key.recipient);
                        push_events.borrow_mut().push(PushEvent {
                            kind: PushEventKind::GroupControl,
                            watched_address: sender,
                            sender,
                            receiver: key.recipient,
                            alias: None,
                            tx_id: key.tx_id,
                            amount: None,
                            payload,
                            timestamp: key.block_time.into(),
                            daa_score: daa,
                            blinded_group_id: None,
                            group_control_recipient: recipient,
                            inbox_tag: None,
                        });
                        Ok(())
                    }
                },
            )?;
            if let Some(receiver) = new_receiver {
                // No owner record means output 0 paid the old receiver, which is the sender. A
                // tx spending it must still take the sender, not the new receiver.
                if self
                    .tx_output0_owner_partition
                    .get_wtx(&mut wtx, &tx_id)?
                    .is_none()
                {
                    self.tx_output0_owner_partition
                        .insert_wtx(&mut wtx, &tx_id, &key.receiver);
                }
                self.tx_id_to_acceptance_partition
                    .rekey_receiver_wtx(&mut wtx, &key, receiver)?;
                debug!(tx_id = %tx_id.to_hex_64(), "Moved a record from its sender's change to its receiver");
            }

            if wtx.commit()?.is_ok() {
                if let Some(push_tx) = &self.push_tx {
                    for event in push_events.into_inner() {
                        if let Err(err) = push_tx.try_send(event) {
                            warn!(?err, "Dropping push event; queue is full");
                        }
                    }
                }
                return Ok(());
            } else {
                warn!("Conflict detected, retry handling sender update")
            }
        }
    }
}

impl Drop for VirtualProcessor {
    fn drop(&mut self) {
        _ = self
            .command_tx
            .send_blocking(Command::MarkVccSenderClosed)
            .inspect_err(|_| error!("Error sending command to mark vcc sender closed"));
    }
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

/// Room in a syncer's ack channel: the ack for its last reply, and a shutdown's Stop sent before
/// the syncer read that ack.
const SYNCER_ACK_CAPACITY: usize = 2;

/// Answer a syncer. Never blocks: the syncer can be waiting on the data source, which can be
/// waiting on this thread. One ack per reply plus a shutdown's Stop fit the channel; a syncer
/// already gone needs none (its `Stopped` tells this processor).
fn ack_syncer(syncer: &Sender<NotificationAck>, ack: NotificationAck) {
    if let Err(err) = syncer.try_send(ack) {
        if syncer.is_closed() {
            debug!(?ack, "Syncer already stopped");
        } else {
            error!(?ack, %err, "Syncer ack channel full; this is a bug");
        }
    }
}

enum ProcessedBlockOrVccOrSyncer {
    Block(CompactHeader),
    Vcc(RealTimeVccNotification),
    Syncer(SyncVccNotification),
}

impl From<CompactHeader> for ProcessedBlockOrVccOrSyncer {
    fn from(value: CompactHeader) -> Self {
        Self::Block(value)
    }
}

impl From<RealTimeVccNotification> for ProcessedBlockOrVccOrSyncer {
    fn from(value: RealTimeVccNotification) -> Self {
        Self::Vcc(value)
    }
}

impl From<SyncVccNotification> for ProcessedBlockOrVccOrSyncer {
    fn from(value: SyncVccNotification) -> Self {
        Self::Syncer(value)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Ord, PartialOrd)]
struct Cursor {
    pub blue_work: BlueWorkType,
    pub block_hash: [u8; 32],
    pub daa_score: u64,
}

impl From<DbCursor> for Cursor {
    fn from(value: DbCursor) -> Self {
        Cursor {
            blue_work: BlueWorkType::from_be_bytes(value.blue_work),
            block_hash: value.block_hash,
            daa_score: value.daa_score.into(),
        }
    }
}

impl From<Cursor> for DbCursor {
    fn from(value: Cursor) -> Self {
        DbCursor {
            blue_work: value.blue_work.to_be_bytes(),
            block_hash: value.block_hash,
            daa_score: value.daa_score.into(),
        }
    }
}

type DaaScore = u64;
type Continue = bool;

/// The key length of an acceptance entry for `partition_id` (only the partitions that wait on a
/// sender have entries).
fn entry_key_len(partition_id: PartitionId) -> usize {
    match partition_id {
        PartitionId::Metadata
        | PartitionId::BlockCompactHeaders
        | PartitionId::BlockDaaIndex
        | PartitionId::BlockGaps
        | PartitionId::TxIdToHandshake
        | PartitionId::TxIdToPayment
        | PartitionId::AcceptingBlockToTxIds
        | PartitionId::TxIdToAcceptance
        | PartitionId::PendingSenders
        | PartitionId::TxIDToSelfStash
        | PartitionId::TxIdToGroupMessage
        | PartitionId::GroupInviteByTag
        | PartitionId::TxIdToGroupInvite
        | PartitionId::TxIdToGroupControl => {
            panic!("Unexpected partition id")
        }
        PartitionId::HandshakeByReceiver => size_of::<HandshakeKeyByReceiver>(),
        PartitionId::HandshakeBySender => size_of::<HandshakeKeyBySender>(),
        PartitionId::ContextualMessageBySender => {
            size_of::<ContextualMessageBySenderKey>()
        }
        PartitionId::ContextualMessageByInbox => {
            size_of::<ContextualMessageByInboxKey>()
        }
        PartitionId::PaymentByReceiver => size_of::<PaymentKeyByReceiver>(),
        PartitionId::PaymentBySender => size_of::<PaymentKeyBySender>(),
        PartitionId::SelfStashByOwner => size_of::<SelfStashKeyByOwner>(),
        PartitionId::GroupMessageByBlindedGroupId => {
            size_of::<GroupMessageKeyByBlindedGroupId>()
        }
        PartitionId::GroupControlByRecipient => {
            size_of::<GroupControlKeyByRecipient>()
        }
        PartitionId::GroupControlBySender => size_of::<GroupControlKeyBySender>(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::any::type_name;

    #[test]
    fn print_key_sizes() {
        fn print_size<K>() {
            println!("{}:{}", type_name::<K>(), size_of::<K>());
        }

        print_size::<HandshakeKeyByReceiver>();
        print_size::<HandshakeKeyBySender>();
        print_size::<ContextualMessageBySenderKey>();
        print_size::<PaymentKeyByReceiver>();
        print_size::<PaymentKeyBySender>();
        print_size::<SelfStashKeyByOwner>();
        print_size::<GroupMessageKeyByBlindedGroupId>();
        print_size::<GroupControlKeyByRecipient>();
        print_size::<GroupControlKeyBySender>();
    }
}

#[cfg(test)]
mod resolution_tests {
    use super::*;
    use indexer_db::FromBytes;
    use indexer_db::processing::alt_receiver::AltReceiver;
    use indexer_db::processing::tx_id_to_acceptance::InsertionEntry;
    use smallvec::SmallVec;

    fn addr(byte: u8) -> AddressPayload {
        AddressPayload::from_xonly_pubkey([byte; 32])
    }

    fn rpc_addr(byte: u8) -> RpcAddress {
        RpcAddress::new(
            kaspa_addresses::Prefix::Mainnet,
            kaspa_addresses::Version::PubKey,
            &[byte; 32],
        )
    }

    struct Harness {
        _dir: tempfile::TempDir,
        _runtime: tokio::runtime::Runtime,
        ks: TxKeyspace,
        processor: VirtualProcessor,
        _commands: workflow_core::channel::Receiver<Command>,
        lookups: flume::Receiver<SenderLookup>,
        _channels: (
            flume::Sender<CompactHeader>,
            flume::Sender<RealTimeVccNotification>,
        ),
        gifts: flume::Receiver<GiftPushEvent>,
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
            let (processed_tx, processed_rx) = flume::bounded(1);
            let (vcc_tx, vcc_rx) = flume::bounded(1);
            let (syncer_tx, syncer_rx) = flume::bounded(1);
            let (command_tx, commands) = workflow_core::channel::bounded(64);
            let (lookup_tx, lookups) = crate::data_source::sender_lookup_channel();
            let (gift_tx, gifts) = flume::bounded(4);
            let processor = VirtualProcessor::builder()
                .synced_capacity(16)
                .processed_block_tx(processed_rx)
                .realtime_vcc_tx(vcc_rx)
                .syncer_rx(syncer_rx)
                .syncer_tx(syncer_tx)
                .command_tx(command_tx)
                .sender_lookup_tx(lookup_tx)
                .tx_keyspace(ks.clone())
                .metadata_partition(MetadataPartition::new(&ks).unwrap())
                .tx_id_to_acceptance_partition(TxIDToAcceptancePartition::new(&ks).unwrap())
                .accepting_block_to_tx_id_partition(AcceptingBlockToTxIDPartition::new(&ks).unwrap())
                .pending_sender_resolution_partition(
                    PendingSenderResolutionPartition::new(&ks).unwrap(),
                )
                .handshake_by_receiver_partition(HandshakeByReceiverPartition::new(&ks).unwrap())
                .handshake_by_sender_partition(HandshakeBySenderPartition::new(&ks).unwrap())
                .contextual_message_by_sender_partition(
                    ContextualMessageBySenderPartition::new(&ks).unwrap(),
                )
                .contextual_message_by_inbox_partition(
                    ContextualMessageByInboxPartition::new(&ks).unwrap(),
                )
                .self_stash_by_owner_partition(SelfStashByOwnerPartition::new(&ks).unwrap())
                .payment_by_receiver_partition(PaymentByReceiverPartition::new(&ks).unwrap())
                .payment_by_sender_partition(PaymentBySenderPartition::new(&ks).unwrap())
                .tx_id_to_payment_partition(TxIdToPaymentPartition::new(&ks).unwrap())
                .tx_id_to_handshake_partition(TxIdToHandshakePartition::new(&ks).unwrap())
                .tx_id_to_contextual_message_partition(
                    TxIdToContextualMessagePartition::new(&ks).unwrap(),
                )
                .tx_id_to_self_stash_partition(TxIdToSelfStashPartition::new(&ks).unwrap())
                .group_message_by_blinded_group_id_partition(
                    GroupMessageByBlindedGroupIdPartition::new(&ks).unwrap(),
                )
                .tx_id_to_group_message_partition(TxIdToGroupMessagePartition::new(&ks).unwrap())
                .group_sender_binding_partition(GroupSenderBindingPartition::new(&ks).unwrap())
                .group_control_by_sender_partition(GroupControlBySenderPartition::new(&ks).unwrap())
                .group_control_by_recipient_partition(
                    GroupControlByRecipientPartition::new(&ks).unwrap(),
                )
                .tx_id_to_group_control_partition(TxIdToGroupControlPartition::new(&ks).unwrap())
                .tx_alt_receiver_partition(TxAltReceiverPartition::new(&ks).unwrap())
                .tx_output0_owner_partition(TxOutput0OwnerPartition::new(&ks).unwrap())
                .watched_outpoint_partition(WatchedOutpointPartition::new(&ks).unwrap())
                .gift_outpoint_partition(GiftOutpointPartition::new(&ks).unwrap())
                .push_gift_tx(gift_tx)
                .runtime(runtime.handle().clone())
                .build();
            Self {
                _dir: dir,
                _runtime: runtime,
                ks,
                processor,
                _commands: commands,
                lookups,
                _channels: (processed_tx, vcc_tx),
                gifts,
            }
        }

        fn keys(&self, partition: &str) -> Vec<Vec<u8>> {
            let part = self
                .ks
                .open_partition(partition, PartitionCreateOptions::default())
                .unwrap();
            self.ks
                .read_tx()
                .keys(&part)
                .map(|k| k.unwrap().to_vec())
                .collect()
        }
    }

    #[test]
    fn a_gift_push_goes_out_once_its_spend_is_accepted() {
        use indexer_db::processing::gift_outpoints::GiftCoin;
        let h = Harness::new();
        let p = &h.processor;
        let coin = WatchedOutpointKey {
            tx_id: [0xa1; 32],
            index: 0.into(),
        };
        let gift = AddressPayload::default();
        let mut wtx = h.ks.write_tx().unwrap();
        p.gift_outpoint_partition.insert_wtx(
            &mut wtx,
            &coin,
            &GiftCoin {
                address: gift,
                amount: 500_000_000.into(),
            },
        );
        // Held by the block processor, in the store: a restart (the pending set forgotten and
        // loaded again) doesn't lose it.
        let held = GiftPushEvent::Opened(crate::push::GiftOpenedEvent {
            tx_id: [0xa2; 32],
            taken: vec![(gift, 500_000_000)],
            spent: vec![([0xa1; 32], 0)],
            outputs: vec![],
        });
        p.gift_outpoint_partition
            .hold_event_wtx(&mut wtx, &[0xa2; 32], held.kind(), 1, &held.encode());
        wtx.commit().unwrap().unwrap();
        crate::forget_gift_pending(&[0xa2; 32]);
        for (tx_id, _, _) in p.gift_outpoint_partition.held_events().unwrap() {
            crate::note_gift_pending(tx_id);
        }

        let accepting = [0xa3; 32];
        let state = StateShared::new(
            vec![CompactHeader {
                block_hash: accepting,
                blue_work: BlueWorkType::from_u64(1),
                daa_score: 10,
            }],
            true,
        );
        let accepted = RpcAcceptedTransactionIds {
            accepting_block_hash: RpcHash::from_bytes(accepting),
            accepted_transaction_ids: vec![RpcHash::from_bytes([0xa2; 32])],
        };
        let mut wtx = h.ks.write_tx().unwrap();
        p.handle_vcc_addition(&mut wtx, &accepted, &state).unwrap();
        assert!(h.gifts.try_recv().is_err(), "nothing before the commit");
        wtx.commit().unwrap().unwrap();
        p.send_gift_pushes();

        let Ok(GiftPushEvent::Opened(event)) = h.gifts.try_recv() else {
            panic!("pushed once accepted");
        };
        assert_eq!(event.tx_id, [0xa2; 32]);
        assert!(h.keys("gift_outpoints").is_empty(), "the spent coin is forgotten");
        assert!(h.keys("gift_pending_events").is_empty(), "taken once");
        assert!(h.gifts.try_recv().is_err());

        // A reorg removes the accepting block: the coin is back for the spend that wins, and the
        // push is held again.
        let mut wtx = h.ks.write_tx().unwrap();
        p.handle_vcc_removal(&mut wtx, &RpcHash::from_bytes(accepting), &state)
            .unwrap();
        wtx.commit().unwrap().unwrap();
        assert_eq!(h.keys("gift_outpoints"), vec![coin.as_bytes().to_vec()]);
        assert_eq!(p.gift_outpoint_partition.held_events().unwrap().len(), 1);

        // The same tx accepted again (the usual outcome) takes the coin once more.
        let mut wtx = h.ks.write_tx().unwrap();
        p.handle_vcc_addition(&mut wtx, &accepted, &state).unwrap();
        wtx.commit().unwrap().unwrap();
        p.send_gift_pushes();
        assert!(h.keys("gift_outpoints").is_empty());
        assert!(h.keys("gift_pending_events").is_empty());
        assert!(matches!(h.gifts.try_recv(), Ok(GiftPushEvent::Opened(_))), "deduped downstream");

        // A push held for a tx never accepted ages out by the accepted chain's DAA, not time.
        let mut wtx = h.ks.write_tx().unwrap();
        p.gift_outpoint_partition
            .hold_event_wtx(&mut wtx, &[0xa4; 32], held.kind(), 100, &held.encode());
        wtx.commit().unwrap().unwrap();
        crate::note_gift_pending([0xa4; 32]);
        p.expire_held_gifts(100 + crate::PENDING_GIFT_EVENT_TTL_DAA).unwrap();
        assert_eq!(h.keys("gift_pending_events").len(), 1, "within its wait");
        p.expire_held_gifts(101 + crate::PENDING_GIFT_EVENT_TTL_DAA).unwrap();
        assert!(h.keys("gift_pending_events").is_empty());
        assert!(!crate::gift_pending(&[0xa4; 32]));
    }

    #[test]
    fn a_payment_filed_under_its_senders_change_moves_to_the_recipient() {
        let h = Harness::new();
        let p = &h.processor;
        let (sender, recipient) = (1, 2);
        let tx_id = [0x80; 32];
        // Indexed with the sender unknown and outputs [change 100, recipient 5000]: the
        // receiver is output 0, the sender's own change.
        let by_receiver = PaymentKeyByReceiver {
            receiver: addr(sender),
            block_time: 1_000.into(),
            block_hash: [0xb1; 32],
            version: 0,
            tx_id,
        };
        let by_sender = PaymentKeyBySender {
            sender: AddressPayload::default(),
            block_time: by_receiver.block_time,
            block_hash: by_receiver.block_hash,
            receiver: addr(sender),
            version: 0,
            tx_id,
        };
        let key = AcceptanceKey {
            tx_id,
            receiver: addr(sender),
        };
        let mut wtx = h.ks.write_tx().unwrap();
        p.tx_id_to_payment_partition
            .insert_wtx(&mut wtx, &tx_id, 100, b"abcd")
            .unwrap();
        p.payment_by_receiver_partition
            .insert_wtx(&mut wtx, &by_receiver, None)
            .unwrap();
        p.tx_id_to_acceptance_partition
            .insert_wtx(
                &mut wtx,
                &key,
                &[
                    InsertionEntry {
                        partition_id: PartitionId::PaymentByReceiver,
                        action: Action::UpdateValueSender,
                        partition_key: SmallVec::from_slice(by_receiver.as_bytes()),
                    },
                    InsertionEntry {
                        partition_id: PartitionId::PaymentBySender,
                        action: Action::InsertByKeySender,
                        partition_key: SmallVec::from_slice(by_sender.as_bytes()),
                    },
                ],
            )
            .unwrap();
        p.tx_id_to_acceptance_partition
            .update_acceptance_wtx(&mut wtx, &key, [0xa1; 32], 77)
            .unwrap();
        p.tx_alt_receiver_partition.insert_wtx(
            &mut wtx,
            &tx_id,
            &AltReceiver {
                receiver: addr(recipient),
                amount: 5_000.into(),
            },
        );
        p.pending_sender_resolution_partition.insert_wtx(
            &mut wtx,
            &PendingResolutionKey {
                accepting_daa_score: 77.into(),
                tx_id,
            },
        );
        wtx.commit().unwrap().unwrap();

        p.handle_sender_address(rpc_addr(sender), tx_id, 77).unwrap();

        // The receiver-side row moved to the recipient, with the resolved sender as its value.
        let moved = PaymentKeyByReceiver {
            receiver: addr(recipient),
            ..by_receiver
        };
        assert_eq!(h.keys("payment_by_receiver"), vec![moved.as_bytes().to_vec()]);
        let rtx = h.ks.read_tx();
        let receiver_part = h
            .ks
            .open_partition("payment_by_receiver", PartitionCreateOptions::default())
            .unwrap();
        let value = rtx.get(&receiver_part, moved.as_bytes()).unwrap().unwrap();
        assert_eq!(value.as_ref(), addr(sender).as_bytes());
        let filed = PaymentKeyBySender {
            sender: addr(sender),
            receiver: addr(recipient),
            ..by_sender
        };
        assert_eq!(h.keys("payment_by_sender"), vec![filed.as_bytes().to_vec()]);
        // The amount is what the recipient's output pays.
        let payment = p
            .tx_id_to_payment_partition
            .get_rtx(&rtx, &tx_id)
            .unwrap()
            .unwrap();
        assert_eq!((payment.amount(), payment.sealed_hex()), (5_000, &b"abcd"[..]));
        // One acceptance record, under the recipient, still accepted; output 0 stays the
        // sender's for a tx spending it.
        let record = p.tx_id_to_acceptance_partition.key_by_tx_id(&tx_id).unwrap().unwrap();
        assert_eq!(record.receiver, addr(recipient));
        assert_eq!(h.keys("tx_id_to_acceptance").len(), 1);
        assert!(
            p.tx_id_to_acceptance_partition
                .acceptance_by_tx_id_rtx(&rtx, &tx_id)
                .unwrap()
                .is_some()
        );
        drop(rtx);
        let mut wtx = h.ks.write_tx().unwrap();
        assert_eq!(
            p.tx_output0_owner_partition.get_wtx(&mut wtx, &tx_id).unwrap(),
            Some(addr(sender))
        );
        drop(wtx);
        assert!(h.keys("tx_alt_receiver").is_empty());
        assert!(h.keys("pending_sender_resolution").is_empty());
    }

    #[test]
    fn a_payment_to_someone_else_stays_where_it_is() {
        let h = Harness::new();
        let p = &h.processor;
        let tx_id = [0x81; 32];
        // Outputs [recipient, change]: the receiver was right; the noted alternative is unused.
        let by_receiver = PaymentKeyByReceiver {
            receiver: addr(2),
            block_time: 1_000.into(),
            block_hash: [0xb1; 32],
            version: 0,
            tx_id,
        };
        let key = AcceptanceKey {
            tx_id,
            receiver: addr(2),
        };
        let mut wtx = h.ks.write_tx().unwrap();
        p.tx_id_to_payment_partition
            .insert_wtx(&mut wtx, &tx_id, 5_000, b"abcd")
            .unwrap();
        p.payment_by_receiver_partition
            .insert_wtx(&mut wtx, &by_receiver, None)
            .unwrap();
        p.tx_id_to_acceptance_partition
            .insert_wtx(
                &mut wtx,
                &key,
                &[InsertionEntry {
                    partition_id: PartitionId::PaymentByReceiver,
                    action: Action::UpdateValueSender,
                    partition_key: SmallVec::from_slice(by_receiver.as_bytes()),
                }],
            )
            .unwrap();
        p.tx_alt_receiver_partition.insert_wtx(
            &mut wtx,
            &tx_id,
            &AltReceiver {
                receiver: addr(1),
                amount: 100.into(),
            },
        );
        wtx.commit().unwrap().unwrap();

        p.handle_sender_address(rpc_addr(1), tx_id, 77).unwrap();

        assert_eq!(h.keys("payment_by_receiver"), vec![by_receiver.as_bytes().to_vec()]);
        let record = p.tx_id_to_acceptance_partition.key_by_tx_id(&tx_id).unwrap().unwrap();
        assert_eq!(record.receiver, addr(2));
        let rtx = h.ks.read_tx();
        assert_eq!(
            p.tx_id_to_payment_partition.get_rtx(&rtx, &tx_id).unwrap().unwrap().amount(),
            5_000
        );
        drop(rtx);
        assert!(h.keys("tx_alt_receiver").is_empty());
        assert!(h.keys("tx_output0_owner").is_empty());
    }

    /// A chain change accepting `tx_ids` in `accepting`, after removing `removed`.
    fn chain_change(
        removed: &[[u8; 32]],
        accepting: [u8; 32],
        tx_ids: &[[u8; 32]],
    ) -> VirtualChainChangedNotification {
        VirtualChainChangedNotification {
            removed_chain_block_hashes: std::sync::Arc::new(
                removed.iter().map(|hash| RpcHash::from_bytes(*hash)).collect(),
            ),
            added_chain_block_hashes: std::sync::Arc::new(vec![RpcHash::from_bytes(accepting)]),
            accepted_transaction_ids: std::sync::Arc::new(vec![RpcAcceptedTransactionIds {
                accepting_block_hash: RpcHash::from_bytes(accepting),
                accepted_transaction_ids: tx_ids.iter().map(|id| RpcHash::from_bytes(*id)).collect(),
            }]),
        }
    }

    fn processed(blocks: &[([u8; 32], u64)]) -> StateShared {
        StateShared::new(
            blocks
                .iter()
                .map(|(hash, daa)| CompactHeader {
                    block_hash: *hash,
                    blue_work: BlueWorkType::from_u64(*daa),
                    daa_score: *daa,
                })
                .collect(),
            true,
        )
    }

    /// A payment indexed with its sender unknown, waiting on it.
    fn unresolved_payment(h: &Harness, tx_id: [u8; 32]) -> PaymentKeyBySender {
        let p = &h.processor;
        let by_receiver = PaymentKeyByReceiver {
            receiver: addr(2),
            block_time: 1_000.into(),
            block_hash: [0xb1; 32],
            version: 0,
            tx_id,
        };
        let by_sender = PaymentKeyBySender {
            sender: AddressPayload::default(),
            block_time: by_receiver.block_time,
            block_hash: by_receiver.block_hash,
            receiver: addr(2),
            version: 0,
            tx_id,
        };
        let mut wtx = h.ks.write_tx().unwrap();
        p.tx_id_to_payment_partition
            .insert_wtx(&mut wtx, &tx_id, 5_000, b"abcd")
            .unwrap();
        p.payment_by_receiver_partition
            .insert_wtx(&mut wtx, &by_receiver, None)
            .unwrap();
        p.tx_id_to_acceptance_partition
            .insert_wtx(
                &mut wtx,
                &AcceptanceKey {
                    tx_id,
                    receiver: addr(2),
                },
                &[
                    InsertionEntry {
                        partition_id: PartitionId::PaymentByReceiver,
                        action: Action::UpdateValueSender,
                        partition_key: SmallVec::from_slice(by_receiver.as_bytes()),
                    },
                    InsertionEntry {
                        partition_id: PartitionId::PaymentBySender,
                        action: Action::InsertByKeySender,
                        partition_key: SmallVec::from_slice(by_sender.as_bytes()),
                    },
                ],
            )
            .unwrap();
        wtx.commit().unwrap().unwrap();
        by_sender
    }

    #[test]
    fn an_accepted_tx_takes_its_held_sender_and_the_others_are_looked_up() {
        let h = Harness::new();
        let p = &h.processor;
        let held = unresolved_payment(&h, [0x90; 32]);
        unresolved_payment(&h, [0x91; 32]);
        // 0x90 spent output 0 of a tx paying addr(1): its sender once accepted.
        let mut wtx = h.ks.write_tx().unwrap();
        p.tx_output0_owner_partition
            .defer_sender_wtx(&mut wtx, &[0x90; 32], &addr(1));
        wtx.commit().unwrap().unwrap();
        assert!(h.keys("payment_by_sender").is_empty(), "nothing filed by sender before");

        let accepting = [0xa5; 32];
        let state = processed(&[(accepting, 50)]);
        p.handle_vcc(&state, &chain_change(&[], accepting, &[[0x90; 32], [0x91; 32]]))
            .unwrap();

        let filed = PaymentKeyBySender {
            sender: addr(1),
            ..held
        };
        assert_eq!(h.keys("payment_by_sender"), vec![filed.as_bytes().to_vec()]);
        assert_eq!(p.tx_output0_owner_partition.deferred_sender(&[0x90; 32]).unwrap(), None);
        // Only the other one goes to the node, once the acceptance committed.
        assert_eq!(
            h.lookups.try_recv().ok(),
            Some(SenderLookup {
                daa_score: 50,
                tx_id: [0x91; 32],
            })
        );
        assert!(h.lookups.try_recv().is_err(), "asked once");
        let pending: Vec<_> = p
            .pending_sender_resolution_partition
            .get_all_pending()
            .map(|k| k.unwrap().tx_id)
            .collect();
        assert_eq!(pending, vec![[0x91; 32]]);
    }

    #[test]
    fn a_group_id_is_bound_on_acceptance_and_freed_by_a_reorg() {
        let h = Harness::new();
        let p = &h.processor;
        let (blinded_group_id, sender_pubkey, tx_id) = ([0xaa; 32], [0xcc; 32], [0x92; 32]);
        let sealed = format!(
            "{}:42:{}:{}:{}:{}:{}",
            "aa".repeat(32),
            "bb".repeat(32),
            "cc".repeat(32),
            "dd".repeat(24),
            "ee".repeat(16),
            "ff".repeat(64)
        );
        let row = GroupMessageKeyByBlindedGroupId {
            blinded_group_id,
            block_time: 1_000.into(),
            block_hash: [0xb1; 32],
            version: 1,
            tx_id,
        };
        let sender = AddressPayload::from_xonly_pubkey(sender_pubkey);
        let mut wtx = h.ks.write_tx().unwrap();
        p.tx_id_to_group_message_partition
            .insert_wtx(&mut wtx, &tx_id, sealed.as_bytes());
        p.group_message_by_blinded_group_id_partition
            .insert_wtx(&mut wtx, &row, None)
            .unwrap();
        p.tx_id_to_acceptance_partition
            .insert_wtx(
                &mut wtx,
                &AcceptanceKey {
                    tx_id,
                    receiver: sender,
                },
                &[InsertionEntry {
                    partition_id: PartitionId::GroupMessageByBlindedGroupId,
                    action: Action::UpdateValueSender,
                    partition_key: SmallVec::from_slice(row.as_bytes()),
                }],
            )
            .unwrap();
        p.tx_output0_owner_partition
            .defer_sender_wtx(&mut wtx, &tx_id, &sender);
        wtx.commit().unwrap().unwrap();
        let bound = || {
            let mut wtx = h.ks.write_tx().unwrap();
            p.group_sender_binding_partition
                .get_wtx(&mut wtx, &blinded_group_id)
                .unwrap()
        };
        assert_eq!(bound(), None, "nothing bound at sighting");

        let (first, other, again) = ([0xa6; 32], [0xa7; 32], [0xa8; 32]);
        let state = processed(&[(first, 60), (other, 61), (again, 62)]);
        p.handle_vcc(&state, &chain_change(&[], first, &[tx_id])).unwrap();
        assert_eq!(bound(), Some(sender_pubkey), "bound on acceptance");

        // A reorg replaces the accepting block with one that doesn't accept the tx: freed.
        p.handle_vcc(&state, &chain_change(&[first], other, &[])).unwrap();
        assert_eq!(bound(), None);

        // Accepted again (the usual outcome): bound again.
        p.handle_vcc(&state, &chain_change(&[], again, &[tx_id])).unwrap();
        assert_eq!(bound(), Some(sender_pubkey));
        assert!(h.lookups.try_recv().is_err(), "the held sender needed no lookup");
    }

    #[test]
    fn an_empty_reply_at_the_target_ends_the_sync() {
        let h = Harness::new();
        let p = &h.processor;
        let sink = ([0xa9; 32], BlueWorkType::from_u64(9));
        let empty = || GetVirtualChainFromBlockResponse {
            removed_chain_block_hashes: vec![],
            added_chain_block_hashes: vec![],
            accepted_transaction_ids: vec![],
        };
        let syncing = |last: ([u8; 32], BlueWorkType), ack_tx| State {
            shared_state: processed(&[]),
            sync_state: SyncState::Syncing {
                last_accepting_block: last,
                syncer: ack_tx,
                syncer_id: 3,
                target_block: sink,
                sync_queue: None,
            },
        };

        // Behind the target: asked again (the syncer waits a moment first).
        let (ack_tx, ack_rx) = workflow_core::channel::bounded(SYNCER_ACK_CAPACITY);
        let mut state = syncing(([0xa8; 32], BlueWorkType::from_u64(8)), ack_tx);
        p.handle_syncer_vc(&mut state, 3, empty()).unwrap();
        assert!(matches!(ack_rx.try_recv(), Ok(NotificationAck::Continue)));
        assert!(matches!(state.sync_state, SyncState::Syncing { .. }));

        // At the target: synced, no more requests.
        let (ack_tx, ack_rx) = workflow_core::channel::bounded(SYNCER_ACK_CAPACITY);
        let mut state = syncing(sink, ack_tx);
        p.handle_syncer_vc(&mut state, 3, empty()).unwrap();
        assert!(matches!(ack_rx.try_recv(), Ok(NotificationAck::Stop)));
        assert!(matches!(
            state.sync_state,
            SyncState::Synced { last_syncer_id: 3, last_accepting_block } if last_accepting_block == sink
        ));

        // A shutdown's Stop fits beside an unread ack, and a stopped syncer is no error.
        let (ack_tx, ack_rx) = workflow_core::channel::bounded(SYNCER_ACK_CAPACITY);
        ack_syncer(&ack_tx, NotificationAck::Continue);
        ack_syncer(&ack_tx, NotificationAck::Stop);
        assert_eq!(ack_rx.len(), 2);
        drop(ack_rx);
        ack_syncer(&ack_tx, NotificationAck::Stop);
    }

    #[test]
    fn a_group_message_whose_payload_is_gone_is_dropped_not_fatal() {
        let h = Harness::new();
        let p = &h.processor;
        let tx_id = [0x82; 32];
        let row = GroupMessageKeyByBlindedGroupId {
            blinded_group_id: [3; 32],
            block_time: 1_000.into(),
            block_hash: [0xb1; 32],
            version: 1,
            tx_id,
        };
        let key = AcceptanceKey {
            tx_id,
            receiver: addr(1),
        };
        // As after POST /personal/purge-all: the row and its entry are there, the payload isn't.
        let mut wtx = h.ks.write_tx().unwrap();
        p.group_message_by_blinded_group_id_partition
            .insert_wtx(&mut wtx, &row, None)
            .unwrap();
        p.tx_id_to_acceptance_partition
            .insert_wtx(
                &mut wtx,
                &key,
                &[InsertionEntry {
                    partition_id: PartitionId::GroupMessageByBlindedGroupId,
                    action: Action::UpdateValueSender,
                    partition_key: SmallVec::from_slice(row.as_bytes()),
                }],
            )
            .unwrap();
        wtx.commit().unwrap().unwrap();

        p.handle_sender_address(rpc_addr(1), tx_id, 77)
            .expect("a missing payload no longer stops the processor");
        assert!(h.keys("group_message_by_blinded_group_id").is_empty());
        assert_eq!(p.tx_id_to_acceptance_partition.keys_with_entries().count(), 0);
        let _ = AcceptanceKey::read_from_bytes(&h.keys("tx_id_to_acceptance")[0]).unwrap();
    }
}
