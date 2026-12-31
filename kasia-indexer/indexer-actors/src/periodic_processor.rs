use crate::metrics::SharedMetrics;
use crate::util::ToHex64;
use fjall::{PartitionCreateOptions, TxKeyspace, WriteTransaction};
use indexer_db::headers::block_compact_headers::BlockCompactHeaderPartition;
use indexer_db::headers::daa_index::{DaaIndexKey, DaaIndexPartition};
use indexer_db::messages::contextual_message::ContextualMessageBySenderPartition;
use indexer_db::messages::group_message::{
    GroupMessageByBlindedGroupIdPartition, GroupSenderBindingPartition,
};
use indexer_db::messages::handshake::{HandshakeBySenderPartition, TxIdToHandshakePartition};
use indexer_db::messages::payment::{PaymentBySenderPartition, TxIdToPaymentPartition};
use indexer_db::metadata::MetadataPartition;
use indexer_db::processing::accepting_block_to_txs::AcceptingBlockToTxIDPartition;
use indexer_db::processing::alt_receiver::TxAltReceiverPartition;
use indexer_db::processing::output0_owner::TxOutput0OwnerPartition;
use indexer_db::processing::pending_senders::PendingSenderResolutionPartition;
use indexer_db::processing::tx_id_to_acceptance::{
    AcceptanceKey, AcceptanceRecord, TxIDToAcceptancePartition,
};
use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tracing::{debug, error, info, trace, warn};
use workflow_core::channel::{Receiver, Sender};

pub enum Intake {
    DoJob,
    Shutdown,
}

pub enum Response {
    JobDone,
    Stopped,
}

#[derive(bon::Builder)]
pub struct PeriodicProcessor {
    pruning_depth: u64,
    job_trigger_rx: Receiver<Intake>,
    resp_tx: Sender<Response>,
    metrics: SharedMetrics,
    virtual_daa: Arc<AtomicU64>,

    tx_keyspace: TxKeyspace,
    daa_index_partition: DaaIndexPartition,
    block_compact_header_partition: BlockCompactHeaderPartition,
    accepting_block_to_tx_id_partition: AcceptingBlockToTxIDPartition,
    metadata_partition: MetadataPartition,
    tx_id_to_handshake_partition: TxIdToHandshakePartition,
    tx_id_to_payment_partition: TxIdToPaymentPartition,
    payment_by_sender_partition: PaymentBySenderPartition,
    contextual_message_by_sender_partition: ContextualMessageBySenderPartition,
    handshake_by_sender_partition: HandshakeBySenderPartition,
    /// Where each sweep of the sender-resolution state resumes.
    #[builder(default)]
    sweep: RefCell<SweepState>,
}

/// How many keys of each partition one sweep of the sender-resolution state looks at.
const SWEEP_BATCH: usize = 10_000;
/// How many times a sweep's write is tried again after a conflict with the indexer's own writes
/// before it is left to the next job.
const SWEEP_TRIES: usize = 3;

/// The partitions the sweep of the sender-resolution state reads and prunes. Opened from the
/// keyspace (they are open already: opening returns the same partitions).
struct SenderState {
    acceptance: TxIDToAcceptancePartition,
    output0: TxOutput0OwnerPartition,
    alt_receiver: TxAltReceiverPartition,
    pending: PendingSenderResolutionPartition,
    bindings: GroupSenderBindingPartition,
    group_messages: GroupMessageByBlindedGroupIdPartition,
    /// The payload partitions (`CHAT_TX_ID_PARTITIONS`): a tx with one has stored content.
    payloads: Vec<fjall::TxPartition>,
}

impl SenderState {
    fn open(keyspace: &TxKeyspace) -> anyhow::Result<Self> {
        Ok(Self {
            acceptance: TxIDToAcceptancePartition::new(keyspace)?,
            output0: TxOutput0OwnerPartition::new(keyspace)?,
            alt_receiver: TxAltReceiverPartition::new(keyspace)?,
            pending: PendingSenderResolutionPartition::new(keyspace)?,
            bindings: GroupSenderBindingPartition::new(keyspace)?,
            group_messages: GroupMessageByBlindedGroupIdPartition::new(keyspace)?,
            payloads: crate::CHAT_TX_ID_PARTITIONS
                .iter()
                .map(|name| keyspace.open_partition(name, PartitionCreateOptions::default()))
                .collect::<Result<_, _>>()?,
        })
    }

    fn has_payload(&self, tx_id: &[u8; 32]) -> anyhow::Result<bool> {
        for payload in &self.payloads {
            if payload.inner().contains_key(tx_id)? {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

/// Where the sweeps resume, and the unaccepted records seen so far.
#[derive(Default)]
struct SweepState {
    acceptance_cursor: Option<AcceptanceKey>,
    owner_cursor: Option<[u8; 32]>,
    deferred_cursor: Option<[u8; 32]>,
    binding_cursor: Option<[u8; 32]>,
    /// Unaccepted records with nothing waiting and nothing stored, by tx id: the virtual DAA when
    /// a sweep first saw each, and the pass over the partition that saw it last. A record keeps
    /// no age of its own, so one never accepted is pruned once it was seen that long ago.
    unaccepted_since: HashMap<[u8; 32], (u64, u64)>,
    /// Passes over the acceptance records so far.
    pass: u64,
}

/// What one sweep pruned.
#[derive(Debug, Default, PartialEq, Eq)]
struct SweepCounts {
    pending: usize,
    acceptance: usize,
    owners: usize,
    deferred: usize,
    bindings: usize,
}

impl PeriodicProcessor {
    pub fn process(&self) -> anyhow::Result<()> {
        info!("Periodic processor started");
        let sender_state = SenderState::open(&self.tx_keyspace)?;
        loop {
            match self.job_trigger_rx.recv_blocking()? {
                Intake::Shutdown => {
                    info!("Periodic processor received shutdown signal");
                    return Ok(());
                }
                Intake::DoJob => {
                    debug!("Periodic processor executing job");
                    self.do_job(&sender_state)?;
                    self.resp_tx.send_blocking(Response::JobDone)?;
                    trace!("Periodic job completed");
                }
            }
        }
    }

    fn do_job(&self, sender_state: &SenderState) -> anyhow::Result<()> {
        debug!("Starting periodic maintenance job");
        self.compact_metadata()?;
        let pruned_count = self.prune()?;
        // A failed sweep leaves its state for the next job; the blocks above are pruned anyway.
        match self.prune_sender_state(sender_state) {
            Ok(counts) if counts != SweepCounts::default() => {
                info!(?counts, "Pruned old sender-resolution state")
            }
            Ok(_) => {}
            Err(err) => warn!(%err, "Pruning sender-resolution state failed"),
        }
        self.update_metrics(pruned_count)?;
        if pruned_count > 0 {
            info!(
                pruned_blocks = pruned_count,
                "Periodic maintenance completed"
            );
        } else {
            trace!("Periodic maintenance completed, no blocks pruned");
        }
        Ok(())
    }

    fn prune(&self) -> anyhow::Result<u64> {
        let current_daa = self.virtual_daa.load(Ordering::Relaxed);
        let prune_threshold = current_daa.saturating_sub(self.pruning_depth);
        debug!(current_daa, prune_threshold, "Starting block pruning");

        let read_tx = self.tx_keyspace.read_tx();
        let mut pruned = 0;
        for r in self.daa_index_partition.iter_lt(&read_tx, prune_threshold) {
            let DaaIndexKey {
                daa_score,
                blue_work,
                block_hash,
            } = r?;
            trace!(hash = %block_hash.to_hex_64(), %daa_score, "Pruning block");
            self.block_compact_header_partition.remove(&block_hash)?;
            self.daa_index_partition
                .delete(daa_score.get(), block_hash, blue_work)?;
            self.accepting_block_to_tx_id_partition
                .remove(&block_hash)?;
            pruned += 1;
        }
        if pruned > 0 {
            debug!(pruned_blocks = pruned, "Block pruning completed");
        }
        Ok(pruned)
    }

    /// Prune what sender resolution keeps per tx, which grew with every chat tx on the network:
    /// - pending lookups accepted before the pruning depth (given up long ago; asked again at
    ///   every start otherwise). Their records keep the sender unknown.
    /// - acceptance records with nothing waiting and no stored content (personal mode, blocked
    ///   senders), accepted before the pruning depth or seen unaccepted that long; with them the
    ///   tx's output-0 owner, held sender and alternative receiver. A tx spending such an old
    ///   output 0 is then resolved by the node instead. Records of stored content stay: the
    ///   APIs report their acceptance.
    /// - output-0 owners and held senders whose record is gone (or no longer waits).
    /// - group bindings with no message left for their id. A binding of a stored message stays
    ///   however old: dropping it would let anyone copying the id from the chain lock its owner
    ///   out.
    ///
    /// Each partition is swept a batch per job, resuming where the last one stopped. Every
    /// removal reads what it removes through its write transaction, so a concurrent write by a
    /// processor makes it conflict instead of removing state just written.
    fn prune_sender_state(&self, s: &SenderState) -> anyhow::Result<SweepCounts> {
        let current_daa = self.virtual_daa.load(Ordering::Relaxed);
        if current_daa == 0 {
            // Not connected yet: no age to go by.
            return Ok(SweepCounts::default());
        }
        let threshold = current_daa.saturating_sub(self.pruning_depth);
        let mut counts = SweepCounts::default();
        let mut sweep = self.sweep.borrow_mut();

        let pending = s.pending.pending_before(threshold, SWEEP_BATCH)?;
        if !pending.is_empty() {
            self.write_sweep(|wtx| {
                for key in &pending {
                    s.pending.remove_wtx(wtx, key);
                }
                Ok(pending.len())
            })
            .map(|n| counts.pending = n)?;
        }

        let records = s
            .acceptance
            .records_after(sweep.acceptance_cursor.as_ref(), SWEEP_BATCH)?;
        sweep.acceptance_cursor = if records.len() < SWEEP_BATCH {
            None
        } else {
            records.last().map(|record| record.key)
        };
        let pass = sweep.pass;
        let mut prunable: Vec<AcceptanceRecord> = Vec::new();
        for record in &records {
            let tx_id = record.key.tx_id;
            if record.has_entries {
                sweep.unaccepted_since.remove(&tx_id);
                continue;
            }
            if record.is_accepted() {
                sweep.unaccepted_since.remove(&tx_id);
                if record.header.accepting_daa.get() >= threshold {
                    continue;
                }
            } else {
                let seen = sweep
                    .unaccepted_since
                    .entry(tx_id)
                    .or_insert((current_daa, pass));
                seen.1 = pass;
                if current_daa.saturating_sub(seen.0) < self.pruning_depth {
                    continue;
                }
            }
            if !s.has_payload(&tx_id)? {
                prunable.push(*record);
            }
        }
        if sweep.acceptance_cursor.is_none() {
            // A whole pass done: forget the unaccepted records it no longer saw.
            sweep.unaccepted_since.retain(|_, (_, seen_pass)| *seen_pass == pass);
            sweep.pass += 1;
        }
        if !prunable.is_empty() {
            counts.acceptance = self.write_sweep(|wtx| {
                let mut removed = 0;
                for record in &prunable {
                    if !s.acceptance.remove_unchanged_wtx(wtx, record)? {
                        continue;
                    }
                    removed += 1;
                    let tx_id = &record.key.tx_id;
                    // A second record for the tx (an old duplicate) still needs the owner.
                    if !s.acceptance.state_by_tx_id_wtx(wtx, tx_id)?.0 {
                        s.output0.remove_wtx(wtx, tx_id);
                        s.output0.remove_deferred_sender_wtx(wtx, tx_id);
                        s.alt_receiver.remove_wtx(wtx, tx_id);
                    }
                }
                Ok(removed)
            })?;
            for record in &prunable {
                sweep.unaccepted_since.remove(&record.key.tx_id);
            }
        }

        let owners = s
            .output0
            .owner_tx_ids_after(sweep.owner_cursor.as_ref(), SWEEP_BATCH)?;
        sweep.owner_cursor = next_cursor(&owners);
        counts.owners = self.write_sweep(|wtx| {
            let mut removed = 0;
            for tx_id in &owners {
                // Read first: a block writing the owner again conflicts with this removal.
                if s.output0.get_wtx(wtx, tx_id)?.is_some()
                    && !s.acceptance.state_by_tx_id_wtx(wtx, tx_id)?.0
                {
                    s.output0.remove_wtx(wtx, tx_id);
                    removed += 1;
                }
            }
            Ok(removed)
        })?;

        let deferred = s
            .output0
            .deferred_tx_ids_after(sweep.deferred_cursor.as_ref(), SWEEP_BATCH)?;
        sweep.deferred_cursor = next_cursor(&deferred);
        counts.deferred = self.write_sweep(|wtx| {
            let mut removed = 0;
            for tx_id in &deferred {
                if s.output0.deferred_sender_wtx(wtx, tx_id)?.is_some()
                    && !s.acceptance.state_by_tx_id_wtx(wtx, tx_id)?.1
                {
                    s.output0.remove_deferred_sender_wtx(wtx, tx_id);
                    removed += 1;
                }
            }
            Ok(removed)
        })?;

        let ids = s
            .bindings
            .ids_after(sweep.binding_cursor.as_ref(), SWEEP_BATCH)?;
        sweep.binding_cursor = next_cursor(&ids);
        counts.bindings = self.write_sweep(|wtx| {
            let mut removed = 0;
            for id in &ids {
                // Read first: a resolution binding the id conflicts with this removal.
                let _bound = s.bindings.get_wtx(wtx, id)?;
                if !s.group_messages.has_rows_wtx(wtx, id)? {
                    s.bindings.remove_wtx(wtx, id);
                    removed += 1;
                }
            }
            Ok(removed)
        })?;
        Ok(counts)
    }

    /// Run `write` in a write transaction and commit it, trying again after a conflict up to
    /// SWEEP_TRIES times. Returns what the committed run returned (0 when it never committed).
    fn write_sweep(
        &self,
        write: impl Fn(&mut WriteTransaction) -> anyhow::Result<usize>,
    ) -> anyhow::Result<usize> {
        for _ in 0..SWEEP_TRIES {
            let mut wtx = self.tx_keyspace.write_tx()?;
            let done = write(&mut wtx)?;
            if done == 0 {
                return Ok(0);
            }
            if wtx.commit()?.is_ok() {
                return Ok(done);
            }
            debug!("Conflict detected, retry pruning sender-resolution state");
        }
        Ok(0)
    }

    fn compact_metadata(&self) -> anyhow::Result<()> {
        let disk_space = self.metadata_partition.0.inner().disk_space();
        if disk_space > 1024 * 1024 {
            debug!(
                disk_space_mb = disk_space / (1024 * 1024),
                "Compacting metadata partition"
            );
            self.metadata_partition.0.inner().major_compact()?;
            trace!("Metadata compaction completed");
        }
        Ok(())
    }

    fn update_metrics(&self, pruned_blocks: u64) -> anyhow::Result<()> {
        self.metrics.increment_pruned_blocks(pruned_blocks);
        self.metrics
            .set_handshakes_by_receiver(self.tx_id_to_handshake_partition.approximate_len() as u64); // todo use len at startup and atomic for update
        self.metrics
            .set_handshakes_by_sender(self.handshake_by_sender_partition.approximate_len() as u64);
        self.metrics
            .set_payments_by_receiver(self.tx_id_to_payment_partition.approximate_len() as u64); // todo use len at startup and atomic for update
        self.metrics
            .set_payments_by_sender(self.payment_by_sender_partition.approximate_len() as u64);
        self.metrics.set_contextual_messages(
            self.contextual_message_by_sender_partition
                .approximate_len() as u64,
        );
        self.metrics.set_latest_block(
            self.metadata_partition
                .get_latest_block_cursor()?
                .unwrap_or_default(),
        );
        self.metrics.set_latest_accepting_block(
            self.metadata_partition
                .get_latest_accepting_block_cursor()?
                .unwrap_or_default()
                .block_hash,
        );

        Ok(())
    }
}

/// The cursor after a batch: its last key, or None (start over) when it was the end.
fn next_cursor(batch: &[[u8; 32]]) -> Option<[u8; 32]> {
    if batch.len() < SWEEP_BATCH {
        None
    } else {
        batch.last().copied()
    }
}

impl Drop for PeriodicProcessor {
    fn drop(&mut self) {
        _ = self
            .resp_tx
            .send_blocking(Response::Stopped)
            .inspect_err(|_err| error!("periodic processor sending `stopped` failed"));
    }
}

#[cfg(test)]
mod sweep_tests {
    use super::*;
    use indexer_db::AddressPayload;
    use indexer_db::PartitionId;
    use indexer_db::messages::group_message::GroupMessageKeyByBlindedGroupId;
    use indexer_db::processing::pending_senders::PendingResolutionKey;
    use indexer_db::processing::tx_id_to_acceptance::{Action, InsertionEntry};
    use smallvec::SmallVec;

    const DEPTH: u64 = 3_000_000;

    #[test]
    fn old_sender_state_without_content_is_pruned_and_the_rest_kept() {
        let dir = tempfile::tempdir().expect("temporary database directory");
        let ks = fjall::Config::new(dir.path())
            .open_transactional()
            .expect("keyspace");
        let (_trigger_tx, trigger_rx) = workflow_core::channel::bounded(1);
        let (resp_tx, _resp_rx) = workflow_core::channel::bounded(4);
        let virtual_daa = Arc::new(AtomicU64::new(5_000_000));
        let processor = PeriodicProcessor::builder()
            .pruning_depth(DEPTH)
            .job_trigger_rx(trigger_rx)
            .resp_tx(resp_tx)
            .metrics(crate::metrics::create_shared_metrics())
            .virtual_daa(virtual_daa.clone())
            .tx_keyspace(ks.clone())
            .daa_index_partition(DaaIndexPartition::new(&ks).unwrap())
            .block_compact_header_partition(BlockCompactHeaderPartition::new(&ks).unwrap())
            .accepting_block_to_tx_id_partition(AcceptingBlockToTxIDPartition::new(&ks).unwrap())
            .metadata_partition(MetadataPartition::new(&ks).unwrap())
            .tx_id_to_handshake_partition(TxIdToHandshakePartition::new(&ks).unwrap())
            .tx_id_to_payment_partition(TxIdToPaymentPartition::new(&ks).unwrap())
            .payment_by_sender_partition(PaymentBySenderPartition::new(&ks).unwrap())
            .contextual_message_by_sender_partition(
                ContextualMessageBySenderPartition::new(&ks).unwrap(),
            )
            .handshake_by_sender_partition(HandshakeBySenderPartition::new(&ks).unwrap())
            .build();
        let s = SenderState::open(&ks).unwrap();
        let receiver = AddressPayload::from_xonly_pubkey([1; 32]);
        let key = |byte: u8| AcceptanceKey {
            tx_id: [byte; 32],
            receiver,
        };
        let waiting = [InsertionEntry {
            partition_id: PartitionId::HandshakeByReceiver,
            action: Action::UpdateValueSender,
            partition_key: SmallVec::from_slice(&[7; 4]),
        }];
        let (old, stored, recent, waits, unaccepted, orphan) = (1, 2, 3, 4, 5, 6);
        let mut wtx = ks.write_tx().unwrap();
        for (byte, daa, entries) in [
            (old, 10, &[][..]),
            (stored, 10, &[][..]),
            (recent, 6_000_000, &[][..]),
            (waits, 10, &waiting[..]),
        ] {
            s.acceptance.insert_wtx(&mut wtx, &key(byte), entries).unwrap();
            s.acceptance
                .update_acceptance_wtx(&mut wtx, &key(byte), [9; 32], daa)
                .unwrap();
        }
        s.acceptance.insert_wtx(&mut wtx, &key(unaccepted), &[]).unwrap();
        for byte in [old, stored, orphan] {
            s.output0.insert_wtx(&mut wtx, &[byte; 32], &receiver);
        }
        s.output0.defer_sender_wtx(&mut wtx, &[waits; 32], &receiver);
        s.output0.defer_sender_wtx(&mut wtx, &[orphan; 32], &receiver);
        for (daa, byte) in [(10, waits), (6_000_000, recent)] {
            s.pending.insert_wtx(
                &mut wtx,
                &PendingResolutionKey {
                    accepting_daa_score: daa.into(),
                    tx_id: [byte; 32],
                },
            );
        }
        // Group ids: one with a stored message, one with none left.
        let (kept_id, orphan_id) = ([0x10; 32], [0x11; 32]);
        assert!(s.bindings.check_or_bind_wtx(&mut wtx, &kept_id, &[2; 32], &[3; 32]).unwrap());
        assert!(s.bindings.check_or_bind_wtx(&mut wtx, &orphan_id, &[2; 32], &[4; 32]).unwrap());
        s.group_messages
            .insert_wtx(
                &mut wtx,
                &GroupMessageKeyByBlindedGroupId {
                    blinded_group_id: kept_id,
                    block_time: 1.into(),
                    block_hash: [0; 32],
                    version: 1,
                    tx_id: [3; 32],
                },
                None,
            )
            .unwrap();
        wtx.commit().unwrap().unwrap();
        TxIdToHandshakePartition::new(&ks)
            .unwrap()
            .insert(&[stored; 32], b"sealed")
            .unwrap();

        let counts = processor.prune_sender_state(&s).unwrap();
        assert_eq!(
            counts,
            SweepCounts {
                pending: 1,
                acceptance: 1,
                owners: 1,
                deferred: 1,
                bindings: 1,
            }
        );
        let left: Vec<u8> = s
            .acceptance
            .records_after(None, 10)
            .unwrap()
            .iter()
            .map(|r| r.key.tx_id[0])
            .collect();
        assert_eq!(left, vec![stored, recent, waits, unaccepted]);
        assert_eq!(s.output0.owner_tx_ids_after(None, 10).unwrap(), vec![[stored; 32]]);
        assert_eq!(s.output0.deferred_tx_ids_after(None, 10).unwrap(), vec![[waits; 32]]);
        let pending: Vec<_> = s.pending.get_all_pending().map(|k| k.unwrap().tx_id).collect();
        assert_eq!(pending, vec![[recent; 32]]);
        assert_eq!(s.bindings.ids_after(None, 10).unwrap(), vec![kept_id]);

        // The unaccepted record goes once it was seen unaccepted for the pruning depth.
        virtual_daa.store(5_000_000 + DEPTH - 1, Ordering::Relaxed);
        assert_eq!(processor.prune_sender_state(&s).unwrap().acceptance, 0);
        virtual_daa.store(5_000_000 + DEPTH, Ordering::Relaxed);
        assert_eq!(processor.prune_sender_state(&s).unwrap().acceptance, 1);
        let left: Vec<u8> = s
            .acceptance
            .records_after(None, 10)
            .unwrap()
            .iter()
            .map(|r| r.key.tx_id[0])
            .collect();
        assert_eq!(left, vec![stored, recent, waits]);
    }
}
