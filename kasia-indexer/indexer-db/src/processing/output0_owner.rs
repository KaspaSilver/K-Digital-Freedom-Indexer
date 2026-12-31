//! Who owns output 0 of a sealed-operation tx, when that is not the tx's resolved receiver, and
//! the senders taken from it that wait for their tx's acceptance.
//!
//! A tx whose first input spends output 0 of an indexed tx takes that output's owner as its
//! sender without asking the node. The acceptance record only holds the parent's receiver (the
//! first output that isn't the parent's sender), which is the owner of output 0 only when the
//! outputs are ordered [receiver, change]. Ordered [change, receiver], spending the change made
//! the child look as if the receiver sent it, so anyone could send as anyone they had paid dust.
//!
//! - `tx_output0_owner`: tx id -> the address output 0 paid, written only when it differs from
//!   the acceptance record's receiver. An empty address means output 0 pays no standard address,
//!   so its owner is unknown and the sender is left to the node.
//! - No record: output 0 pays the receiver, or the tx was indexed before this partition existed.
//!
//! A block can hold a tx that is never validated: a merged block's txs are only checked when a
//! chain block accepts them. So a sender taken from the parent's output 0 at block sighting is
//! only trusted once the tx is accepted (an accepted tx really spends that output, and its tx id
//! commits to the input). Until then the records are written with the sender unknown, and:
//!
//! - `tx_deferred_sender`: tx id -> the sender taken from the parent's output 0. The virtual chain
//!   processor resolves the records with it when the tx is accepted, without asking the node, and
//!   removes it. Removed with the acceptance record by the periodic processor otherwise.

use crate::AddressPayload;
use fjall::{PartitionCreateOptions, WriteTransaction};
use zerocopy::{FromBytes, IntoBytes};

#[derive(Clone)]
pub struct TxOutput0OwnerPartition {
    owners: fjall::TxPartition,
    deferred_senders: fjall::TxPartition,
}

impl TxOutput0OwnerPartition {
    pub fn new(keyspace: &fjall::TxKeyspace) -> anyhow::Result<Self> {
        Ok(Self {
            owners: keyspace
                .open_partition("tx_output0_owner", PartitionCreateOptions::default())?,
            deferred_senders: keyspace
                .open_partition("tx_deferred_sender", PartitionCreateOptions::default())?,
        })
    }

    pub fn insert_wtx(&self, wtx: &mut WriteTransaction, tx_id: &[u8; 32], owner: &AddressPayload) {
        wtx.insert(&self.owners, tx_id, owner.as_bytes())
    }

    /// Read through the write transaction, so a tx earlier in the same block is seen.
    pub fn get_wtx(
        &self,
        wtx: &mut WriteTransaction,
        tx_id: &[u8; 32],
    ) -> anyhow::Result<Option<AddressPayload>> {
        wtx.get(&self.owners, tx_id)?
            .map(|bytes| read_address(bytes.as_ref()))
            .transpose()
    }

    pub fn remove_wtx(&self, wtx: &mut WriteTransaction, tx_id: &[u8; 32]) {
        wtx.remove(&self.owners, tx_id)
    }

    /// Up to `limit` tx ids with an owner record after `after` (from the start when None),
    /// committed state, in key order.
    pub fn owner_tx_ids_after(
        &self,
        after: Option<&[u8; 32]>,
        limit: usize,
    ) -> anyhow::Result<Vec<[u8; 32]>> {
        tx_ids_after(&self.owners, after, limit)
    }

    /// Hold the sender taken from the parent's output 0 until `tx_id` is accepted.
    pub fn defer_sender_wtx(
        &self,
        wtx: &mut WriteTransaction,
        tx_id: &[u8; 32],
        sender: &AddressPayload,
    ) {
        wtx.insert(&self.deferred_senders, tx_id, sender.as_bytes())
    }

    /// The sender held for `tx_id`, committed state.
    pub fn deferred_sender(&self, tx_id: &[u8; 32]) -> anyhow::Result<Option<AddressPayload>> {
        self.deferred_senders
            .inner()
            .get(tx_id)?
            .map(|bytes| read_address(bytes.as_ref()))
            .transpose()
    }

    /// The sender held for `tx_id`, read through the write transaction.
    pub fn deferred_sender_wtx(
        &self,
        wtx: &mut WriteTransaction,
        tx_id: &[u8; 32],
    ) -> anyhow::Result<Option<AddressPayload>> {
        wtx.get(&self.deferred_senders, tx_id)?
            .map(|bytes| read_address(bytes.as_ref()))
            .transpose()
    }

    pub fn remove_deferred_sender_wtx(&self, wtx: &mut WriteTransaction, tx_id: &[u8; 32]) {
        wtx.remove(&self.deferred_senders, tx_id)
    }

    /// Up to `limit` tx ids with a held sender after `after` (from the start when None),
    /// committed state, in key order.
    pub fn deferred_tx_ids_after(
        &self,
        after: Option<&[u8; 32]>,
        limit: usize,
    ) -> anyhow::Result<Vec<[u8; 32]>> {
        tx_ids_after(&self.deferred_senders, after, limit)
    }
}

fn read_address(bytes: &[u8]) -> anyhow::Result<AddressPayload> {
    AddressPayload::read_from_bytes(bytes)
        .map_err(|_| anyhow::anyhow!("db corrupted, failed to read output 0 owner"))
}

fn tx_ids_after(
    partition: &fjall::TxPartition,
    after: Option<&[u8; 32]>,
    limit: usize,
) -> anyhow::Result<Vec<[u8; 32]>> {
    use std::ops::Bound;
    let start = match after {
        Some(after) => Bound::Excluded(after.to_vec()),
        None => Bound::Unbounded,
    };
    let mut out = Vec::new();
    for kv in partition
        .inner()
        .range::<Vec<u8>, _>((start, Bound::Unbounded))
        .take(limit)
    {
        let (key, _) = kv?;
        if let Ok(tx_id) = <[u8; 32]>::try_from(key.as_ref()) {
            out.push(tx_id);
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_deferred_sender_is_kept_apart_from_the_owner() {
        let dir = tempfile::tempdir().expect("temporary database directory");
        let keyspace = fjall::Config::new(dir.path())
            .open_transactional()
            .expect("transactional keyspace");
        let partition = TxOutput0OwnerPartition::new(&keyspace).expect("partition");
        let owner = AddressPayload::from_xonly_pubkey([1; 32]);
        let sender = AddressPayload::from_xonly_pubkey([2; 32]);
        let mut wtx = keyspace.write_tx().expect("wtx");
        partition.insert_wtx(&mut wtx, &[7; 32], &owner);
        partition.defer_sender_wtx(&mut wtx, &[8; 32], &sender);
        partition.defer_sender_wtx(&mut wtx, &[9; 32], &sender);
        wtx.commit().expect("commit").expect("no conflict");

        assert_eq!(partition.deferred_sender(&[8; 32]).unwrap(), Some(sender));
        assert_eq!(partition.deferred_sender(&[7; 32]).unwrap(), None);
        assert_eq!(partition.owner_tx_ids_after(None, 10).unwrap(), vec![[7; 32]]);
        assert_eq!(partition.deferred_tx_ids_after(None, 1).unwrap(), vec![[8; 32]]);
        assert_eq!(
            partition.deferred_tx_ids_after(Some(&[8; 32]), 10).unwrap(),
            vec![[9; 32]]
        );

        let mut wtx = keyspace.write_tx().expect("wtx");
        partition.remove_deferred_sender_wtx(&mut wtx, &[8; 32]);
        partition.remove_wtx(&mut wtx, &[7; 32]);
        wtx.commit().expect("commit").expect("no conflict");
        assert_eq!(partition.deferred_sender(&[8; 32]).unwrap(), None);
        assert!(partition.owner_tx_ids_after(None, 10).unwrap().is_empty());
    }
}
