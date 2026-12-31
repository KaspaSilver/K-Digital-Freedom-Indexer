use crate::{AddressPayload, SharedImmutable};
use anyhow::Result;
use fjall::{PartitionCreateOptions, ReadTransaction, WriteTransaction};
use std::fmt::Debug;
use zerocopy::big_endian::U64;
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout, TryFromBytes, Unaligned};

pub const BLINDED_GROUP_ID_LEN: usize = 32;

/// blinded_group_id (32) + block_time (8) + block_hash (32) + version (1) + tx_id (32)
/// Note: the blinded group id is opaque to the indexer (it cannot recover the real
/// group id without the client-side blinding key); it is only used as an exact-match
/// lookup key so members can chronologically retrieve messages for a group they belong to.
#[repr(C)]
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, Immutable, KnownLayout, IntoBytes, FromBytes, Unaligned,
)]
pub struct GroupMessageKeyByBlindedGroupId {
    pub blinded_group_id: [u8; BLINDED_GROUP_ID_LEN],
    pub block_time: U64,
    pub block_hash: [u8; 32],
    pub version: u8,
    pub tx_id: [u8; 32],
}

#[derive(Clone)]
pub struct GroupMessageByBlindedGroupIdPartition(fjall::TxPartition);

impl GroupMessageByBlindedGroupIdPartition {
    pub fn new(keyspace: &fjall::TxKeyspace) -> Result<Self> {
        Ok(Self(keyspace.open_partition(
            "group_message_by_blinded_group_id",
            PartitionCreateOptions::default(),
        )?))
    }

    pub fn len(&self) -> Result<usize> {
        Ok(self.0.inner().len()?)
    }

    pub fn is_empty(&self) -> Result<bool> {
        Ok(self.0.inner().is_empty()?)
    }

    pub fn approximate_len(&self) -> usize {
        self.0.approximate_len()
    }

    pub fn insert_wtx(
        &self,
        wtx: &mut WriteTransaction,
        key: &GroupMessageKeyByBlindedGroupId,
        sender: Option<AddressPayload>,
    ) -> Result<()> {
        let sender = sender.unwrap_or_default();
        wtx.update_fetch(&self.0, key.as_bytes(), |old| match old {
            None => Some(sender.as_bytes().into()),
            Some(old) => {
                let old_sender = AddressPayload::try_ref_from_bytes(old.as_bytes()).unwrap();
                if old_sender != &AddressPayload::default() {
                    Some(old.clone())
                } else {
                    Some(sender.as_bytes().into())
                }
            }
        })?;
        Ok(())
    }

    pub fn remove_wtx(&self, wtx: &mut WriteTransaction, key: &GroupMessageKeyByBlindedGroupId) {
        wtx.remove(&self.0, key.as_bytes());
    }

    pub fn iter_by_blinded_group_id_from_block_time_rtx(
        &self,
        rtx: &ReadTransaction,
        blinded_group_id: &[u8; BLINDED_GROUP_ID_LEN],
        block_time: u64,
    ) -> impl DoubleEndedIterator<
        Item = Result<(
            SharedImmutable<GroupMessageKeyByBlindedGroupId>,
            SharedImmutable<AddressPayload>,
        )>,
    > + '_ {
        const PREFIX_LEN: usize = BLINDED_GROUP_ID_LEN + 8;
        let mut range_start = [0u8; PREFIX_LEN];
        range_start[..BLINDED_GROUP_ID_LEN].copy_from_slice(blinded_group_id);
        range_start[BLINDED_GROUP_ID_LEN..].copy_from_slice(&block_time.to_be_bytes());

        let mut range_end = [0xFFu8; PREFIX_LEN];
        range_end[..BLINDED_GROUP_ID_LEN].copy_from_slice(blinded_group_id);

        rtx.range(&self.0, range_start..=range_end).map(|item| {
            let (key_bytes, value_bytes) = item?;
            Ok((
                SharedImmutable::new(key_bytes),
                SharedImmutable::new(value_bytes),
            ))
        })
    }
}

#[derive(Clone)]
pub struct TxIdToGroupMessagePartition(fjall::TxPartition);

impl TxIdToGroupMessagePartition {
    pub fn new(keyspace: &fjall::TxKeyspace) -> Result<Self> {
        Ok(Self(keyspace.open_partition(
            "tx-id-to-group-message",
            PartitionCreateOptions::default(),
        )?))
    }

    pub fn len(&self) -> Result<usize> {
        Ok(self.0.inner().len()?)
    }

    pub fn is_empty(&self) -> Result<bool> {
        Ok(self.0.inner().is_empty()?)
    }

    pub fn approximate_len(&self) -> usize {
        self.0.approximate_len()
    }

    pub fn insert_wtx(&self, wtx: &mut WriteTransaction, tx_id: &[u8; 32], sealed_hex: &[u8]) {
        wtx.insert(&self.0, tx_id, sealed_hex);
    }

    pub fn remove_wtx(&self, wtx: &mut WriteTransaction, tx_id: &[u8; 32]) {
        wtx.remove(&self.0, tx_id);
    }

    pub fn get_rtx(
        &self,
        rtx: &ReadTransaction,
        tx_id: &[u8; 32],
    ) -> Result<Option<SharedImmutable<[u8]>>> {
        rtx.get(&self.0, tx_id)
            .map(|bts| bts.map(SharedImmutable::new))
            .map_err(anyhow::Error::from)
    }
}

/// Pins a sender-specific blinded group id to the first validated transaction pubkey that uses
/// it. Since the id is a 256-bit secret-derived value, this prevents an observer from copying an
/// id into later transactions and causing push amplification with another signing key.
///
/// A binding is made when the group message's tx is accepted, never at block sighting: a block
/// can carry a copy of a fresh id from the mempool that is never accepted, and binding on it
/// locked the id's owner out. Which tx made the binding is kept beside it, so a reorg that takes
/// that tx's acceptance away undoes it.
///
/// - `group_sender_binding`: blinded group id -> the bound x-only pubkey (32 bytes, as exported).
/// - `group_sender_binding_tx`: blinded group id -> the tx that made the binding (32) and the
///   pubkey it bound (32). No record: made before this partition existed, or imported; such a
///   binding is never undone.
#[derive(Clone)]
pub struct GroupSenderBindingPartition {
    bindings: fjall::TxPartition,
    binding_txs: fjall::TxPartition,
}

impl GroupSenderBindingPartition {
    pub fn new(keyspace: &fjall::TxKeyspace) -> Result<Self> {
        Ok(Self {
            bindings: keyspace
                .open_partition("group_sender_binding", PartitionCreateOptions::default())?,
            binding_txs: keyspace
                .open_partition("group_sender_binding_tx", PartitionCreateOptions::default())?,
        })
    }

    /// Returns true when the binding is new or matches the existing binding. A new binding notes
    /// `tx_id` as the tx that made it.
    pub fn check_or_bind_wtx(
        &self,
        wtx: &mut WriteTransaction,
        blinded_group_id: &[u8; BLINDED_GROUP_ID_LEN],
        sender_pubkey: &[u8; 32],
        tx_id: &[u8; 32],
    ) -> Result<bool> {
        let previous = wtx.fetch_update(&self.bindings, blinded_group_id, |old| {
            Some(match old {
                Some(value) => value.clone(),
                None => sender_pubkey.as_slice().into(),
            })
        })?;
        match previous {
            Some(value) => Ok(value.as_ref() == sender_pubkey),
            None => {
                let mut made_by = [0u8; 64];
                made_by[..32].copy_from_slice(tx_id);
                made_by[32..].copy_from_slice(sender_pubkey);
                wtx.insert(&self.binding_txs, blinded_group_id, made_by);
                Ok(true)
            }
        }
    }

    /// `tx_id` is no longer accepted: the binding it made, if it made the current one, is removed.
    /// Returns whether it was.
    pub fn unbind_tx_wtx(
        &self,
        wtx: &mut WriteTransaction,
        blinded_group_id: &[u8; BLINDED_GROUP_ID_LEN],
        tx_id: &[u8; 32],
    ) -> Result<bool> {
        let Some(made_by) = wtx.get(&self.binding_txs, blinded_group_id)? else {
            return Ok(false);
        };
        if made_by.len() != 64 || &made_by[..32] != tx_id {
            return Ok(false);
        }
        // Only the binding this tx made: an imported one for the same id has no record of its own.
        let bound = wtx.get(&self.bindings, blinded_group_id)?;
        if bound.as_ref().is_some_and(|bound| bound.as_ref() == &made_by[32..]) {
            wtx.remove(&self.bindings, blinded_group_id);
        }
        wtx.remove(&self.binding_txs, blinded_group_id);
        Ok(true)
    }

    /// The bound pubkey of `blinded_group_id`, read through the write transaction.
    pub fn get_wtx(
        &self,
        wtx: &mut WriteTransaction,
        blinded_group_id: &[u8; BLINDED_GROUP_ID_LEN],
    ) -> Result<Option<[u8; 32]>> {
        Ok(wtx
            .get(&self.bindings, blinded_group_id)?
            .and_then(|value| <[u8; 32]>::try_from(value.as_ref()).ok()))
    }

    /// Remove the binding of `blinded_group_id` and the record of the tx that made it.
    pub fn remove_wtx(
        &self,
        wtx: &mut WriteTransaction,
        blinded_group_id: &[u8; BLINDED_GROUP_ID_LEN],
    ) {
        wtx.remove(&self.bindings, blinded_group_id);
        wtx.remove(&self.binding_txs, blinded_group_id);
    }

    /// Up to `limit` bound ids after `after` (from the start when None), committed state, in key
    /// order: the bindings first, then the records of a binding tx whose binding is gone.
    pub fn ids_after(
        &self,
        after: Option<&[u8; BLINDED_GROUP_ID_LEN]>,
        limit: usize,
    ) -> Result<Vec<[u8; BLINDED_GROUP_ID_LEN]>> {
        let mut ids = keys_after(&self.bindings, after, limit)?;
        ids.extend(keys_after(&self.binding_txs, after, limit)?);
        ids.sort_unstable();
        ids.dedup();
        ids.truncate(limit);
        Ok(ids)
    }
}

fn keys_after(
    partition: &fjall::TxPartition,
    after: Option<&[u8; BLINDED_GROUP_ID_LEN]>,
    limit: usize,
) -> Result<Vec<[u8; BLINDED_GROUP_ID_LEN]>> {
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
        if let Ok(id) = <[u8; BLINDED_GROUP_ID_LEN]>::try_from(key.as_ref()) {
            out.push(id);
        }
    }
    Ok(out)
}

impl GroupMessageByBlindedGroupIdPartition {
    /// Whether any message row is stored for `blinded_group_id`, read through the write
    /// transaction.
    pub fn has_rows_wtx(
        &self,
        wtx: &mut WriteTransaction,
        blinded_group_id: &[u8; BLINDED_GROUP_ID_LEN],
    ) -> Result<bool> {
        let mut rows = wtx.prefix(&self.0, blinded_group_id);
        Ok(rows.next().transpose()?.is_some())
    }
}

impl TxIdToGroupMessagePartition {
    /// The payload of `tx_id`, committed state.
    pub fn get(&self, tx_id: &[u8; 32]) -> Result<Option<fjall::Slice>> {
        Ok(self.0.inner().get(tx_id)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_binding_is_undone_only_by_the_tx_that_made_it() {
        let dir = tempfile::tempdir().expect("temporary database directory");
        let keyspace = fjall::Config::new(dir.path())
            .open_transactional()
            .expect("transactional keyspace");
        let bindings = GroupSenderBindingPartition::new(&keyspace).expect("partition");
        let (id, owner, copier) = ([1; 32], [2; 32], [3; 32]);
        let (owner_tx, copier_tx) = ([4; 32], [5; 32]);

        let mut wtx = keyspace.write_tx().expect("wtx");
        assert!(bindings.check_or_bind_wtx(&mut wtx, &id, &owner, &owner_tx).unwrap());
        assert!(bindings.check_or_bind_wtx(&mut wtx, &id, &owner, &[6; 32]).unwrap());
        assert!(!bindings.check_or_bind_wtx(&mut wtx, &id, &copier, &copier_tx).unwrap());
        // Another tx's removal leaves it.
        assert!(!bindings.unbind_tx_wtx(&mut wtx, &id, &[6; 32]).unwrap());
        wtx.commit().expect("commit").expect("no conflict");

        // The value stays the 32-byte pubkey export and import expect.
        let raw = keyspace
            .open_partition("group_sender_binding", PartitionCreateOptions::default())
            .unwrap();
        assert_eq!(raw.inner().get(id).unwrap().unwrap().as_ref(), &owner);

        // The tx that made it loses its acceptance: the id is free again.
        let mut wtx = keyspace.write_tx().expect("wtx");
        assert!(bindings.unbind_tx_wtx(&mut wtx, &id, &owner_tx).unwrap());
        assert_eq!(bindings.get_wtx(&mut wtx, &id).unwrap(), None);
        assert!(bindings.check_or_bind_wtx(&mut wtx, &id, &copier, &copier_tx).unwrap());
        wtx.commit().expect("commit").expect("no conflict");
        assert_eq!(bindings.ids_after(None, 10).unwrap(), vec![id]);

        // A binding made before the tx was noted (or imported) is never undone.
        let legacy = [7; 32];
        raw.insert(legacy, owner).unwrap();
        let mut wtx = keyspace.write_tx().expect("wtx");
        assert!(!bindings.unbind_tx_wtx(&mut wtx, &legacy, &owner_tx).unwrap());
        assert!(bindings.check_or_bind_wtx(&mut wtx, &legacy, &owner, &owner_tx).unwrap());
        assert_eq!(bindings.get_wtx(&mut wtx, &legacy).unwrap(), Some(owner));
        bindings.remove_wtx(&mut wtx, &id);
        wtx.commit().expect("commit").expect("no conflict");
        assert_eq!(bindings.ids_after(None, 10).unwrap(), vec![legacy]);
    }
}
