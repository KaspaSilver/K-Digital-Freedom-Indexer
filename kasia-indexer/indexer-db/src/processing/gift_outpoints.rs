//! Kaspa gift and invite links (docs/GIFT_OPENED_PUSH.md): the coins sitting on an address some
//! device registered in `gift_addresses`, so the transaction that spends one can be traced back to
//! its link with the amount it took.
//!
//! - `gift_outpoints`: outpoint -> (the gift address the output paid, its amount in sompi).
//!   Written when an output paying a registered gift address is seen, or when the push API finds
//!   the coin in the node's UTXO index (it was paid before the address was registered). Removed
//!   when the spend is accepted, or once no device lists the address any more.
//! - `gift_pending_events`: (tx id, kind) -> (the DAA score of the block it came in; the event,
//!   encoded by `indexer_actors::push`). A gift spend or gift request seen in a block, kept until the tx is
//!   accepted, so a restart in between doesn't lose its push. Ones never accepted age out.

use crate::AddressPayload;
use crate::processing::watched_outpoints::WatchedOutpointKey;
use fjall::{PartitionCreateOptions, WriteTransaction};
use zerocopy::big_endian::U64;
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned};

#[repr(C)]
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, Unaligned, Immutable, IntoBytes, FromBytes, KnownLayout,
)]
pub struct GiftCoin {
    pub address: AddressPayload,
    pub amount: U64,
}

#[derive(Clone)]
pub struct GiftOutpointPartition(fjall::TxPartition, fjall::TxPartition);

/// Key of a held gift event: the tx id and its kind.
fn event_key(tx_id: &[u8; 32], kind: u8) -> [u8; 33] {
    let mut key = [0u8; 33];
    key[..32].copy_from_slice(tx_id);
    key[32] = kind;
    key
}

impl GiftOutpointPartition {
    pub fn new(keyspace: &fjall::TxKeyspace) -> anyhow::Result<Self> {
        Ok(Self(
            keyspace.open_partition("gift_outpoints", PartitionCreateOptions::default())?,
            keyspace.open_partition("gift_pending_events", PartitionCreateOptions::default())?,
        ))
    }

    /// Holds a gift event of `kind` for `tx_id` (replacing one held before), from a block with
    /// DAA score `daa`.
    pub fn hold_event_wtx(
        &self,
        wtx: &mut WriteTransaction,
        tx_id: &[u8; 32],
        kind: u8,
        daa: u64,
        event: &[u8],
    ) {
        let mut value = Vec::with_capacity(8 + event.len());
        value.extend_from_slice(&daa.to_be_bytes());
        value.extend_from_slice(event);
        wtx.insert(&self.1, event_key(tx_id, kind), value)
    }

    /// The events held for `tx_id` of the given kinds, removed. Read through the write
    /// transaction, so a retry finds them again.
    pub fn take_events_wtx(
        &self,
        wtx: &mut WriteTransaction,
        tx_id: &[u8; 32],
        kinds: &[u8],
    ) -> anyhow::Result<Vec<(u8, Vec<u8>)>> {
        let mut events = Vec::new();
        for kind in kinds {
            let key = event_key(tx_id, *kind);
            if let Some(value) = wtx.get(&self.1, key)? {
                if let Some(event) = value.get(8..) {
                    events.push((*kind, event.to_vec()));
                }
                wtx.remove(&self.1, key);
            }
        }
        Ok(events)
    }

    pub fn remove_event_wtx(&self, wtx: &mut WriteTransaction, tx_id: &[u8; 32], kind: u8) {
        wtx.remove(&self.1, event_key(tx_id, kind))
    }

    /// Every held event as (tx id, kind, block DAA score), from the committed state.
    pub fn held_events(&self) -> anyhow::Result<Vec<([u8; 32], u8, u64)>> {
        let mut out = Vec::new();
        for item in self.1.inner().iter() {
            let (key, value) = item?;
            let (Ok(tx_id), Some(kind), Some(seen)) = (
                <[u8; 32]>::try_from(&key[..key.len().min(32)]),
                key.get(32),
                value.get(..8).and_then(|b| <[u8; 8]>::try_from(b).ok()),
            ) else {
                continue;
            };
            out.push((tx_id, *kind, u64::from_be_bytes(seen)));
        }
        Ok(out)
    }

    pub fn insert_wtx(&self, wtx: &mut WriteTransaction, key: &WatchedOutpointKey, coin: &GiftCoin) {
        wtx.insert(&self.0, key.as_bytes(), coin.as_bytes())
    }

    /// Read through the write transaction, so a coin recorded earlier in the same block is seen.
    pub fn get_wtx(
        &self,
        wtx: &mut WriteTransaction,
        key: &WatchedOutpointKey,
    ) -> anyhow::Result<Option<GiftCoin>> {
        wtx.get(&self.0, key.as_bytes())?
            .map(|bytes| {
                GiftCoin::read_from_bytes(bytes.as_ref())
                    .map_err(|_| anyhow::anyhow!("db corrupted, failed to read gift outpoint"))
            })
            .transpose()
    }

    /// Whether the committed state holds `key`. Adds no read-conflict tracking.
    pub fn contains_committed(&self, key: &WatchedOutpointKey) -> anyhow::Result<bool> {
        Ok(self.0.inner().contains_key(key.as_bytes())?)
    }

    pub fn remove_wtx(&self, wtx: &mut WriteTransaction, key: &WatchedOutpointKey) {
        wtx.remove(&self.0, key.as_bytes())
    }

    /// Up to `limit` rows after `after` (from the start when None), in key order. Reads the
    /// committed state, so a sweep adds no read-conflict tracking.
    pub fn scan_after(
        &self,
        after: Option<&WatchedOutpointKey>,
        limit: usize,
    ) -> anyhow::Result<Vec<(WatchedOutpointKey, GiftCoin)>> {
        let read = |item: fjall::Result<(fjall::Slice, fjall::Slice)>| {
            let (key, value) = item?;
            let key = WatchedOutpointKey::read_from_bytes(key.as_ref())
                .map_err(|_| anyhow::anyhow!("db corrupted, failed to read gift outpoint"))?;
            let coin = GiftCoin::read_from_bytes(value.as_ref())
                .map_err(|_| anyhow::anyhow!("db corrupted, failed to read gift outpoint"))?;
            Ok((key, coin))
        };
        let inner = self.0.inner();
        match after {
            None => inner.iter().take(limit).map(read).collect(),
            Some(after) => {
                let start = after.as_bytes().to_vec();
                inner
                    .range((std::ops::Bound::Excluded(start), std::ops::Bound::Unbounded))
                    .take(limit)
                    .map(read)
                    .collect()
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn coins_round_trip_and_scan_in_order() {
        let dir = tempfile::tempdir().expect("tempdir");
        let keyspace = fjall::Config::new(dir.path()).open_transactional().expect("keyspace");
        let coins = GiftOutpointPartition::new(&keyspace).expect("coins");
        let key = |b: u8| WatchedOutpointKey {
            tx_id: [b; 32],
            index: 0.into(),
        };
        let coin = GiftCoin {
            address: AddressPayload::default(),
            amount: 500_000_000.into(),
        };
        let mut wtx = keyspace.write_tx().expect("wtx");
        coins.insert_wtx(&mut wtx, &key(2), &coin);
        coins.insert_wtx(&mut wtx, &key(1), &coin);
        assert_eq!(coins.get_wtx(&mut wtx, &key(2)).unwrap(), Some(coin));
        wtx.commit().unwrap().unwrap();
        let all = coins.scan_after(None, 10).unwrap();
        assert_eq!(all.iter().map(|(k, _)| k.tx_id[0]).collect::<Vec<_>>(), vec![1, 2]);
        assert_eq!(coins.scan_after(Some(&key(1)), 10).unwrap().len(), 1);
        let mut wtx = keyspace.write_tx().expect("wtx");
        coins.remove_wtx(&mut wtx, &key(1));
        wtx.commit().unwrap().unwrap();
        assert_eq!(coins.scan_after(None, 10).unwrap().len(), 1);
    }

    #[test]
    fn held_events_are_listed_and_taken_once() {
        let dir = tempfile::tempdir().expect("tempdir");
        let keyspace = fjall::Config::new(dir.path()).open_transactional().expect("keyspace");
        let coins = GiftOutpointPartition::new(&keyspace).expect("coins");
        let mut wtx = keyspace.write_tx().expect("wtx");
        coins.hold_event_wtx(&mut wtx, &[1; 32], 0, 1_000, b"old");
        coins.hold_event_wtx(&mut wtx, &[1; 32], 0, 2_000, b"opened");
        coins.hold_event_wtx(&mut wtx, &[1; 32], 1, 2_000, b"asked");
        wtx.commit().unwrap().unwrap();
        assert_eq!(coins.held_events().unwrap(), vec![([1; 32], 0, 2_000), ([1; 32], 1, 2_000)]);
        let mut wtx = keyspace.write_tx().expect("wtx");
        let events = coins.take_events_wtx(&mut wtx, &[1; 32], &[0, 1]).unwrap();
        assert_eq!(events, vec![(0, b"opened".to_vec()), (1, b"asked".to_vec())]);
        wtx.commit().unwrap().unwrap();
        assert!(coins.held_events().unwrap().is_empty());
    }
}
