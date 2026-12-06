//! Kaspa gift and invite links (docs/GIFT_OPENED_PUSH.md): the coins sitting on an address some
//! device registered in `gift_addresses`, so the transaction that spends one can be traced back to
//! its link with the amount it took.
//!
//! - `gift_outpoints`: outpoint -> (the gift address the output paid, its amount in sompi).
//!   Written when an output paying a registered gift address is seen, or when the push API finds
//!   the coin in the node's UTXO index (it was paid before the address was registered). Removed
//!   when the spend is accepted, or once no device lists the address any more.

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
pub struct GiftOutpointPartition(fjall::TxPartition);

impl GiftOutpointPartition {
    pub fn new(keyspace: &fjall::TxKeyspace) -> anyhow::Result<Self> {
        Ok(Self(keyspace.open_partition(
            "gift_outpoints",
            PartitionCreateOptions::default(),
        )?))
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
}
