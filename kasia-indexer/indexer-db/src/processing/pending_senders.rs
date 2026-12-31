use crate::SharedImmutable;
use fjall::{PartitionCreateOptions, WriteTransaction};
use zerocopy::big_endian::U64;
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned};

#[derive(Clone)]
pub struct PendingSenderResolutionPartition(fjall::TxPartition);

#[repr(C)]
#[derive(
    Clone,
    Copy,
    Debug,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Unaligned,
    Immutable,
    IntoBytes,
    FromBytes,
    KnownLayout,
)]
pub struct PendingResolutionKey {
    pub accepting_daa_score: U64,
    pub tx_id: [u8; 32],
}

impl PendingSenderResolutionPartition {
    pub fn new(keyspace: &fjall::TxKeyspace) -> anyhow::Result<Self> {
        Ok(Self(keyspace.open_partition(
            "pending_sender_resolution",
            PartitionCreateOptions::default().block_size(64 * 1024),
        )?))
    }
    pub fn len(&self) -> anyhow::Result<usize> {
        Ok(self.0.inner().len()?)
    }

    pub fn is_empty(&self) -> anyhow::Result<bool> {
        Ok(self.0.inner().is_empty()?)
    }

    pub fn insert_wtx(&self, wtx: &mut WriteTransaction, key: &PendingResolutionKey) {
        wtx.insert(&self.0, key.as_bytes(), [])
    }
    pub fn remove_wtx(&self, wtx: &mut WriteTransaction, key: &PendingResolutionKey) {
        wtx.remove(&self.0, key.as_bytes())
    }

    pub fn remove(&self, key: &PendingResolutionKey) -> anyhow::Result<()> {
        Ok(self.0.inner().remove(key.as_bytes())?)
    }
    /// Up to `limit` pending keys accepted below `daa_score`, oldest first (the key starts with
    /// the big-endian accepting DAA score).
    pub fn pending_before(
        &self,
        daa_score: u64,
        limit: usize,
    ) -> anyhow::Result<Vec<PendingResolutionKey>> {
        let mut out = Vec::new();
        for kv in self.0.inner().iter().take(limit) {
            let (key, _) = kv?;
            let key = PendingResolutionKey::read_from_bytes(key.as_ref())
                .map_err(|_| anyhow::anyhow!("db corrupted, failed to read pending key"))?;
            if key.accepting_daa_score.get() >= daa_score {
                break;
            }
            out.push(key);
        }
        Ok(out)
    }

    pub fn get_all_pending(
        &self,
    ) -> impl DoubleEndedIterator<Item = anyhow::Result<SharedImmutable<PendingResolutionKey>>> + '_
    {
        self.0
            .inner()
            .iter()
            .map(|r| r.map_err(Into::into).map(|(k, _)| SharedImmutable::new(k)))
    }
}
