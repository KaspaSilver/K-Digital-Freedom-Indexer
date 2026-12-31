use anyhow::bail;
use fjall::UserKey;
use kaspa_addresses::{Address, Version};
use kaspa_consensus_core::tx::ScriptPublicKey;
use kaspa_txscript::pay_to_address_script;
use kaspa_txscript::script_class::ScriptClass;
use std::fmt::{Debug, Formatter};
use std::marker::PhantomData;
use std::ops::Deref;
pub use zerocopy::{self, FromBytes, Immutable, IntoBytes, KnownLayout, TryFromBytes, Unaligned};

pub mod headers;
pub mod messages;
pub mod metadata;
pub mod migration;
pub mod processing;
pub mod push;

/// Compacts the whole partition into its last level, the only compaction that drops tombstones
/// (any other level must keep them, or older values beneath would come back). A partition whose
/// keys are deleted as fast as they are written (the block headers pruned past the pruning depth)
/// otherwise keeps every tombstone with the value it hides: 40 GB of the three block partitions
/// on mainnet held well under 1 GB of live data.
///
/// Returns false when it did nothing: fjall skips a major compaction while a background one
/// holds any of the partition's segments, and the caller tries again later. Done means no
/// segment left between level 0 (where new flushes land meanwhile) and the last level.
pub fn major_compact(partition: &fjall::TxPartition) -> anyhow::Result<bool> {
    use fjall::AbstractTree;
    let handle = partition.inner();
    handle.major_compact()?;
    let tree = &handle.tree;
    let levels = (0..).take_while(|&idx| tree.level_segment_count(idx).is_some()).count();
    Ok((1..levels.saturating_sub(1)).all(|idx| tree.level_segment_count(idx) == Some(0)))
}

pub const EMPTY_VERSION: u8 = 0; // used when we don't know address at all

#[repr(C)]
#[derive(
    Clone,
    Copy,
    Debug,
    PartialEq,
    Eq,
    Hash,
    Immutable,
    IntoBytes,
    FromBytes,
    Unaligned,
    KnownLayout,
)]
pub struct AddressPayload {
    pub inverse_version: u8,
    pub payload: [u8; 33], // last byte is unused in case of scripthash and XonlyPubkey
}

impl Default for AddressPayload {
    fn default() -> Self {
        Self {
            inverse_version: EMPTY_VERSION,
            payload: [0u8; 33],
        }
    }
}

impl AddressPayload {
    pub fn from_xonly_pubkey(pubkey: [u8; 32]) -> Self {
        let mut payload = [0u8; 33];
        payload[..32].copy_from_slice(&pubkey);
        Self {
            inverse_version: u8::MAX - Version::PubKey as u8,
            payload,
        }
    }

    pub fn matches_xonly_pubkey(&self, pubkey: &[u8; 32]) -> bool {
        self.inverse_version == u8::MAX - Version::PubKey as u8 && self.payload[..32] == pubkey[..]
    }
}

impl TryFrom<&ScriptPublicKey> for AddressPayload {
    type Error = anyhow::Error;

    fn try_from(script_public_key: &ScriptPublicKey) -> anyhow::Result<Self> {
        let class = ScriptClass::from_script(script_public_key);
        if script_public_key.version() > class.version() {
            bail!(
                "Invalid version for script class: {}",
                script_public_key.version()
            );
        }
        let script = script_public_key.script();
        let mut payload = [0u8; 33];
        match class {
            ScriptClass::NonStandard => bail!("Invalid script class: {}", class),
            ScriptClass::PubKey => {
                payload[..32].copy_from_slice(&script[1..33]);
                Ok(AddressPayload {
                    inverse_version: u8::MAX - Version::PubKey as u8,
                    payload,
                })
            }
            ScriptClass::PubKeyECDSA => {
                payload.copy_from_slice(&script[1..34]);
                Ok(AddressPayload {
                    inverse_version: u8::MAX - Version::PubKeyECDSA as u8,
                    payload,
                })
            }
            ScriptClass::ScriptHash => {
                payload[..32].copy_from_slice(&script[2..34]);
                Ok(AddressPayload {
                    inverse_version: u8::MAX - Version::ScriptHash as u8,
                    payload,
                })
            }
        }
    }
}
impl TryFrom<&Address> for AddressPayload {
    type Error = anyhow::Error;

    fn try_from(value: &Address) -> Result<Self, Self::Error> {
        (&pay_to_address_script(value)).try_into()
    }
}

#[repr(transparent)]
#[derive(Clone, PartialEq, Eq)]
pub struct SharedImmutable<T: ?Sized> {
    inner: UserKey,
    phantom: PhantomData<T>,
}

impl<T> Debug for SharedImmutable<T>
where
    T: Debug + AsRef<T> + FromBytes + KnownLayout + Immutable,
{
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        self.as_ref().fmt(f)
    }
}
impl<T: ?Sized> SharedImmutable<T> {
    pub(crate) fn new(inner: UserKey) -> Self {
        Self {
            inner,
            phantom: PhantomData,
        }
    }
}

impl<T> Deref for SharedImmutable<T>
where
    T: FromBytes + KnownLayout + Immutable + ?Sized,
{
    type Target = T;

    fn deref(&self) -> &Self::Target {
        T::ref_from_bytes(self.inner.as_ref()).unwrap()
    }
}

impl<T> AsRef<T> for SharedImmutable<T>
where
    T: FromBytes + KnownLayout + Immutable + ?Sized,
{
    fn as_ref(&self) -> &T {
        T::ref_from_bytes(self.inner.as_ref()).unwrap()
    }
}

#[repr(u8)]
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, TryFromBytes, IntoBytes, Unaligned, Immutable, KnownLayout,
)]
pub enum PartitionId {
    Metadata = 1,
    BlockCompactHeaders = 2,
    BlockDaaIndex = 3,
    BlockGaps = 4,
    HandshakeByReceiver = 5,
    HandshakeBySender = 6,
    TxIdToHandshake = 7,
    ContextualMessageBySender = 8,
    PaymentByReceiver = 9,
    PaymentBySender = 10,
    TxIdToPayment = 11,
    AcceptingBlockToTxIds = 12,
    TxIdToAcceptance = 13,

    PendingSenders = 14,
    SelfStashByOwner = 15,
    TxIDToSelfStash = 16,

    GroupMessageByBlindedGroupId = 17,
    TxIdToGroupMessage = 18,
    // Reserved for compatibility with databases created by the original group-chat PR.
    GroupInviteByTag = 19,
    TxIdToGroupInvite = 20,
    GroupControlBySender = 21,
    TxIdToGroupControl = 22,
    GroupControlByRecipient = 23,

    // No-handshake messaging (KaChat 5.2): a `dm` message, in addition to the by-sender index,
    // is filed by its recipient-derived inbox tag so the recipient can discover it without a
    // handshake. Sender is the value (resolved like HandshakeByReceiver), so deferred resolution
    // uses Action::UpdateValueSender. See NO_HANDSHAKE_MESSAGING.md §5.2.
    ContextualMessageByInbox = 24,
}

#[cfg(test)]
mod major_compact_tests {
    use crate::headers::daa_index::DaaIndexPartition;

    #[test]
    fn major_compaction_drops_the_tombstones_of_pruned_keys() {
        let dir = tempfile::tempdir().unwrap();
        let ks = fjall::Config::new(dir.path()).open_transactional().unwrap();
        let index = DaaIndexPartition::new(&ks).unwrap();
        for daa in 0..50_000u64 {
            index.insert(daa, [daa as u8; 32], [0; 24]).unwrap();
        }
        index.0.inner().rotate_memtable_and_wait().unwrap();
        let rtx = ks.read_tx();
        let keys: Vec<_> = index.iter_lt(&rtx, 49_990).map(|k| k.unwrap()).collect();
        drop(rtx);
        let mut wtx = ks.write_tx().unwrap();
        for key in &keys {
            index.delete_wtx(&mut wtx, key);
        }
        wtx.commit().unwrap().unwrap();
        index.0.inner().rotate_memtable_and_wait().unwrap();
        let before = index.disk_space();
        // The GC watermark moves past a seqno only once snapshots opened after it close (fjall
        // collects every 50 closes, 50 seqnos behind). A value newer than the watermark is kept
        // beside its tombstone, and dropping the tombstone in the last level brings it back:
        // what the indexer's snapshot held from startup did. Here, as on a running indexer,
        // later writes and short reads move it on.
        for daa in 100_000..100_200u64 {
            index.insert(daa, [0; 32], [0; 24]).unwrap();
            drop(ks.read_tx());
        }

        assert!(index.major_compact().unwrap());
        assert!(index.disk_space() * 10 < before, "{} of {before} bytes left", index.disk_space());
        let rtx = ks.read_tx();
        let left: Vec<u64> = index.iter_range(&rtx, 0, u64::MAX).map(|k| k.unwrap().daa_score.get()).collect();
        assert_eq!(left, (49_990..50_000).chain(100_000..100_200).collect::<Vec<_>>());
        let ranged: Vec<u64> = index.iter_range(&rtx, 49_995, 49_997).map(|k| k.unwrap().daa_score.get()).collect();
        assert_eq!(ranged, vec![49_995, 49_996]);
    }
}
