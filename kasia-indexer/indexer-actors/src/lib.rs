pub mod block_gap_filler;
pub mod block_processor;
pub mod data_source;
pub mod fifo_set;
pub mod metrics;
pub mod periodic_processor;
pub mod push;
pub mod ticker;
pub mod virtual_chain_processor;
pub mod virtual_chain_syncer;

pub mod util;

// ---------------------------------------------------------------------------
// Personal indexing mode (KaChat fork)
//
// When one or more "personal" addresses are configured, the block processor only persists
// chat content (handshakes, 1:1 messages, payments, self-stash, group control) for transactions
// that involve one of those addresses as sender or receiver. Group MESSAGES can't be matched by
// address (a group tx's receiver is the sender's own change address), so they have a parallel
// allowlist of blinded group ids (`PERSONAL_GROUP_IDS`): a group message is stored if its blinded
// id is listed OR the sender is one of my addresses. Both lists empty = OFF, so the default public
// indexer stores everything. Loaded once at startup from files the admin dashboard writes; changing
// either restarts the chat indexer process, which reloads them.
// ---------------------------------------------------------------------------

use indexer_db::AddressPayload;
use indexer_db::messages::contextual_message::INBOX_TAG_LEN;
use indexer_db::messages::group_message::BLINDED_GROUP_ID_LEN;
use std::collections::HashSet;
use std::sync::{LazyLock, RwLock};

static PERSONAL_ADDRESSES: RwLock<Vec<AddressPayload>> = RwLock::new(Vec::new());

/// No-handshake messaging (KaChat 5.2): the inbox tags of my personal addresses. A `dm` addressed
/// to me goes back to the sender's own address on chain, so personal-address matching alone would
/// drop it — the only link to me is its inbox tag. These are computed from the personal address
/// STRINGS at load time (the tag is a hash of the address string, which `AddressPayload` doesn't
/// retain) and consulted by the block processor so a recipient's personal indexer keeps incoming
/// requests. Empty unless personal mode is on. See NO_HANDSHAKE_MESSAGING.md §1.
static PERSONAL_INBOX_TAGS: LazyLock<RwLock<HashSet<[u8; INBOX_TAG_LEN]>>> =
    LazyLock::new(|| RwLock::new(HashSet::new()));

/// Personal-mode GROUP allowlist: blinded group ids (per-(group,member), 32 bytes) whose group
/// messages should be stored. Parallel to `PERSONAL_ADDRESSES` — an operator who can't be matched
/// by address on group traffic (a group tx's receiver is the sender's own change address) lists
/// their blinded ids here instead. Empty = no group filtering. Loaded at startup from a file the
/// admin dashboard writes (reload = chat process restart), same as the address allowlist.
static PERSONAL_GROUP_IDS: LazyLock<RwLock<HashSet<[u8; BLINDED_GROUP_ID_LEN]>>> =
    LazyLock::new(|| RwLock::new(HashSet::new()));

/// Address blocklist (the panel's Indexer > Manage > Block): nothing these addresses send is
/// stored. Reloaded from the file the admin API writes (indexer main.rs) and added to at once by
/// POST /personal/purge-sender.
static BLOCKED_ADDRESSES: LazyLock<RwLock<HashSet<AddressPayload>>> =
    LazyLock::new(|| RwLock::new(HashSet::new()));

/// Chat partitions keyed by tx id that hold a record's payload: removed with a blocked sender's
/// record. (`tx_id_to_payment` keeps the underscore spelling it was created with.)
pub const CHAT_TX_ID_PARTITIONS: [&str; 6] = [
    "tx-id-to-handshake",
    "tx-id-to-contextual-message",
    "tx_id_to_payment",
    "tx-id-to-self-stash",
    "tx-id-to-group-message",
    "tx-id-to-group-control",
];

/// Replace the address blocklist.
pub fn set_blocked_addresses(addrs: HashSet<AddressPayload>) {
    if let Ok(mut guard) = BLOCKED_ADDRESSES.write() {
        *guard = addrs;
    }
}

/// Add one address to the blocklist now, ahead of the next reload.
pub fn add_blocked_address(addr: AddressPayload) {
    if let Ok(mut guard) = BLOCKED_ADDRESSES.write() {
        guard.insert(addr);
    }
}

/// Is `addr` blocked? A zero (unknown) sender never is.
pub fn is_blocked_address(addr: &AddressPayload) -> bool {
    *addr != AddressPayload::default()
        && BLOCKED_ADDRESSES
            .read()
            .map(|g| g.contains(addr))
            .unwrap_or(false)
}

/// Is the Schnorr address of this x-only key blocked? A group message names its sender's key
/// before the sender's address is known.
pub fn is_blocked_xonly(pubkey: &[u8; 32]) -> bool {
    BLOCKED_ADDRESSES
        .read()
        .map(|g| g.iter().any(|a| a.matches_xonly_pubkey(pubkey)))
        .unwrap_or(false)
}

/// Coinbase credits to watched addresses, held from block sighting until the coinbase is
/// accepted (RECEIVED_PUSH_COINBASE.md). A block found is merged by many blocks, each with its own
/// coinbase paying the miner, and only the chain block's is accepted: pushing at sighting rang the
/// miner once per merging block. Coinbases never accepted age out.
static PENDING_COINBASE: LazyLock<std::sync::Mutex<PendingCoinbase>> =
    LazyLock::new(|| std::sync::Mutex::new(std::collections::HashMap::new()));
type PendingCoinbase = std::collections::HashMap<[u8; 32], (std::time::Instant, HeldCoinbase)>;

/// How long a coinbase credit waits for its acceptance.
const PENDING_COINBASE_TTL: std::time::Duration = std::time::Duration::from_secs(15 * 60);

/// What a coinbase paying a watched or self-send address leaves to do once it is accepted.
#[derive(Debug, Clone, Default)]
pub struct HeldCoinbase {
    /// The "Received" push, when it credits a watched address.
    pub event: Option<crate::push::FundsPushEvent>,
    /// (output index, address) of each output paying a watched or self-send address. Their
    /// watched outpoint rows are written on acceptance, not at sighting: the coinbase of every
    /// merging block pays the miner, and only the accepted one can ever be spent.
    pub outpoints: Vec<(u32, AddressPayload)>,
}

/// Hold a coinbase's credit and watched outputs until the coinbase is accepted.
pub fn hold_coinbase_credit(tx_id: [u8; 32], held: HeldCoinbase) {
    if let Ok(mut pending) = PENDING_COINBASE.lock() {
        let now = std::time::Instant::now();
        pending.retain(|_, (at, _)| now.duration_since(*at) < PENDING_COINBASE_TTL);
        pending.insert(tx_id, (now, held));
    }
}

/// What was held for this coinbase, now that it is accepted.
pub fn take_coinbase_credit(tx_id: &[u8; 32]) -> Option<HeldCoinbase> {
    PENDING_COINBASE.lock().ok()?.remove(tx_id).map(|(_, held)| held)
}

/// Txs whose records were dropped once their sender resolved: a blocked sender, or one personal
/// mode doesn't keep (oldest forgotten first). The same tx can arrive again in another block,
/// with its sender unknown at that time: it is not stored again. Not persisted; after a restart
/// such a tx is caught when its sender resolves.
static BLOCKED_TXS: LazyLock<std::sync::Mutex<fifo_set::FifoSet<[u8; 32]>>> =
    LazyLock::new(|| std::sync::Mutex::new(fifo_set::FifoSet::new(BLOCKED_TXS_CAPACITY)));
const BLOCKED_TXS_CAPACITY: usize = 50_000;

/// Remember that `tx_id`'s records were dropped for its sender.
pub fn remember_blocked_tx(tx_id: [u8; 32]) {
    if let Ok(mut txs) = BLOCKED_TXS.lock() {
        txs.insert(tx_id);
    }
}

/// Were `tx_id`'s records already dropped for its sender?
pub fn is_blocked_tx(tx_id: &[u8; 32]) -> bool {
    BLOCKED_TXS.lock().map(|txs| txs.contains(tx_id)).unwrap_or(false)
}

/// Union of every device's registered `watch_only_addresses` (Address Activity push). The push
/// registry keeps this in sync; the block processor consults it to decide whether an accepted tx
/// credits a watched address without a per-output DB lookup. Empty = the feature is fully inert
/// (no device is watching any owned address), so the block-processing gate is a no-op.
static WATCH_ONLY_ADDRESSES: LazyLock<RwLock<HashSet<AddressPayload>>> =
    LazyLock::new(|| RwLock::new(HashSet::new()));

/// Replace the watch-only address set (called by the push registry on any registration change).
pub fn set_watch_only_addresses(addrs: HashSet<AddressPayload>) {
    if let Ok(mut guard) = WATCH_ONLY_ADDRESSES.write() {
        *guard = addrs;
    }
}

/// Add and remove watch-only addresses (a registration change), without copying the whole set.
pub fn change_watch_only_addresses(added: &[AddressPayload], removed: &[AddressPayload]) {
    change_set(&WATCH_ONLY_ADDRESSES, added, removed);
}

/// Whether no device is watching any owned address — the block processor skips all funds work then.
pub fn watch_only_is_empty() -> bool {
    WATCH_ONLY_ADDRESSES.read().map(|g| g.is_empty()).unwrap_or(true)
}

/// Whether `addr` is watched by at least one device (a slightly-stale over-approximation is fine —
/// the dispatcher does the precise per-device match, so a false positive just drops downstream).
pub fn watch_only_contains(addr: &AddressPayload) -> bool {
    WATCH_ONLY_ADDRESSES
        .read()
        .map(|g| g.contains(addr))
        .unwrap_or(false)
}

/// The chatting addresses of the devices that watch owned addresses. Not announced when credited,
/// but what pays them is recorded, so a later send from one counts as a self-send
/// (K_ALL_IN_ONE_PUSH.md §2). Kept in sync by the push registry with the set above.
static SELF_SEND_ADDRESSES: LazyLock<RwLock<HashSet<AddressPayload>>> =
    LazyLock::new(|| RwLock::new(HashSet::new()));

/// Replace the self-send address set (called by the push registry with the watch-only set).
pub fn set_self_send_addresses(addrs: HashSet<AddressPayload>) {
    if let Ok(mut guard) = SELF_SEND_ADDRESSES.write() {
        *guard = addrs;
    }
}

/// Add and remove self-send addresses (a registration change), without copying the whole set.
pub fn change_self_send_addresses(added: &[AddressPayload], removed: &[AddressPayload]) {
    change_set(&SELF_SEND_ADDRESSES, added, removed);
}

/// Whether `addr` is a chatting address of a device that watches owned addresses.
pub fn self_send_contains(addr: &AddressPayload) -> bool {
    SELF_SEND_ADDRESSES
        .read()
        .map(|g| g.contains(addr))
        .unwrap_or(false)
}

/// Union of every device's registered `gift_addresses`: its Kaspa gift and invite links still
/// waiting to be opened (GIFT_OPENED_PUSH.md). Kept in sync by the push registry. Empty = the
/// block processor does no gift work.
static GIFT_ADDRESSES: LazyLock<RwLock<HashSet<AddressPayload>>> =
    LazyLock::new(|| RwLock::new(HashSet::new()));

/// Replace the gift address set (called by the push registry on any registration change).
pub fn set_gift_addresses(addrs: HashSet<AddressPayload>) {
    if let Ok(mut guard) = GIFT_ADDRESSES.write() {
        *guard = addrs;
    }
}

/// Add and remove gift addresses (a registration change), without copying the whole set.
pub fn change_gift_addresses(added: &[AddressPayload], removed: &[AddressPayload]) {
    change_set(&GIFT_ADDRESSES, added, removed);
}

/// Union of every device's registered `vault_addresses` (VAULT_SPENT_PUSH.md). Watched exactly
/// like gift addresses: their coins are recorded in `gift_outpoints`, and an accepted spend of one
/// is a [`GiftOpenedEvent`] the push service turns into a `vault_spent` push.
static VAULT_ADDRESSES: LazyLock<RwLock<HashSet<AddressPayload>>> =
    LazyLock::new(|| RwLock::new(HashSet::new()));

/// Replace the vault address set (called by the push registry at startup).
pub fn set_vault_addresses(addrs: HashSet<AddressPayload>) {
    if let Ok(mut guard) = VAULT_ADDRESSES.write() {
        *guard = addrs;
    }
}

/// Add and remove vault addresses (a registration change).
pub fn change_vault_addresses(added: &[AddressPayload], removed: &[AddressPayload]) {
    change_set(&VAULT_ADDRESSES, added, removed);
}

fn change_set(
    set: &RwLock<HashSet<AddressPayload>>,
    added: &[AddressPayload],
    removed: &[AddressPayload],
) {
    if let Ok(mut guard) = set.write() {
        for address in removed {
            guard.remove(address);
        }
        guard.extend(added.iter().copied());
    }
}

/// No gift address and no vault address is registered: the block processor does no gift work.
pub fn gift_addresses_empty() -> bool {
    GIFT_ADDRESSES.read().map(|g| g.is_empty()).unwrap_or(true)
        && VAULT_ADDRESSES.read().map(|g| g.is_empty()).unwrap_or(true)
}

/// Whether the block processor watches this address's coins: a registered gift address or
/// vault address.
pub fn gift_address_contains(addr: &AddressPayload) -> bool {
    GIFT_ADDRESSES
        .read()
        .map(|g| g.contains(addr))
        .unwrap_or(false)
        || VAULT_ADDRESSES
            .read()
            .map(|g| g.contains(addr))
            .unwrap_or(false)
}

/// A coin on a gift address: (funding tx id, output index, address, sompi).
pub type GiftCoinFound = ([u8; 32], u32, AddressPayload, u64);

/// Coins the push API found on newly registered gift addresses in the node's UTXO index: the link
/// was paid before the device registered it, so the block processor never recorded the coin. The
/// block processor stores them at its next block.
static FOUND_GIFT_COINS: LazyLock<std::sync::Mutex<Vec<GiftCoinFound>>> =
    LazyLock::new(|| std::sync::Mutex::new(Vec::new()));

/// At most this many found coins wait for the block processor; more are dropped.
const FOUND_GIFT_COINS_CAP: usize = 10_000;

pub fn add_found_gift_coins(coins: Vec<GiftCoinFound>) {
    if let Ok(mut found) = FOUND_GIFT_COINS.lock() {
        let room = FOUND_GIFT_COINS_CAP.saturating_sub(found.len());
        found.extend(coins.into_iter().take(room));
    }
}

pub fn take_found_gift_coins() -> Vec<GiftCoinFound> {
    FOUND_GIFT_COINS
        .lock()
        .map(|mut found| std::mem::take(&mut *found))
        .unwrap_or_default()
}

/// Request pots of Gift Requests (GIFT_REQUEST_PUSH.md): the union of every device's registered
/// `gift_request_pots`. Kept in sync by the push registry. Empty = the block processor looks for
/// no requests.
static GIFT_REQUEST_POTS: LazyLock<RwLock<HashSet<AddressPayload>>> =
    LazyLock::new(|| RwLock::new(HashSet::new()));

/// Replace the request pot set (called by the push registry on any registration change).
pub fn set_gift_request_pots(addrs: HashSet<AddressPayload>) {
    if let Ok(mut guard) = GIFT_REQUEST_POTS.write() {
        *guard = addrs;
    }
}

/// Add and remove request pots (a registration change), without copying the whole set.
pub fn change_gift_request_pots(added: &[AddressPayload], removed: &[AddressPayload]) {
    change_set(&GIFT_REQUEST_POTS, added, removed);
}

pub fn gift_request_pots_empty() -> bool {
    GIFT_REQUEST_POTS.read().map(|g| g.is_empty()).unwrap_or(true)
}

pub fn gift_request_pot_contains(addr: &AddressPayload) -> bool {
    GIFT_REQUEST_POTS
        .read()
        .map(|g| g.contains(addr))
        .unwrap_or(false)
}

/// Txs with a gift spend or gift request held in `gift_pending_events` (GIFT_OPENED_PUSH.md,
/// GIFT_REQUEST_PUSH.md), so the virtual chain processor reads the store only for those. Loaded
/// from the store at start; the store is what counts.
static PENDING_GIFT_TXS: LazyLock<std::sync::Mutex<HashSet<[u8; 32]>>> =
    LazyLock::new(|| std::sync::Mutex::new(HashSet::new()));

/// How long a held gift event waits for its tx's acceptance, in DAA (15 minutes at 10 per
/// second), counted by the chain the virtual chain processor has accepted: an outage or a lag
/// doesn't use it up.
pub const PENDING_GIFT_EVENT_TTL_DAA: u64 = 9_000;

/// Personal mode: records stored with their sender unknown, by tx id, with the DAA score of the
/// block they came in (the earliest copy). The virtual chain processor checks them
/// (`sweep_unaccepted`) and forgets them once resolved. Not persisted: a start loads the ones
/// still waiting from the store.
static UNRESOLVED_RECORDS: LazyLock<std::sync::Mutex<std::collections::HashMap<[u8; 32], u64>>> =
    LazyLock::new(|| std::sync::Mutex::new(std::collections::HashMap::new()));

pub fn note_unresolved(tx_id: [u8; 32], daa: u64) {
    if let Ok(mut records) = UNRESOLVED_RECORDS.lock() {
        let seen = records.entry(tx_id).or_insert(daa);
        *seen = (*seen).min(daa);
    }
}

pub fn unresolved_records() -> Vec<([u8; 32], u64)> {
    UNRESOLVED_RECORDS
        .lock()
        .map(|records| records.iter().map(|(id, daa)| (*id, *daa)).collect())
        .unwrap_or_default()
}

pub fn forget_unresolved(tx_ids: &[[u8; 32]]) {
    if let Ok(mut records) = UNRESOLVED_RECORDS.lock() {
        for tx_id in tx_ids {
            records.remove(tx_id);
        }
    }
}

pub fn note_gift_pending(tx_id: [u8; 32]) {
    if let Ok(mut pending) = PENDING_GIFT_TXS.lock() {
        pending.insert(tx_id);
    }
}

pub fn gift_pending(tx_id: &[u8; 32]) -> bool {
    PENDING_GIFT_TXS.lock().map(|p| p.contains(tx_id)).unwrap_or(true)
}

pub fn forget_gift_pending(tx_id: &[u8; 32]) {
    if let Ok(mut pending) = PENDING_GIFT_TXS.lock() {
        pending.remove(tx_id);
    }
}

/// Replace the personal-mode address allowlist. An empty vec turns personal mode OFF.
pub fn set_personal_addresses(addrs: Vec<AddressPayload>) {
    if let Ok(mut guard) = PERSONAL_ADDRESSES.write() {
        *guard = addrs;
    }
}

/// Number of configured personal addresses (0 = personal mode off / index everything).
pub fn personal_address_count() -> usize {
    PERSONAL_ADDRESSES.read().map(|g| g.len()).unwrap_or(0)
}

/// Replace the personal-mode inbox-tag set (computed by the loader from the personal address
/// strings). An empty set means no dm is kept purely on a tag match.
pub fn set_personal_inbox_tags(tags: HashSet<[u8; INBOX_TAG_LEN]>) {
    if let Ok(mut guard) = PERSONAL_INBOX_TAGS.write() {
        *guard = tags;
    }
}

/// Whether `tag` is the inbox tag of one of my personal addresses — i.e. a `dm` carrying it is
/// addressed to me and must be kept even though it never touches my address on chain.
pub fn is_personal_inbox_tag(tag: &[u8; INBOX_TAG_LEN]) -> bool {
    PERSONAL_INBOX_TAGS
        .read()
        .map(|g| g.contains(tag))
        .unwrap_or(false)
}

/// Whether a transaction touching `sender`/`receiver` should have its chat content stored.
/// With no personal addresses configured, everything is stored (public-indexer default).
pub fn personal_allows(sender: Option<&AddressPayload>, receiver: &AddressPayload) -> bool {
    let guard = match PERSONAL_ADDRESSES.read() {
        Ok(g) => g,
        Err(_) => return true,
    };
    if guard.is_empty() {
        return true;
    }
    if guard.iter().any(|a| a == receiver) {
        return true;
    }
    matches!(sender, Some(s) if guard.iter().any(|a| a == s))
}

/// Replace the personal-mode group-id allowlist. An empty set turns group filtering OFF.
pub fn set_personal_group_ids(ids: HashSet<[u8; BLINDED_GROUP_ID_LEN]>) {
    if let Ok(mut guard) = PERSONAL_GROUP_IDS.write() {
        *guard = ids;
    }
}

/// Number of configured personal group ids (0 = no group filtering).
pub fn personal_group_id_count() -> usize {
    PERSONAL_GROUP_IDS.read().map(|g| g.len()).unwrap_or(0)
}

/// Whether any personal filtering is configured at all (address OR group list non-empty). When
/// false, the indexer is a public one and stores everything.
pub fn personal_filtering_active() -> bool {
    personal_address_count() > 0 || personal_group_id_count() > 0
}

/// Raw membership: is `addr` in the personal-address allowlist? (No empty-list short-circuit —
/// callers combine this with the group check and the global `personal_filtering_active` guard.)
pub fn is_personal_address(addr: &AddressPayload) -> bool {
    PERSONAL_ADDRESSES
        .read()
        .map(|g| g.iter().any(|a| a == addr))
        .unwrap_or(false)
}

/// Raw membership: is `blinded_group_id` in the personal-group allowlist?
pub fn is_personal_group(blinded_group_id: &[u8; BLINDED_GROUP_ID_LEN]) -> bool {
    PERSONAL_GROUP_IDS
        .read()
        .map(|g| g.contains(blinded_group_id))
        .unwrap_or(false)
}

/// Whether a group MESSAGE (sent by `sender`, addressed to blinded `blinded_group_id`) should be
/// stored under personal mode. Nothing configured => public default (store everything). Otherwise
/// store if the blinded id is mine OR the sender is one of my addresses (the latter keeps today's
/// "always keep what you send" behavior even before you've listed that group's id).
pub fn personal_group_message_allows(
    sender: Option<&AddressPayload>,
    blinded_group_id: &[u8; BLINDED_GROUP_ID_LEN],
) -> bool {
    if !personal_filtering_active() {
        return true;
    }
    is_personal_group(blinded_group_id) || matches!(sender, Some(s) if is_personal_address(s))
}

#[derive(Debug, Clone, Copy)]
pub struct BlockGap {
    pub from_block: [u8; 32],
    pub to_block: [u8; 32],
}

#[derive(Debug, Clone, Copy)]
pub struct InterruptedGapSync {
    pub from_block: [u8; 32],
    pub interrupted_at: [u8; 32],
    pub to_block: [u8; 32],
}

#[cfg(test)]
mod personal_group_tests {
    use super::*;

    fn addr(b: u8) -> AddressPayload {
        AddressPayload {
            inverse_version: u8::MAX, // PubKey version, matching real personal addresses
            payload: [b; 33],
        }
    }

    // One test mutates the process-global personal state in sequence (reset between phases), so it
    // stays correct regardless of test parallelism. Covers the four allowlist combinations.
    #[test]
    fn group_message_rules() {
        let my_gid = [7u8; BLINDED_GROUP_ID_LEN];
        let other_gid = [9u8; BLINDED_GROUP_ID_LEN];

        // 1) nothing configured -> public default: store everything.
        set_personal_addresses(Vec::new());
        set_personal_group_ids(HashSet::new());
        assert!(!personal_filtering_active());
        assert!(personal_group_message_allows(Some(&addr(2)), &other_gid));
        assert!(personal_group_message_allows(None, &other_gid));

        // 2) only addresses -> store iff sender is mine (today's "what you send").
        set_personal_addresses(vec![addr(1)]);
        set_personal_group_ids(HashSet::new());
        assert!(personal_filtering_active());
        assert!(personal_group_message_allows(Some(&addr(1)), &other_gid));
        assert!(!personal_group_message_allows(Some(&addr(2)), &other_gid));
        assert!(!personal_group_message_allows(None, &other_gid));

        // 3) only group ids -> store iff the blinded id is mine (1:1 path handled elsewhere).
        set_personal_addresses(Vec::new());
        set_personal_group_ids(HashSet::from([my_gid]));
        assert!(personal_filtering_active());
        assert!(personal_group_message_allows(Some(&addr(2)), &my_gid)); // my group, any sender
        assert!(!personal_group_message_allows(Some(&addr(2)), &other_gid));
        assert!(personal_group_message_allows(None, &my_gid));

        // 4) both -> blinded id mine OR sender mine.
        set_personal_addresses(vec![addr(1)]);
        set_personal_group_ids(HashSet::from([my_gid]));
        assert!(personal_group_message_allows(Some(&addr(2)), &my_gid)); // group match
        assert!(personal_group_message_allows(Some(&addr(1)), &other_gid)); // sender match
        assert!(!personal_group_message_allows(Some(&addr(2)), &other_gid)); // neither

        // Reset globals so nothing leaks into other tests / real runs.
        set_personal_addresses(Vec::new());
        set_personal_group_ids(HashSet::new());
    }
}

#[cfg(test)]
mod blocklist_tests {
    use super::*;

    #[test]
    fn a_blocked_address_is_matched_by_address_and_by_key() {
        let blocked = AddressPayload::from_xonly_pubkey([5; 32]);
        set_blocked_addresses(HashSet::from([blocked]));
        assert!(is_blocked_address(&blocked));
        assert!(is_blocked_xonly(&[5; 32]));
        assert!(!is_blocked_address(&AddressPayload::from_xonly_pubkey([6; 32])));
        assert!(!is_blocked_xonly(&[6; 32]));
        // An unknown sender is never blocked.
        assert!(!is_blocked_address(&AddressPayload::default()));
        set_blocked_addresses(HashSet::new());
        assert!(!is_blocked_address(&blocked));
    }

    #[test]
    fn a_coinbase_credit_is_sent_once_when_accepted() {
        let event = crate::push::FundsPushEvent {
            credited: vec![(AddressPayload::from_xonly_pubkey([7; 32]), 194_000_000)],
            senders: Vec::new(),
            tx_id: [9; 32],
            timestamp: 0,
            daa_score: 0,
            chat_tx: false,
        };
        let outpoints = vec![(0, AddressPayload::from_xonly_pubkey([7; 32]))];
        hold_coinbase_credit(
            [9; 32],
            HeldCoinbase {
                event: Some(event),
                outpoints: outpoints.clone(),
            },
        );
        assert!(take_coinbase_credit(&[8; 32]).is_none());
        let held = take_coinbase_credit(&[9; 32]).expect("held");
        assert!(held.event.is_some());
        assert_eq!(held.outpoints, outpoints);
        assert!(take_coinbase_credit(&[9; 32]).is_none());
    }

    #[test]
    fn a_tx_dropped_for_a_blocked_sender_is_remembered() {
        assert!(!is_blocked_tx(&[3; 32]));
        remember_blocked_tx([3; 32]);
        assert!(is_blocked_tx(&[3; 32]));
        assert!(!is_blocked_tx(&[4; 32]));
    }
}
