use indexer_db::messages::contextual_message::INBOX_TAG_LEN;
use indexer_db::{AddressPayload, FromBytes, IntoBytes};

#[derive(Debug, Clone, Copy)]
pub enum PushEventKind {
    Contextual,
    Payment,
    Handshake,
    SelfStash,
    GroupMessage,
    GroupControl,
}

/// KaChat fork: broadcast + KaPosts pushes. These are injected by the K-processor over an
/// internal HTTP endpoint (not derived from the chat block stream), already carrying display-ready
/// text, so they ride a separate channel into the same dispatcher/APNs path.
#[derive(Debug, Clone)]
pub enum ExtensionPushEvent {
    Broadcast {
        channel: String,
        /// Sender's kaspa address — used to skip the sender's own device(s) and hidden-sender filters.
        sender_address: String,
        subtitle: String,
        body: String,
        /// Hex tx id — APNs collapse-id (retry dedupe).
        tx_id: String,
        /// The owners of the `.kachat` names the message @'s: rung whatever their bells.
        mentioned_addresses: Vec<String>,
    },
    KaPosts {
        /// Registered `kaposts_pubkey` whose content was acted on.
        target_pubkey: String,
        /// Actor's pubkey — devices registered as the actor are skipped (no self-pings).
        actor_pubkey: String,
        /// Action kind (like/dislike/comment/repost/follow) for per-type toggle filtering; `None`
        /// = always notify.
        action: Option<String>,
        /// Fine-grained kind (vote_up/vote_down/reply/quote/repost/follow/mention) forwarded to the
        /// client so it can render the notification precisely; `None` for old callers.
        kaposts_kind: Option<String>,
        subtitle: String,
        body: String,
        /// Target content txid (present when the action targets content; omitted for follows).
        post_id: Option<String>,
        /// Action txid — APNs collapse-id.
        tx_id: String,
    },
    /// A new top-level KaPosts post (or poll) by `author_pubkey` (PUSH_EXTENSIONS.md §3a). Pushed
    /// to every device whose `kaposts_watch_authors` holds the author (x-only), except devices
    /// registered as the author. Not filtered by the per-kind KaPosts switches.
    KaPostsNewPost {
        /// The post's author (66-hex compressed; matched on the x-only key).
        author_pubkey: String,
        /// Author display (short address), as for the other KaPosts pushes.
        subtitle: String,
        /// `posted: <snippet>`.
        body: String,
        /// The new post's txid (top-level `postId`; also the APNs collapse-id).
        post_id: String,
        /// The post's txid (dedup key).
        tx_id: String,
    },
    /// VoIP call ring: a caller (`sender`) is ringing every device registered under callee
    /// `to_address`. Rides the extension channel; the dispatcher looks up the callee's VoIP tokens
    /// and sends a `voip` APNs push. No dedup (each ring is intentional).
    Ring {
        /// Callee's canonical kaspa (primary) address — the devices to ring.
        to_address: String,
        /// Opaque call identifier chosen by the caller.
        call_id: String,
        /// Call kind (e.g. "offer"/"cancel"), forwarded verbatim.
        kind: String,
        /// Video call flag.
        video: bool,
        /// Caller's canonical wallet address.
        sender: String,
        /// Server timestamp (ms) when the ring was queued.
        timestamp: u64,
        /// Opaque payload (hex) forwarded to the callee (e.g. SDP/handshake blob).
        payload: String,
    },
    /// `.kachat` name event (KACHAT_NAMES_INDEXER.md Part E) for every device registered
    /// under `to_address`. Posted by the names follower on the same box.
    Name {
        /// Recipient's canonical kaspa (primary) address.
        to_address: String,
        /// name_offer / name_sold / name_offer_accepted / name_renewal_open / name_expiring / name_grace.
        event: String,
        /// The name without `.kachat`.
        name: String,
        /// The registry tx (empty for scheduled reminders).
        tx_id: String,
        /// Sompi string (name_offer, name_sold).
        amount: Option<String>,
        /// 3 or 1 (name_expiring).
        days: Option<u32>,
        /// Plain-English fallback; the app's extension rewrites it in the phone's language.
        title: String,
        body: String,
        /// Dedup key (the follower's own, so retries never double-notify).
        dedup: String,
    },
}

/// Address Activity: an accepted tx credited one or more watched (owned / watch-only) addresses
/// with KAS. Fed from the block processor to the push dispatcher, which matches each credited
/// address to the devices watching it, sums per device, self-send-filters (skips when `sender` is
/// one of that device's own addresses), rate-limits, and sends an `address_activity` push.
#[derive(Debug, Clone)]
pub struct FundsPushEvent {
    /// Watched outputs credited by this tx: (address, amount in sompi).
    pub credited: Vec<(AddressPayload, u64)>,
    /// Watched addresses whose outputs this tx's inputs spend (any input, deduped). A device
    /// watching any of them gets no push: the owner funded their own address.
    pub senders: Vec<AddressPayload>,
    /// Accepting tx id.
    pub tx_id: [u8; 32],
    pub timestamp: u64,
    pub daa_score: u64,
    /// The tx carries a chat operation (message, payment in a chat, group message, handshake,
    /// self-stash). A device that takes chat pushes hears about it from that push instead.
    pub chat_tx: bool,
}

/// An accepted tx spent coins of registered gift or invite links (GIFT_OPENED_PUSH.md). Fed from
/// the virtual chain processor, on acceptance, to the push dispatcher.
#[derive(Debug, Clone, PartialEq)]
pub struct GiftOpenedEvent {
    pub tx_id: [u8; 32],
    /// Each gift address it spent from, with the sompi it took from that address.
    pub taken: Vec<(AddressPayload, u64)>,
    /// The coins it spent, removed from `gift_outpoints` once accepted: (tx id, output index).
    pub spent: Vec<([u8; 32], u32)>,
    /// Every output of the tx that pays an address: (address, sompi).
    pub outputs: Vec<(AddressPayload, u64)>,
}

/// An accepted tx asked a registered request pot for a gift (GIFT_REQUEST_PUSH.md). Fed from the
/// virtual chain processor, on acceptance, to the push dispatcher.
#[derive(Debug, Clone, PartialEq)]
pub struct GiftRequestEvent {
    pub tx_id: [u8; 32],
    /// The pot the request went through.
    pub pot: AddressPayload,
    /// The tx payload (`kchat:1:giftask:` and the note sealed to the pot's owner).
    pub payload: Vec<u8>,
}

/// What the virtual chain processor hands the push dispatcher about gifts once a tx is accepted.
#[derive(Debug, Clone, PartialEq)]
pub enum GiftPushEvent {
    Opened(GiftOpenedEvent),
    Request(GiftRequestEvent),
}

impl GiftPushEvent {
    /// The kind byte it is held under (`GiftOutpointPartition::hold_event_wtx`).
    pub fn kind(&self) -> u8 {
        match self {
            GiftPushEvent::Opened(_) => GIFT_OPENED_KIND,
            GiftPushEvent::Request(_) => GIFT_REQUEST_KIND,
        }
    }

    /// The tx it is about.
    pub fn tx_id(&self) -> [u8; 32] {
        match self {
            GiftPushEvent::Opened(event) => event.tx_id,
            GiftPushEvent::Request(event) => event.tx_id,
        }
    }

    /// The bytes it is held as until its tx is accepted.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        match self {
            GiftPushEvent::Opened(event) => {
                out.extend_from_slice(&event.tx_id);
                let mut amounts = |list: &[(AddressPayload, u64)]| {
                    out.extend_from_slice(&(list.len() as u32).to_be_bytes());
                    for (address, amount) in list {
                        out.extend_from_slice(address.as_bytes());
                        out.extend_from_slice(&amount.to_be_bytes());
                    }
                };
                amounts(&event.taken);
                amounts(&event.outputs);
                out.extend_from_slice(&(event.spent.len() as u32).to_be_bytes());
                for (tx_id, index) in &event.spent {
                    out.extend_from_slice(tx_id);
                    out.extend_from_slice(&index.to_be_bytes());
                }
            }
            GiftPushEvent::Request(event) => {
                out.extend_from_slice(&event.tx_id);
                out.extend_from_slice(event.pot.as_bytes());
                out.extend_from_slice(&event.payload);
            }
        }
        out
    }

    /// Reads what [`Self::encode`] wrote for `kind`. None when it doesn't parse.
    pub fn decode(kind: u8, bytes: &[u8]) -> Option<Self> {
        let mut rest = bytes;
        let mut take = |n: usize| -> Option<&[u8]> {
            let (head, tail) = rest.split_at_checked(n)?;
            rest = tail;
            Some(head)
        };
        let tx_id: [u8; 32] = take(32)?.try_into().ok()?;
        match kind {
            GIFT_OPENED_KIND => {
                let mut amounts = || -> Option<Vec<(AddressPayload, u64)>> {
                    let count = u32::from_be_bytes(take(4)?.try_into().ok()?) as usize;
                    (0..count)
                        .map(|_| {
                            let address = AddressPayload::read_from_bytes(take(ADDRESS_LEN)?).ok()?;
                            Some((address, u64::from_be_bytes(take(8)?.try_into().ok()?)))
                        })
                        .collect()
                };
                let taken = amounts()?;
                let outputs = amounts()?;
                let count = u32::from_be_bytes(take(4)?.try_into().ok()?) as usize;
                let spent = (0..count)
                    .map(|_| {
                        let tx_id: [u8; 32] = take(32)?.try_into().ok()?;
                        Some((tx_id, u32::from_be_bytes(take(4)?.try_into().ok()?)))
                    })
                    .collect::<Option<Vec<_>>>()?;
                Some(GiftPushEvent::Opened(GiftOpenedEvent { tx_id, taken, spent, outputs }))
            }
            GIFT_REQUEST_KIND => {
                let pot = AddressPayload::read_from_bytes(take(ADDRESS_LEN)?).ok()?;
                Some(GiftPushEvent::Request(GiftRequestEvent { tx_id, pot, payload: rest.to_vec() }))
            }
            _ => None,
        }
    }
}

pub const GIFT_OPENED_KIND: u8 = 0;
pub const GIFT_REQUEST_KIND: u8 = 1;
const ADDRESS_LEN: usize = size_of::<AddressPayload>();

#[derive(Debug, Clone)]
pub struct PushEvent {
    pub kind: PushEventKind,
    pub watched_address: AddressPayload,
    pub sender: AddressPayload,
    pub receiver: AddressPayload,
    pub alias: Option<String>,
    pub tx_id: [u8; 32],
    pub amount: Option<u64>,
    pub payload: Option<String>,
    pub timestamp: u64,
    pub daa_score: u64,
    pub blinded_group_id: Option<[u8; 32]>,
    /// Exact destination for recipient-addressed `gctl`; `None` denotes legacy control.
    pub group_control_recipient: Option<AddressPayload>,
    /// No-handshake messaging (KaChat 5.2): when `Some`, this event is a `dm` discovery push routed
    /// to the recipient by inbox tag (not by `watched_address`), and the delivered payload carries
    /// `"inbox": true`. `None` for every classic push. See NO_HANDSHAKE_MESSAGING.md §5.4.
    pub inbox_tag: Option<[u8; INBOX_TAG_LEN]>,
}

pub fn parse_self_stash_alias(raw: &[u8]) -> Option<String> {
    let end = raw.iter().position(|byte| *byte == 0).unwrap_or(raw.len());
    if end == 0 {
        return None;
    }
    let alias = std::str::from_utf8(&raw[..end]).ok()?.trim();
    if alias.is_empty() {
        return None;
    }
    Some(alias.to_owned())
}

#[cfg(test)]
mod tests {
    use super::{GiftOpenedEvent, GiftPushEvent, GiftRequestEvent, parse_self_stash_alias};
    use indexer_db::AddressPayload;

    #[test]
    fn held_gift_events_read_back_as_written() {
        let address = |b: u8| AddressPayload { payload: [b; 33], ..Default::default() };
        let events = [
            GiftPushEvent::Opened(GiftOpenedEvent {
                tx_id: [1; 32],
                taken: vec![(address(2), 500_000_000)],
                spent: vec![([3; 32], 0), ([4; 32], 7)],
                outputs: vec![(address(5), 499_000_000), (address(6), 1)],
            }),
            GiftPushEvent::Request(GiftRequestEvent {
                tx_id: [7; 32],
                pot: address(8),
                payload: b"kchat:1:giftask:sealed".to_vec(),
            }),
        ];
        for event in events {
            let bytes = event.encode();
            assert_eq!(GiftPushEvent::decode(event.kind(), &bytes), Some(event.clone()));
            assert_eq!(GiftPushEvent::decode(event.kind(), &bytes[..bytes.len() - 1]).is_some(), matches!(event, GiftPushEvent::Request(_)));
        }
    }

    #[test]
    fn parses_plain_alias() {
        assert_eq!(
            parse_self_stash_alias(b"alias123"),
            Some("alias123".to_string())
        );
    }

    #[test]
    fn parses_zero_padded_alias() {
        let mut bytes = [0u8; 16];
        bytes[..8].copy_from_slice(b"alias123");
        assert_eq!(parse_self_stash_alias(&bytes), Some("alias123".to_string()));
    }

    #[test]
    fn trims_whitespace() {
        assert_eq!(
            parse_self_stash_alias(b"  alias123  "),
            Some("alias123".to_string())
        );
    }

    #[test]
    fn rejects_empty_alias() {
        assert_eq!(parse_self_stash_alias(b""), None);
        assert_eq!(parse_self_stash_alias(b"   "), None);
        assert_eq!(parse_self_stash_alias(&[0u8; 8]), None);
    }

    #[test]
    fn rejects_invalid_utf8() {
        assert_eq!(parse_self_stash_alias(&[0xFF, 0xFE]), None);
    }
}
