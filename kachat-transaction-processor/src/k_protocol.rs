use crate::database::{DbPool, Transaction};
use crate::hashtag_extractor::extract_hashtags_from_base64;
use anyhow::Result;
use hex;
use serde_json;
use sqlx::Row;
use tracing::{debug, error, info, warn};

// Kaspa message signature verification imports (from main K-indexer)
use kaspa_wallet_core::message::{PersonalMessage, verify_message};
use secp256k1::XOnlyPublicKey;

// K Protocol Data Models (ported from main K-indexer)
use serde::{Deserialize, Serialize};

// ============================================================================
// KaChat exclusivity (fork addition)
// ============================================================================

/// KaChat exclusivity marker: U+2060 WORD JOINER (UTF-8 bytes E2 81 A0), prepended inside
/// every KaChat message before base64 encoding. This fork enforces two-way exclusivity
/// server-side: only content whose decoded message begins with this marker is indexed, so
/// K-website content never enters the KaPosts database. Because the marker is always the
/// first three content bytes, its standard-base64 encoding is always the leading group
/// "4oGg" (E2 81 A0 -> 4oGg), which the client relies on as well.
pub const KACHAT_MARKER: &str = "\u{2060}";

/// Default broadcast channels — the fallback used when no `broadcast_channels` key is configured in
/// `k_vars` (fresh/upgraded installs). Only normalized names (trimmed, lowercase) so they match
/// `process_broadcast`. The original 11 language rooms ship with KaChat iOS/Android 4.0; the
/// accent-free spellings (espanol/francais/portugues) are deliberate so the names survive
/// normalization. `kaspa-romania` was added later (server-tracked default).
/// The *effective* tracked set is `channel_is_tracked` (runtime-configurable — see below).
pub const DEFAULT_BROADCAST_CHANNELS: [&str; 17] = [
    "kaspa",
    "report-bugs",
    "kaspa-indonesia",
    "kaspa-czech",
    "kaspa-german",
    "kaspa-espanol",
    "kaspa-francais",
    "kaspa-portugues",
    "kaspa-slovak",
    "kaspa-chinese",
    "kaspa-japanese",
    "kaspa-korean",
    "kaspa-hebrew",
    "kaspa-romania",
    "kaspa-russian",
    // 5.1: not a chat room but the transport for Chess Tournaments. Tracking it lets a phone
    // opening Chess see past tournaments via /get-broadcasts.
    "chess-arena",
    // KaPlay's bot games, one result per game, for the per-bot leaderboards. Never pruned.
    "chess-bots",
];

/// The channels the indexer currently tracks, refreshed from `k_vars['broadcast_channels']` by the
/// background task in `main.rs` (every 15s, no restart). `None` = key not configured → fall back to
/// `DEFAULT_BROADCAST_CHANNELS` (upgrade-safe). `Some(list)` = exactly that list, where an EMPTY list
/// means "index nothing" (the list controls WHICH channels; the global `FEATURE_BROADCASTS` switch
/// controls WHETHER broadcasts index at all). Names are stored normalized (trimmed, lowercase).
static BROADCAST_CHANNELS_RUNTIME: std::sync::RwLock<Option<Vec<String>>> =
    std::sync::RwLock::new(None);

/// Replace the tracked-channel set from the admin dashboard. An empty vec = index nothing; to fall
/// back to the defaults, the `broadcast_channels` key must be absent (which never calls this).
pub fn set_broadcast_channels(list: Vec<String>) {
    if let Ok(mut guard) = BROADCAST_CHANNELS_RUNTIME.write() {
        *guard = Some(list);
    }
}

/// KaPlay's rooms, tracked whatever the room list says and switched by `feature_kaplay`, not
/// `feature_broadcasts`: arcade score stamps (KPLAY_ARCADE_LEADERBOARD.md) and chess games are
/// game records, not chat rooms an operator lists.
pub const KAPLAY_ROOMS: [&str; 3] = ["kplay-arcade", "chess-arena", "chess-bots"];

/// Most a KaPlay room message may hold. A game record is a few hundred bytes, and the rooms are
/// never pruned, so the 1 MB voice-note cap of the chat rooms does not apply.
pub const MAX_KAPLAY_CONTENT_BYTES: usize = 32 * 1024;

/// The `type`s a KaPlay room's boards read: `#chess-arena` duels and tournaments (`chess_t`),
/// `#chess-bots` bot results (`chess_bot`, CHESS_BOT_LEADERBOARD.md), `#kplay-arcade` arcade
/// stamps (`arcade`, KPLAY_ARCADE_LEADERBOARD.md) and, as the one KaPlay room, the two chess
/// kinds too (KPLAY_ONE_ROOM.md). None for a room that is not KaPlay's.
fn kaplay_room_types(channel: &str) -> Option<&'static [&'static str]> {
    match channel {
        "kplay-arcade" => Some(&["arcade", "chess_t", "chess_bot"]),
        "chess-arena" => Some(&["chess_t"]),
        "chess-bots" => Some(&["chess_bot"]),
        _ => None,
    }
}

/// Whether `content` may be stored in `channel` (trimmed, lowercased): anything in a chat room;
/// in a KaPlay room, a JSON object of at most `MAX_KAPLAY_CONTENT_BYTES` whose `type` is one the
/// room's boards read. Anything else would be kept for good and replayed by every board.
pub fn kaplay_content_ok(channel: &str, content: &str) -> Result<(), &'static str> {
    let Some(types) = kaplay_room_types(channel) else {
        return Ok(());
    };
    if content.len() > MAX_KAPLAY_CONTENT_BYTES {
        return Err("over 32 KB");
    }
    let Ok(serde_json::Value::Object(o)) = serde_json::from_str::<serde_json::Value>(content.trim()) else {
        return Err("not a JSON object");
    };
    match o.get("type").and_then(|t| t.as_str()) {
        Some(t) if types.contains(&t) => Ok(()),
        _ => Err("not a type this room's boards read"),
    }
}

/// Whether `channel` (already trimmed + lowercased by the caller) is in the effective tracked set.
/// Not configured → the compile-time defaults; configured → exact membership (empty → nothing).
/// `KAPLAY_ROOMS` are always in it.
pub fn channel_is_tracked(channel: &str) -> bool {
    if KAPLAY_ROOMS.contains(&channel) {
        return true;
    }
    match BROADCAST_CHANNELS_RUNTIME.read() {
        Ok(guard) => match &*guard {
            Some(list) => list.iter().any(|c| c == channel),
            None => DEFAULT_BROADCAST_CHANNELS.contains(&channel),
        },
        Err(_) => DEFAULT_BROADCAST_CHANNELS.contains(&channel),
    }
}

/// Runtime feature switches, refreshed from the `k_vars` table by a background task in
/// `main.rs` (keys `feature_kaposts` / `feature_broadcasts`, value `off` to disable). Default
/// ON so a fresh database with no rows indexes everything. When a feature is off the processor
/// silently drops matching payloads — the chain is unaffected, and turning it back on resumes
/// indexing new transactions (historical gaps are filled by a re-index, not automatically).
pub static FEATURE_KAPOSTS: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(true);
pub static FEATURE_BROADCASTS: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(true);
/// `feature_kaplay`: KaPlay's rooms (`KAPLAY_ROOMS`), apart from the public chats.
pub static FEATURE_KAPLAY: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(true);

/// Whether new messages in `channel` are stored: KaPlay's rooms follow the KaPlay switch, every
/// other room the public-chat one.
fn room_switched_on(channel: &str) -> bool {
    let switch = if KAPLAY_ROOMS.contains(&channel) { &FEATURE_KAPLAY } else { &FEATURE_BROADCASTS };
    switch.load(std::sync::atomic::Ordering::Relaxed)
}

/// KaPosts personal-mode block/mute denylist: lowercase-hex author pubkeys the operator has
/// blocked or muted. Refreshed from `kachat_kaposts_denylist` by the flag task in main.rs.
/// When an author is on this list the processor skips storing ALL of their content (posts,
/// replies, quotes, votes, follows, blocks) — matching the KaChat app's "hidden = muted ||
/// blocked" behavior. What only takes back their own things (deletes, unquotes, unvotes,
/// unfollows, unblocks) still goes through (`retracts_only`). Empty = index everyone (public
/// default).
static KAPOSTS_DENYLIST: std::sync::RwLock<Vec<String>> = std::sync::RwLock::new(Vec::new());

/// Replace the KaPosts block/mute denylist (values must be lowercase hex pubkeys).
pub fn set_kaposts_denylist(list: Vec<String>) {
    if let Ok(mut guard) = KAPOSTS_DENYLIST.write() {
        *guard = list;
    }
}

/// Is this author pubkey (hex) blocked/muted, so its content must not be stored?
pub fn is_kaposts_denied(pubkey_hex: &str) -> bool {
    // By x-only key: `02x`, `03x` and the bare `x` are one author, and all three verify.
    let tail = |pk: &str| pk.get(pk.len().saturating_sub(64)..).unwrap_or(pk).to_ascii_lowercase();
    let xonly = tail(pubkey_hex);
    KAPOSTS_DENYLIST
        .read()
        .map(|g| g.iter().any(|p| tail(p) == xonly))
        .unwrap_or(false)
}

/// Immediately add a pubkey (hex) to the in-memory denylist (used when the operator's own
/// on-chain block is processed, so the target is skipped without waiting for the DB refresh).
pub fn add_kaposts_denied(pubkey_hex: &str) {
    let pk = pubkey_hex.to_ascii_lowercase();
    if let Ok(mut guard) = KAPOSTS_DENYLIST.write() {
        if !guard.iter().any(|p| *p == pk) {
            guard.push(pk);
        }
    }
}

/// Immediately remove a pubkey (hex) from the in-memory denylist (operator on-chain unblock).
pub fn remove_kaposts_denied(pubkey_hex: &str) {
    let pk = pubkey_hex.to_ascii_lowercase();
    if let Ok(mut guard) = KAPOSTS_DENYLIST.write() {
        guard.retain(|p| *p != pk);
    }
}

/// Address blocklist (`kachat_address_blocklist`, refreshed by the flag task in main.rs):
/// nothing sent from these addresses is stored. Addresses as canonical text for public chats and
/// game stamps, and as lowercase-hex x-only keys for KaPosts, whose senders are pubkeys.
static BLOCKED_ADDRESSES: std::sync::RwLock<Vec<String>> = std::sync::RwLock::new(Vec::new());
static BLOCKED_XONLY: std::sync::RwLock<Vec<String>> = std::sync::RwLock::new(Vec::new());

/// Replace the address blocklist: the addresses and their x-only keys.
pub fn set_address_blocklist(addresses: Vec<String>, xonly: Vec<String>) {
    if let Ok(mut guard) = BLOCKED_ADDRESSES.write() {
        *guard = addresses;
    }
    if let Ok(mut guard) = BLOCKED_XONLY.write() {
        *guard = xonly;
    }
}

/// Is this sender address (canonical text) blocked?
pub fn is_address_blocked(address: &str) -> bool {
    let address = address.trim().to_ascii_lowercase();
    BLOCKED_ADDRESSES
        .read()
        .map(|g| g.iter().any(|a| *a == address))
        .unwrap_or(false)
}

/// Is this KaPosts author (pubkey hex) a blocked address's key? Compared by x-coordinate, like
/// `is_kaposts_operator`.
pub fn is_pubkey_blocked(pubkey_hex: &str) -> bool {
    let pk = pubkey_hex.to_ascii_lowercase();
    // `get`, not a byte slice: a non-ASCII key would panic the worker.
    let xonly = pk.get(pk.len().saturating_sub(64)..).unwrap_or(pk.as_str());
    BLOCKED_XONLY
        .read()
        .map(|g| g.iter().any(|p| p == xonly))
        .unwrap_or(false)
}

/// Word filter (docs/WORD_FILTER.md): public-chat messages and KaPosts containing a listed word
/// are not stored. `feature_word_filter` switches it (default on); the list is
/// `kachat_word_filter`. Both are refreshed by the flag task in main.rs.
pub static FEATURE_WORD_FILTER: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(true);
static WORD_FILTER: std::sync::RwLock<Option<std::sync::Arc<crate::word_filter::WordFilter>>> =
    std::sync::RwLock::new(None);

/// Replace the word filter's list.
pub fn set_word_filter(entries: Vec<String>) {
    let filter = std::sync::Arc::new(crate::word_filter::WordFilter::new(entries));
    if let Ok(mut guard) = WORD_FILTER.write() {
        *guard = Some(filter);
    }
}

/// Whether the word filter is on and any of `texts` has a listed word.
fn word_filtered(texts: &[String]) -> bool {
    if !FEATURE_WORD_FILTER.load(std::sync::atomic::Ordering::Relaxed) {
        return false;
    }
    let filter = WORD_FILTER.read().ok().and_then(|g| g.clone());
    filter.is_some_and(|f| f.blocks(texts))
}

/// The text a KaPost shows: its message (a post, reply, quote or edit), a poll's question and
/// options, a profile broadcast's nickname and message. Votes, follows and the rest carry none.
fn action_texts(action: &KActionType) -> Vec<String> {
    use base64::{Engine as _, engine::general_purpose};
    let decode = |b64: &str| {
        general_purpose::STANDARD
            .decode(b64.trim())
            .ok()
            .map(|b| String::from_utf8_lossy(&b).into_owned())
    };
    let encoded: Vec<&str> = match action {
        KActionType::Broadcast(k) => vec![&k.base64_encoded_nickname, &k.base64_encoded_message],
        KActionType::Post(k) => vec![&k.base64_encoded_message],
        KActionType::Reply(k) => vec![&k.base64_encoded_message],
        KActionType::Quote(k) => vec![&k.base64_encoded_message],
        KActionType::Edit(k) => vec![&k.base64_encoded_message],
        KActionType::Poll(k) => std::iter::once(k.base64_encoded_question.as_str())
            .chain(k.options_b64_csv.split(','))
            .collect(),
        _ => Vec::new(),
    };
    encoded.into_iter().filter_map(decode).collect()
}

/// KaPosts "operator" identities as lowercase-hex **x-only** pubkeys (32 bytes / 64 hex) — the
/// x-coordinate of THIS indexer owner's key, decoded from the kaspa address they entered in the
/// dashboard. When an author whose pubkey shares this x-coordinate publishes an on-chain
/// `k:1:block` / `k:1:unblock`, the indexer mirrors it into the personal-mode denylist (block →
/// deny + purge, unblock → allow again). Refreshed from `k_vars['kaposts_operator_addresses']`
/// (decoded by main.rs). Empty = feature dormant.
static KAPOSTS_OPERATORS: std::sync::RwLock<Vec<String>> = std::sync::RwLock::new(Vec::new());

/// Replace the operator x-only set (values must be lowercase 64-hex x-coordinates).
pub fn set_kaposts_operators(list: Vec<String>) {
    if let Ok(mut guard) = KAPOSTS_OPERATORS.write() {
        *guard = list;
    }
}

/// Is this author pubkey (hex) one of the configured operators? Compared by x-coordinate: a
/// compressed pubkey is `02/03 || x` and the address encodes the x-only key, so both reduce to
/// the trailing 64 hex chars.
pub fn is_kaposts_operator(pubkey_hex: &str) -> bool {
    let pk = pubkey_hex.to_ascii_lowercase();
    // `get`, not a byte slice: a non-ASCII key would panic the worker.
    let xonly = pk.get(pk.len().saturating_sub(64)..).unwrap_or(pk.as_str());
    KAPOSTS_OPERATORS
        .read()
        .map(|g| g.iter().any(|p| p == xonly))
        .unwrap_or(false)
}

/// Max characters of a TEXT/reply broadcast stored (safety cap). Aligned with the KaPosts limit.
pub const MAX_BROADCAST_CONTENT_CHARS: usize = 25_000;

/// Higher cap for AUDIO broadcasts, whose content is a base64 voice envelope
/// (`{"type":"file",…,"content":"data:audio/…;base64,…"}`) that legitimately runs large. The
/// on-chain transaction size is the real bound; this is just a generous safety ceiling.
pub const MAX_BROADCAST_AUDIO_CHARS: usize = 1_000_000;

/// Whether a room message is a voice note, the only kind that gets [`MAX_BROADCAST_AUDIO_CHARS`]:
/// a JSON message whose `content` is an audio data URL (`data:audio/…;base64,` and base64 only),
/// carrying no more than a text message's worth of anything else. `data:audio` elsewhere (in a
/// reply's text, in plain text) is text and gets the text cap.
pub fn is_audio_message(content: &str) -> bool {
    fn chars(value: &serde_json::Value) -> usize {
        match value {
            serde_json::Value::String(s) => s.chars().count(),
            serde_json::Value::Array(items) => items.iter().map(chars).sum(),
            serde_json::Value::Object(map) => map.iter().map(|(k, v)| k.chars().count() + chars(v)).sum(),
            _ => 0,
        }
    }
    let Ok(serde_json::Value::Object(map)) = serde_json::from_str::<serde_json::Value>(content.trim()) else {
        return false;
    };
    let Some(serde_json::Value::String(data)) = map.get("content") else {
        return false;
    };
    // An audio data URL whose body is base64 and nothing else: any other text gets the text cap.
    if !data.get(..11).is_some_and(|head| head.eq_ignore_ascii_case("data:audio/"))
        || !crate::word_filter::is_media_data_url(data)
    {
        return false;
    }
    let other: usize = map
        .iter()
        .filter(|(key, _)| key.as_str() != "content")
        .map(|(key, value)| key.chars().count() + chars(value))
        .sum();
    other <= MAX_BROADCAST_CONTENT_CHARS
}

/// Longest room reaction `emoji` stored, in characters. A reaction is one emoji (the apps send
/// `{"type":"reaction","targetTxId":…,"emoji":"👍","action":"add"}`); the longest single emoji, a
/// tagged flag or a family, is under a dozen characters.
pub const MAX_REACTION_EMOJI_CHARS: usize = 64;

/// Whether a room reaction's `emoji` is a short text ([`MAX_REACTION_EMOJI_CHARS`]): a long one is
/// a message riding on a reaction. Its words go through the word filter (`room_texts`). True for
/// anything that is not a reaction, and for a reaction without one.
pub fn reaction_emoji_ok(content: &str) -> bool {
    let Ok(serde_json::Value::Object(map)) = serde_json::from_str::<serde_json::Value>(content.trim()) else {
        return true;
    };
    if map.get("type").and_then(|t| t.as_str()) != Some("reaction") {
        return true;
    }
    match map.get("emoji") {
        None => true,
        Some(serde_json::Value::String(emoji)) => emoji.chars().count() <= MAX_REACTION_EMOJI_CHARS,
        Some(_) => false,
    }
}

/// Max characters allowed in a KaChat message body (after the marker). Matches X Premium's
/// long-post ceiling. Media is blocked by the data-URI/base64 signature checks below (not by
/// this length), so long-form text is fine while embedded blobs are still rejected.
pub const MAX_KACHAT_MESSAGE_CHARS: usize = 25_000;

/// "Text-as-image" art gate. Posts built out of box-drawing / block / braille / mosaic glyphs render
/// arbitrary pictures (including offensive imagery) as plain text, bypassing the data-URI/base64
/// media checks because on-chain it is "just characters". We reject a body when it is *predominantly*
/// such glyphs: at least `MIN_ART_GLYPHS` of them AND at least `ART_GLYPH_PERCENT`% of the
/// non-whitespace characters. Normal prose — including CJK, Arabic, Hebrew, emoji — contains none of
/// these ranges, so the count+ratio gate has negligible false-positive risk (a stray bullet or box
/// char in real text stays well under both thresholds).
const MIN_ART_GLYPHS: usize = 30;
const ART_GLYPH_PERCENT: usize = 30;

/// The start of a JPEG, PNG or GIF file in base64. Postgres reads it (`~`) to pick the stored
/// room messages the picture cleanup hands to [`carries_image`].
pub const IMAGE_MARKER_PATTERN: &str = "(/9j/|iVBORw0KGgo|R0lGOD[dl]h)";

/// What the room gates read: the content as sent and, for a JSON message, every string in it
/// decoded, so a JSON escape (`\/`, `\u002e`) can't hide a picture or a link.
pub fn gate_texts(content: &str) -> Vec<String> {
    fn strings(value: &serde_json::Value, out: &mut Vec<String>) {
        match value {
            serde_json::Value::String(s) => out.push(s.clone()),
            serde_json::Value::Array(items) => items.iter().for_each(|v| strings(v, out)),
            serde_json::Value::Object(map) => map.values().for_each(|v| strings(v, out)),
            _ => {}
        }
    }
    let mut out = vec![content.to_string()];
    if let Ok(value) = serde_json::from_str::<serde_json::Value>(content.trim()) {
        strings(&value, &mut out);
    }
    out
}

/// Whether a room message carries a picture. Rooms are text: apps don't show these pictures, only
/// a wall of characters, so they are never stored (docs/ROOM_IMAGES.md). A picture is:
/// - a `data:image/` URL anywhere (a file message, or one pasted into a reply's text);
/// - a file message whose `mimeType` is `image/…`, whatever its `content` (a raw part);
/// - bare base64 picture data ([`base64_picture`]).
pub fn carries_image(content: &str) -> bool {
    fn image_mime(value: &serde_json::Value) -> bool {
        match value {
            serde_json::Value::Array(items) => items.iter().any(image_mime),
            serde_json::Value::Object(map) => map.iter().any(|(key, v)| {
                (key == "mimeType"
                    && v.as_str().is_some_and(|m| m.trim().get(..6).is_some_and(|h| h.eq_ignore_ascii_case("image/"))))
                    || image_mime(v)
            }),
            _ => false,
        }
    }
    let json = serde_json::from_str::<serde_json::Value>(content.trim()).ok();
    if json.as_ref().is_some_and(image_mime) {
        return true;
    }
    let texts = gate_texts(content);
    // A JSON message's base64 is read from its strings decoded, not from the text as sent,
    // where escapes (`\/`, `\n`) cut a voice note's run into pieces that no longer start
    // with its `;base64,`.
    let decoded = if json.is_some() { &texts[1..] } else { &texts[..] };
    texts.iter().any(|text| text.to_ascii_lowercase().contains("data:image/"))
        || decoded.iter().any(|text| base64_picture(text))
}

/// Bare base64 picture data: the start of a JPEG, PNG or GIF file ([`IMAGE_MARKER_PATTERN`])
/// followed by at least 100 more base64 characters, line breaks ignored (MIME wraps base64 at 76).
/// Anywhere in a base64 run, so a character or two put before it doesn't hide it, except in the
/// body of a `data:…;base64,` URL (a voice note): there only at the start, because inside a long
/// run the marker turns up by chance (`/9j/` in about 1 in 200 voice-note parts).
pub fn base64_picture(text: &str) -> bool {
    static RUN: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    static MARKER: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    let run = RUN.get_or_init(|| regex::Regex::new("[A-Za-z0-9+/]{104,}").expect("valid pattern"));
    let marker = MARKER.get_or_init(|| regex::Regex::new(IMAGE_MARKER_PATTERN).expect("valid pattern"));
    let text: String = text.chars().filter(|c| *c != '\r' && *c != '\n').collect();
    run.find_iter(&text).any(|m| {
        let body = m.as_str();
        let in_data_url = text.as_bytes()[m.start().saturating_sub(8)..m.start()].eq_ignore_ascii_case(b";base64,");
        marker.find_iter(body).any(|hit| {
            (hit.start() == 0 || !in_data_url) && body.len() - hit.end() >= 100
        })
    })
}

/// A link to a kasanova site (`cdn.kasanova.io/…`, `kasanova.app`, …), not the bare word. Read
/// case-insensitively; Postgres reads the same pattern (`~*`) in the processor's cleanup, so both
/// find the same posts.
pub const KASANOVA_LINK_PATTERN: &str = "(^|[^a-z0-9_-])kasanova\\.[a-z]{2,}([^a-z0-9_-]|$)";

/// Whether a post's or room message's text links to kasanova. Neither is stored
/// (docs/KASANOVA_LINKS.md).
pub fn has_kasanova_link(text: &str) -> bool {
    static LINK: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    LINK.get_or_init(|| {
        regex::RegexBuilder::new(KASANOVA_LINK_PATTERN).case_insensitive(true).build().expect("valid pattern")
    })
    .is_match(text)
}

/// What Kasanova's games put on the results they post. v1 tags them `#KasanovaGames` ("Chess ·
/// computer-medium · loss … #KasanovaGames v1 · <id>"); v2 drops the hash and signs them
/// "KasanovaGames v2 · <game id>" ("Link Dots · level-9 · complete … KasanovaGames v2 ·
/// a07a7265-e25a-404f-93d7-3d406830e142"). The tag anywhere, or that signature with its full
/// game id; a longer tag (`#KasanovaGamesFan`) is another tag, and the name alone in a sentence
/// is not a result. Read case-insensitively; Postgres reads the same pattern (`~*`) in the
/// processor's cleanup.
pub const KASANOVA_GAMES_TAG_PATTERN: &str = "#kasanovagames([^a-z0-9_]|$)|kasanovagames v[0-9]+[^a-z0-9]+[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}";

/// Whether a post is a Kasanova games result: the `#KasanovaGames` tag, or the v2 signature.
/// Such posts are not stored (docs/KASANOVA_LINKS.md).
pub fn has_kasanova_games_tag(text: &str) -> bool {
    static TAG: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    TAG.get_or_init(|| {
        regex::RegexBuilder::new(KASANOVA_GAMES_TAG_PATTERN).case_insensitive(true).build().expect("valid pattern")
    })
    .is_match(text)
}

/// Whether `c` is a "drawing" glyph used to build text-as-image art (see [`MIN_ART_GLYPHS`]).
fn is_image_art_glyph(c: char) -> bool {
    matches!(c as u32,
        0x2500..=0x257F   // Box Drawing        ─ │ ┌ ┐ └ ┘ ├ ┤ ┼ …
        | 0x2580..=0x259F // Block Elements     █ ▀ ▄ ▌ ▐ ░ ▒ ▓ …
        | 0x25A0..=0x25FF // Geometric Shapes   ■ □ ▲ ▼ ● ○ ◆ …
        | 0x2800..=0x28FF // Braille Patterns   ⠀..⣿  (dot-grid image art)
        | 0x1FB00..=0x1FBFF // Symbols for Legacy Computing (sextant/mosaic blocks)
    )
}

/// Whether `body` is predominantly text-as-image art: at least [`MIN_ART_GLYPHS`] drawing glyphs AND
/// at least [`ART_GLYPH_PERCENT`]% of its non-whitespace characters. Shared by the KaPosts content
/// gate ([`validate_kachat_message`]) and the broadcast path. Base64/JSON/plain text score ~0% and
/// pass; only actual glyph pictures trip it.
pub fn is_image_art(body: &str) -> bool {
    let mut art_glyphs = 0usize;
    let mut non_ws = 0usize;
    for c in body.chars() {
        if c.is_whitespace() {
            continue;
        }
        non_ws += 1;
        if is_image_art_glyph(c) {
            art_glyphs += 1;
        }
    }
    art_glyphs >= MIN_ART_GLYPHS && non_ws > 0 && art_glyphs * 100 / non_ws >= ART_GLYPH_PERCENT
}

/// Validate that a base64-encoded message is acceptable KaChat content and gate every content
/// insert (post / reply / quote / repost) on it. KaPosts is text-only; this enforces that
/// server-side regardless of which client produced the transaction. A message is accepted
/// only if it is:
///   - valid base64 of valid UTF-8,
///   - prefixed with the KaChat exclusivity marker (U+2060),
///   - within `MAX_KACHAT_MESSAGE_CHARS`,
///   - free of embedded media / data URIs (`data:image/…`, `;base64,`, etc.),
///   - free of control characters other than tab / newline / carriage-return,
///   - not "text-as-image" art (predominantly drawing/braille/block glyphs — see [`MIN_ART_GLYPHS`]).
/// Returns `Err(reason)` describing why a message was rejected. (A plain repost — body that is
/// exactly the marker — has an empty body and passes.)
/// Longest K-protocol profile nickname (characters, after base64 decoding) the processor stores.
pub const MAX_K_NICKNAME_CHARS: usize = 100;

/// kachat-audits IDX-005: a K `broadcast` (user profile) is stored only when every field SQL
/// later decodes is valid base64 and the nickname is UTF-8 within `MAX_K_NICKNAME_CHARS`.
/// The webserver's user search decodes nicknames in SQL, where one bad row failed the whole query.
pub fn validate_k_profile(
    base64_nickname: &str,
    base64_profile_image: Option<&str>,
    base64_message: &str,
) -> Result<(), &'static str> {
    use base64::{Engine as _, engine::general_purpose};
    let nickname = general_purpose::STANDARD
        .decode(base64_nickname)
        .map_err(|_| "nickname is not valid base64")?;
    let nickname = std::str::from_utf8(&nickname).map_err(|_| "nickname is not valid UTF-8")?;
    // IDX-022: stored decoded as `nickname_text`; Postgres text cannot hold NUL.
    if nickname.contains('\0') {
        return Err("nickname contains NUL");
    }
    if nickname.chars().count() > MAX_K_NICKNAME_CHARS {
        return Err("nickname exceeds max length");
    }
    if let Some(image) = base64_profile_image {
        general_purpose::STANDARD
            .decode(image)
            .map_err(|_| "profile image is not valid base64")?;
    }
    general_purpose::STANDARD
        .decode(base64_message)
        .map_err(|_| "message is not valid base64")?;
    Ok(())
}

/// kachat-audits IDX-022: the inserts store `convert_from(decode(msg))` as `message_text`, so
/// this check (strict base64, UTF-8, no NUL / control characters) is what keeps that safe.
pub fn validate_kachat_message(base64_encoded_message: &str) -> Result<(), &'static str> {
    use base64::{Engine as _, engine::general_purpose};
    let bytes = general_purpose::STANDARD
        .decode(base64_encoded_message)
        .map_err(|_| "invalid base64")?;
    let text = std::str::from_utf8(&bytes).map_err(|_| "not valid UTF-8")?;
    let body = text.strip_prefix(KACHAT_MARKER).ok_or("missing KaChat marker")?;

    if body.chars().count() > MAX_KACHAT_MESSAGE_CHARS {
        return Err("message exceeds max length");
    }

    // Embedded-media / data-URI / base64-blob signatures (ASCII, case-insensitive).
    let lower = body.to_ascii_lowercase();
    if lower.contains(";base64,")
        || lower.contains("data:image/")
        || lower.contains("data:video/")
        || lower.contains("data:audio/")
        || lower.contains("data:application/")
        || lower.contains("data:text/html")
    {
        return Err("embedded media / data URI not allowed");
    }

    // Reject control characters except the common text whitespace.
    if body
        .chars()
        .any(|c| c.is_control() && c != '\n' && c != '\r' && c != '\t')
    {
        return Err("contains control characters");
    }

    // Reject "text-as-image" art (predominantly drawing/braille/block/mosaic glyphs).
    if is_image_art(body) {
        return Err("image-like art (drawing glyphs) not allowed");
    }

    Ok(())
}

/// A vote, edit, poll vote or tip whose target (the content id it names) is not indexed (yet).
/// Returned as the error of `process_k_transaction`, so the worker parks the transaction until
/// the target comes (tx_retry.rs) instead of dropping it: workers run in parallel and a reindex
/// queues a post and its likes microseconds apart. Nothing has been written when it is returned.
#[derive(Debug)]
pub struct TargetMissing(pub Vec<u8>);

impl std::fmt::Display for TargetMissing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "its target {} is not indexed (yet)", hex::encode(&self.0))
    }
}

impl std::error::Error for TargetMissing {}

/// At most this many people are mentioned per post, reply, edit or poll: each mention is a
/// notification row, a name lookup and a push, and a payload can carry about 1,200 of them. The
/// signature still covers the list as sent; only the first `MAX_MENTIONS` distinct keys are
/// used. No app offers more.
pub const MAX_MENTIONS: usize = 20;

/// The mentions used from a verified list: well-formed keys (64 or 66 hex) only, one per x-only
/// key (`02+x` and `03+x` are one person), in order, at most `MAX_MENTIONS`. A malformed entry
/// used to fail the whole post on its hex decode; it is now just not a mention.
pub fn cap_mentions(mentioned: &[String]) -> Vec<String> {
    let mut seen = std::collections::HashSet::new();
    mentioned
        .iter()
        .filter(|pk| matches!(pk.len(), 64 | 66) && pk.bytes().all(|b| b.is_ascii_hexdigit()))
        .filter(|pk| seen.insert(xonly_hex(pk)))
        .take(MAX_MENTIONS)
        .cloned()
        .collect()
}

/// The K-network (`k:1:`) actions whose signed text KaChat verifies the same way: a follow, a
/// block, a profile, a vote or a quote signed on K verifies under `kchat:1:` too.
const K_REPLAYABLE_ACTIONS: [&str; 5] = ["broadcast", "follow", "block", "vote", "quote"];

/// A K-network action's signature KaChat would also verify (`k:1:<action>:<pubkey>:<sig>:…`,
/// action in `K_REPLAYABLE_ACTIONS`, sig 128 hex), as bytes. The same rule as the SQL
/// `kachat_k_sig` the notify trigger uses (database.rs); the reindex walk uses this one.
pub fn k_network_signature(payload: &[u8]) -> Option<Vec<u8>> {
    if !payload.starts_with(b"k:1:") {
        return None;
    }
    let head = String::from_utf8_lossy(&payload[..payload.len().min(400)]);
    let mut parts = head.split(':');
    let action = parts.nth(2)?;
    let sig = parts.nth(1)?;
    if !K_REPLAYABLE_ACTIONS.contains(&action) || sig.len() != 128 {
        return None;
    }
    hex::decode(sig).ok()
}

/// A `kchat:1:` action whose signature a K-network transaction carried this long BEFORE it is a
/// copy of that K action, and refused (`begin_claimed`). Not a smaller gap: someone who copies a
/// fresh KaChat action into a `k:1:` transaction gets it into a block at about the same time as
/// the original, and must not get the original refused that way.
pub const K_REPLAY_MIN_AGE_MS: i64 = 10 * 60_000;

/// Whether a `kchat:1:` action at `block_time` replays a K-network action seen at `k_block_time`.
pub fn is_k_replay(k_block_time: i64, block_time: i64) -> bool {
    block_time - k_block_time >= K_REPLAY_MIN_AGE_MS
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub enum KActionType {
    Broadcast(KBroadcast),
    Post(KPost),
    Reply(KReply),
    Vote(KVote),
    Block(KBlock),
    Quote(KQuote),
    Follow(KFollow),
    /// Removal counter-action: withdraws the sender's prior quote/repost of a content id
    /// (fork addition; mirrors follow/unfollow). Payload: unquote:pubkey:sig:content_id
    Unquote(KUnquote),
    /// Author edit of their own post/reply/quote within the 2h window (fork addition, §5.7).
    /// Payload: edit:pubkey:sig:post_id:b64_message:mentions_json
    Edit(KEdit),
    /// Author delete of their own post/reply/quote, any time (fork addition, §5.8).
    /// Payload: delete:pubkey:sig:post_id
    Delete(KDelete),
    /// A poll — a post carrying 2–4 options and a close time (fork addition, §5.9).
    /// Payload: poll:pubkey:sig:b64_question:options_b64_csv:closes_at_ms:mentions_json
    Poll(KPoll),
    /// A vote in a poll (fork addition, §5.9). Payload: pollvote:pubkey:sig:poll_id:option_index
    PollVote(KPollVote),
    /// A tip: a payment to a post's author that names the post (fork addition, §5.11).
    /// Payload: tip:pubkey:sig:post_id:author_pubkey:sealed_hex
    Tip(crate::tips::KTip),
    Unknown(String),
}

/// `kchat:1:` kinds other KaChat services index (docs/KACHAT_APPS.md): chats, handshakes,
/// payments, group messages and controls and the self-stash (the chat indexer), address
/// profiles (the profiles follower) and `.kachat` names (the names stack). Every chat
/// transaction reaches the processor too; these are skipped without a warning.
const OTHER_SERVICES_ACTIONS: &[&str] = &[
    "comm", "dm", "handshake", "pay", "payment", "gcomm", "gctl", "self_stash", "profile", "name",
    "offer", "prices",
];

/// The author pubkey (hex) of a parsed K action, used by the personal-mode block/mute gate.
/// `Unknown` actions carry no identity and are never gated here.
fn action_sender_pubkey(action: &KActionType) -> Option<&str> {
    match action {
        KActionType::Broadcast(k) => Some(&k.sender_pubkey),
        KActionType::Post(k) => Some(&k.sender_pubkey),
        KActionType::Reply(k) => Some(&k.sender_pubkey),
        KActionType::Vote(k) => Some(&k.sender_pubkey),
        KActionType::Block(k) => Some(&k.sender_pubkey),
        KActionType::Quote(k) => Some(&k.sender_pubkey),
        KActionType::Follow(k) => Some(&k.sender_pubkey),
        KActionType::Unquote(k) => Some(&k.sender_pubkey),
        KActionType::Edit(k) => Some(&k.sender_pubkey),
        KActionType::Delete(k) => Some(&k.sender_pubkey),
        KActionType::Poll(k) => Some(&k.sender_pubkey),
        KActionType::PollVote(k) => Some(&k.sender_pubkey),
        KActionType::Tip(k) => Some(&k.sender_pubkey),
        KActionType::Unknown(_) => None,
    }
}

/// Whether a KaPosts action only takes back something its own sender did: a delete, an unquote,
/// an unvote, an unfollow or an unblock. These go through for a muted, blocked or timed-out
/// author ("blocks and deletes stay", ADDRESS_TIMEOUTS.md) and are never tombstoned: dropping
/// one would keep the author's post, quote, vote, follow or block up for good. Everything else
/// adds content or reaches someone else (posts, replies, quotes, polls, edits, votes, poll votes,
/// follows, blocks, tips, profile broadcasts) and stays gated.
fn retracts_only(action: &KActionType) -> bool {
    match action {
        KActionType::Delete(_) | KActionType::Unquote(_) => true,
        KActionType::Vote(k) => k.vote == "unvote",
        KActionType::Follow(k) => k.following_action == "unfollow",
        KActionType::Block(k) => k.blocking_action == "unblock",
        _ => false,
    }
}

/// [`retracts_only`] read from a raw payload (or its first bytes): a KaPosts retraction, or a room
/// sender delete (`{"type":"delete","targetTxId":…}`, ROOM_MESSAGE_DELETES.md). The restart
/// catch-up and a reindex skip tombstoned transactions except these, so a retraction tombstoned
/// by an earlier build is applied again.
pub fn payload_retracts_only(payload: &[u8]) -> bool {
    let text = String::from_utf8_lossy(payload);
    if let Some(rest) = text.strip_prefix("kchat:1:bcast:").or_else(|| text.strip_prefix("ciph_msg:1:bcast:")) {
        return rest.split_once(':').is_some_and(|(_, content)| is_room_delete(content));
    }
    let Some(rest) = text.strip_prefix("kchat:1:") else {
        return false;
    };
    let parts: Vec<&str> = rest.split(':').collect();
    match parts[0] {
        "delete" | "unquote" => true,
        "vote" => parts.get(4) == Some(&"unvote"),
        "follow" => parts.get(3) == Some(&"unfollow"),
        "block" => parts.get(3) == Some(&"unblock"),
        _ => false,
    }
}

/// A room delete as stored for a blocked, timed-out or tombstoned sender: only what the delete
/// needs (ROOM_MESSAGE_DELETES.md), none of the other fields it carried. `target_hex` is a 64-hex
/// id (`room_envelope_target`).
fn room_delete_envelope(target_hex: &str) -> String {
    format!(r#"{{"type":"delete","targetTxId":"{target_hex}"}}"#)
}

/// A room message that is its sender's delete of an earlier message.
fn is_room_delete(content: &str) -> bool {
    matches!(crate::push_notify::room_envelope_target(content), Some((kind, _)) if kind == "delete")
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct KBroadcast {
    pub sender_pubkey: String,
    pub sender_signature: String,
    #[serde(default)]
    pub base64_encoded_nickname: String,
    pub base64_encoded_profile_image: Option<String>,
    pub base64_encoded_message: String,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct KPost {
    pub sender_pubkey: String,
    pub sender_signature: String,
    pub base64_encoded_message: String,
    pub mentioned_pubkeys: Vec<String>,
    /// Whether the payload arrived under the canonical `kchat:1:` prefix (vs legacy `k:1:`).
    /// @mention notifications are a KaChat-network feature — only kchat posts emit mention rows.
    #[serde(default)]
    pub is_kchat: bool,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct KReply {
    pub sender_pubkey: String,
    pub sender_signature: String,
    pub post_id: String,
    pub base64_encoded_message: String,
    pub mentioned_pubkeys: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct KVote {
    pub sender_pubkey: String,
    pub sender_signature: String,
    pub post_id: String,
    pub vote: String, // "upvote" or "downvote"
    pub mentioned_pubkey: String,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct KBlock {
    pub sender_pubkey: String,
    pub sender_signature: String,
    pub blocking_action: String, // "block" or "unblock"
    pub blocked_user_pubkey: String,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct KQuote {
    pub sender_pubkey: String,
    pub sender_signature: String,
    pub content_id: String,
    pub base64_encoded_message: String,
    pub mentioned_pubkey: String,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct KFollow {
    pub sender_pubkey: String,
    pub sender_signature: String,
    pub following_action: String, // "follow" or "unfollow"
    pub followed_user_pubkey: String,
}

/// Removal counter-action for a quote/repost (fork addition). The sender withdraws their
/// prior quote or repost of `content_id`; on receipt the processor deletes the matching
/// k_contents row(s) and quotesCount (computed live) drops automatically.
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct KUnquote {
    pub sender_pubkey: String,
    pub sender_signature: String,
    pub content_id: String,
}

/// Author edit of an existing post/reply/quote (fork addition, §5.7). The signature is over
/// `edit:<post_id>:<b64_message>:<mentions_json>` (note the literal `edit:` prefix inside the
/// signed string — it prevents a reply to your own post being replayed as an edit of it).
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct KEdit {
    pub sender_pubkey: String,
    pub sender_signature: String,
    pub post_id: String,
    pub base64_encoded_message: String,
    pub mentioned_pubkeys: Vec<String>,
    /// Whether the payload arrived under the canonical `kchat:1:` prefix (vs legacy `k:1:`).
    #[serde(default)]
    pub is_kchat: bool,
}

/// Author delete of an existing post/reply/quote (fork addition, §5.8). The signature is over
/// `delete:<post_id>` (literal `delete:` prefix, mirroring the edit action, so a bare-content-id
/// signature from another action can't be replayed as a delete).
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct KDelete {
    pub sender_pubkey: String,
    pub sender_signature: String,
    pub post_id: String,
}

/// A poll (fork addition, §5.9). The poll IS a post: `base64_encoded_question` is stored as the
/// post's content (content_type `poll`), so an older client with no poll support shows it as a
/// plain post. `options_b64_csv` is 2–4 options, each base64 of its UTF-8 text, joined with `,`
/// (base64 has no `,`/`:`, so the payload still splits cleanly). Signature is over
/// `poll:<b64_question>:<options_b64_csv>:<closes_at_ms>:<mentions_json>`.
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct KPoll {
    pub sender_pubkey: String,
    pub sender_signature: String,
    pub base64_encoded_question: String,
    pub options_b64_csv: String,
    pub closes_at_ms: i64,
    pub mentioned_pubkeys: Vec<String>,
    /// Whether the payload arrived under the canonical `kchat:1:` prefix (vs legacy `k:1:`).
    #[serde(default)]
    pub is_kchat: bool,
}

/// A vote in a poll (fork addition, §5.9). Signature is over
/// `pollvote:<poll_id>:<option_index>`. One current vote per pubkey — a later vote (by chain time)
/// replaces the earlier one.
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct KPollVote {
    pub sender_pubkey: String,
    pub sender_signature: String,
    pub poll_id: String,
    pub option_index: i32,
}

// Database record structures for PostgreSQL
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct KPostRecord {
    pub transaction_id: String,
    pub block_time: i64,
    pub sender_pubkey: String,
    pub sender_signature: String,
    pub base64_encoded_message: String,
    pub mentioned_pubkeys: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct KReplyRecord {
    pub transaction_id: String,
    pub block_time: i64,
    pub sender_pubkey: String,
    pub sender_signature: String,
    pub post_id: String,
    pub base64_encoded_message: String,
    pub mentioned_pubkeys: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct KBroadcastRecord {
    pub transaction_id: String,
    pub block_time: i64,
    pub sender_pubkey: String,
    pub sender_signature: String,
    pub base64_encoded_nickname: String,
    pub base64_encoded_profile_image: Option<String>,
    pub base64_encoded_message: String,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct KVoteRecord {
    pub transaction_id: String,
    pub block_time: i64,
    pub sender_pubkey: String,
    pub sender_signature: String,
    pub post_id: String,
    pub vote: String,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct KBlockRecord {
    pub transaction_id: String,
    pub block_time: i64,
    pub sender_pubkey: String,
    pub sender_signature: String,
    pub blocking_action: String,
    pub blocked_user_pubkey: String,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct KFollowRecord {
    pub transaction_id: String,
    pub block_time: i64,
    pub sender_pubkey: String,
    pub sender_signature: String,
    pub following_action: String,
    pub followed_user_pubkey: String,
}

pub struct KProtocolProcessor {
    db_pool: DbPool,
}

/// How `process_broadcast` was reached (kachat-audits IDX-020).
#[derive(Clone, Copy)]
enum BcastMode<'a> {
    /// From the transaction notification: one lookup, then an unresolved one goes to the pending
    /// queue (`bcast_pending.rs`), so a worker never waits on the node.
    Live,
    /// From the pending queue, with the block hash it stored: one lookup per call.
    Retry(&'a [u8]),
}

/// Result of a pending-queue retry.
pub enum BcastOutcome {
    /// Saved, already stored, or rejected for good (forged, off-channel, too long, ...).
    Done,
    /// The sender could still not be resolved; try again later.
    StillUnknown,
}

impl KProtocolProcessor {
    pub fn new(db_pool: DbPool) -> Self {
        Self { db_pool }
    }

    /// Verify a Kaspa message signature using the proper kaspa-wallet-core verification
    /// This uses Kaspa's PersonalMessageSigningHash and Schnorr signature verification
    fn verify_kaspa_signature(&self, message: &str, signature: &str, public_key_hex: &str) -> bool {
        // Create PersonalMessage from the message string
        let personal_message = PersonalMessage(message);

        // Parse signature from hex (64 bytes for Schnorr signature)
        let signature_bytes = match hex::decode(signature) {
            Ok(bytes) => {
                if bytes.len() != 64 {
                    error!(
                        "Invalid signature length: expected 64 bytes, got {}",
                        bytes.len()
                    );
                    return false;
                }
                bytes
            }
            Err(err) => {
                error!("Failed to decode signature hex '{}': {}", signature, err);
                return false;
            }
        };

        // Parse public key from hex
        let public_key_bytes = match hex::decode(public_key_hex) {
            Ok(bytes) => {
                if bytes.len() == 33 && matches!(bytes[0], 0x02 | 0x03) {
                    // Remove the compression prefix byte for x-only key (Schnorr uses x-only keys).
                    // Only 02/03: any other first byte would give one key 256 more identities.
                    bytes[1..].to_vec()
                } else if bytes.len() == 32 {
                    // Already x-only format
                    bytes
                } else {
                    error!(
                        "Invalid public key length: expected 32 or 33 bytes, got {}",
                        bytes.len()
                    );
                    return false;
                }
            }
            Err(err) => {
                error!(
                    "Failed to decode public key hex '{}': {}",
                    public_key_hex, err
                );
                return false;
            }
        };

        // Create XOnlyPublicKey for verification
        let public_key = match XOnlyPublicKey::from_slice(&public_key_bytes) {
            Ok(key) => key,
            Err(err) => {
                error!("Failed to create XOnlyPublicKey: {}", err);
                return false;
            }
        };

        // Verify the message signature using Kaspa's verify_message function
        match verify_message(&personal_message, &signature_bytes, &public_key) {
            Ok(()) => {
                //info!("Kaspa message signature verification successful");
                true
            }
            Err(err) => {
                error!("Kaspa message signature verification failed: {}", err);
                false
            }
        }
    }

    /// Parse K protocol payload and extract action type
    pub fn parse_k_protocol_payload(&self, payload: &str) -> Result<KActionType> {
        // Only the canonical KaChat prefix `kchat:1:` is indexed. The legacy `k:1:` prefix belongs
        // to the separate K-social network — it is NOT KaChat, so parsing it would pollute KaChat
        // stats (post/vote/follow counts). KaChat posts have always been `kchat:1:`; pre-rebrand
        // KaChat chat/broadcasts use `ciph_msg:1:bcast:`, handled by the broadcast path.
        let is_kchat = payload.starts_with("kchat:1:");
        let k_payload = if let Some(rest) = payload.strip_prefix("kchat:1:") {
            rest
        } else {
            return Err(anyhow::anyhow!(
                "Not a canonical KaChat (kchat:1:) payload — foreign/legacy prefix, not indexed"
            ));
        };

        // Split by colons to get the components
        let parts: Vec<&str> = k_payload.split(':').collect();

        if parts.is_empty() {
            return Err(anyhow::anyhow!(
                "Empty K protocol payload after removing prefix"
            ));
        }

        let action = parts[0];

        match action {
            "broadcast" => {
                // Expected format: broadcast:sender_pubkey:sender_signature:base64_encoded_nickname:base64_encoded_profile_image:base64_encoded_message
                if parts.len() < 6 {
                    return Err(anyhow::anyhow!(
                        "Invalid broadcast format: expected 6 parts, got {}",
                        parts.len()
                    ));
                }

                let sender_pubkey = parts[1].to_string();
                let sender_signature = parts[2].to_string();
                let base64_encoded_nickname = parts[3].to_string();
                let base64_encoded_profile_image = if parts[4].is_empty() {
                    None
                } else {
                    Some(parts[4].to_string())
                };
                let base64_encoded_message = parts[5].to_string();

                Ok(KActionType::Broadcast(KBroadcast {
                    sender_pubkey,
                    sender_signature,
                    base64_encoded_nickname,
                    base64_encoded_profile_image,
                    base64_encoded_message,
                }))
            }
            "post" => {
                // Expected format: post:sender_pubkey:sender_signature:base64_message:mentioned_pubkeys_json
                if parts.len() < 4 {
                    return Err(anyhow::anyhow!(
                        "Invalid post format: expected at least 4 parts, got {}",
                        parts.len()
                    ));
                }

                let sender_pubkey = parts[1].to_string();
                let sender_signature = parts[2].to_string();
                let base64_encoded_message = parts[3].to_string();

                // Parse mentioned_pubkeys from JSON if present
                let mentioned_pubkeys: Vec<String> = if parts.len() > 4 {
                    let mentioned_pubkeys_json = parts[4];
                    match serde_json::from_str::<Vec<String>>(mentioned_pubkeys_json) {
                        Ok(pubkeys) => pubkeys,
                        Err(err) => {
                            error!(
                                "Failed to parse mentioned_pubkeys JSON '{}': {}",
                                mentioned_pubkeys_json, err
                            );
                            Vec::new() // Default to empty array on parse error
                        }
                    }
                } else {
                    Vec::new() // No mentioned_pubkeys field
                };

                Ok(KActionType::Post(KPost {
                    sender_pubkey,
                    sender_signature,
                    base64_encoded_message,
                    mentioned_pubkeys,
                    is_kchat,
                }))
            }
            "reply" => {
                // Expected format: reply:sender_pubkey:sender_signature:post_id:base64_message:mentioned_pubkeys_json
                if parts.len() < 5 {
                    return Err(anyhow::anyhow!(
                        "Invalid reply format: expected at least 5 parts, got {}",
                        parts.len()
                    ));
                }

                let sender_pubkey = parts[1].to_string();
                let sender_signature = parts[2].to_string();
                let post_id = parts[3].to_string();
                let base64_encoded_message = parts[4].to_string();

                // Parse mentioned_pubkeys from JSON if present
                let mentioned_pubkeys: Vec<String> = if parts.len() > 5 {
                    let mentioned_pubkeys_json = parts[5];
                    match serde_json::from_str::<Vec<String>>(mentioned_pubkeys_json) {
                        Ok(pubkeys) => pubkeys,
                        Err(err) => {
                            error!(
                                "Failed to parse mentioned_pubkeys JSON '{}': {}",
                                mentioned_pubkeys_json, err
                            );
                            Vec::new() // Default to empty array on parse error
                        }
                    }
                } else {
                    Vec::new() // No mentioned_pubkeys field
                };

                Ok(KActionType::Reply(KReply {
                    sender_pubkey,
                    sender_signature,
                    post_id,
                    base64_encoded_message,
                    mentioned_pubkeys,
                }))
            }
            "vote" => {
                // Expected format: vote:sender_pubkey:sender_signature:post_id:vote:mentioned_pubkey
                if parts.len() < 6 {
                    return Err(anyhow::anyhow!(
                        "Invalid vote format: expected 6 parts, got {}",
                        parts.len()
                    ));
                }

                let sender_pubkey = parts[1].to_string();
                let sender_signature = parts[2].to_string();
                let post_id = parts[3].to_string();
                let vote = parts[4].to_string();
                let mentioned_pubkey = parts[5].to_string();

                // Validate vote value. 'unvote' (fork addition) is a removal counter-action:
                // it withdraws the sender's prior upvote/downvote on this post.
                if vote != "upvote" && vote != "downvote" && vote != "unvote" {
                    return Err(anyhow::anyhow!(
                        "Invalid vote value: expected 'upvote', 'downvote' or 'unvote', got '{}'",
                        vote
                    ));
                }

                Ok(KActionType::Vote(KVote {
                    sender_pubkey,
                    sender_signature,
                    post_id,
                    vote,
                    mentioned_pubkey,
                }))
            }
            "block" => {
                // Expected format: block:sender_pubkey:sender_signature:blocking_action:blocked_user_pubkey
                if parts.len() < 5 {
                    return Err(anyhow::anyhow!(
                        "Invalid block format: expected 5 parts, got {}",
                        parts.len()
                    ));
                }

                let sender_pubkey = parts[1].to_string();
                let sender_signature = parts[2].to_string();
                let blocking_action = parts[3].to_string();
                let blocked_user_pubkey = parts[4].to_string();

                // Validate blocking_action value
                if blocking_action != "block" && blocking_action != "unblock" {
                    return Err(anyhow::anyhow!(
                        "Invalid blocking_action value: expected 'block' or 'unblock', got '{}'",
                        blocking_action
                    ));
                }

                Ok(KActionType::Block(KBlock {
                    sender_pubkey,
                    sender_signature,
                    blocking_action,
                    blocked_user_pubkey,
                }))
            }
            "quote" => {
                // Expected format: quote:sender_pubkey:sender_signature:content_id:base64_encoded_message:mentioned_pubkey
                if parts.len() < 6 {
                    return Err(anyhow::anyhow!(
                        "Invalid quote format: expected 6 parts, got {}",
                        parts.len()
                    ));
                }

                let sender_pubkey = parts[1].to_string();
                let sender_signature = parts[2].to_string();
                let content_id = parts[3].to_string();
                let base64_encoded_message = parts[4].to_string();
                let mentioned_pubkey = parts[5].to_string();

                Ok(KActionType::Quote(KQuote {
                    sender_pubkey,
                    sender_signature,
                    content_id,
                    base64_encoded_message,
                    mentioned_pubkey,
                }))
            }
            "follow" => {
                // Expected format: follow:sender_pubkey:sender_signature:following_action:followed_user_pubkey
                if parts.len() < 5 {
                    return Err(anyhow::anyhow!(
                        "Invalid follow format: expected 5 parts, got {}",
                        parts.len()
                    ));
                }

                let sender_pubkey = parts[1].to_string();
                let sender_signature = parts[2].to_string();
                let following_action = parts[3].to_string();
                let followed_user_pubkey = parts[4].to_string();

                // Validate following_action value
                if following_action != "follow" && following_action != "unfollow" {
                    return Err(anyhow::anyhow!(
                        "Invalid following_action value: expected 'follow' or 'unfollow', got '{}'",
                        following_action
                    ));
                }

                Ok(KActionType::Follow(KFollow {
                    sender_pubkey,
                    sender_signature,
                    following_action,
                    followed_user_pubkey,
                }))
            }
            "unquote" => {
                // Expected format: unquote:sender_pubkey:sender_signature:content_id
                // (fork addition) Removal counter-action for a prior quote/repost.
                if parts.len() < 4 {
                    return Err(anyhow::anyhow!(
                        "Invalid unquote format: expected 4 parts, got {}",
                        parts.len()
                    ));
                }

                Ok(KActionType::Unquote(KUnquote {
                    sender_pubkey: parts[1].to_string(),
                    sender_signature: parts[2].to_string(),
                    content_id: parts[3].to_string(),
                }))
            }
            "edit" => {
                // Expected format: edit:sender_pubkey:sender_signature:post_id:base64_message:mentioned_pubkeys_json
                if parts.len() < 5 {
                    return Err(anyhow::anyhow!(
                        "Invalid edit format: expected at least 5 parts, got {}",
                        parts.len()
                    ));
                }

                let sender_pubkey = parts[1].to_string();
                let sender_signature = parts[2].to_string();
                let post_id = parts[3].to_string();
                let base64_encoded_message = parts[4].to_string();

                let mentioned_pubkeys: Vec<String> = if parts.len() > 5 {
                    let mentioned_pubkeys_json = parts[5];
                    match serde_json::from_str::<Vec<String>>(mentioned_pubkeys_json) {
                        Ok(pubkeys) => pubkeys,
                        Err(err) => {
                            error!(
                                "Failed to parse edit mentioned_pubkeys JSON '{}': {}",
                                mentioned_pubkeys_json, err
                            );
                            Vec::new()
                        }
                    }
                } else {
                    Vec::new()
                };

                Ok(KActionType::Edit(KEdit {
                    sender_pubkey,
                    sender_signature,
                    post_id,
                    base64_encoded_message,
                    mentioned_pubkeys,
                    is_kchat,
                }))
            }
            "delete" => {
                // Expected format: delete:sender_pubkey:sender_signature:post_id
                if parts.len() < 4 {
                    return Err(anyhow::anyhow!(
                        "Invalid delete format: expected 4 parts, got {}",
                        parts.len()
                    ));
                }

                Ok(KActionType::Delete(KDelete {
                    sender_pubkey: parts[1].to_string(),
                    sender_signature: parts[2].to_string(),
                    post_id: parts[3].to_string(),
                }))
            }
            "poll" => {
                // Expected: poll:pubkey:sig:b64_question:options_b64_csv:closes_at_ms:mentions_json
                if parts.len() < 6 {
                    return Err(anyhow::anyhow!(
                        "Invalid poll format: expected at least 6 parts, got {}",
                        parts.len()
                    ));
                }
                let closes_at_ms: i64 = parts[5].parse().map_err(|_| {
                    anyhow::anyhow!("Invalid poll closes_at_ms '{}'", parts[5])
                })?;
                let mentioned_pubkeys: Vec<String> = if parts.len() > 6 {
                    serde_json::from_str::<Vec<String>>(parts[6]).unwrap_or_default()
                } else {
                    Vec::new()
                };
                Ok(KActionType::Poll(KPoll {
                    sender_pubkey: parts[1].to_string(),
                    sender_signature: parts[2].to_string(),
                    base64_encoded_question: parts[3].to_string(),
                    options_b64_csv: parts[4].to_string(),
                    closes_at_ms,
                    mentioned_pubkeys,
                    is_kchat,
                }))
            }
            "pollvote" => {
                // Expected: pollvote:pubkey:sig:poll_id:option_index
                if parts.len() < 5 {
                    return Err(anyhow::anyhow!(
                        "Invalid pollvote format: expected 5 parts, got {}",
                        parts.len()
                    ));
                }
                let option_index: i32 = parts[4].parse().map_err(|_| {
                    anyhow::anyhow!("Invalid pollvote option_index '{}'", parts[4])
                })?;
                Ok(KActionType::PollVote(KPollVote {
                    sender_pubkey: parts[1].to_string(),
                    sender_signature: parts[2].to_string(),
                    poll_id: parts[3].to_string(),
                    option_index,
                }))
            }
            "tip" => {
                // Expected: tip:pubkey:sig:post_id:author_pubkey:sealed_hex (§5.11)
                crate::tips::parse_tip_parts(&parts).map(KActionType::Tip)
            }
            _ => Ok(KActionType::Unknown(action.to_string())),
        }
    }

    /// Process K protocol transaction
    pub async fn process_k_transaction(&self, transaction: &Transaction) -> Result<()> {
        let transaction_id = &transaction.transaction_id;

        // Get payload as hex string
        let payload_hex = match &transaction.payload {
            Some(hex_payload) => hex_payload,
            None => {
                warn!("Transaction {} has no payload", transaction_id);
                return Ok(());
            }
        };

        // Convert hex payload to UTF-8 string
        let payload_bytes = match hex::decode(payload_hex) {
            Ok(bytes) => bytes,
            Err(err) => {
                error!(
                    "Failed to decode hex payload for transaction {}: {}",
                    transaction_id, err
                );
                return Ok(());
            }
        };

        let payload_str = match std::str::from_utf8(&payload_bytes) {
            Ok(payload_str) => payload_str,
            Err(err) => {
                error!(
                    "Invalid UTF-8 in transaction payload for ID: {}: {}",
                    transaction_id, err
                );
                return Ok(());
            }
        };

        // KaChat broadcast: canonical `kchat:1:bcast:<channel>:<content>`, legacy
        // `ciph_msg:1:bcast:<...>` still read for pre-rebrand history. Different payload family
        // from posts — route it before K parsing, and store the content verbatim from the RAW
        // payload (not the control-char-cleaned one).
        if let Some(rest) = payload_str
            .strip_prefix("kchat:1:bcast:")
            .or_else(|| payload_str.strip_prefix("ciph_msg:1:bcast:"))
        {
            // The public-chat and KaPlay switches are checked once the room is known.
            return self.process_broadcast(transaction, rest).await;
        }

        // Feature gate: skip all `k:1:` (KaPosts) parsing/storage when disabled in settings.
        if !FEATURE_KAPOSTS.load(std::sync::atomic::Ordering::Relaxed) {
            return Ok(());
        }

        // Clean the payload string by removing null bytes and other control characters
        let cleaned_payload = payload_str
            .chars()
            .filter(|c| !c.is_control() || *c == '\n' || *c == '\r' || *c == '\t')
            .collect::<String>();

        // Parse K protocol payload
        match self.parse_k_protocol_payload(&cleaned_payload) {
            Ok(action_type) => {
            // Personal-mode block/mute, the address blocklist and timeouts: drop what a denied
            // author adds (`drop_denied`). What only takes back the author's own things (a
            // delete, an unquote, an unvote, an unfollow, an unblock) goes through, and is never
            // tombstoned.
            let retraction = retracts_only(&action_type);
            if let Some(pk) = action_sender_pubkey(&action_type) {
                if !retraction && (is_kaposts_denied(pk) || is_pubkey_blocked(pk)) {
                    tracing::debug!(
                        "Skipping post content from blocked/muted author {} (tx {})",
                        pk, transaction_id
                    );
                    self.drop_denied(transaction, pk).await;
                    return Ok(());
                }
            }
            // A tombstoned transaction (removed by the operator, or dropped for a denied author)
            // is never stored, whatever delivers it again: a reindex, the restart catch-up, a
            // timeout or block that has ended. One check for every kind that stores something.
            // Other services' kinds (chats, payments, ...) store nothing here: no lookup for them.
            if !retraction
                && !matches!(action_type, KActionType::Unknown(_))
                && self.is_removed(&hex::decode(transaction_id)?).await?
            {
                info!("KaPosts tx {} was removed (kachat_removed_txs), not stored again", transaction_id);
                return Ok(());
            }
            if word_filtered(&action_texts(&action_type)) {
                info!("KaPosts tx {} not stored: word filter", transaction_id);
                return Ok(());
            }
            // Posts, replies, quotes, edits and polls; a profile broadcast is not a post.
            if !matches!(action_type, KActionType::Broadcast(_)) {
                let texts = action_texts(&action_type);
                if texts.iter().any(|t| has_kasanova_link(t)) {
                    info!("Post tx {} not stored: kasanova link", transaction_id);
                    return Ok(());
                }
                if texts.iter().any(|t| has_kasanova_games_tag(t)) {
                    info!("Post tx {} not stored: KasanovaGames result", transaction_id);
                    return Ok(());
                }
            }
            match action_type {
                KActionType::Broadcast(k_broadcast) => {
                    self.save_k_broadcast_to_database(transaction, k_broadcast)
                        .await?;
                }
                KActionType::Post(k_post) => {
                    let author = k_post.sender_pubkey.clone();
                    if self.deleted_by_author(transaction, &author).await? {
                        return Ok(());
                    }
                    self.save_k_post_to_database(transaction, k_post).await?;
                }
                KActionType::Reply(k_reply) => {
                    let author = k_reply.sender_pubkey.clone();
                    if self.deleted_by_author(transaction, &author).await? {
                        return Ok(());
                    }
                    self.save_k_reply_to_database(transaction, k_reply).await?;
                }
                KActionType::Vote(k_vote) => {
                    self.save_k_vote_to_database(transaction, k_vote).await?;
                }
                KActionType::Block(k_block) => {
                    self.process_k_block_in_database(transaction, k_block)
                        .await?;
                }
                KActionType::Quote(k_quote) => {
                    let author = k_quote.sender_pubkey.clone();
                    if self.deleted_by_author(transaction, &author).await? {
                        return Ok(());
                    }
                    self.save_k_quote_to_database(transaction, k_quote).await?;
                }
                KActionType::Follow(k_follow) => {
                    self.process_k_follow_in_database(transaction, k_follow)
                        .await?;
                }
                KActionType::Unquote(k_unquote) => {
                    self.process_k_unquote_in_database(transaction, k_unquote)
                        .await?;
                }
                KActionType::Edit(k_edit) => {
                    self.process_k_edit_in_database(transaction, k_edit)
                        .await?;
                }
                KActionType::Delete(k_delete) => {
                    self.process_k_delete_in_database(transaction, k_delete)
                        .await?;
                }
                KActionType::Poll(k_poll) => {
                    let author = k_poll.sender_pubkey.clone();
                    if self.deleted_by_author(transaction, &author).await? {
                        return Ok(());
                    }
                    self.process_k_poll_in_database(transaction, k_poll)
                        .await?;
                }
                KActionType::PollVote(k_pollvote) => {
                    self.process_k_pollvote_in_database(transaction, k_pollvote)
                        .await?;
                }
                KActionType::Tip(k_tip) => {
                    self.process_k_tip_in_database(transaction, k_tip).await?;
                }
                // Chat, payments, profiles and names are `kchat:1:` kinds other services index:
                // not ours, and not news. WARN stays for a kind nobody knows.
                KActionType::Unknown(action) if OTHER_SERVICES_ACTIONS.contains(&action.as_str()) => {
                    debug!("K action '{}' in transaction {} is another service's, skipping", action, transaction_id);
                }
                KActionType::Unknown(action) => {
                    warn!(
                        "Unknown K protocol action '{}' in transaction {}",
                        action, transaction_id
                    );
                }
            }
            }
            Err(err) => {
                error!(
                    "Failed to parse K protocol payload for transaction {}: {}",
                    transaction_id, err
                );
            }
        }

        Ok(())
    }

    /// Store a KaChat broadcast (fork addition). `rest` is the payload after the
    /// `ciph_msg:1:bcast:` prefix, i.e. `<channel>:<content>`. Content is stored verbatim
    /// (may be plain text or a reply/audio JSON envelope). Deduped by transaction id.
    async fn process_broadcast(&self, transaction: &Transaction, rest: &str) -> Result<()> {
        self.process_broadcast_mode(transaction, rest, BcastMode::Live).await.map(|_| ())
    }

    /// Pending-queue retry of a broadcast whose sender was not resolved yet (kachat-audits
    /// IDX-020). `block_hash` is the block that holds it, stored when it was queued.
    pub async fn retry_broadcast(&self, transaction: &Transaction, block_hash: &[u8]) -> Result<BcastOutcome> {
        let payload = hex::decode(transaction.payload.as_deref().unwrap_or_default())?;
        let Ok(payload_str) = std::str::from_utf8(&payload) else {
            return Ok(BcastOutcome::Done);
        };
        let Some(rest) = payload_str
            .strip_prefix("kchat:1:bcast:")
            .or_else(|| payload_str.strip_prefix("ciph_msg:1:bcast:"))
        else {
            return Ok(BcastOutcome::Done);
        };
        self.process_broadcast_mode(transaction, rest, BcastMode::Retry(block_hash)).await
    }

    async fn process_broadcast_mode(
        &self,
        transaction: &Transaction,
        rest: &str,
        mode: BcastMode<'_>,
    ) -> Result<BcastOutcome> {
        let transaction_id = &transaction.transaction_id;

        // channel = up to the first ':'; content = the remainder verbatim (may contain ':').
        let (channel_raw, content) = match rest.split_once(':') {
            Some((c, body)) => (c, body),
            None => {
                info!(
                    "Broadcast {} has no channel/content separator, skipping",
                    transaction_id
                );
                return Ok(BcastOutcome::Done);
            }
        };

        // Normalize + allowlist: only the tracked channels are indexed (runtime-configurable via
        // the admin dashboard; falls back to DEFAULT_BROADCAST_CHANNELS when not configured).
        let channel = channel_raw.trim().to_lowercase();
        if !room_switched_on(&channel) {
            return Ok(BcastOutcome::Done); // switched off in settings
        }
        if !channel_is_tracked(&channel) {
            info!(
                "Broadcast {} on non-tracked channel '{}', skipping",
                transaction_id, channel
            );
            return Ok(BcastOutcome::Done);
        }
        // Word filter, before the sender lookup: a filtered message is never queued for retry.
        // KaPlay's rooms hold game data, not chat.
        if !KAPLAY_ROOMS.contains(&channel.as_str()) && word_filtered(&crate::word_filter::room_texts(content)) {
            info!("Broadcast {} on #{} not stored: word filter", transaction_id, channel);
            return Ok(BcastOutcome::Done);
        }
        // Pictures: apps show them as a wall of text (docs/ROOM_IMAGES.md).
        if carries_image(content) {
            info!("Broadcast {} on #{} not stored: carries a picture", transaction_id, channel);
            return Ok(BcastOutcome::Done);
        }
        if gate_texts(content).iter().any(|text| has_kasanova_link(text)) {
            info!("Broadcast {} on #{} not stored: kasanova link", transaction_id, channel);
            return Ok(BcastOutcome::Done);
        }

        // Audio broadcasts (base64 voice envelopes) get a much larger cap than text/reply ones.
        let is_audio = is_audio_message(content);
        let max_content = if is_audio {
            MAX_BROADCAST_AUDIO_CHARS
        } else {
            MAX_BROADCAST_CONTENT_CHARS
        };
        if content.chars().count() > max_content {
            info!(
                "Broadcast {} exceeds max content length ({} cap), skipping",
                transaction_id,
                if is_audio { "audio" } else { "text" }
            );
            return Ok(BcastOutcome::Done);
        }
        if !reaction_emoji_ok(content) {
            info!("Broadcast {} on #{} not stored: a reaction whose emoji is not a short text", transaction_id, channel);
            return Ok(BcastOutcome::Done);
        }

        // Same text-as-image art gate as KaPosts. Broadcasts are stored verbatim (plain text, JSON
        // reaction/reply envelopes, or base64 audio) — none of which contain drawing glyphs — so this
        // only trips on actual glyph pictures posted to a channel.
        if is_image_art(content) {
            info!(
                "Broadcast {} is image-like art (drawing glyphs), skipping",
                transaction_id
            );
            return Ok(BcastOutcome::Done);
        }

        // KaPlay's rooms are kept for good (the all-time boards replay them), so only what the
        // boards read is stored there: a small JSON object of the room's kinds.
        if let Err(reason) = kaplay_content_ok(&channel, content) {
            info!("Broadcast {} on #{} rejected ({}), skipping", transaction_id, channel, reason);
            return Ok(BcastOutcome::Done);
        }

        let transaction_id_bytes = hex::decode(transaction_id)?;
        // A sender's delete of their own message (ROOM_MESSAGE_DELETES.md) only takes back what
        // they sent: from a blocked or timed-out sender, or tombstoned, it still goes through when
        // its target is that sender's own stored message, and is never tombstoned, as a KaPosts
        // delete is (`retracts_only`). Its target is known only once the sender is.
        let delete_target = crate::push_notify::room_envelope_target(content)
            .filter(|(kind, _)| kind == "delete")
            .map(|(_, target)| target);
        let removed = self.is_removed(&transaction_id_bytes).await?;
        if removed && delete_target.is_none() {
            info!("Broadcast {} was removed by the operator, not stored again", transaction_id);
            return Ok(BcastOutcome::Done);
        }

        // Sender (kachat-audits XP-012): the address input 0 spends from, accepted only when
        // output 0 pays that same address (the self-send every client writes). See
        // bcast_sender.rs for why this asks the node instead of addresses_transactions (which
        // held any input/output address of the tx, so anyone could post as anyone).
        //
        // RACE: this worker is woken the instant the *transaction* row lands, usually before
        // a chain block has accepted the tx, so the first lookup often comes back Unknown.
        // Live, it is asked once; a tx still unresolved goes to the durable pending queue
        // (bcast_pending.rs), which asks again every second for the first seconds, then with
        // backoff for at least an hour (kachat-audits IDX-020). It used to be retried here for
        // up to 12 s, which held the worker, and everything queued behind it, that long.
        // Never guessed.
        let block_hash: Vec<u8> = match mode {
            BcastMode::Retry(hash) => hash.to_vec(),
            BcastMode::Live => {
                let Some(block_hash) = self.block_hash_of(transaction, &transaction_id_bytes).await? else {
                    info!("Broadcast {} has no block hash, skipping", transaction_id);
                    return Ok(BcastOutcome::Done);
                };
                block_hash
            }
        };
        let mut verdict = crate::bcast_sender::Verdict::Unknown;
        // Disconnected: no lookup at all, the queue waits for the node.
        if crate::bcast_sender::is_connected() {
            match crate::bcast_sender::resolve(&transaction_id_bytes, &block_hash).await {
                Ok(v) => verdict = v,
                Err(e) => debug!("Broadcast {} sender lookup failed: {e}", transaction_id),
            }
        }
        let sender_address = match verdict {
            crate::bcast_sender::Verdict::Verified(a) => a,
            crate::bcast_sender::Verdict::Forged { input, output } => {
                info!(
                    "Broadcast {} dropped: output 0 pays {} but input 0 spends from {}",
                    transaction_id, output, input
                );
                return Ok(BcastOutcome::Done);
            }
            crate::bcast_sender::Verdict::Unknown => match mode {
                BcastMode::Retry(_) => return Ok(BcastOutcome::StillUnknown),
                BcastMode::Live if !crate::bcast_sender::configured() => {
                    crate::bcast_pending::note_final_drop(transaction_id, "no node wRPC URL to resolve input 0");
                    return Ok(BcastOutcome::Done);
                }
                BcastMode::Live => {
                    let payload = hex::decode(transaction.payload.as_deref().unwrap_or_default())?;
                    crate::bcast_pending::enqueue(
                        &self.db_pool,
                        &transaction_id_bytes,
                        &payload,
                        &block_hash,
                        transaction.block_time.unwrap_or(0),
                    )
                    .await?;
                    info!(
                        "Broadcast {}: input 0's address not resolved yet, queued for retry",
                        transaction_id
                    );
                    return Ok(BcastOutcome::Done);
                }
            },
        };

        // Address blocklist and timeouts: a blocked sender's room messages and game stamps are
        // never stored. Their deletes of their own stored messages are (see `delete_target`),
        // kept as the bare delete: nothing else such a sender sent is stored.
        let blocked = is_address_blocked(&sender_address);
        let bare_delete: String;
        let content = if blocked || removed {
            match self.denied_sender_delete(delete_target.as_deref(), &channel, &sender_address).await? {
                Some(bare) => {
                    bare_delete = bare;
                    bare_delete.as_str()
                }
                None if blocked => {
                    debug!("Broadcast {} from blocked address {} not stored", transaction_id, sender_address);
                    self.tombstone(transaction_id).await;
                    return Ok(BcastOutcome::Done);
                }
                _ => {
                    info!("Broadcast {} was removed by the operator, not stored again", transaction_id);
                    return Ok(BcastOutcome::Done);
                }
            }
        } else {
            content
        };

        let block_time = transaction.block_time.unwrap_or(0);
        if crate::push_notify::is_broken_envelope(content) {
            info!("Broadcast {} on #{} not stored: an envelope with no valid target", transaction_id, channel);
            return Ok(BcastOutcome::Done);
        }
        let envelope = crate::push_notify::room_envelope_target(content);
        let inserted = self
            .store_room_message(&transaction_id_bytes, &channel, &sender_address, content, block_time, &envelope)
            .await?;
        let Some(inserted) = inserted else {
            return Ok(BcastOutcome::Done);
        };

        if !inserted {
            info!("Broadcast {} already exists, skipping", transaction_id);
        } else {
            info!(
                "Saved KaChat broadcast {} on #{} from {}",
                transaction_id, channel, sender_address
            );
            // Fire-and-forget push notify (push service filters to bell-on / non-hidden devices).
            // Reaction and edit envelopes are invisible protocol traffic (a reaction renders as a
            // pill; an edit rewrites an earlier bubble in place) — never push either.
            // A retry that lands minutes late (node was down) is history, not news: no push.
            // Live, the ingester's backlog after an outage is history too, past the backlog age.
            let age_ms = crate::bcast_pending::now_ms() - block_time;
            let stale = match mode {
                BcastMode::Retry(_) => age_ms > crate::bcast_pending::PUSH_MAX_AGE_MS,
                BcastMode::Live => block_time > 0 && age_ms > crate::push_notify::BACKLOG_PUSH_MAX_AGE_MS,
            };
            // A long voice note's or a large photo's parts ring once, for the first part to
            // arrive (docs/ROOM_VOICE_PART_PUSHES.md); every part is still saved above.
            if !stale
                && !crate::push_notify::is_reaction_content(content)
                && !crate::push_notify::is_edit_content(content)
                && !matches!(&envelope, Some((kind, _)) if kind == "delete")
                && crate::push_notify::rings_as_media_part(&channel, &sender_address, content)
            {
                crate::push_notify::notify_broadcast(&channel, &sender_address, content, transaction_id);
            }
        }
        Ok(BcastOutcome::Done)
    }

    /// Store a room message whose sender is verified. Sender deletes (ROOM_MESSAGE_DELETES.md):
    /// a message its sender already deleted is not stored (the delete came first), nor is a
    /// reaction or edit on a deleted message; a delete is stored like any room message (other
    /// clients drop their cached copy), then recorded and applied, again on a repeat. None = not
    /// stored; Some(false) = already stored.
    async fn store_room_message(
        &self,
        tx: &[u8],
        channel: &str,
        sender: &str,
        content: &str,
        block_time: i64,
        envelope: &Option<(String, String)>,
    ) -> Result<Option<bool>> {
        // KaPlay's rooms take no deletes: a move, a result or a score can't be taken back
        // (kaplay_content_ok already refuses anything but game messages there).
        if KAPLAY_ROOMS.contains(&channel) && envelope.is_some() {
            return Ok(None);
        }
        if self.room_delete_waiting(tx, channel, sender).await? {
            info!("Broadcast {} on #{} not stored: its sender deleted it", hex::encode(tx), channel);
            return Ok(None);
        }
        if let Some((kind, target)) = envelope {
            if kind != "delete" && self.room_message_deleted(target, channel).await? {
                debug!("Broadcast {} not stored: a {} on deleted message {}", hex::encode(tx), kind, target);
                return Ok(None);
            }
        }
        // A reaction's or edit's target, for a later delete of that message to find it by index.
        let target_tx = envelope
            .as_ref()
            .filter(|(kind, _)| kind == "reaction" || kind == "edit")
            .and_then(|(_, target)| hex::decode(target).ok());
        let inserted = sqlx::query(
            r#"
            INSERT INTO kachat_broadcasts (
                transaction_id, block_time, channel, sender_address, content, target_tx
            ) VALUES ($1, $2, $3, $4, $5, $6)
            ON CONFLICT (transaction_id) DO NOTHING
            "#,
        )
        .bind(tx)
        .bind(block_time)
        .bind(channel)
        .bind(sender)
        .bind(content)
        .bind(target_tx)
        .execute(&self.db_pool)
        .await?
        .rows_affected()
            > 0;
        // Asked again AFTER saving, as posts do (`drop_if_deleted`): a delete on another worker
        // may have looked for this message before it was saved. Each writes, then reads, so one
        // of the two always sees the other.
        if inserted && self.room_delete_waiting(tx, channel, sender).await? {
            sqlx::query("DELETE FROM kachat_broadcasts WHERE transaction_id = $1")
                .bind(tx)
                .execute(&self.db_pool)
                .await?;
            info!("Broadcast {} on #{} not kept: its sender deleted it", hex::encode(tx), channel);
            return Ok(None);
        }
        // The same for a reaction or edit: its message's delete may have run before it was saved.
        if let Some((kind, target)) = envelope
            && inserted
            && kind != "delete"
            && self.room_message_deleted(target, channel).await?
        {
            sqlx::query("DELETE FROM kachat_broadcasts WHERE transaction_id = $1")
                .bind(tx)
                .execute(&self.db_pool)
                .await?;
            debug!("Broadcast {} not kept: a {} on deleted message {}", hex::encode(tx), kind, target);
            return Ok(None);
        }
        if let Some((kind, target)) = envelope {
            if kind == "delete" {
                self.apply_room_delete(tx, target, channel, sender, block_time).await?;
            }
        }
        Ok(Some(inserted))
    }

    /// A blocked, timed-out or tombstoned sender's room message, its delete's target if it is one
    /// (`delete_target`): the bare delete to store when that target is the sender's own message
    /// stored in this room (what `apply_room_delete` removes), else None and nothing is stored.
    async fn denied_sender_delete(&self, delete_target: Option<&str>, channel: &str, sender: &str) -> Result<Option<String>> {
        let Some(target_hex) = delete_target else { return Ok(None) };
        let Ok(target) = hex::decode(target_hex) else { return Ok(None) };
        let own: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM kachat_broadcasts WHERE transaction_id = $1 AND channel = $2 AND sender_address = $3)",
        )
        .bind(&target)
        .bind(channel)
        .bind(sender)
        .fetch_one(&self.db_pool)
        .await?;
        Ok(own.then(|| room_delete_envelope(target_hex)))
    }

    /// Record a sender delete and apply it: remove the target if it is stored in this room from
    /// the same sender, with the reactions and edits on it. A target not stored yet is removed
    /// when it arrives (`room_delete_waiting`); one from another sender or room is left alone.
    async fn apply_room_delete(
        &self,
        delete_tx: &[u8],
        target_hex: &str,
        channel: &str,
        sender: &str,
        block_time: i64,
    ) -> Result<()> {
        let Ok(target) = hex::decode(target_hex) else { return Ok(()) };
        sqlx::query(
            "INSERT INTO kachat_room_deletes (transaction_id, target_tx, channel, sender_address, block_time) \
             VALUES ($1, $2, $3, $4, $5) ON CONFLICT (transaction_id) DO NOTHING",
        )
        .bind(delete_tx)
        .bind(&target)
        .bind(channel)
        .bind(sender)
        .bind(block_time)
        .execute(&self.db_pool)
        .await?;
        let removed = sqlx::query(
            "DELETE FROM kachat_broadcasts WHERE transaction_id = $1 AND channel = $2 AND sender_address = $3",
        )
        .bind(&target)
        .bind(channel)
        .bind(sender)
        .execute(&self.db_pool)
        .await?
        .rows_affected();
        if removed > 0 {
            self.finish_room_delete(&target, channel).await?;
            info!("Room message {} on #{} deleted by its sender", target_hex, channel);
        }
        Ok(())
    }

    /// Whether this room message's sender already deleted it (the delete arrived first). If so,
    /// the delete is applied now.
    async fn room_delete_waiting(&self, tx: &[u8], channel: &str, sender: &str) -> Result<bool> {
        let waiting = sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM kachat_room_deletes WHERE target_tx = $1 AND channel = $2 AND sender_address = $3",
        )
        .bind(tx)
        .bind(channel)
        .bind(sender)
        .fetch_one(&self.db_pool)
        .await?
            > 0;
        if waiting {
            self.finish_room_delete(tx, channel).await?;
        }
        Ok(waiting)
    }

    /// Whether a room message was deleted by its sender.
    async fn room_message_deleted(&self, target_hex: &str, channel: &str) -> Result<bool> {
        let Ok(target) = hex::decode(target_hex) else { return Ok(false) };
        Ok(sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM kachat_room_deletes WHERE target_tx = $1 AND channel = $2 AND applied",
        )
        .bind(&target)
        .bind(channel)
        .fetch_one(&self.db_pool)
        .await?
            > 0)
    }

    /// Mark a deleted message's delete applied and remove the reactions and edits on it.
    async fn finish_room_delete(&self, target: &[u8], channel: &str) -> Result<()> {
        sqlx::query("UPDATE kachat_room_deletes SET applied = true WHERE target_tx = $1 AND channel = $2")
            .bind(target)
            .bind(channel)
            .execute(&self.db_pool)
            .await?;
        // By the reactions' and edits' stored target (`target_tx`, indexed).
        sqlx::query("DELETE FROM kachat_broadcasts WHERE target_tx = $1 AND channel = $2")
            .bind(target)
            .bind(channel)
            .execute(&self.db_pool)
            .await?;
        Ok(())
    }

    /// The block that holds `transaction`: as fetched with it, else looked up (the ingester's
    /// row, or the copy a reindex recovered).
    async fn block_hash_of(&self, transaction: &Transaction, transaction_id_bytes: &[u8]) -> Result<Option<Vec<u8>>> {
        if let Some(hash) = &transaction.block_hash {
            return Ok(Some(hash.clone()));
        }
        Ok(sqlx::query_scalar(
            "SELECT block_hash FROM transactions WHERE transaction_id = $1 UNION ALL SELECT block_hash FROM kachat_recovered_transactions WHERE transaction_id = $1 LIMIT 1",
        )
        .bind(transaction_id_bytes)
        .fetch_optional(&self.db_pool)
        .await?
        .flatten())
    }

    /// KaPosts push helper: resolve the author (compressed pubkey hex) of an indexed content id.
    async fn content_author_pubkey(&self, content_id_hex: &str) -> Option<String> {
        let bytes = hex::decode(content_id_hex.trim()).ok()?;
        sqlx::query_scalar::<_, Vec<u8>>(
            "SELECT sender_pubkey FROM k_contents WHERE transaction_id = $1 LIMIT 1",
        )
        .bind(&bytes)
        .fetch_optional(&self.db_pool)
        .await
        .ok()
        .flatten()
        .map(hex::encode)
    }

    /// KaPosts push: notify each @mentioned user (`kaposts_kind: "mention"`). Mentions are
    /// de-duped on the x-only key (`02+x` from an address and `03+x` from a real key are one
    /// person), and the author plus anyone in `skip` (e.g. a reply's parent author, who already
    /// gets the reply push) are left out. `post_id` is the mentioning content itself.
    fn notify_mentions(
        sender_pubkey: &str,
        mentioned_pubkeys: &[String],
        skip: Option<&str>,
        base64_message: &str,
        tx_id: &str,
    ) {
        let targets = mention_push_targets(sender_pubkey, mentioned_pubkeys, skip);
        if targets.is_empty() {
            return;
        }
        let snippet = crate::push_notify::kachat_snippet(base64_message).unwrap_or_default();
        let body = if snippet.is_empty() {
            "mentioned you".to_string()
        } else {
            format!("mentioned you: {snippet}")
        };
        for target in targets {
            crate::push_notify::notify_kaposts(
                &target,
                sender_pubkey,
                "mention",
                "mention",
                body.clone(),
                Some(tx_id.to_string()),
                tx_id,
            );
        }
    }

    /// Save K post to database
    pub async fn save_k_post_to_database(
        &self,
        transaction: &Transaction,
        k_post: KPost,
    ) -> Result<()> {
        let transaction_id = &transaction.transaction_id;

        // Construct the message to verify - it's the base64 message + mentioned_pubkeys JSON
        let mentioned_pubkeys_json_str =
            serde_json::to_string(&k_post.mentioned_pubkeys).unwrap_or_else(|_| "[]".to_string());
        let message_to_verify = format!(
            "{}:{}",
            k_post.base64_encoded_message, mentioned_pubkeys_json_str
        );

        // Verify the signature
        if !self.verify_kaspa_signature(
            &message_to_verify,
            &k_post.sender_signature,
            &k_post.sender_pubkey,
        ) {
            error!("Invalid signature for post {}, skipping", transaction_id);
            return Ok(()); // Skip posts with invalid signatures
        }

        // KaChat exclusivity + text-only content policy (fork addition).
        if let Err(reason) = validate_kachat_message(&k_post.base64_encoded_message) {
            info!("Post {} rejected ({}), skipping", transaction_id, reason);
            return Ok(());
        }

        // @mention notifications are kchat-network-only: a legacy `k:1:` post still indexes
        // normally (and its signature was verified over the ORIGINAL mentioned_pubkeys above),
        // but emits no mention rows. Only canonical `kchat:1:` posts notify mentioned users.
        // At most `MAX_MENTIONS` (the signature, verified above, covers the list as sent).
        let k_post = if k_post.is_kchat {
            KPost { mentioned_pubkeys: cap_mentions(&k_post.mentioned_pubkeys), ..k_post }
        } else {
            if !k_post.mentioned_pubkeys.is_empty() {
                info!(
                    "Post {} carries {} mention(s) under the legacy k:1: prefix — indexing without mention notifications (kchat:1: required)",
                    transaction_id,
                    k_post.mentioned_pubkeys.len()
                );
            }
            KPost {
                mentioned_pubkeys: Vec::new(),
                ..k_post
            }
        };

        // Extract block time
        let block_time = transaction.block_time.unwrap_or(0);

        // Convert hex strings to bytea for database storage
        let transaction_id_bytes = hex::decode(transaction_id)?;
        let sender_pubkey_bytes = hex::decode(&k_post.sender_pubkey)?;
        let sender_signature_bytes = hex::decode(&k_post.sender_signature)?;

        // Extract hashtags from the message
        let hashtags = extract_hashtags_from_base64(&k_post.base64_encoded_message);

        // Whether this call stored the post (false for a re-delivered tx): only a NEW post
        // notifies the people who asked to hear about this author (PUSH_EXTENSIONS.md §3a).
        let inserted;

        // Every check passed: claim the signature in the transaction the post is written in.
        let Some(mut db_tx) = self.begin_claimed(&k_post.sender_signature, transaction).await? else {
            return Ok(());
        };

        // Single query to insert post and all mentions/hashtags using CTE
        if k_post.mentioned_pubkeys.is_empty() {
            // No mentions - check if we have hashtags
            if hashtags.is_empty() {
                // No mentions, no hashtags - simple insert
                let result = sqlx::query(
                    r#"
                    INSERT INTO k_contents (
                        transaction_id, block_time, sender_pubkey, sender_signature,
                        base64_encoded_message, message_text, content_type, referenced_content_id
                    ) VALUES ($1, $2, $3, $4, $5, convert_from(decode($5, 'base64'), 'UTF8'), 'post', NULL)
                    ON CONFLICT (sender_signature) DO NOTHING
                    "#,
                )
                .bind(&transaction_id_bytes)
                .bind(block_time)
                .bind(&sender_pubkey_bytes)
                .bind(&sender_signature_bytes)
                .bind(&k_post.base64_encoded_message)
                .execute(&mut *db_tx)
                .await?;

                inserted = result.rows_affected() > 0;
                if result.rows_affected() == 0 {
                    info!(
                        "Post transaction {} already exists, skipping",
                        transaction_id
                    );
                } else {
                    info!("Saved K post: {}", transaction_id);
                }
            } else {
                // No mentions but has hashtags - use CTE to insert post + hashtags atomically
                let result = sqlx::query(
                    r#"
                    WITH post_insert AS (
                        INSERT INTO k_contents (
                            transaction_id, block_time, sender_pubkey, sender_signature,
                            base64_encoded_message, message_text, content_type, referenced_content_id
                        ) VALUES ($1, $2, $3, $4, $5, convert_from(decode($5, 'base64'), 'UTF8'), 'post', NULL)
                        ON CONFLICT (sender_signature) DO NOTHING
                        RETURNING transaction_id, block_time, sender_pubkey
                    )
                    INSERT INTO k_hashtags (sender_pubkey, content_id, block_time, hashtag)
                    SELECT pi.sender_pubkey, pi.transaction_id, pi.block_time, unnest($6::text[])
                    FROM post_insert pi
                    "#,
                )
                .bind(&transaction_id_bytes)
                .bind(block_time)
                .bind(&sender_pubkey_bytes)
                .bind(&sender_signature_bytes)
                .bind(&k_post.base64_encoded_message)
                .bind(&hashtags)
                .execute(&mut *db_tx)
                .await?;

                inserted = result.rows_affected() > 0;
                if result.rows_affected() == 0 {
                    info!(
                        "Post transaction {} already exists, skipping",
                        transaction_id
                    );
                } else {
                    info!(
                        "Saved K post with {} hashtags: {}",
                        hashtags.len(),
                        transaction_id
                    );
                }
            }
        } else {
            // Has mentions - check if we also have hashtags
            // Convert mentioned pubkeys to bytea
            let mentioned_pubkeys_bytes: Result<Vec<Vec<u8>>, _> = k_post
                .mentioned_pubkeys
                .iter()
                .map(|pk| hex::decode(pk))
                .collect();
            let mut mentioned_pubkeys_bytes = mentioned_pubkeys_bytes?;
            // De-dupe by the x-only coordinate (skip the 02/03 parity byte): `02+x` and `03+x`
            // are the same user (an address-derived mention vs their true key) and must produce
            // exactly one mention row. Also collapses plain duplicates ("@alice @alice.kas").
            {
                let mut seen_xonly: std::collections::HashSet<Vec<u8>> =
                    std::collections::HashSet::new();
                mentioned_pubkeys_bytes.retain(|pk| {
                    let xonly = if pk.len() == 33 { pk[1..].to_vec() } else { pk.clone() };
                    seen_xonly.insert(xonly)
                });
            }

            if hashtags.is_empty() {
                // Has mentions but no hashtags - CTE with post + mentions
                let result = sqlx::query(
                    r#"
                    WITH post_insert AS (
                        INSERT INTO k_contents (
                            transaction_id, block_time, sender_pubkey, sender_signature,
                            base64_encoded_message, message_text, content_type, referenced_content_id
                        ) VALUES ($1, $2, $3, $4, $5, convert_from(decode($5, 'base64'), 'UTF8'), 'post', NULL)
                        ON CONFLICT (sender_signature) DO NOTHING
                        RETURNING transaction_id, block_time, sender_pubkey
                    )
                    INSERT INTO k_mentions (content_id, content_type, mentioned_pubkey, block_time, sender_pubkey)
                    SELECT pi.transaction_id, 'post', unnest($6::bytea[]), pi.block_time, pi.sender_pubkey
                    FROM post_insert pi
                    "#,
                )
                .bind(&transaction_id_bytes)
                .bind(block_time)
                .bind(&sender_pubkey_bytes)
                .bind(&sender_signature_bytes)
                .bind(&k_post.base64_encoded_message)
                .bind(&mentioned_pubkeys_bytes)
                .execute(&mut *db_tx)
                .await?;

                inserted = result.rows_affected() > 0;
                if result.rows_affected() == 0 {
                    info!(
                        "Post transaction {} already exists, skipping",
                        transaction_id
                    );
                } else {
                    info!("Saved K post: {}", transaction_id);
                }
            } else {
                // Has both mentions AND hashtags - extended CTE with post + mentions + hashtags
                let result = sqlx::query(
                    r#"
                    WITH post_insert AS (
                        INSERT INTO k_contents (
                            transaction_id, block_time, sender_pubkey, sender_signature,
                            base64_encoded_message, message_text, content_type, referenced_content_id
                        ) VALUES ($1, $2, $3, $4, $5, convert_from(decode($5, 'base64'), 'UTF8'), 'post', NULL)
                        ON CONFLICT (sender_signature) DO NOTHING
                        RETURNING transaction_id, block_time, sender_pubkey
                    ),
                    mentions_insert AS (
                        INSERT INTO k_mentions (content_id, content_type, mentioned_pubkey, block_time, sender_pubkey)
                        SELECT pi.transaction_id, 'post', unnest($6::bytea[]), pi.block_time, pi.sender_pubkey
                        FROM post_insert pi
                        RETURNING 1
                    )
                    INSERT INTO k_hashtags (sender_pubkey, content_id, block_time, hashtag)
                    SELECT pi.sender_pubkey, pi.transaction_id, pi.block_time, unnest($7::text[])
                    FROM post_insert pi
                    "#,
                )
                .bind(&transaction_id_bytes)
                .bind(block_time)
                .bind(&sender_pubkey_bytes)
                .bind(&sender_signature_bytes)
                .bind(&k_post.base64_encoded_message)
                .bind(&mentioned_pubkeys_bytes)
                .bind(&hashtags)
                .execute(&mut *db_tx)
                .await?;

                inserted = result.rows_affected() > 0;
                if result.rows_affected() == 0 {
                    info!(
                        "Post transaction {} already exists, skipping",
                        transaction_id
                    );
                } else {
                    info!(
                        "Saved K post with {} mentions and {} hashtags: {}",
                        mentioned_pubkeys_bytes.len(),
                        hashtags.len(),
                        transaction_id
                    );
                }
            }
        }
        db_tx.commit().await?;
        // Its author's delete may have come on another worker meanwhile: dropped, no pushes. A
        // re-delivered post (nothing stored now) pushes nothing either.
        if self.drop_if_deleted(transaction, &k_post.sender_pubkey).await? || !inserted {
            return Ok(());
        }
        Self::notify_mentions(
            &k_post.sender_pubkey,
            &k_post.mentioned_pubkeys,
            None,
            &k_post.base64_encoded_message,
            transaction_id,
        );
        // §3a: a new top-level post notifies the devices watching this author (the bell).
        crate::push_notify::notify_kaposts_new_post(
            &k_post.sender_pubkey,
            &k_post.base64_encoded_message,
            transaction_id,
        );
        Ok(())
    }

    /// Save K reply to database
    pub async fn save_k_reply_to_database(
        &self,
        transaction: &Transaction,
        k_reply: KReply,
    ) -> Result<()> {
        let transaction_id = &transaction.transaction_id;

        // Construct the message to verify - it's post_id + base64_message + mentioned_pubkeys JSON
        let mentioned_pubkeys_json_str =
            serde_json::to_string(&k_reply.mentioned_pubkeys).unwrap_or_else(|_| "[]".to_string());
        let message_to_verify = format!(
            "{}:{}:{}",
            k_reply.post_id, k_reply.base64_encoded_message, mentioned_pubkeys_json_str
        );

        // Verify the signature
        if !self.verify_kaspa_signature(
            &message_to_verify,
            &k_reply.sender_signature,
            &k_reply.sender_pubkey,
        ) {
            error!("Invalid signature for reply {}, skipping", transaction_id);
            return Ok(()); // Skip replies with invalid signatures
        }

        // KaChat exclusivity + text-only content policy (fork addition).
        if let Err(reason) = validate_kachat_message(&k_reply.base64_encoded_message) {
            info!("Reply {} rejected ({}), skipping", transaction_id, reason);
            return Ok(());
        }
        // At most `MAX_MENTIONS` (the signature, verified above, covers the list as sent).
        let k_reply = KReply { mentioned_pubkeys: cap_mentions(&k_reply.mentioned_pubkeys), ..k_reply };

        // Store values we need for logging before they're moved
        let post_id_for_log = k_reply.post_id.clone();

        // Extract block time
        let block_time = transaction.block_time.unwrap_or(0);

        // Convert hex strings to bytea for database storage
        let transaction_id_bytes = hex::decode(transaction_id)?;
        let sender_pubkey_bytes = hex::decode(&k_reply.sender_pubkey)?;
        let sender_signature_bytes = hex::decode(&k_reply.sender_signature)?;
        let post_id_bytes = hex::decode(&k_reply.post_id)?;

        // Extract hashtags from the message
        let hashtags = extract_hashtags_from_base64(&k_reply.base64_encoded_message);

        // Whether this call stored the reply (false for a re-delivered tx): only a new one pushes.
        let inserted;

        // Every check passed: claim the signature in the transaction the reply is written in.
        let Some(mut db_tx) = self.begin_claimed(&k_reply.sender_signature, transaction).await? else {
            return Ok(());
        };

        // Single query to insert reply and all mentions/hashtags using CTE
        if k_reply.mentioned_pubkeys.is_empty() {
            // No mentions - check if we have hashtags
            if hashtags.is_empty() {
                // No mentions, no hashtags - simple insert
                let result = sqlx::query(
                    r#"
                    INSERT INTO k_contents (
                        transaction_id, block_time, sender_pubkey, sender_signature,
                        base64_encoded_message, message_text, content_type, referenced_content_id
                    ) VALUES ($1, $2, $3, $4, $5, convert_from(decode($5, 'base64'), 'UTF8'), 'reply', $6)
                    ON CONFLICT (sender_signature) DO NOTHING
                    "#,
                )
                .bind(&transaction_id_bytes)
                .bind(block_time)
                .bind(&sender_pubkey_bytes)
                .bind(&sender_signature_bytes)
                .bind(&k_reply.base64_encoded_message)
                .bind(&post_id_bytes)
                .execute(&mut *db_tx)
                .await?;

                inserted = result.rows_affected() > 0;
                if result.rows_affected() == 0 {
                    info!(
                        "Reply transaction {} already exists, skipping",
                        transaction_id
                    );
                } else {
                    info!("Saved K reply: {} -> {}", transaction_id, post_id_for_log);
                }
            } else {
                // No mentions but has hashtags - use CTE to insert reply + hashtags atomically
                let result = sqlx::query(
                    r#"
                    WITH reply_insert AS (
                        INSERT INTO k_contents (
                            transaction_id, block_time, sender_pubkey, sender_signature,
                            base64_encoded_message, message_text, content_type, referenced_content_id
                        ) VALUES ($1, $2, $3, $4, $5, convert_from(decode($5, 'base64'), 'UTF8'), 'reply', $6)
                        ON CONFLICT (sender_signature) DO NOTHING
                        RETURNING transaction_id, block_time, sender_pubkey
                    )
                    INSERT INTO k_hashtags (sender_pubkey, content_id, block_time, hashtag)
                    SELECT ri.sender_pubkey, ri.transaction_id, ri.block_time, unnest($7::text[])
                    FROM reply_insert ri
                    "#,
                )
                .bind(&transaction_id_bytes)
                .bind(block_time)
                .bind(&sender_pubkey_bytes)
                .bind(&sender_signature_bytes)
                .bind(&k_reply.base64_encoded_message)
                .bind(&post_id_bytes)
                .bind(&hashtags)
                .execute(&mut *db_tx)
                .await?;

                inserted = result.rows_affected() > 0;
                if result.rows_affected() == 0 {
                    info!(
                        "Reply transaction {} already exists, skipping",
                        transaction_id
                    );
                } else {
                    info!(
                        "Saved K reply with {} hashtags: {} -> {}",
                        hashtags.len(),
                        transaction_id,
                        post_id_for_log
                    );
                }
            }
        } else {
            // Has mentions - check if we also have hashtags
            // Convert mentioned pubkeys to bytea
            let mentioned_pubkeys_bytes: Result<Vec<Vec<u8>>, _> = k_reply
                .mentioned_pubkeys
                .iter()
                .map(|pk| hex::decode(pk))
                .collect();
            let mut mentioned_pubkeys_bytes = mentioned_pubkeys_bytes?;
            // De-dupe by x-only (same rule as posts): `02+x` and `03+x` are the same user. For
            // replies this also guarantees the parent author can never get two rows (one reply +
            // one mention) if a client sends both parity forms of their key.
            {
                let mut seen_xonly: std::collections::HashSet<Vec<u8>> =
                    std::collections::HashSet::new();
                mentioned_pubkeys_bytes.retain(|pk| {
                    let xonly = if pk.len() == 33 { pk[1..].to_vec() } else { pk.clone() };
                    seen_xonly.insert(xonly)
                });
            }

            if hashtags.is_empty() {
                // Has mentions but no hashtags - CTE with reply + mentions
                let result = sqlx::query(
                    r#"
                    WITH reply_insert AS (
                        INSERT INTO k_contents (
                            transaction_id, block_time, sender_pubkey, sender_signature,
                            base64_encoded_message, message_text, content_type, referenced_content_id
                        ) VALUES ($1, $2, $3, $4, $5, convert_from(decode($5, 'base64'), 'UTF8'), 'reply', $6)
                        ON CONFLICT (sender_signature) DO NOTHING
                        RETURNING transaction_id, block_time, sender_pubkey
                    )
                    INSERT INTO k_mentions (content_id, content_type, mentioned_pubkey, block_time, sender_pubkey)
                    SELECT ri.transaction_id, 'reply', unnest($7::bytea[]), ri.block_time, ri.sender_pubkey
                    FROM reply_insert ri
                    "#,
                )
                .bind(&transaction_id_bytes)
                .bind(block_time)
                .bind(&sender_pubkey_bytes)
                .bind(&sender_signature_bytes)
                .bind(&k_reply.base64_encoded_message)
                .bind(&post_id_bytes)
                .bind(&mentioned_pubkeys_bytes)
                .execute(&mut *db_tx)
                .await?;

                inserted = result.rows_affected() > 0;
                if result.rows_affected() == 0 {
                    info!(
                        "Reply transaction {} already exists, skipping",
                        transaction_id
                    );
                } else {
                    info!("Saved K reply: {} -> {}", transaction_id, post_id_for_log);
                }
            } else {
                // Has both mentions AND hashtags - extended CTE with reply + mentions + hashtags
                let result = sqlx::query(
                    r#"
                    WITH reply_insert AS (
                        INSERT INTO k_contents (
                            transaction_id, block_time, sender_pubkey, sender_signature,
                            base64_encoded_message, message_text, content_type, referenced_content_id
                        ) VALUES ($1, $2, $3, $4, $5, convert_from(decode($5, 'base64'), 'UTF8'), 'reply', $6)
                        ON CONFLICT (sender_signature) DO NOTHING
                        RETURNING transaction_id, block_time, sender_pubkey
                    ),
                    mentions_insert AS (
                        INSERT INTO k_mentions (content_id, content_type, mentioned_pubkey, block_time, sender_pubkey)
                        SELECT ri.transaction_id, 'reply', unnest($7::bytea[]), ri.block_time, ri.sender_pubkey
                        FROM reply_insert ri
                        RETURNING 1
                    )
                    INSERT INTO k_hashtags (sender_pubkey, content_id, block_time, hashtag)
                    SELECT ri.sender_pubkey, ri.transaction_id, ri.block_time, unnest($8::text[])
                    FROM reply_insert ri
                    "#,
                )
                .bind(&transaction_id_bytes)
                .bind(block_time)
                .bind(&sender_pubkey_bytes)
                .bind(&sender_signature_bytes)
                .bind(&k_reply.base64_encoded_message)
                .bind(&post_id_bytes)
                .bind(&mentioned_pubkeys_bytes)
                .bind(&hashtags)
                .execute(&mut *db_tx)
                .await?;

                inserted = result.rows_affected() > 0;
                if result.rows_affected() == 0 {
                    info!(
                        "Reply transaction {} already exists, skipping",
                        transaction_id
                    );
                } else {
                    info!(
                        "Saved K reply with {} mentions and {} hashtags: {} -> {}",
                        mentioned_pubkeys_bytes.len(),
                        hashtags.len(),
                        transaction_id,
                        post_id_for_log
                    );
                }
            }
        }
        db_tx.commit().await?;
        // Its author's delete may have come on another worker meanwhile: dropped, no pushes. A
        // re-delivered reply (nothing stored now) pushes nothing either.
        if self.drop_if_deleted(transaction, &k_reply.sender_pubkey).await? || !inserted {
            return Ok(());
        }
        // KaPosts push: notify the parent post's author of the reply.
        let parent_author = self.content_author_pubkey(&k_reply.post_id).await;
        Self::notify_mentions(
            &k_reply.sender_pubkey,
            &k_reply.mentioned_pubkeys,
            parent_author.as_deref(),
            &k_reply.base64_encoded_message,
            transaction_id,
        );
        if let Some(target) = parent_author {
            let snippet =
                crate::push_notify::kachat_snippet(&k_reply.base64_encoded_message).unwrap_or_default();
            let body = if snippet.is_empty() {
                "replied to your post".to_string()
            } else {
                format!("replied to your post: {snippet}")
            };
            crate::push_notify::notify_kaposts(
                &target,
                &k_reply.sender_pubkey,
                "comment",
                "reply",
                body,
                Some(k_reply.post_id.clone()),
                transaction_id,
            );
        }
        Ok(())
    }

    /// Save K quote to database
    pub async fn save_k_quote_to_database(
        &self,
        transaction: &Transaction,
        k_quote: KQuote,
    ) -> Result<()> {
        let transaction_id = &transaction.transaction_id;

        // Construct the message to verify - it's content_id + base64_message + mentioned_pubkey
        let message_to_verify = format!(
            "{}:{}:{}",
            k_quote.content_id, k_quote.base64_encoded_message, k_quote.mentioned_pubkey
        );

        // Verify the signature
        if !self.verify_kaspa_signature(
            &message_to_verify,
            &k_quote.sender_signature,
            &k_quote.sender_pubkey,
        ) {
            error!("Invalid signature for quote {}, skipping", transaction_id);
            return Ok(()); // Skip quotes with invalid signatures
        }

        // KaChat exclusivity + text-only content policy (fork addition).
        // A plain repost is a quote whose message is exactly the marker (empty body), so it
        // still passes validation.
        if let Err(reason) = validate_kachat_message(&k_quote.base64_encoded_message) {
            info!("Quote {} rejected ({}), skipping", transaction_id, reason);
            return Ok(());
        }

        // Store values we need for logging before they're moved
        let content_id_for_log = k_quote.content_id.clone();
        let mentioned_pubkey_for_log = k_quote.mentioned_pubkey.clone();

        // Extract block time
        let block_time = transaction.block_time.unwrap_or(0);

        // Convert hex strings to bytea for database storage
        let transaction_id_bytes = hex::decode(transaction_id)?;
        let sender_pubkey_bytes = hex::decode(&k_quote.sender_pubkey)?;
        let sender_signature_bytes = hex::decode(&k_quote.sender_signature)?;
        let content_id_bytes = hex::decode(&k_quote.content_id)?;
        let mentioned_pubkey_bytes = hex::decode(&k_quote.mentioned_pubkey)?;

        // Extract hashtags from the message
        let hashtags = extract_hashtags_from_base64(&k_quote.base64_encoded_message);

        // Whether this call stored the quote (false for a re-delivered tx): only a new one pushes.
        let inserted;

        // Every check passed: claim the signature in the transaction the quote is written in.
        let Some(mut db_tx) = self.begin_claimed(&k_quote.sender_signature, transaction).await? else {
            return Ok(());
        };

        // Single query to insert quote, mention, and hashtags using CTE
        if hashtags.is_empty() {
            // No hashtags - CTE with quote + mention only
            let result = sqlx::query(
                r#"
                WITH quote_insert AS (
                    INSERT INTO k_contents (
                        transaction_id, block_time, sender_pubkey, sender_signature,
                        base64_encoded_message, message_text, content_type, referenced_content_id
                    ) VALUES ($1, $2, $3, $4, $5, convert_from(decode($5, 'base64'), 'UTF8'), 'quote', $6)
                    ON CONFLICT (sender_signature) DO NOTHING
                    RETURNING transaction_id, block_time, sender_pubkey
                )
                INSERT INTO k_mentions (content_id, content_type, mentioned_pubkey, block_time, sender_pubkey)
                SELECT qi.transaction_id, 'quote', $7, qi.block_time, qi.sender_pubkey
                FROM quote_insert qi
                "#,
            )
            .bind(&transaction_id_bytes)
            .bind(block_time)
            .bind(&sender_pubkey_bytes)
            .bind(&sender_signature_bytes)
            .bind(&k_quote.base64_encoded_message)
            .bind(&content_id_bytes)
            .bind(&mentioned_pubkey_bytes)
            .execute(&mut *db_tx)
            .await?;

            inserted = result.rows_affected() > 0;
            if result.rows_affected() == 0 {
                info!(
                    "Quote transaction {} already exists, skipping",
                    transaction_id
                );
            } else {
                info!(
                    "Saved K quote: {} -> {} (mentioned: {})",
                    transaction_id, content_id_for_log, mentioned_pubkey_for_log
                );
            }
        } else {
            // Has hashtags - extended CTE with quote + mention + hashtags
            let result = sqlx::query(
                r#"
                WITH quote_insert AS (
                    INSERT INTO k_contents (
                        transaction_id, block_time, sender_pubkey, sender_signature,
                        base64_encoded_message, message_text, content_type, referenced_content_id
                    ) VALUES ($1, $2, $3, $4, $5, convert_from(decode($5, 'base64'), 'UTF8'), 'quote', $6)
                    ON CONFLICT (sender_signature) DO NOTHING
                    RETURNING transaction_id, block_time, sender_pubkey
                ),
                mentions_insert AS (
                    INSERT INTO k_mentions (content_id, content_type, mentioned_pubkey, block_time, sender_pubkey)
                    SELECT qi.transaction_id, 'quote', $7, qi.block_time, qi.sender_pubkey
                    FROM quote_insert qi
                    RETURNING 1
                )
                INSERT INTO k_hashtags (sender_pubkey, content_id, block_time, hashtag)
                SELECT qi.sender_pubkey, qi.transaction_id, qi.block_time, unnest($8::text[])
                FROM quote_insert qi
                "#,
            )
            .bind(&transaction_id_bytes)
            .bind(block_time)
            .bind(&sender_pubkey_bytes)
            .bind(&sender_signature_bytes)
            .bind(&k_quote.base64_encoded_message)
            .bind(&content_id_bytes)
            .bind(&mentioned_pubkey_bytes)
            .bind(&hashtags)
            .execute(&mut *db_tx)
            .await?;

            inserted = result.rows_affected() > 0;
            if result.rows_affected() == 0 {
                info!(
                    "Quote transaction {} already exists, skipping",
                    transaction_id
                );
            } else {
                info!(
                    "Saved K quote with {} hashtags: {} -> {} (mentioned: {})",
                    hashtags.len(),
                    transaction_id,
                    content_id_for_log,
                    mentioned_pubkey_for_log
                );
            }
        }
        db_tx.commit().await?;
        // Its author's delete may have come on another worker meanwhile: dropped, no pushes. A
        // re-delivered quote (nothing stored now) pushes nothing either.
        if self.drop_if_deleted(transaction, &k_quote.sender_pubkey).await? || !inserted {
            return Ok(());
        }
        // KaPosts push: notify the quoted post's author of the quote/repost.
        if let Some(target) = self.content_author_pubkey(&k_quote.content_id).await {
            let snippet =
                crate::push_notify::kachat_snippet(&k_quote.base64_encoded_message).unwrap_or_default();
            // Empty snippet = a plain repost; otherwise the user quoted with commentary.
            let is_plain_repost = snippet.is_empty();
            let body = if is_plain_repost {
                "reposted your post".to_string()
            } else {
                format!("quoted your post: {snippet}")
            };
            let kind = if is_plain_repost { "repost" } else { "quote" };
            crate::push_notify::notify_kaposts(
                &target,
                &k_quote.sender_pubkey,
                "repost",
                kind,
                body,
                Some(k_quote.content_id.clone()),
                transaction_id,
            );
        }
        Ok(())
    }

    /// Save K broadcast to database
    pub async fn save_k_broadcast_to_database(
        &self,
        transaction: &Transaction,
        k_broadcast: KBroadcast,
    ) -> Result<()> {
        let transaction_id = &transaction.transaction_id;

        // Construct the message to verify - it's nickname + profile_image + message
        let profile_image_str = k_broadcast
            .base64_encoded_profile_image
            .as_deref()
            .unwrap_or("");
        let message_to_verify = format!(
            "{}:{}:{}",
            k_broadcast.base64_encoded_nickname,
            profile_image_str,
            k_broadcast.base64_encoded_message
        );

        if let Err(reason) = validate_k_profile(
            &k_broadcast.base64_encoded_nickname,
            k_broadcast.base64_encoded_profile_image.as_deref(),
            &k_broadcast.base64_encoded_message,
        ) {
            info!("Broadcast {} rejected: {}, skipping", transaction_id, reason);
            return Ok(());
        }

        // Verify the signature
        if !self.verify_kaspa_signature(
            &message_to_verify,
            &k_broadcast.sender_signature,
            &k_broadcast.sender_pubkey,
        ) {
            error!(
                "Invalid signature for broadcast {}, skipping",
                transaction_id
            );
            return Ok(()); // Skip broadcasts with invalid signatures
        }

        // Convert hex strings to bytea for database storage
        let transaction_id_bytes = hex::decode(transaction_id)?;
        let sender_pubkey_bytes = hex::decode(&k_broadcast.sender_pubkey)?;
        let sender_signature_bytes = hex::decode(&k_broadcast.sender_signature)?;

        // kachat-audits IDX-031: a broadcast signature is accepted once. Recording it and
        // replacing the profile happen in one transaction; a signature already recorded for a
        // DIFFERENT transaction is a replay (anyone can re-post an old broadcast of someone's,
        // which would revert their profile) and is refused. Re-processing the same transaction
        // stays a no-op, as before. The KaPosts signature claim is in the same transaction.
        let Some(mut db_tx) = self.begin_claimed(&k_broadcast.sender_signature, transaction).await? else {
            return Ok(());
        };
        // One profile per x-only key: two updates by one key on different workers each saw no
        // newer row and both inserted. With this lock the second waits for the first to commit,
        // and its statement (which starts after the lock is held) sees that row.
        lock_pair(&mut db_tx, LOCK_PROFILE, &sender_pubkey_bytes, &[]).await?;
        let first_use = sqlx::query(
            r#"
            INSERT INTO kachat_broadcast_signatures (sender_signature, transaction_id)
            VALUES ($1, $2)
            ON CONFLICT (sender_signature) DO UPDATE SET transaction_id = EXCLUDED.transaction_id
            WHERE kachat_broadcast_signatures.transaction_id = EXCLUDED.transaction_id
            "#,
        )
        .bind(&sender_signature_bytes)
        .bind(&transaction_id_bytes)
        .execute(&mut *db_tx)
        .await?;
        if first_use.rows_affected() == 0 {
            db_tx.commit().await?;
            info!(
                "Broadcast {} reuses a signature already accepted for another transaction (replay), refused",
                transaction_id
            );
            return Ok(());
        }

        // Replace the person's profile, in one statement, unless they already have a NEWER one
        // by block time: a reindex or a catch-up can process an older broadcast after a newer
        // one, and the newest on chain must win whatever the order (kachat-audits IDX-035).
        let result = sqlx::query(
            r#"
            WITH newer AS (
                SELECT 1 AS x FROM k_broadcasts
                WHERE substring(sender_pubkey from 2) = substring($3 from 2)
                  AND transaction_id != $1 AND block_time > $2
                LIMIT 1
            ), deleted AS (
                DELETE FROM k_broadcasts
                WHERE substring(sender_pubkey from 2) = substring($3 from 2) AND transaction_id != $1
                  AND NOT EXISTS (SELECT 1 FROM newer)
                RETURNING transaction_id
            )
            INSERT INTO k_broadcasts (
                transaction_id, block_time, sender_pubkey, sender_signature,
                base64_encoded_nickname, base64_encoded_profile_image, base64_encoded_message,
                nickname_text
            )
            SELECT $1, $2, $3, $4, $5, $6, $7, convert_from(decode($5, 'base64'), 'UTF8')
            WHERE NOT EXISTS (SELECT 1 FROM newer)
            ON CONFLICT (transaction_id) DO NOTHING
            "#,
        )
        .bind(&transaction_id_bytes)
        .bind(transaction.block_time.unwrap_or(0))
        .bind(&sender_pubkey_bytes)
        .bind(&sender_signature_bytes)
        .bind(k_broadcast.base64_encoded_nickname)
        .bind(k_broadcast.base64_encoded_profile_image)
        .bind(k_broadcast.base64_encoded_message)
        .execute(&mut *db_tx)
        .await?;
        db_tx.commit().await?;

        if result.rows_affected() == 0 {
            info!(
                "Broadcast transaction {} already exists or is older than the stored profile, skipping",
                transaction_id
            );
        } else {
            info!(
                "Saved K broadcast: {} (replaced any existing broadcasts for sender)",
                transaction_id
            );
        }
        Ok(())
    }

    /// Save K vote to database
    pub async fn save_k_vote_to_database(
        &self,
        transaction: &Transaction,
        k_vote: KVote,
    ) -> Result<()> {
        let transaction_id = &transaction.transaction_id;

        // Construct the message to verify - it's post_id + vote + mentioned_pubkey
        let message_to_verify = format!(
            "{}:{}:{}",
            k_vote.post_id, k_vote.vote, k_vote.mentioned_pubkey
        );

        // Verify the signature
        if !self.verify_kaspa_signature(
            &message_to_verify,
            &k_vote.sender_signature,
            &k_vote.sender_pubkey,
        ) {
            error!("Invalid signature for vote {}, skipping", transaction_id);
            return Ok(()); // Skip votes with invalid signatures
        }

        // Removal counter-action (fork addition): 'unvote' withdraws the sender's prior
        // upvote/downvote on this post. Delete the matching vote row (and its notification
        // mention); up/down vote counts are computed live, so they drop automatically.
        if k_vote.vote == "unvote" {
            let sender_pubkey_bytes = hex::decode(&k_vote.sender_pubkey)?;
            let post_id_bytes = hex::decode(&k_vote.post_id)?;
            let block_time = transaction.block_time.unwrap_or(0);
            let Some(mut db_tx) = self.begin_claimed(&k_vote.sender_signature, transaction).await? else {
                return Ok(());
            };
            // Last write by block time wins, as for follows: an unvote older than a later vote
            // by this key (parallel workers, a reindex) changes nothing.
            if !Self::relation_is_newest(&mut db_tx, "vote", &sender_pubkey_bytes, &post_id_bytes, "unvote", block_time)
                .await?
            {
                db_tx.commit().await?;
                info!("Unvote {} is older than a later vote on {} by the same key, skipping", transaction_id, k_vote.post_id);
                return Ok(());
            }
            // `block_time <= $3` also spares a newer vote stored before votes were ordered.
            let delete_result = sqlx::query(
                r#"
                WITH deleted_votes AS (
                    DELETE FROM k_votes
                    WHERE post_id = $1
                      AND substring(sender_pubkey from octet_length(sender_pubkey) - 31)
                        = substring($2 from octet_length($2) - 31)
                      AND block_time <= $3
                    RETURNING transaction_id
                )
                DELETE FROM k_mentions
                WHERE content_type = 'vote'
                  AND content_id IN (SELECT transaction_id FROM deleted_votes)
                "#,
            )
            .bind(&post_id_bytes)
            .bind(&sender_pubkey_bytes)
            .bind(block_time)
            .execute(&mut *db_tx)
            .await?;
            db_tx.commit().await?;
            info!(
                "Processed K unvote: {} un-voted {} (removed prior vote, {} mention rows)",
                hex::encode(&sender_pubkey_bytes),
                k_vote.post_id,
                delete_result.rows_affected()
            );
            return Ok(());
        }

        // Store values we need for logging before they're moved
        let post_id_for_log = k_vote.post_id.clone();
        let vote_for_log = k_vote.vote.clone();

        // Extract block time
        let block_time = transaction.block_time.unwrap_or(0);

        // Convert hex strings to bytea for database storage
        let transaction_id_bytes = hex::decode(transaction_id)?;
        let sender_pubkey_bytes = hex::decode(&k_vote.sender_pubkey)?;
        let sender_signature_bytes = hex::decode(&k_vote.sender_signature)?;
        let post_id_bytes = hex::decode(&k_vote.post_id)?;
        let mentioned_pubkey_bytes = hex::decode(&k_vote.mentioned_pubkey)?;

        // Fresh KaChat-only network: index a vote only if it targets indexed KaChat content.
        // This keeps K-network engagement (votes on K-website posts, which are marker-filtered
        // and never stored) out of the database entirely. A vote processed before its post (a
        // parallel worker, a reindex queueing both at once) is parked until the post comes
        // (`TargetMissing`, tx_retry.rs), and given up if it never does.
        let target_author: Option<Vec<u8>> =
            sqlx::query_scalar("SELECT sender_pubkey FROM k_contents WHERE transaction_id = $1 LIMIT 1")
                .bind(&post_id_bytes)
                .fetch_optional(&self.db_pool)
                .await?;
        let Some(target_author) = target_author else {
            return Err(TargetMissing(post_id_bytes).into());
        };
        // The vote's notification row goes to the post's author, and only when the payload names
        // them (by x-only key): a vote can't drop a row into a third party's notifications.
        let notify_author = same_xonly(&mentioned_pubkey_bytes, &target_author);
        if !notify_author {
            debug!(
                "Vote {} names {} but {} is by someone else: no notification row",
                transaction_id, k_vote.mentioned_pubkey, k_vote.post_id
            );
        }

        // Every check passed: claim the signature in the transaction the vote is written in.
        let Some(mut db_tx) = self.begin_claimed(&k_vote.sender_signature, transaction).await? else {
            return Ok(());
        };
        // Last write by block time wins: a vote older than a later unvote by this key changes
        // nothing.
        if !Self::relation_is_newest(&mut db_tx, "vote", &sender_pubkey_bytes, &post_id_bytes, &k_vote.vote, block_time)
            .await?
        {
            db_tx.commit().await?;
            info!("Vote {} is older than a later unvote of {} by the same key, skipping", transaction_id, k_vote.post_id);
            return Ok(());
        }

        // One vote per key per post: a newer vote replaces this key's earlier one (a change of
        // mind, or the same vote again), an older one is dropped. Both in one transaction, so the
        // unique index never sees two.
        let replaced: Vec<(Vec<u8>, String)> = sqlx::query_as(
            r#"
            DELETE FROM k_votes
            WHERE post_id = $1
              AND substring(sender_pubkey from octet_length(sender_pubkey) - 31)
                = substring($2 from octet_length($2) - 31)
              AND block_time <= $3
              AND sender_signature <> $4
            RETURNING transaction_id, vote
            "#,
        )
        .bind(&post_id_bytes)
        .bind(&sender_pubkey_bytes)
        .bind(block_time)
        .bind(&sender_signature_bytes)
        .fetch_all(&mut *db_tx)
        .await?;
        if !replaced.is_empty() {
            let ids: Vec<Vec<u8>> = replaced.iter().map(|(id, _)| id.clone()).collect();
            sqlx::query("DELETE FROM k_mentions WHERE content_type = 'vote' AND content_id = ANY($1)")
                .bind(&ids)
                .execute(&mut *db_tx)
                .await?;
        }
        // Conflicts on the signature (seen before) or on a newer vote by this key: nothing new.
        let inserted = sqlx::query(
            r#"
            INSERT INTO k_votes (
                transaction_id, block_time, sender_pubkey, sender_signature,
                post_id, vote
            ) VALUES ($1, $2, $3, $4, $5, $6)
            ON CONFLICT DO NOTHING
            "#,
        )
        .bind(&transaction_id_bytes)
        .bind(block_time)
        .bind(&sender_pubkey_bytes)
        .bind(&sender_signature_bytes)
        .bind(&post_id_bytes)
        .bind(&k_vote.vote)
        .execute(&mut *db_tx)
        .await?
        .rows_affected()
            > 0;
        if inserted && notify_author {
            sqlx::query(
                "INSERT INTO k_mentions (content_id, content_type, mentioned_pubkey, block_time, sender_pubkey) \
                 VALUES ($1, 'vote', $2, $3, $4)",
            )
            .bind(&transaction_id_bytes)
            .bind(&target_author)
            .bind(block_time)
            .bind(&sender_pubkey_bytes)
            .execute(&mut *db_tx)
            .await?;
        }
        db_tx.commit().await?;

        if !inserted {
            info!(
                "Vote transaction {} already exists or a newer vote by this key does, skipping",
                transaction_id
            );
            return Ok(());
        }
        info!(
            "Saved K vote: {} -> {} ({})",
            transaction_id, post_id_for_log, vote_for_log
        );
        // The same vote again (a second like) changes nothing the author needs to hear about.
        if replaced.iter().any(|(_, vote)| *vote == vote_for_log) {
            return Ok(());
        }
        // KaPosts push: notify the post's author of an up/down vote (skip unvote). Carries the
        // action kind so the push service can honor the like/dislike toggles.
        let vote_action = match vote_for_log.as_str() {
            "upvote" => Some(("like", "vote_up", "liked your post")),
            "downvote" => Some(("dislike", "vote_down", "disliked your post")),
            _ => None,
        };
        if let Some((action, kind, vote_body)) = vote_action {
            crate::push_notify::notify_kaposts(
                &hex::encode(&target_author),
                &k_vote.sender_pubkey,
                action,
                kind,
                vote_body.to_string(),
                Some(post_id_for_log.clone()),
                transaction_id,
            );
        }
        Ok(())
    }

    /// Process K unquote action (fork addition): remove the sender's prior quote/repost of a
    /// content id. Mirrors unfollow/unblock. quotesCount is computed live, so deleting the
    /// k_contents row(s) makes the count drop. k_hashtags cascade via FK; k_mentions are
    /// deleted explicitly (no FK).
    pub async fn process_k_unquote_in_database(
        &self,
        transaction: &Transaction,
        k_unquote: KUnquote,
    ) -> Result<()> {
        let transaction_id = &transaction.transaction_id;

        // Signing string is just the referenced content id.
        if !self.verify_kaspa_signature(
            &k_unquote.content_id,
            &k_unquote.sender_signature,
            &k_unquote.sender_pubkey,
        ) {
            error!(
                "Invalid signature for unquote action {}, skipping",
                transaction_id
            );
            return Ok(());
        }

        let sender_pubkey_bytes = hex::decode(&k_unquote.sender_pubkey)?;
        let content_id_bytes = hex::decode(&k_unquote.content_id)?;
        let Some(mut db_tx) = self.begin_claimed(&k_unquote.sender_signature, transaction).await? else {
            return Ok(());
        };

        // Delete the sender's quote/repost row(s) referencing this content, plus their
        // notification mentions. Hashtags are removed by ON DELETE CASCADE on k_hashtags.
        let delete_result = sqlx::query(
            r#"
            WITH deleted_contents AS (
                DELETE FROM k_contents
                WHERE referenced_content_id = $1
                  AND sender_pubkey = $2
                  AND content_type IN ('quote', 'repost')
                RETURNING transaction_id
            )
            DELETE FROM k_mentions
            WHERE content_type IN ('quote', 'repost')
              AND content_id IN (SELECT transaction_id FROM deleted_contents)
            "#,
        )
        .bind(&content_id_bytes)
        .bind(&sender_pubkey_bytes)
        .execute(&mut *db_tx)
        .await?;
        // A denylisted sender's quotes sit in the archive, where the delete above can't reach
        // them: tombstoned as the author's deletes, so lifting the block or mute doesn't bring
        // them back (author_purge.rs).
        let archived = sqlx::query(crate::author_purge::UNQUOTE_ARCHIVED_SQL)
            .bind(&content_id_bytes)
            .bind(&sender_pubkey_bytes)
            .bind(hex::decode(transaction_id)?)
            .bind(transaction.block_time.unwrap_or(0))
            .bind(xonly_of(&sender_pubkey_bytes))
            .execute(&mut *db_tx)
            .await?
            .rows_affected();
        db_tx.commit().await?;
        if archived > 0 {
            info!("K unquote {}: {} archived quote(s) of a listed author tombstoned", transaction_id, archived);
        }

        info!(
            "Processed K unquote: {} un-quoted {} (removed quote/repost, {} mention rows)",
            hex::encode(&sender_pubkey_bytes),
            k_unquote.content_id,
            delete_result.rows_affected()
        );
        Ok(())
    }

    /// Process a K edit action (§5.7). Applies an author's edit of their own post/reply/quote in
    /// place: overwrites the stored message and stamps `edited_at`, so every read path serves the
    /// edited text. Accepted only when the signature verifies, the target is already indexed and
    /// authored by the same pubkey, and the edit's chain time is within 2h of the ORIGINAL post.
    /// The latest edit by chain time wins (monotonic guard), so out-of-order delivery is safe.
    pub async fn process_k_edit_in_database(
        &self,
        transaction: &Transaction,
        k_edit: KEdit,
    ) -> Result<()> {
        let transaction_id = &transaction.transaction_id;

        // Signature is over "edit:<post_id>:<b64_message>:<mentions_json>" (literal edit: prefix).
        let mentions_json =
            serde_json::to_string(&k_edit.mentioned_pubkeys).unwrap_or_else(|_| "[]".to_string());
        let message_to_verify = format!(
            "edit:{}:{}:{}",
            k_edit.post_id, k_edit.base64_encoded_message, mentions_json
        );
        if !self.verify_kaspa_signature(
            &message_to_verify,
            &k_edit.sender_signature,
            &k_edit.sender_pubkey,
        ) {
            error!("Invalid signature for edit {}, skipping", transaction_id);
            return Ok(());
        }

        // Same content policy as a post: must decode, be non-empty once the marker is stripped,
        // and pass the text-only (anti-image-art) gate.
        if let Err(reason) = validate_kachat_message(&k_edit.base64_encoded_message) {
            info!("Edit {} rejected ({}), skipping", transaction_id, reason);
            return Ok(());
        }
        // At most `MAX_MENTIONS` (the signature, verified above, covers the list as sent).
        let k_edit = KEdit { mentioned_pubkeys: cap_mentions(&k_edit.mentioned_pubkeys), ..k_edit };

        let edit_block_time = transaction.block_time.unwrap_or(0);
        let transaction_id_bytes = hex::decode(transaction_id)?;
        let sender_pubkey_bytes = hex::decode(&k_edit.sender_pubkey)?;
        let sender_signature_bytes = hex::decode(&k_edit.sender_signature)?;
        let post_id_bytes = hex::decode(&k_edit.post_id)?;

        // Look up the target content: original author, original chain time, and content type.
        let original = sqlx::query(
            "SELECT sender_pubkey, block_time, content_type FROM k_contents WHERE transaction_id = $1 LIMIT 1",
        )
        .bind(&post_id_bytes)
        .fetch_optional(&self.db_pool)
        .await?;
        // Not indexed (yet): parked until it is (`TargetMissing`).
        let Some(original) = original else {
            return Err(TargetMissing(post_id_bytes).into());
        };
        let original_author: Vec<u8> = original.get("sender_pubkey");
        let original_time: i64 = original.get("block_time");
        let content_type: String = original.get("content_type");

        // §5.9: an edit is never accepted on a poll — the options are what people voted on, so
        // the question text is frozen too.
        if content_type == "poll" {
            info!(
                "Edit {} targets a poll ({}), which is not editable — skipping",
                transaction_id, k_edit.post_id
            );
            return Ok(());
        }

        // Author-only: an author edits only their own content.
        if original_author != sender_pubkey_bytes {
            info!(
                "Edit {} is not by the author of {}, skipping",
                transaction_id, k_edit.post_id
            );
            return Ok(());
        }

        // Two-hour window, measured from the ORIGINAL post's time (not a previous edit's).
        const EDIT_WINDOW_MS: i64 = 7_200_000;
        if edit_block_time > original_time + EDIT_WINDOW_MS {
            info!(
                "Edit {} is past the 2h window for {}, skipping",
                transaction_id, k_edit.post_id
            );
            return Ok(());
        }

        // Every check passed: claim the signature in the transaction the edit is applied in.
        let Some(mut db_tx) = self.begin_claimed(&k_edit.sender_signature, transaction).await? else {
            return Ok(());
        };

        // Audit row + idempotency (re-processing the same edit tx is a no-op).
        sqlx::query(
            r#"
            INSERT INTO k_edits (
                transaction_id, block_time, sender_pubkey, sender_signature, post_id, base64_encoded_message
            ) VALUES ($1, $2, $3, $4, $5, $6)
            ON CONFLICT (sender_signature) DO NOTHING
            "#,
        )
        .bind(&transaction_id_bytes)
        .bind(edit_block_time)
        .bind(&sender_pubkey_bytes)
        .bind(&sender_signature_bytes)
        .bind(&post_id_bytes)
        .bind(&k_edit.base64_encoded_message)
        .execute(&mut *db_tx)
        .await?;

        // Apply in place. The guard keeps the latest edit by chain time regardless of the order
        // edits are processed in (COALESCE(edited_at, block_time) is the current effective time).
        let applied = sqlx::query(
            r#"
            UPDATE k_contents
            SET base64_encoded_message = $1, edited_at = $2,
                message_text = convert_from(decode($1, 'base64'), 'UTF8')
            WHERE transaction_id = $3 AND ($2 > COALESCE(edited_at, block_time))
            "#,
        )
        .bind(&k_edit.base64_encoded_message)
        .bind(edit_block_time)
        .bind(&post_id_bytes)
        .execute(&mut *db_tx)
        .await?;

        if applied.rows_affected() == 0 {
            db_tx.commit().await?;
            info!(
                "Edit {} superseded by a newer edit of {}, keeping the newer version",
                transaction_id, k_edit.post_id
            );
            return Ok(());
        }

        // Mentions added by the edit (kchat only): notify newly-added pubkeys, but do not
        // re-notify anyone the content already mentioned.
        if k_edit.is_kchat && !k_edit.mentioned_pubkeys.is_empty() {
            let mention_type = match content_type.as_str() {
                "reply" => "reply",
                "quote" => "quote",
                _ => "post",
            };
            for pk_hex in &k_edit.mentioned_pubkeys {
                let pk_bytes = match hex::decode(pk_hex) {
                    Ok(b) => b,
                    Err(_) => continue,
                };
                sqlx::query(
                    r#"
                    INSERT INTO k_mentions (content_id, content_type, mentioned_pubkey, block_time, sender_pubkey)
                    SELECT $1, $2, $3, $4, $5
                    WHERE NOT EXISTS (
                        SELECT 1 FROM k_mentions WHERE content_id = $1 AND mentioned_pubkey = $3
                    )
                    "#,
                )
                .bind(&post_id_bytes)
                .bind(mention_type)
                .bind(&pk_bytes)
                .bind(edit_block_time)
                .bind(&sender_pubkey_bytes)
                .execute(&mut *db_tx)
                .await?;
            }
        }

        db_tx.commit().await?;

        info!(
            "Applied K edit: {} edited {} (editedAt {})",
            transaction_id, k_edit.post_id, edit_block_time
        );
        Ok(())
    }

    /// Process a K delete action (§5.8). Hard-deletes the author's own post/reply/quote so it
    /// disappears from every read path; parent replies/quotes counts recompute live, votes on it
    /// are removed, and a quote whose target is gone renders without its embed. Accepted only when
    /// the signature verifies and the target is indexed and authored by the same pubkey (an
    /// unindexed target can't be checked, so nothing is removed now - rejecting forged deletes).
    /// Every signed delete first leaves a tombstone keyed by (post id, signer): if the post is
    /// indexed later (a reindex replaying it after its delete), its save drops it then (IDX-039).
    /// No time window. Hard-delete is idempotent (a re-seen delete tx removes nothing).
    pub async fn process_k_delete_in_database(
        &self,
        transaction: &Transaction,
        k_delete: KDelete,
    ) -> Result<()> {
        let transaction_id = &transaction.transaction_id;

        // Signature is over "delete:<post_id>" (literal delete: prefix).
        let message_to_verify = format!("delete:{}", k_delete.post_id);
        if !self.verify_kaspa_signature(
            &message_to_verify,
            &k_delete.sender_signature,
            &k_delete.sender_pubkey,
        ) {
            error!("Invalid signature for delete {}, skipping", transaction_id);
            return Ok(());
        }

        let block_time = transaction.block_time.unwrap_or(0);
        let transaction_id_bytes = hex::decode(transaction_id)?;
        let sender_pubkey_bytes = hex::decode(&k_delete.sender_pubkey)?;
        let post_id_bytes = hex::decode(&k_delete.post_id)?;

        // The tombstone first, whether or not the post is indexed yet (IDX-039): a reindex can
        // process the post AFTER its delete, and the post's save then finds this and drops it.
        // Keyed by the signer, so a forged delete only matches the forger's own posts. The
        // signature is claimed in the same transaction.
        let Some(mut db_tx) = self.begin_claimed(&k_delete.sender_signature, transaction).await? else {
            return Ok(());
        };
        sqlx::query(
            "INSERT INTO kachat_delete_tombstones (post_id, sender_pubkey, transaction_id, block_time) \
             VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING",
        )
        .bind(&post_id_bytes)
        .bind(&sender_pubkey_bytes)
        .bind(&transaction_id_bytes)
        .bind(block_time)
        .execute(&mut *db_tx)
        .await?;

        // The target must be indexed and authored by the deleter. Without the original row we can't
        // verify ownership, so an unindexed target is skipped (rejects a forged delete of another's
        // post). The tombstone, the claim, the audit row and the hard delete are one transaction:
        // with the tombstone committed first, an error before the hard delete left the post up
        // for good (a reindex then took the delete as done).
        let original: Option<Vec<u8>> =
            sqlx::query_scalar("SELECT sender_pubkey FROM k_contents WHERE transaction_id = $1 LIMIT 1")
                .bind(&post_id_bytes)
                .fetch_optional(&mut *db_tx)
                .await?;
        let Some(original_author) = original else {
            db_tx.commit().await?;
            info!(
                "Delete {} targets content {} that is not indexed yet; its tombstone drops it if it comes",
                transaction_id, k_delete.post_id
            );
            return Ok(());
        };
        if original_author != sender_pubkey_bytes {
            db_tx.commit().await?;
            info!(
                "Delete {} is not by the author of {}, skipping",
                transaction_id, k_delete.post_id
            );
            return Ok(());
        }

        // Audit tombstone (one row per deleted content id).
        sqlx::query(
            r#"
            INSERT INTO k_deletes (transaction_id, block_time, sender_pubkey, post_id)
            VALUES ($1, $2, $3, $4)
            ON CONFLICT (post_id) DO NOTHING
            "#,
        )
        .bind(&transaction_id_bytes)
        .bind(block_time)
        .bind(&sender_pubkey_bytes)
        .bind(&post_id_bytes)
        .execute(&mut *db_tx)
        .await?;

        let mentions = sqlx::query(crate::author_purge::HARD_DELETE_CONTENT_SQL)
            .bind(&post_id_bytes)
            .bind(&sender_pubkey_bytes)
            .execute(&mut *db_tx)
            .await?
            .rows_affected();
        db_tx.commit().await?;

        info!(
            "Applied K delete: {} deleted {} (removed content + votes + {} mention rows)",
            transaction_id, k_delete.post_id, mentions
        );
        Ok(())
    }

    /// Hard-delete the content row and everything that hangs off it in one statement: its votes
    /// and their "liked your post" notification rows, its own mention rows, a poll's options and
    /// votes, its cached translations and its edits. Replies TO the post and quotes OF it are left
    /// in place (their authors own them); their counts recompute live and a quote whose target is
    /// gone renders without the embed. k_hashtags cascade on the k_contents delete. Data-modifying
    /// CTEs all execute regardless of reference. Callers have checked that `author` wrote the
    /// post. Returns the mention rows removed.
    async fn hard_delete_content(&self, post_id: &[u8], author: &[u8]) -> Result<u64> {
        let deleted = sqlx::query(crate::author_purge::HARD_DELETE_CONTENT_SQL)
            .bind(post_id)
            .bind(author)
            .execute(&self.db_pool)
            .await?;
        Ok(deleted.rows_affected())
    }

    /// Whether this content's own author has signed a delete for it (IDX-039).
    async fn deleted_by_author(&self, transaction: &Transaction, author_hex: &str) -> Result<bool> {
        let post_id = hex::decode(&transaction.transaction_id)?;
        let Ok(author) = hex::decode(author_hex) else { return Ok(false) };
        let hit: Option<i32> = sqlx::query_scalar(crate::author_purge::DELETED_BY_AUTHOR_SQL)
            .bind(&post_id)
            .bind(&author)
            .fetch_optional(&self.db_pool)
            .await?;
        if hit.is_some() {
            info!("Content {} was deleted by its author; not indexed", transaction.transaction_id);
        }
        Ok(hit.is_some())
    }

    /// Asked again AFTER saving: a delete processed at the same moment on another worker may
    /// have looked for the post before it was saved. One of the two always sees the other's
    /// write (each writes, then reads), so the post never survives its own author's delete.
    /// True when the post was dropped: its pushes must not go out (they are sent after this).
    async fn drop_if_deleted(&self, transaction: &Transaction, author_hex: &str) -> Result<bool> {
        if self.deleted_by_author(transaction, author_hex).await? {
            let post_id = hex::decode(&transaction.transaction_id)?;
            let author = hex::decode(author_hex)?;
            self.hard_delete_content(&post_id, &author).await?;
            return Ok(true);
        }
        Ok(false)
    }

    /// Process a poll (§5.9). A poll IS a post: the question is stored in `k_contents` with
    /// content_type `poll` (so it flows through every feed/search path unchanged), and the options
    /// + close time go in `k_polls`. Rejected silently on any validation failure.
    pub async fn process_k_poll_in_database(
        &self,
        transaction: &Transaction,
        k_poll: KPoll,
    ) -> Result<()> {
        let transaction_id = &transaction.transaction_id;

        // Signature is over "poll:<b64_question>:<options_b64_csv>:<closes_at_ms>:<mentions_json>".
        let mentions_json =
            serde_json::to_string(&k_poll.mentioned_pubkeys).unwrap_or_else(|_| "[]".to_string());
        let message_to_verify = format!(
            "poll:{}:{}:{}:{}",
            k_poll.base64_encoded_question,
            k_poll.options_b64_csv,
            k_poll.closes_at_ms,
            mentions_json
        );
        if !self.verify_kaspa_signature(
            &message_to_verify,
            &k_poll.sender_signature,
            &k_poll.sender_pubkey,
        ) {
            error!("Invalid signature for poll {}, skipping", transaction_id);
            return Ok(());
        }

        // The question is a post's message: KaChat marker, non-empty, text-only.
        if let Err(reason) = validate_kachat_message(&k_poll.base64_encoded_question) {
            info!("Poll {} question rejected ({}), skipping", transaction_id, reason);
            return Ok(());
        }
        // At most `MAX_MENTIONS` (the signature, verified above, covers the list as sent).
        let k_poll = KPoll { mentioned_pubkeys: cap_mentions(&k_poll.mentioned_pubkeys), ..k_poll };

        // Options: 2–4, each base64 of 1–40 chars of UTF-8, no two identical (§5.9).
        use base64::{Engine as _, engine::general_purpose};
        let option_b64: Vec<&str> = k_poll.options_b64_csv.split(',').collect();
        if option_b64.len() < 2 || option_b64.len() > 4 {
            info!("Poll {} has {} options (need 2–4), skipping", transaction_id, option_b64.len());
            return Ok(());
        }
        let mut decoded_options: Vec<String> = Vec::with_capacity(option_b64.len());
        for opt in &option_b64 {
            let bytes = match general_purpose::STANDARD.decode(opt.trim()) {
                Ok(b) => b,
                Err(_) => {
                    info!("Poll {} has a non-base64 option, skipping", transaction_id);
                    return Ok(());
                }
            };
            let text = match String::from_utf8(bytes) {
                Ok(t) => t,
                Err(_) => {
                    info!("Poll {} has a non-UTF8 option, skipping", transaction_id);
                    return Ok(());
                }
            };
            let len = text.chars().count();
            if len < 1 || len > 40 {
                info!("Poll {} option length {} out of 1–40, skipping", transaction_id, len);
                return Ok(());
            }
            decoded_options.push(text);
        }
        let mut seen = std::collections::HashSet::new();
        if !decoded_options.iter().all(|o| seen.insert(o.as_str())) {
            info!("Poll {} has duplicate options, skipping", transaction_id);
            return Ok(());
        }

        // closes_at must be after the poll's chain time and within 7 days of it.
        let block_time = transaction.block_time.unwrap_or(0);
        const SEVEN_DAYS_MS: i64 = 604_800_000;
        if k_poll.closes_at_ms <= block_time || k_poll.closes_at_ms > block_time + SEVEN_DAYS_MS {
            info!(
                "Poll {} closes_at {} not in (now, now+7d], skipping",
                transaction_id, k_poll.closes_at_ms
            );
            return Ok(());
        }

        let transaction_id_bytes = hex::decode(transaction_id)?;
        let sender_pubkey_bytes = hex::decode(&k_poll.sender_pubkey)?;
        let sender_signature_bytes = hex::decode(&k_poll.sender_signature)?;

        // Every check passed: claim the signature in the transaction the poll is written in.
        let Some(mut db_tx) = self.begin_claimed(&k_poll.sender_signature, transaction).await? else {
            return Ok(());
        };

        // Store the question as the post content (content_type = 'poll').
        let inserted = sqlx::query(
            r#"
            INSERT INTO k_contents (
                transaction_id, block_time, sender_pubkey, sender_signature,
                base64_encoded_message, message_text, content_type, referenced_content_id
            ) VALUES ($1, $2, $3, $4, $5, convert_from(decode($5, 'base64'), 'UTF8'), 'poll', NULL)
            ON CONFLICT (sender_signature) DO NOTHING
            "#,
        )
        .bind(&transaction_id_bytes)
        .bind(block_time)
        .bind(&sender_pubkey_bytes)
        .bind(&sender_signature_bytes)
        .bind(&k_poll.base64_encoded_question)
        .execute(&mut *db_tx)
        .await?;
        if inserted.rows_affected() == 0 {
            db_tx.commit().await?;
            info!("Poll {} already indexed, skipping", transaction_id);
            self.drop_if_deleted(transaction, &k_poll.sender_pubkey).await?;
            return Ok(());
        }

        // Options + close time. `options` is the raw base64 CSV, decoded client-side.
        sqlx::query(
            r#"
            INSERT INTO k_polls (post_id, options, closes_at, block_time)
            VALUES ($1, $2, $3, $4)
            ON CONFLICT (post_id) DO NOTHING
            "#,
        )
        .bind(&transaction_id_bytes)
        .bind(&k_poll.options_b64_csv)
        .bind(k_poll.closes_at_ms)
        .bind(block_time)
        .execute(&mut *db_tx)
        .await?;

        // Mentions in the question notify like a post's (kchat only). Mirrors the post path.
        if k_poll.is_kchat {
            for pk_hex in &k_poll.mentioned_pubkeys {
                let Ok(pk_bytes) = hex::decode(pk_hex) else { continue };
                sqlx::query(
                    r#"
                    INSERT INTO k_mentions (content_id, content_type, mentioned_pubkey, block_time, sender_pubkey)
                    VALUES ($1, 'post', $2, $3, $4)
                    ON CONFLICT DO NOTHING
                    "#,
                )
                .bind(&transaction_id_bytes)
                .bind(&pk_bytes)
                .bind(block_time)
                .bind(&sender_pubkey_bytes)
                .execute(&mut *db_tx)
                .await?;
            }
        }

        db_tx.commit().await?;

        info!("Saved poll {} with {} options", transaction_id, decoded_options.len());
        // Its author's delete may have come on another worker meanwhile: dropped, no push.
        if self.drop_if_deleted(transaction, &k_poll.sender_pubkey).await? {
            return Ok(());
        }
        // §3a: a poll is a top-level post too; notify the devices watching this author. (A
        // duplicate delivery returned above, so this fires once per poll.)
        crate::push_notify::notify_kaposts_new_post(
            &k_poll.sender_pubkey,
            &k_poll.base64_encoded_question,
            transaction_id,
        );
        Ok(())
    }

    /// Process a poll vote (§5.9). Every valid vote is stored; the current vote per pubkey (the
    /// latest by chain time) is resolved at read time, so replay order does not matter. One
    /// voter's key forms (`02x`, `03x`, `x`) are kept to one at insert time, so a key counts once.
    /// Votes produce no notification and do not count as votes/replies on the post.
    pub async fn process_k_pollvote_in_database(
        &self,
        transaction: &Transaction,
        k_vote: KPollVote,
    ) -> Result<()> {
        let transaction_id = &transaction.transaction_id;

        // Signature is over "pollvote:<poll_id>:<option_index>".
        let message_to_verify =
            format!("pollvote:{}:{}", k_vote.poll_id, k_vote.option_index);
        if !self.verify_kaspa_signature(
            &message_to_verify,
            &k_vote.sender_signature,
            &k_vote.sender_pubkey,
        ) {
            error!("Invalid signature for pollvote {}, skipping", transaction_id);
            return Ok(());
        }

        let poll_id_bytes = hex::decode(&k_vote.poll_id)?;
        // The poll must be indexed; read its option count and close time.
        let poll = sqlx::query("SELECT options, closes_at FROM k_polls WHERE post_id = $1")
            .bind(&poll_id_bytes)
            .fetch_optional(&self.db_pool)
            .await?;
        // Not indexed (yet): parked until it is (`TargetMissing`).
        let Some(poll) = poll else {
            return Err(TargetMissing(poll_id_bytes).into());
        };
        let options_csv: String = poll.get("options");
        let closes_at: i64 = poll.get("closes_at");
        let num_options = options_csv.split(',').count() as i32;

        if k_vote.option_index < 0 || k_vote.option_index >= num_options {
            info!(
                "Pollvote {} index {} out of range 0..{}, skipping",
                transaction_id, k_vote.option_index, num_options
            );
            return Ok(());
        }

        let block_time = transaction.block_time.unwrap_or(0);
        if block_time >= closes_at {
            info!("Pollvote {} arrived after the poll closed, skipping", transaction_id);
            return Ok(());
        }

        let transaction_id_bytes = hex::decode(transaction_id)?;
        let sender_pubkey_bytes = hex::decode(&k_vote.sender_pubkey)?;
        let sender_signature_bytes = hex::decode(&k_vote.sender_signature)?;

        // Every check passed: claim the signature in the transaction the vote is written in.
        let Some(mut db_tx) = self.begin_claimed(&k_vote.sender_signature, transaction).await? else {
            return Ok(());
        };
        // One current vote per voter by x-only key: `02x`, `03x` and bare `x` are one voter, and
        // the read path resolves each stored key form apart. A re-vote still replaces (the latest
        // by chain time wins), so a vote under another form of this key is removed when this one
        // is newer, and this one is dropped when that one is. The lock keeps two forms of one key
        // voting on one poll at the same moment from both getting in.
        let forms = key_forms(&sender_pubkey_bytes);
        lock_pair(&mut db_tx, LOCK_POLLVOTE, &sender_pubkey_bytes, &poll_id_bytes).await?;
        let newer_elsewhere: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM k_poll_votes WHERE poll_id = $1 AND voter_pubkey = ANY($2) \
             AND voter_pubkey <> $3 AND block_time > $4)",
        )
        .bind(&poll_id_bytes)
        .bind(&forms)
        .bind(&sender_pubkey_bytes)
        .bind(block_time)
        .fetch_one(&mut *db_tx)
        .await?;
        if newer_elsewhere {
            db_tx.commit().await?;
            info!(
                "Pollvote {} is older than this voter's vote under another form of the key, skipping",
                transaction_id
            );
            return Ok(());
        }
        sqlx::query(
            "DELETE FROM k_poll_votes WHERE poll_id = $1 AND voter_pubkey = ANY($2) \
             AND voter_pubkey <> $3 AND block_time <= $4",
        )
        .bind(&poll_id_bytes)
        .bind(&forms)
        .bind(&sender_pubkey_bytes)
        .bind(block_time)
        .execute(&mut *db_tx)
        .await?;

        sqlx::query(
            r#"
            INSERT INTO k_poll_votes (
                transaction_id, poll_id, voter_pubkey, option_index, block_time, sender_signature
            ) VALUES ($1, $2, $3, $4, $5, $6)
            ON CONFLICT (sender_signature) DO NOTHING
            "#,
        )
        .bind(&transaction_id_bytes)
        .bind(&poll_id_bytes)
        .bind(&sender_pubkey_bytes)
        .bind(k_vote.option_index)
        .bind(block_time)
        .bind(&sender_signature_bytes)
        .execute(&mut *db_tx)
        .await?;
        db_tx.commit().await?;

        info!("Recorded pollvote {} on poll {}", transaction_id, k_vote.poll_id);
        Ok(())
    }

    /// Process a tip (§5.11). Accepted only when the signature verifies, the tipped content is
    /// indexed with `sender_pubkey = <author_pubkey>`, the tipper is not the author (x-only), and
    /// the transaction, once accepted, pays the author's p2pk address more than 0 (read from the
    /// node, see tips.rs). Stored once per signature in `k_tips` (a later accepted copy that pays
    /// more replaces a smaller one); a new tip pushes the author.
    pub async fn process_k_tip_in_database(
        &self,
        transaction: &Transaction,
        k_tip: crate::tips::KTip,
    ) -> Result<()> {
        self.process_k_tip_mode(transaction, k_tip, BcastMode::Live).await.map(|_| ())
    }

    /// Pending-queue retry of a tip whose outputs the node did not return in time
    /// (kachat-audits IDX-027). `block_hash` is the block that holds it, stored when queued.
    pub async fn retry_tip(&self, transaction: &Transaction, block_hash: &[u8]) -> Result<BcastOutcome> {
        let payload = hex::decode(transaction.payload.as_deref().unwrap_or_default())?;
        let Some(rest) = std::str::from_utf8(&payload).ok().and_then(|p| p.strip_prefix("kchat:1:")) else {
            return Ok(BcastOutcome::Done);
        };
        let parts: Vec<&str> = rest.split(':').collect();
        let Ok(k_tip) = crate::tips::parse_tip_parts(&parts) else {
            return Ok(BcastOutcome::Done);
        };
        self.process_k_tip_mode(transaction, k_tip, BcastMode::Retry(block_hash)).await
    }

    /// A tip, live or from the pending queue. Either way the node is asked once: live, a tip not
    /// accepted yet (or a node that does not answer) is parked in the pending queue
    /// (bcast_pending.rs) instead of being dropped; a retry says `StillUnknown` then.
    async fn process_k_tip_mode(
        &self,
        transaction: &Transaction,
        k_tip: crate::tips::KTip,
        mode: BcastMode<'_>,
    ) -> Result<BcastOutcome> {
        let transaction_id = &transaction.transaction_id;

        // The live gates again: a retry from the pending queue (bcast_pending) comes straight
        // here, so a tip sent while KaPosts was off, or by a blocked author, must stop here too.
        if !FEATURE_KAPOSTS.load(std::sync::atomic::Ordering::Relaxed)
            || is_kaposts_denied(&k_tip.sender_pubkey)
            || is_pubkey_blocked(&k_tip.sender_pubkey)
        {
            if FEATURE_KAPOSTS.load(std::sync::atomic::Ordering::Relaxed) {
                self.drop_denied(transaction, &k_tip.sender_pubkey).await;
            }
            return Ok(BcastOutcome::Done);
        }
        // So must a tombstoned one (live, process_k_transaction has checked it already).
        if matches!(mode, BcastMode::Retry(_)) && self.is_removed(&hex::decode(transaction_id)?).await? {
            info!("Tip {} was removed (kachat_removed_txs), not stored again", transaction_id);
            return Ok(BcastOutcome::Done);
        }

        // Signature is over "tip:<post_id>:<author_pubkey>:<sealed_hex>".
        if !self.verify_kaspa_signature(
            &k_tip.signing_string(),
            &k_tip.sender_signature,
            &k_tip.sender_pubkey,
        ) {
            error!("Invalid signature for tip {}, skipping", transaction_id);
            return Ok(BcastOutcome::Done);
        }

        let (Some(tipper_x), Some(author_x)) = (
            crate::tips::xonly_bytes(&k_tip.sender_pubkey),
            crate::tips::xonly_bytes(&k_tip.author_pubkey),
        ) else {
            info!("Tip {} has a malformed tipper/author key, skipping", transaction_id);
            return Ok(BcastOutcome::Done);
        };
        if tipper_x == author_x {
            info!("Tip {} tips the tipper's own content, skipping", transaction_id);
            return Ok(BcastOutcome::Done);
        }

        // The tipped content must be indexed and authored by <author_pubkey> (same bytes as
        // k_contents.sender_pubkey, which stores the author's key as the payload carried it).
        let post_id_bytes = hex::decode(&k_tip.post_id)?;
        let author_pubkey_bytes = hex::decode(&k_tip.author_pubkey)?;
        // Not indexed (yet): parked until it is (`TargetMissing`); by someone else: dropped.
        let target_author: Option<Vec<u8>> =
            sqlx::query_scalar("SELECT sender_pubkey FROM k_contents WHERE transaction_id = $1 LIMIT 1")
                .bind(&post_id_bytes)
                .fetch_optional(&self.db_pool)
                .await?;
        let Some(target_author) = target_author else {
            return Err(TargetMissing(post_id_bytes).into());
        };
        if target_author != author_pubkey_bytes {
            info!(
                "Tip {} targets {} which is not content by {}, skipping",
                transaction_id, k_tip.post_id, k_tip.author_pubkey
            );
            return Ok(BcastOutcome::Done);
        }

        // The amount: what the outputs pay the author's address, read from the node as the tx
        // was ACCEPTED (getVirtualChainFromBlockV2 from the block that holds it, tips.rs). Output
        // amounts are not in the ingest database. A tx a block merely includes may never be
        // accepted (a double spend: a large tip and a self-payment of the same coin in parallel
        // blocks), so inclusion alone counts nothing.
        let transaction_id_bytes = hex::decode(transaction_id)?;
        let block_hash: Option<Vec<u8>> = match mode {
            BcastMode::Retry(hash) => Some(hash.to_vec()),
            BcastMode::Live => self.block_hash_of(transaction, &transaction_id_bytes).await?,
        };
        let Some(block_hash) = block_hash else {
            info!("Tip {} has no block hash, skipping", transaction_id);
            return Ok(BcastOutcome::Done);
        };
        if !crate::bcast_sender::configured() {
            warn!(
                "Tip {} dropped: no node wRPC URL to read its outputs (--node-url / KASPA_NODE_WBORSH_URL)",
                transaction_id
            );
            return Ok(BcastOutcome::Done);
        }
        let payload = hex::decode(transaction.payload.as_deref().unwrap_or_default())?;
        // Asked once, live or from the pending queue: a tip not accepted yet (usually a few
        // seconds after the block holding it) or a node that does not answer goes to the
        // pending queue (bcast_pending.rs), which asks every second for the first seconds and
        // then with backoff for at least an hour. It used to wait here for up to 10 s, holding
        // the worker.
        let outputs = match crate::tips::fetch_accepted_outputs(&transaction_id_bytes, &block_hash).await {
            Ok(found) => found,
            Err(e) => {
                debug!("Tip {} outputs lookup failed: {e}", transaction_id);
                None
            }
        };
        let Some(outputs) = outputs else {
            return match mode {
                BcastMode::Retry(_) => Ok(BcastOutcome::StillUnknown),
                BcastMode::Live => {
                    crate::bcast_pending::enqueue(
                        &self.db_pool,
                        &transaction_id_bytes,
                        &payload,
                        &block_hash,
                        transaction.block_time.unwrap_or(0),
                    )
                    .await?;
                    info!("Tip {}: not accepted yet (or the node did not answer), queued for retry", transaction_id);
                    Ok(BcastOutcome::Done)
                }
            };
        };
        let amount = crate::tips::amount_paid_to(&outputs, &author_x);
        if amount == 0 {
            info!("Tip {} pays the author nothing, skipping", transaction_id);
            return Ok(BcastOutcome::Done);
        }
        let Ok(amount_i64) = i64::try_from(amount) else {
            info!("Tip {} amount out of range, skipping", transaction_id);
            return Ok(BcastOutcome::Done);
        };

        let block_time = transaction.block_time.unwrap_or(0);
        let sender_pubkey_bytes = hex::decode(&k_tip.sender_pubkey)?;
        let sender_signature_bytes = hex::decode(&k_tip.sender_signature)?;
        // Every check passed, the amount included: only now is the signature claimed, in the
        // transaction the tip is written in. The signature does not cover the payment, so a
        // copy of it in a tx that pays the author nothing is dropped above without burning it,
        // and the real tip still counts.
        let Some(mut db_tx) = self.begin_claimed(&k_tip.sender_signature, transaction).await? else {
            // A copy that pays the author less got here first (a front-run: someone saw the tip
            // in the mempool and sent its payload with a minimal payment). The accepted copy that
            // pays the author the most is the tip.
            if self.replace_smaller_tip(transaction, &sender_signature_bytes, &sender_pubkey_bytes, amount_i64).await? {
                info!(
                    "Tip {} replaces an earlier copy of it that paid the author less: {} sompi to {} for {}",
                    transaction_id, amount, k_tip.author_pubkey, k_tip.post_id
                );
            } else {
                return Ok(BcastOutcome::Done);
            }
            return self.push_tip(&k_tip, mode, block_time, amount, transaction_id);
        };
        // The k_mentions row (content_type 'tip', content_id = the tip tx) lists the tip in the
        // author's KaPosts notifications (get-notifications); written in the same statement so a
        // tip and its notification exist together or not at all.
        let result = sqlx::query(
            r#"
            WITH tip_insert AS (
                INSERT INTO k_tips (
                    transaction_id, block_time, sender_pubkey, sender_signature,
                    post_id, author_pubkey, amount
                ) VALUES ($1, $2, $3, $4, $5, $6, $7)
                ON CONFLICT DO NOTHING
                RETURNING transaction_id, block_time, sender_pubkey, author_pubkey
            )
            INSERT INTO k_mentions (content_id, content_type, mentioned_pubkey, block_time, sender_pubkey)
            SELECT ti.transaction_id, 'tip', ti.author_pubkey, ti.block_time, ti.sender_pubkey
            FROM tip_insert ti
            "#,
        )
        .bind(&transaction_id_bytes)
        .bind(block_time)
        .bind(&sender_pubkey_bytes)
        .bind(&sender_signature_bytes)
        .bind(&post_id_bytes)
        .bind(&author_pubkey_bytes)
        .bind(amount_i64)
        .execute(&mut *db_tx)
        .await?;
        db_tx.commit().await?;
        if result.rows_affected() == 0 {
            info!("Tip {} already indexed, skipping", transaction_id);
            return Ok(BcastOutcome::Done);
        }
        info!(
            "Saved tip {}: {} sompi to {} for {}",
            transaction_id, amount, k_tip.author_pubkey, k_tip.post_id
        );
        self.push_tip(&k_tip, mode, block_time, amount, transaction_id)
    }

    /// The tip signed by `signature` is stored for another transaction that paid the author
    /// less than `amount`: this transaction becomes the tip (its amount, block time and id, the
    /// notification row and the signature claim moved with it). False when no such smaller copy
    /// is stored (this one is the smaller copy, or a repeat). The row is locked first, so two
    /// copies processed at once can't both replace it.
    async fn replace_smaller_tip(
        &self,
        transaction: &Transaction,
        signature: &[u8],
        sender_pubkey: &[u8],
        amount: i64,
    ) -> Result<bool> {
        let tx_id = hex::decode(&transaction.transaction_id)?;
        let block_time = transaction.block_time.unwrap_or(0);
        let mut db_tx = self.db_pool.begin().await?;
        let stored: Option<(Vec<u8>, i64)> =
            sqlx::query_as("SELECT transaction_id, amount FROM k_tips WHERE sender_signature = $1 FOR UPDATE")
                .bind(signature)
                .fetch_optional(&mut *db_tx)
                .await?;
        let Some((old_id, old_amount)) = stored.filter(|(old_id, old_amount)| *old_id != tx_id && *old_amount < amount) else {
            return Ok(false);
        };
        sqlx::query(
            "UPDATE k_tips SET transaction_id = $1, block_time = $2, sender_pubkey = $3, amount = $4 \
             WHERE sender_signature = $5",
        )
        .bind(&tx_id)
        .bind(block_time)
        .bind(sender_pubkey)
        .bind(amount)
        .bind(signature)
        .execute(&mut *db_tx)
        .await?;
        sqlx::query("UPDATE k_mentions SET content_id = $1, block_time = $2 WHERE content_type = 'tip' AND content_id = $3")
            .bind(&tx_id)
            .bind(block_time)
            .bind(&old_id)
            .execute(&mut *db_tx)
            .await?;
        sqlx::query("UPDATE kachat_used_signatures SET transaction_id = $1 WHERE sender_signature = $2")
            .bind(&tx_id)
            .bind(signature)
            .execute(&mut *db_tx)
            .await?;
        db_tx.commit().await?;
        debug!("Tip copy {} ({} sompi) replaced by {}", hex::encode(&old_id), old_amount, transaction.transaction_id);
        Ok(true)
    }

    /// The author's push for a stored tip.
    fn push_tip(
        &self,
        k_tip: &crate::tips::KTip,
        mode: BcastMode<'_>,
        block_time: i64,
        amount: u64,
        transaction_id: &str,
    ) -> Result<BcastOutcome> {
        // KaPosts push to the author (PUSH_EXTENSIONS.md §3, kind "tip") - not for a tip a late
        // retry saved: by then the payment push has told them, and it is history.
        let late = matches!(mode, BcastMode::Retry(_))
            && crate::bcast_pending::now_ms() - block_time > crate::bcast_pending::PUSH_MAX_AGE_MS;
        if late {
            return Ok(BcastOutcome::Done);
        }
        crate::push_notify::notify_kaposts(
            &k_tip.author_pubkey,
            &k_tip.sender_pubkey,
            "tip",
            "tip",
            format!("tipped your post: {} KAS", crate::tips::format_kas(amount)),
            Some(k_tip.post_id.clone()),
            transaction_id,
        );
        Ok(BcastOutcome::Done)
    }

    /// Personal-mode helper: the operator blocked `pubkey_bytes` on-chain, and its denylist entry
    /// is committed (with the k_blocks row, so the block always takes effect). Archives, purges
    /// and tombstones all of that author's already-indexed content, as the panel's denylist add
    /// does (author_purge.rs); their on-chain unblock restores the archive
    /// (`operator_unblock_target`). Tried at once, `TRIES` times if a concurrent write fails the
    /// REPEATABLE READ transaction, and again in the background (`purge_later`): a second pass for
    /// what other workers stored meanwhile, and the retry of a purge that failed. A start purges
    /// every listed author once more, so a restart before the retry loses nothing.
    async fn operator_block_target(&self, pubkey_bytes: &[u8]) {
        let pubkey_hex = hex::encode(pubkey_bytes);
        let first = async {
            crate::author_purge::ensure_archive(&self.db_pool).await?;
            crate::author_purge::purge_if_listed(&self.db_pool, pubkey_bytes, crate::bcast_pending::now_ms()).await
        }
        .await;
        match first {
            Ok(Some((archived, purged))) => {
                info!("Operator on-chain block of {}: purged {} rows, {} archived until the unblock", pubkey_hex, purged, archived)
            }
            Ok(None) => info!("Operator on-chain block of {}: unblocked again before its purge", pubkey_hex),
            Err(e) => warn!("Operator on-chain block of {}: purge failed ({}), retried in the background", pubkey_hex, e),
        }
        purge_later(self.db_pool.clone(), pubkey_bytes.to_vec());
    }

    /// Personal-mode helper: the operator's on-chain unblock. Removes the denylist entry and puts
    /// back what the block archived, tombstones lifted, as the panel's denylist remove does. The
    /// archive is kept while the author's address is blocked or timed out, or another form of the
    /// key is listed.
    async fn operator_unblock_target(&self, pubkey_bytes: &[u8], pubkey_hex: &str) -> Result<()> {
        crate::author_purge::ensure_archive(&self.db_pool).await?;
        let mut tx = crate::author_purge::begin_restore(&self.db_pool).await?;
        sqlx::query("DELETE FROM kachat_kaposts_denylist WHERE pubkey = $1")
            .bind(pubkey_bytes)
            .execute(&mut *tx)
            .await?;
        let restored = if is_pubkey_blocked(pubkey_hex) {
            None
        } else {
            crate::author_purge::restore(&mut tx, xonly_of(pubkey_bytes)).await?
        };
        tx.commit().await?;
        match restored {
            Some(r) => info!(
                "Operator on-chain unblock: restored {} archived rows of {}, {} tombstones lifted",
                r.total(),
                pubkey_hex,
                r.untombstoned
            ),
            None => info!(
                "Operator on-chain unblock: archive of {} kept (address blocked or timed out, or another key form listed)",
                pubkey_hex
            ),
        }
        Ok(())
    }

    /// Process K block action (block/unblock) in database
    pub async fn process_k_block_in_database(
        &self,
        transaction: &Transaction,
        k_block: KBlock,
    ) -> Result<()> {
        let transaction_id = &transaction.transaction_id;

        // Construct the message to verify - it's blocking_action + blocked_user_pubkey
        let message_to_verify = format!(
            "{}:{}",
            k_block.blocking_action, k_block.blocked_user_pubkey
        );

        // Verify the signature
        if !self.verify_kaspa_signature(
            &message_to_verify,
            &k_block.sender_signature,
            &k_block.sender_pubkey,
        ) {
            error!(
                "Invalid signature for block action {}, skipping",
                transaction_id
            );
            return Ok(()); // Skip block actions with invalid signatures
        }

        // Extract block time
        let block_time = transaction.block_time.unwrap_or(0);

        // Convert hex strings to bytea for database storage
        let sender_pubkey_bytes = hex::decode(&k_block.sender_pubkey)?;
        let blocked_user_pubkey_bytes = hex::decode(&k_block.blocked_user_pubkey)?;

        // Last write by block time wins (kachat-audits IDX-035): an older block or unblock
        // processed after a newer opposing one (a reindex, a catch-up) changes nothing. The
        // signature claim, this guard and the write share one transaction.
        let Some(mut db_tx) = self.begin_claimed(&k_block.sender_signature, transaction).await? else {
            return Ok(());
        };
        if !Self::relation_is_newest(
            &mut db_tx,
            "block",
            &sender_pubkey_bytes,
            relation_target(&blocked_user_pubkey_bytes),
            &k_block.blocking_action,
            block_time,
        )
        .await?
        {
            db_tx.commit().await?;
            info!("Block action {} is older than a later one for the same pair, skipping", transaction_id);
            return Ok(());
        }

        match k_block.blocking_action.as_str() {
            "block" => {
                let transaction_id_bytes = hex::decode(transaction_id)?;
                let sender_signature_bytes = hex::decode(&k_block.sender_signature)?;

                // Insert block record (skip if same sender already blocked this user)
                let result = sqlx::query(
                    r#"
                    INSERT INTO k_blocks (
                        transaction_id, block_time, sender_pubkey, sender_signature,
                        blocking_action, blocked_user_pubkey
                    ) VALUES ($1, $2, $3, $4, $5, $6)
                    ON CONFLICT (sender_pubkey, (substring(blocked_user_pubkey from 2)))
                    DO NOTHING
                    "#,
                )
                .bind(&transaction_id_bytes)
                .bind(block_time)
                .bind(&sender_pubkey_bytes)
                .bind(&sender_signature_bytes)
                .bind(&k_block.blocking_action)
                .bind(&blocked_user_pubkey_bytes)
                .execute(&mut *db_tx)
                .await?;
                // Personal mode: the operator's own block lists the target in the same
                // transaction, so it takes effect even when the purge below fails (it is
                // retried; a reindex would skip this transaction).
                let operator = is_kaposts_operator(&k_block.sender_pubkey);
                if operator {
                    sqlx::query(
                        "INSERT INTO kachat_kaposts_denylist (pubkey, kind, added_at) VALUES ($1, 'block', $2) \
                         ON CONFLICT (pubkey) DO UPDATE SET kind = 'block'",
                    )
                    .bind(&blocked_user_pubkey_bytes)
                    .bind(block_time)
                    .execute(&mut *db_tx)
                    .await?;
                }
                db_tx.commit().await?;

                if result.rows_affected() == 0 {
                    info!(
                        "Block already exists: {} already blocked {} (keeping original), skipping",
                        hex::encode(&sender_pubkey_bytes),
                        hex::encode(&blocked_user_pubkey_bytes)
                    );
                } else {
                    info!(
                        "Saved K block: {} blocked {}",
                        hex::encode(&sender_pubkey_bytes),
                        hex::encode(&blocked_user_pubkey_bytes)
                    );
                }

                // Personal mode: if the blocker is THIS indexer's operator, mirror the block
                // into the denylist: stop storing the target's content now, and purge it.
                if operator {
                    add_kaposts_denied(&k_block.blocked_user_pubkey);
                    self.operator_block_target(&blocked_user_pubkey_bytes).await;
                    info!(
                        "Operator on-chain block: denylisted + purged author {}",
                        k_block.blocked_user_pubkey
                    );
                }
            }
            "unblock" => {
                // Delete any existing "block" record for the same sender and blocked user
                let delete_result = sqlx::query(
                    r#"
                    DELETE FROM k_blocks
                    WHERE sender_pubkey = $1
                    AND substring(blocked_user_pubkey from 2) = substring($2 from 2)
                    AND blocking_action = 'block'
                    AND block_time <= $3
                    "#,
                )
                .bind(&sender_pubkey_bytes)
                .bind(&blocked_user_pubkey_bytes)
                .bind(block_time)
                .execute(&mut *db_tx)
                .await?;
                db_tx.commit().await?;

                info!(
                    "Processed K unblock: {} unblocked {} (deleted {} existing block records)",
                    hex::encode(&sender_pubkey_bytes),
                    hex::encode(&blocked_user_pubkey_bytes),
                    delete_result.rows_affected()
                );

                // Personal mode: operator's on-chain unblock removes the target from the denylist
                // (their future content is indexed again; re-indexing backfills what was skipped).
                if is_kaposts_operator(&k_block.sender_pubkey) {
                    self.operator_unblock_target(&blocked_user_pubkey_bytes, &k_block.blocked_user_pubkey)
                        .await?;
                    remove_kaposts_denied(&k_block.blocked_user_pubkey);
                    info!(
                        "Operator on-chain unblock: removed author {} from denylist",
                        k_block.blocked_user_pubkey
                    );
                }
            }
            _ => {
                error!("Invalid blocking_action: {}", k_block.blocking_action);
                return Err(anyhow::anyhow!(
                    "Invalid blocking_action: {}",
                    k_block.blocking_action
                ));
            }
        }

        Ok(())
    }

    /// Process K follow action (follow/unfollow) in database
    pub async fn process_k_follow_in_database(
        &self,
        transaction: &Transaction,
        k_follow: KFollow,
    ) -> Result<()> {
        let transaction_id = &transaction.transaction_id;

        // Construct the message to verify - it's following_action + followed_user_pubkey
        let message_to_verify = format!(
            "{}:{}",
            k_follow.following_action, k_follow.followed_user_pubkey
        );

        // Verify the signature
        if !self.verify_kaspa_signature(
            &message_to_verify,
            &k_follow.sender_signature,
            &k_follow.sender_pubkey,
        ) {
            error!(
                "Invalid signature for follow action {}, skipping",
                transaction_id
            );
            return Ok(()); // Skip follow actions with invalid signatures
        }

        // Extract block time
        let block_time = transaction.block_time.unwrap_or(0);

        // Convert hex strings to bytea for database storage
        let sender_pubkey_bytes = hex::decode(&k_follow.sender_pubkey)?;
        let followed_user_pubkey_bytes = hex::decode(&k_follow.followed_user_pubkey)?;
        // Every form of the follower's key (`02x`, `03x`, bare `x`): one follower.
        let sender_forms = key_forms(&sender_pubkey_bytes);

        match k_follow.following_action.as_str() {
            "follow" => {
                let transaction_id_bytes = hex::decode(transaction_id)?;
                let sender_signature_bytes = hex::decode(&k_follow.sender_signature)?;

                // Fresh KaChat-only network: index a follow only if it involves a KaChat
                // identity — i.e. the follower OR the followed user has authored KaChat
                // content. Pure K-network follows (neither party posts on KaChat) never enter
                // the DB. (Unfollow below always runs its delete regardless.)
                let kachat_related = sqlx::query(
                    "SELECT 1 FROM k_contents WHERE sender_pubkey = $1 OR sender_pubkey = $2 LIMIT 1",
                )
                .bind(&sender_pubkey_bytes)
                .bind(&followed_user_pubkey_bytes)
                .fetch_optional(&self.db_pool)
                .await?
                .is_some();
                if !kachat_related {
                    info!(
                        "Follow {} involves no KaChat identity, skipping",
                        transaction_id
                    );
                    return Ok(());
                }
                // Every check passed: the signature claim, the ordering guard and the write
                // share one transaction. Last write by block time wins (kachat-audits IDX-035).
                let Some(mut db_tx) = self.begin_claimed(&k_follow.sender_signature, transaction).await? else {
                    return Ok(());
                };
                if !Self::relation_is_newest(
                    &mut db_tx,
                    "follow",
                    &sender_pubkey_bytes,
                    relation_target(&followed_user_pubkey_bytes),
                    "follow",
                    block_time,
                )
                .await?
                {
                    db_tx.commit().await?;
                    info!("Follow {} is older than a later unfollow of the same person, skipping", transaction_id);
                    return Ok(());
                }
                // Already followed under another form of the follower's key: the unique index
                // only knows the key as written, so check every form (the lock keeps two forms
                // following at the same moment from both getting in).
                lock_pair(&mut db_tx, LOCK_FOLLOW, &sender_pubkey_bytes, relation_target(&followed_user_pubkey_bytes)).await?;
                let follows_already: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM k_follows WHERE sender_pubkey = ANY($1) \
                     AND substring(followed_user_pubkey from 2) = substring($2 from 2))",
                )
                .bind(&sender_forms)
                .bind(&followed_user_pubkey_bytes)
                .fetch_one(&mut *db_tx)
                .await?;

                // Insert follow record (skip if same sender already follows this user). The
                // k_mentions row (content_type 'follow', content_id = the follow tx) lists the
                // follow in the followed user's KaPosts notifications (get-notifications); written
                // in the same statement, as for tips, so a repeat follow adds neither.
                let result = sqlx::query(
                    r#"
                    WITH follow_insert AS (
                        INSERT INTO k_follows (
                            transaction_id, block_time, sender_pubkey, sender_signature,
                            following_action, followed_user_pubkey
                        ) SELECT $1, $2, $3, $4, $5, $6 WHERE NOT $7
                        ON CONFLICT (sender_pubkey, (substring(followed_user_pubkey from 2)))
                        DO NOTHING
                        RETURNING transaction_id, block_time, sender_pubkey, followed_user_pubkey
                    )
                    INSERT INTO k_mentions (content_id, content_type, mentioned_pubkey, block_time, sender_pubkey)
                    SELECT fi.transaction_id, 'follow', fi.followed_user_pubkey, fi.block_time, fi.sender_pubkey
                    FROM follow_insert fi
                    "#,
                )
                .bind(&transaction_id_bytes)
                .bind(block_time)
                .bind(&sender_pubkey_bytes)
                .bind(&sender_signature_bytes)
                .bind(&k_follow.following_action)
                .bind(&followed_user_pubkey_bytes)
                .bind(follows_already)
                .execute(&mut *db_tx)
                .await?;
                db_tx.commit().await?;

                if result.rows_affected() == 0 {
                    info!(
                        "Follow already exists: {} already follows {} (keeping original), skipping",
                        hex::encode(&sender_pubkey_bytes),
                        hex::encode(&followed_user_pubkey_bytes)
                    );
                } else {
                    info!(
                        "Saved K follow: {} followed {}",
                        hex::encode(&sender_pubkey_bytes),
                        hex::encode(&followed_user_pubkey_bytes)
                    );
                    // KaPosts push: notify the followed user.
                    crate::push_notify::notify_kaposts(
                        &k_follow.followed_user_pubkey,
                        &k_follow.sender_pubkey,
                        "follow",
                        "follow",
                        "followed you".to_string(),
                        None,
                        transaction_id,
                    );
                }
            }
            "unfollow" => {
                // Last write by block time wins (kachat-audits IDX-035): an unfollow older than
                // a later follow of the same person changes nothing.
                let Some(mut db_tx) = self.begin_claimed(&k_follow.sender_signature, transaction).await? else {
                    return Ok(());
                };
                if !Self::relation_is_newest(
                    &mut db_tx,
                    "follow",
                    &sender_pubkey_bytes,
                    relation_target(&followed_user_pubkey_bytes),
                    "unfollow",
                    block_time,
                )
                .await?
                {
                    db_tx.commit().await?;
                    info!("Unfollow {} is older than a later follow of the same person, skipping", transaction_id);
                    return Ok(());
                }
                // Delete the follow for the same sender (any form of the key) and followed user,
                // unless it is newer, and its notification row with it (as an unvote does).
                let deleted: i64 = sqlx::query_scalar(
                    r#"
                    WITH deleted_follows AS (
                        DELETE FROM k_follows
                        WHERE sender_pubkey = ANY($1)
                        AND substring(followed_user_pubkey from 2) = substring($2 from 2)
                        AND following_action = 'follow'
                        AND block_time <= $3
                        RETURNING transaction_id
                    ),
                    deleted_mentions AS (
                        DELETE FROM k_mentions
                        WHERE content_type = 'follow'
                          AND content_id IN (SELECT transaction_id FROM deleted_follows)
                    )
                    SELECT COUNT(*) FROM deleted_follows
                    "#,
                )
                .bind(&sender_forms)
                .bind(&followed_user_pubkey_bytes)
                .bind(block_time)
                .fetch_one(&mut *db_tx)
                .await?;
                db_tx.commit().await?;

                info!(
                    "Processed K unfollow: {} unfollowed {} (deleted {} existing follow records)",
                    hex::encode(&sender_pubkey_bytes),
                    hex::encode(&followed_user_pubkey_bytes),
                    deleted
                );
            }
            _ => {
                error!("Invalid following_action: {}", k_follow.following_action);
                return Err(anyhow::anyhow!(
                    "Invalid following_action: {}",
                    k_follow.following_action
                ));
            }
        }

        Ok(())
    }

    /// Opens the database transaction a signed KaPosts action is written in, its signature
    /// claimed in it first. None when this signature already came in another tx: a copy of a
    /// signed action, which must not apply again (the transaction rolls back). The same tx seen
    /// again (another block, a retry) is still fresh. Call it only once the signature has
    /// verified and every other check has passed, right before the write: a copy dropped by a
    /// check (a tip that pays the author nothing, an edit past its window) must not claim the
    /// signature and so make the real action read as the replay. The claim commits with the
    /// write. An action an ordering guard then refuses (older than a newer one by the same key)
    /// still commits the claim: it is the real one, and its signature stays used.
    ///
    /// Also None for a copy of an older K-network action (kachat-audits, fourth pass, P2 #7): K
    /// signs the same strings KaChat verifies for follows, blocks, profiles, votes and quotes,
    /// so anyone could put a user's old `k:1:` action into a new `kchat:1:` transaction, where
    /// it verified and, being newer, won (a profile reverted, a follow or block flipped). A
    /// signature a `k:1:` transaction carried at least `K_REPLAY_MIN_AGE_MS` before this one's
    /// block time (`kachat_k_signatures`, filled by the notify trigger and the reindex walk) is
    /// refused. Not claimed: it is not this user's KaChat action.
    async fn begin_claimed(
        &self,
        signature_hex: &str,
        transaction: &Transaction,
    ) -> Result<Option<sqlx::Transaction<'static, sqlx::Postgres>>> {
        let transaction_id = &transaction.transaction_id;
        let signature = hex::decode(signature_hex)?;
        let tx_id = hex::decode(transaction_id)?;
        let k_seen: Option<i64> =
            sqlx::query_scalar("SELECT block_time FROM kachat_k_signatures WHERE sender_signature = $1")
                .bind(&signature)
                .fetch_optional(&self.db_pool)
                .await?;
        if let Some(k_seen) = k_seen.filter(|k_seen| is_k_replay(*k_seen, transaction.block_time.unwrap_or(0))) {
            warn!(
                "KaPosts tx {}: its signature was used on the K network {} s earlier, a copied K action; skipping",
                transaction_id,
                (transaction.block_time.unwrap_or(0) - k_seen) / 1000
            );
            return Ok(None);
        }
        let mut db_tx = self.db_pool.begin().await?;
        let first: Option<Vec<u8>> = sqlx::query_scalar(
            r#"
            WITH ins AS (
                INSERT INTO kachat_used_signatures (sender_signature, transaction_id)
                VALUES ($1, $2)
                ON CONFLICT (sender_signature) DO NOTHING
                RETURNING transaction_id
            )
            SELECT transaction_id FROM ins
            UNION ALL
            SELECT transaction_id FROM kachat_used_signatures WHERE sender_signature = $1
            LIMIT 1
            "#,
        )
        .bind(&signature)
        .bind(&tx_id)
        .fetch_optional(&mut *db_tx)
        .await?;
        // Another worker committed it while this statement ran, after its snapshot: read it now.
        let first = match first {
            Some(first) => first,
            None => {
                sqlx::query_scalar(
                    "SELECT transaction_id FROM kachat_used_signatures WHERE sender_signature = $1",
                )
                .bind(&signature)
                .fetch_one(&mut *db_tx)
                .await?
            }
        };
        if first != tx_id {
            warn!(
                "KaPosts signature in tx {} was already used by tx {}: a replayed action, skipping",
                transaction_id,
                hex::encode(&first)
            );
            return Ok(None);
        }
        Ok(Some(db_tx))
    }

    /// kachat-audits IDX-035: records `action` as the newest for (kind, sender, target) and says
    /// whether it is. False when a later action for the same pair is already known, under any
    /// form of the sender's key (`02x`, `03x`, bare `x`), so the caller changes nothing: whatever
    /// order a reindex, a catch-up or parallel workers process transactions in, the last one on
    /// chain wins. A tie (same block time) lets the later processed one through, which for the
    /// same transaction is the idempotent re-run. `target` is the pair's other side as stored:
    /// `relation_target` of a pubkey for follows and blocks, the post id for votes. Runs in the
    /// caller's transaction, after its signature claim.
    async fn relation_is_newest(
        conn: &mut sqlx::PgConnection,
        kind: &str,
        sender_pubkey: &[u8],
        target: &[u8],
        action: &str,
        block_time: i64,
    ) -> Result<bool> {
        let r = sqlx::query(
            r#"
            WITH newer AS (
                SELECT 1 FROM kachat_relation_last
                WHERE kind = $1 AND sender_pubkey = ANY($6) AND target_xonly = $3 AND block_time > $5
                LIMIT 1
            )
            INSERT INTO kachat_relation_last (kind, sender_pubkey, target_xonly, action, block_time)
            SELECT $1, $2, $3, $4, $5 WHERE NOT EXISTS (SELECT 1 FROM newer)
            ON CONFLICT (kind, sender_pubkey, target_xonly) DO UPDATE
                SET action = EXCLUDED.action, block_time = EXCLUDED.block_time
                WHERE kachat_relation_last.block_time <= EXCLUDED.block_time
            "#,
        )
        .bind(kind)
        .bind(sender_pubkey)
        .bind(target)
        .bind(action)
        .bind(block_time)
        .bind(key_forms(sender_pubkey))
        .execute(&mut *conn)
        .await?;
        Ok(r.rows_affected() > 0)
    }

    /// A transaction dropped for its denied sender. A blocked or timed-out address's is
    /// tombstoned (`tombstone`): the address blocklist and timeouts are for good. A denylisted
    /// (blocked or muted) author's is not, so removing the author lets the restart catch-up or a
    /// reindex store it; until then each delivery is dropped again here. Nor is it remembered as
    /// a reindex's consumed row, which a later reindex would count as done.
    async fn drop_denied(&self, transaction: &Transaction, pubkey_hex: &str) {
        if is_pubkey_blocked(pubkey_hex) {
            self.tombstone(&transaction.transaction_id).await;
        } else if transaction.recovered {
            let Ok(tx_id) = hex::decode(&transaction.transaction_id) else {
                return;
            };
            if let Err(e) = sqlx::query("DELETE FROM kachat_recovered_transactions WHERE transaction_id = $1")
                .bind(tx_id)
                .execute(&self.db_pool)
                .await
            {
                warn!("Cannot forget recovered {}: {}", transaction.transaction_id, e);
            }
        }
    }

    /// Mark a transaction dropped for its blocked or timed-out sender as removed
    /// (`kachat_removed_txs`), so it stays out once the block or timeout ends: a reindex or the
    /// restart catch-up would store it otherwise. A failure is only logged.
    async fn tombstone(&self, transaction_id: &str) {
        let Ok(tx_id) = hex::decode(transaction_id) else {
            return;
        };
        if let Err(e) = sqlx::query(
            "INSERT INTO kachat_removed_txs (transaction_id, removed_at) VALUES ($1, $2) \
             ON CONFLICT (transaction_id) DO NOTHING",
        )
        .bind(tx_id)
        .bind(crate::bcast_pending::now_ms())
        .execute(&self.db_pool)
        .await
        {
            warn!("Cannot tombstone {}: {}", transaction_id, e);
        }
    }

    /// Whether the operator removed this transaction's content (`kachat_removed_txs`, written by
    /// the admin API when it deletes a post or a room message). A removed transaction is never
    /// stored again, whatever delivers it once more: the startup catch-up, a reindex, a retry.
    async fn is_removed(&self, transaction_id_bytes: &[u8]) -> Result<bool> {
        Ok(sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM kachat_removed_txs WHERE transaction_id = $1)",
        )
        .bind(transaction_id_bytes)
        .fetch_one(&self.db_pool)
        .await?)
    }
}

/// The background passes of an operator's on-chain block (`operator_block_target`): first
/// `SECOND_PASS` after it, then, while a pass fails, again with a growing wait (up to 10 min,
/// `PURGE_LATER_PASSES` in all). Stops once a pass ran, or the author is no longer listed.
fn purge_later(pool: DbPool, pubkey: Vec<u8>) {
    tokio::spawn(async move {
        let mut wait = SECOND_PASS;
        for _ in 0..PURGE_LATER_PASSES {
            tokio::time::sleep(wait).await;
            match crate::author_purge::purge_if_listed(&pool, &pubkey, crate::bcast_pending::now_ms()).await {
                Ok(Some((archived, purged))) => {
                    if purged > 0 {
                        info!(
                            "Operator on-chain block of {}: a later pass purged {} rows, {} archived",
                            hex::encode(&pubkey),
                            purged,
                            archived
                        );
                    }
                    return;
                }
                Ok(None) => return,
                Err(e) => {
                    warn!("Operator on-chain block of {}: purge failed again ({}), retrying", hex::encode(&pubkey), e);
                    wait = (wait * 2).min(std::time::Duration::from_secs(600));
                }
            }
        }
        error!("Operator on-chain block of {}: purge gave up; the next start purges it", hex::encode(&pubkey));
    });
}

/// The processes reread the denylist about every 15 s: the second pass of a block runs this long
/// after the first (as the admin's blocklist and timeouts do).
const SECOND_PASS: std::time::Duration = std::time::Duration::from_secs(20);

/// Background passes of an operator's block before it waits for the next start (about 6 hours).
const PURGE_LATER_PASSES: u32 = 40;

/// The x-only key of a pubkey's bytes: the last 32 of a compressed `02/03 || x`, a bare `x` as
/// it is. Other lengths as given.
fn xonly_of(pk: &[u8]) -> &[u8] {
    if pk.len() == 33 { &pk[1..] } else { pk }
}

/// Whether two pubkeys (bytes, any form) are the same key.
fn same_xonly(a: &[u8], b: &[u8]) -> bool {
    xonly_of(a) == xonly_of(b)
}

/// Every form one key is written in: bare `x`, `02 || x` and `03 || x`, plus the key as given
/// when it is none of those (a malformed key only matches itself).
fn key_forms(pk: &[u8]) -> Vec<Vec<u8>> {
    let x = xonly_of(pk);
    if x.len() != 32 {
        return vec![pk.to_vec()];
    }
    let mut forms = vec![x.to_vec(), [&[2u8][..], x].concat(), [&[3u8][..], x].concat()];
    if !forms.iter().any(|f| f == pk) {
        forms.push(pk.to_vec());
    }
    forms
}

/// A follow's or block's target as `kachat_relation_last` stores it: `substring(pk from 2)`,
/// the x-only part of the compressed key the payload carries.
fn relation_target(pk: &[u8]) -> &[u8] {
    pk.get(1..).unwrap_or_default()
}

/// Advisory-lock namespaces for `lock_pair` ("KF" follows, "KP" poll votes, "KB" profiles).
const LOCK_FOLLOW: i32 = 0x4B46_0001;
const LOCK_POLLVOTE: i32 = 0x4B50_0001;
const LOCK_PROFILE: i32 = 0x4B42_0001;

/// The second key of a `lock_pair` lock: FNV-1a over the x-only key and the target. A collision
/// only makes two unrelated writes wait for each other.
fn pair_lock_key(pubkey: &[u8], target: &[u8]) -> i32 {
    let mut h: u32 = 0x811C_9DC5;
    for b in xonly_of(pubkey).iter().chain(target) {
        h ^= u32::from(*b);
        h = h.wrapping_mul(0x0100_0193);
    }
    h as i32
}

/// Serialises writes for one (x-only key, target) pair across workers until the caller's
/// transaction ends: the insert-time checks that treat every form of a key as one person read,
/// then write, and two forms of one key landing at once must not both pass.
async fn lock_pair(conn: &mut sqlx::PgConnection, namespace: i32, pubkey: &[u8], target: &[u8]) -> Result<()> {
    sqlx::query("SELECT pg_advisory_xact_lock($1, $2)")
        .bind(namespace)
        .bind(pair_lock_key(pubkey, target))
        .execute(&mut *conn)
        .await?;
    Ok(())
}

/// x-only part of a compressed pubkey hex (`02`/`03` + 64 hex), lowercased; other shapes as-is.
fn xonly_hex(pk: &str) -> String {
    let pk = pk.trim().to_lowercase();
    match pk.get(2..) {
        Some(xonly) if pk.len() == 66 => xonly.to_string(),
        _ => pk,
    }
}

/// Who gets a mention push: each mentioned pubkey once per x-only key, never the author, never
/// `skip`. Returned as given (lowercased) — the push service matches on x-only too.
fn mention_push_targets(
    sender_pubkey: &str,
    mentioned_pubkeys: &[String],
    skip: Option<&str>,
) -> Vec<String> {
    let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
    seen.insert(xonly_hex(sender_pubkey));
    if let Some(skip) = skip {
        seen.insert(xonly_hex(skip));
    }
    mentioned_pubkeys
        .iter()
        .map(|pk| pk.trim().to_lowercase())
        .filter(|pk| !pk.is_empty() && seen.insert(xonly_hex(pk)))
        .collect()
}

#[cfg(test)]
mod mention_push_tests {
    use super::*;

    const X1: &str = "1111111111111111111111111111111111111111111111111111111111111111";
    const X2: &str = "2222222222222222222222222222222222222222222222222222222222222222";
    const X3: &str = "3333333333333333333333333333333333333333333333333333333333333333";

    #[test]
    fn dedupes_on_xonly_and_skips_author_and_parent() {
        let mentioned = vec![
            format!("02{X2}"),
            format!("03{X2}"), // same person as above (parity differs)
            format!("02{X1}"), // the author mentioning themself
            format!("02{X3}"), // the reply's parent author
        ];
        let author = format!("03{X1}");
        let parent = format!("03{X3}");
        assert_eq!(
            mention_push_targets(&author, &mentioned, Some(&parent)),
            vec![format!("02{X2}")]
        );
    }

    #[test]
    fn no_mentions_no_targets() {
        assert!(mention_push_targets(&format!("02{X1}"), &[], None).is_empty());
    }
}

#[cfg(test)]
mod broadcast_channel_tests {
    use super::*;

    // One test mutates the process-global runtime set in sequence (reset at the end) so it's correct
    // regardless of test parallelism.
    #[test]
    fn room_pictures_are_found() {
        let jpeg = format!("/9j/4AAQSkZJRgABAQAAAQABAAD{}", "A".repeat(120));
        for content in [
            r#"{"type":"file","name":"photo.jpg","mimeType":"image/jpeg","content":"data:image/jpeg;base64,/9j/4AAQ"}"#.to_string(),
            // A file message pasted into a reply's text, as seen in #kaspa.
            r#"{"type":"reply","replyToId":"82d9","text":"{\"type\":\"file\",\"content\":\"DATA:IMAGE/png;base64,iVBOR\"}"}"#.to_string(),
            format!("look {jpeg}"),
            format!("iVBORw0KGgoAAAANSUhEUgAA{}", "B".repeat(110)),
        ] {
            assert!(carries_image(&content), "{content}");
        }
        for content in [
            "hello /9j/ that is short",
            "https://example.com/9j/abc.png",
            r#"{"type":"file","name":"voice.webm","mimeType":"audio/webm","content":"data:audio/webm;base64,GkXf"}"#,
            r#"{"type":"reply","text":"nice picture","replyToPreview":"photo.jpg"}"#,
        ] {
            assert!(!carries_image(content), "{content}");
        }
        // The marker by chance inside a voice note's base64, as sent and with JSON's escaped
        // slashes: no picture.
        let run = format!("GkXfo59ChoEBQveBAULygQRC{}/9j/{}", "Q".repeat(40), "Z".repeat(150));
        let voice = format!(r#"{{"type":"file","mimeType":"audio/webm","content":"data:audio/webm;base64,{run}"}}"#);
        assert!(!carries_image(&voice));
        assert!(!carries_image(&voice.replace('/', "\\/")));
        // A picture hidden behind JSON escapes is still found.
        let escaped = format!(r#"{{"type":"reply","text":"\/9j\/4AAQSkZJRgABAQAAAQABAAD{}"}}"#, "A".repeat(120));
        assert!(carries_image(&escaped), "{escaped}");
        // A base64 character or two before the marker, MIME line breaks, a raw image part.
        let jpeg_body = format!("4AAQSkZJRgABAQAAAQABAAD{}", "A".repeat(120));
        for content in [
            format!("x/9j/{jpeg_body}"),
            format!("look: Ab+/9j/{jpeg_body}"),
            format!(r#"{{"type":"reply","text":"QQ/9j/{jpeg_body}"}}"#),
            format!("/9j/4AAQSkZJRgABAQAAAQABAAD{}\r\n{}\r\n{}", "A".repeat(49), "B".repeat(76), "C".repeat(40)),
            format!(r#"{{"type":"reply","text":"/9j/4AAQ{}\n{}\n{}"}}"#, "A".repeat(68), "B".repeat(76), "C".repeat(40)),
            r#"{"type":"file","name":"photo-2of6.jpg","mimeType":"image/jpeg","mediaPart":{"id":"ab","index":2,"count":6},"content":"AAAA"}"#.to_string(),
            r#"{"type":"file","mimeType":"IMAGE\/png","content":"AAAA"}"#.to_string(),
            format!(r#"{{"type":"file","mimeType":"application/octet-stream","content":"data:application/octet-stream;base64,/9j/{jpeg_body}"}}"#),
        ] {
            assert!(carries_image(&content), "{content}");
        }
        // A voice note's own line breaks don't move the chance marker to a run start.
        let wrapped = format!("data:audio/webm;base64,GkXf{}\\r\\n{}/9j/{}", "Q".repeat(72), "Q".repeat(20), "Z".repeat(150));
        assert!(!carries_image(&format!(r#"{{"type":"file","mimeType":"audio/webm","content":"{wrapped}"}}"#)));
        assert!(!carries_image("data: a text that says /9j/ and image is a word"));
        let dotted = r#"{"type":"reply","text":"go to kasanova\u002eapp"}"#;
        assert!(!has_kasanova_link(dotted));
        assert!(gate_texts(dotted).iter().any(|t| has_kasanova_link(t)));
    }

    #[test]
    fn kasanova_links_are_found() {
        for text in [
            "bet $250M https://cdn.kasanova.io/social/images/2649/d1f7.jpg",
            "https://kasanova.app",
            "see KASANOVA.IO now",
            "(www.Kasanova.io)",
            // A room reply, as stored.
            r#"{"type":"reply","replyToId":"df66","text":"You could see https:\/\/kasanova.app"}"#,
        ] {
            assert!(has_kasanova_link(text), "{text}");
        }
        for text in [
            "#kasanova Hey 👋",
            "I just tipped you from Kasanova ☺️",
            "https://x.com/kasanovawallet/status/2125764257887498696",
            "notkasanova.io",
            "kasanova.",
        ] {
            assert!(!has_kasanova_link(text), "{text}");
        }
    }

    #[test]
    fn kasanova_games_tags_are_found() {
        for text in [
            "\u{2060}Link Dots · moves · complete\n\nMoves 30 · Score 1570\n#KasanovaGames v1 · 33e959d8-8804-47b9-b4f0-8e012a36d93f",
            "Chess · computer-medium · loss #kasanovagames",
            "#KASANOVAGAMES",
            "gg (#KasanovaGames)",
            // v2: no hash, signed with the game id.
            "\u{2060}Link Dots · level-9 · complete\n\nMoves 5 · Points 5750 · Score 760\nKasanovaGames v2 · a07a7265-e25a-404f-93d7-3d406830e142",
            "\u{2060}Minesweeper · run · complete\n\nPoints 1241\nKasanovaGames v2 · b4e1d8c9-eb95-43a0-86a1-04aaef52b757",
            "2048 · classic · game-over\nkasanovagames V12 · 30760236-C2CE-4755-9367-1230BF5A8B94",
        ] {
            assert!(has_kasanova_games_tag(text), "{text}");
        }
        for text in [
            "KasanovaGames v1 without the hash",
            "KasanovaGames v2 is out, try it",
            "KasanovaGames v2 · not-a-game-id",
            "#KasanovaGamesFan",
            "#KasanovaGames_v2",
            "#kasanova games",
            "#kasanova Hey 👋",
        ] {
            assert!(!has_kasanova_games_tag(text), "{text}");
        }
    }

    #[test]
    fn channel_is_tracked_rules() {
        // Not configured (None) -> the compile-time defaults.
        set_broadcast_channels_reset_to_default_for_test();
        assert!(channel_is_tracked("kaspa"));
        assert!(channel_is_tracked("kaspa-hebrew"));
        assert!(!channel_is_tracked("not-a-default-room"));

        // Configured with an explicit list -> exact membership (defaults NOT implied).
        set_broadcast_channels(vec!["kaspa".to_string(), "my-new-room".to_string()]);
        assert!(channel_is_tracked("kaspa"));
        assert!(channel_is_tracked("my-new-room"));
        assert!(!channel_is_tracked("kaspa-hebrew")); // a default, but not in the configured list

        // Configured empty -> index nothing (not the defaults).
        set_broadcast_channels(Vec::new());
        assert!(channel_is_tracked("kplay-arcade"));
        assert!(!channel_is_tracked("kaspa"));
        assert!(!channel_is_tracked("my-new-room"));

        // Reset to not-configured so other tests / real runs are unaffected.
        set_broadcast_channels_reset_to_default_for_test();
    }

    #[test]
    fn kaplay_and_public_chats_switch_apart() {
        use std::sync::atomic::Ordering::Relaxed;
        FEATURE_BROADCASTS.store(false, Relaxed);
        assert!(room_switched_on("chess-arena") && room_switched_on("kplay-arcade"));
        assert!(!room_switched_on("kaspa"));
        FEATURE_BROADCASTS.store(true, Relaxed);
        FEATURE_KAPLAY.store(false, Relaxed);
        assert!(!room_switched_on("chess-bots") && room_switched_on("kaspa"));
        FEATURE_KAPLAY.store(true, Relaxed);
    }

    // Helper: put the runtime set back to None (not configured). Only the test needs this — the
    // real refresher only ever moves it to Some(...).
    fn set_broadcast_channels_reset_to_default_for_test() {
        if let Ok(mut guard) = BROADCAST_CHANNELS_RUNTIME.write() {
            *guard = None;
        }
    }
}

#[cfg(test)]
mod content_validation_tests {
    use super::*;
    use base64::{Engine as _, engine::general_purpose};

    /// Base64 of the KaChat marker followed by `body` — the wire form `validate_kachat_message` sees.
    fn encode(body: &str) -> String {
        let mut s = String::new();
        s.push_str(KACHAT_MARKER);
        s.push_str(body);
        general_purpose::STANDARD.encode(s.as_bytes())
    }

    #[test]
    fn accepts_normal_text() {
        // Latin, CJK, Arabic, emoji, and a stray bullet/box char in real prose all pass.
        assert!(validate_kachat_message(&encode("Just a normal post about Kaspa! 🚀")).is_ok());
        assert!(validate_kachat_message(&encode("你好，欢迎来到 KaChat")).is_ok());
        assert!(validate_kachat_message(&encode("مرحبا بكم في كاشات")).is_ok());
        assert!(validate_kachat_message(&encode("Roadmap ► phase 1 ● done, phase 2 ○ next")).is_ok());
        // Plain repost (marker only, empty body) passes.
        assert!(validate_kachat_message(&encode("")).is_ok());
    }

    #[test]
    fn rejects_braille_image_art() {
        let art: String = std::iter::repeat('⣿').take(200).collect();
        assert_eq!(
            validate_kachat_message(&encode(&art)),
            Err("image-like art (drawing glyphs) not allowed")
        );
    }

    #[test]
    fn rejects_block_element_art() {
        // A grid of block glyphs with newlines, like the reported bitcoin "ASCII" art.
        let art = "████░░░░▓▓▓▓\n".repeat(20);
        assert_eq!(
            validate_kachat_message(&encode(&art)),
            Err("image-like art (drawing glyphs) not allowed")
        );
    }

    #[test]
    fn ratio_guard_spares_mostly_text() {
        // 40 drawing glyphs but dwarfed by 500 chars of text (~7%) -> under the ratio -> allowed.
        let body = format!("{}{}", "a".repeat(500), "─".repeat(40));
        assert!(validate_kachat_message(&encode(&body)).is_ok());
    }

    #[test]
    fn count_guard_spares_tiny_glyph_runs() {
        // Under MIN_ART_GLYPHS even at 100% ratio -> too small to be a picture -> allowed.
        let small: String = std::iter::repeat('█').take(20).collect();
        assert!(validate_kachat_message(&encode(&small)).is_ok());
    }

    #[test]
    fn is_image_art_helper_matches_broadcast_shapes() {
        // The shared helper the broadcast path uses: glyph art trips, real broadcast payloads don't.
        assert!(is_image_art(&"⣿".repeat(200)));
        assert!(is_image_art(&"█▀▄░▒▓".repeat(30)));
        // Plain text, a JSON reaction/reply envelope, and a base64 audio blob all pass.
        assert!(!is_image_art("Ahoj je tu niekto zo Slovenska ??"));
        assert!(!is_image_art("{\"type\":\"reaction\",\"emoji\":\"❤️\",\"targetTxId\":\"abc123\"}"));
        assert!(!is_image_art(&format!("data:audio/webm;base64,{}", "A".repeat(5000))));
    }
}

#[cfg(test)]
mod k_profile_validation_tests {
    use super::*;
    use base64::{Engine as _, engine::general_purpose};

    fn b64(s: &[u8]) -> String {
        general_purpose::STANDARD.encode(s)
    }

    #[test]
    fn accepts_a_normal_profile() {
        assert!(validate_k_profile(&b64("Alice".as_bytes()), Some(&b64(b"\x89PNG")), &b64(b"hi")).is_ok());
        assert!(validate_k_profile(&b64(b""), None, &b64(b"")).is_ok());
    }

    #[test]
    fn rejects_what_sql_cannot_decode() {
        assert!(validate_k_profile("%%%%", None, &b64(b"hi")).is_err());
        assert!(validate_k_profile(&b64(&[0xff, 0xfe]), None, &b64(b"hi")).is_err());
        assert!(validate_k_profile(&b64(b"Al\0ice"), None, &b64(b"hi")).is_err(), "NUL (IDX-022)");
        assert!(validate_k_profile(&b64(b"a"), Some("not base64!"), &b64(b"hi")).is_err());
        assert!(validate_k_profile(&b64(b"a"), None, "%%").is_err());
        let long = "x".repeat(MAX_K_NICKNAME_CHARS + 1);
        assert!(validate_k_profile(&b64(long.as_bytes()), None, &b64(b"hi")).is_err());
    }
}

#[cfg(test)]
mod address_blocklist_tests {
    use super::*;

    #[test]
    fn a_blocked_address_covers_its_rooms_and_its_kaposts_key() {
        let x = "ab".repeat(32);
        set_address_blocklist(vec!["kaspa:qblocked".to_string()], vec![x.clone()]);
        assert!(is_address_blocked(" KASPA:QBLOCKED "));
        assert!(!is_address_blocked("kaspa:qother"));
        // A compressed key (02/03 || x) and the bare x-only key are the same author.
        assert!(is_pubkey_blocked(&format!("02{x}")));
        assert!(is_pubkey_blocked(&format!("03{}", x.to_uppercase())));
        assert!(!is_pubkey_blocked(&format!("02{}", "cd".repeat(32))));
        set_address_blocklist(Vec::new(), Vec::new());
        assert!(!is_pubkey_blocked(&format!("02{x}")));
    }
}

#[cfg(test)]
mod kaplay_room_tests {
    use super::*;

    #[test]
    fn a_kaplay_room_keeps_only_what_its_boards_read() {
        let arcade = r#"{"type":"arcade","v":1,"game":"snake","score":42}"#;
        let duel = r#"{"type":"chess_t","v":1,"t":"duel-1","a":"join"}"#;
        let bot = r#"{"a":"result","bot":3,"type":"chess_bot","v":2}"#;
        // #kplay-arcade is the one KaPlay room: all three kinds (KPLAY_ONE_ROOM.md).
        for content in [arcade, duel, bot] {
            assert_eq!(kaplay_content_ok("kplay-arcade", content), Ok(()), "{content}");
        }
        assert_eq!(kaplay_content_ok("chess-arena", duel), Ok(()));
        assert!(kaplay_content_ok("chess-arena", bot).is_err());
        assert!(kaplay_content_ok("chess-arena", arcade).is_err());
        assert_eq!(kaplay_content_ok("chess-bots", bot), Ok(()));
        assert!(kaplay_content_ok("chess-bots", duel).is_err());
        // Not an object, no type, a type that is not a string, an unknown type: dropped.
        for content in ["gm", "", "[1,2]", r#""arcade""#, r#"{"v":1}"#, r#"{"type":7}"#, r#"{"type":"reaction"}"#] {
            assert!(kaplay_content_ok("kplay-arcade", content).is_err(), "{content}");
        }
        // 32 KB at most, padding included.
        let fits = format!(r#"{{"type":"arcade","pad":"{}"}}"#, "x".repeat(MAX_KAPLAY_CONTENT_BYTES - 30));
        assert!(fits.len() <= MAX_KAPLAY_CONTENT_BYTES);
        assert_eq!(kaplay_content_ok("kplay-arcade", &fits), Ok(()));
        let too_big = format!(r#"{{"type":"arcade","pad":"{}"}}"#, "x".repeat(MAX_KAPLAY_CONTENT_BYTES));
        assert!(kaplay_content_ok("kplay-arcade", &too_big).is_err());
        // Every KaPlay room has its kinds; a chat room takes anything.
        for room in KAPLAY_ROOMS {
            assert!(kaplay_room_types(room).is_some(), "{room}");
        }
        assert_eq!(kaplay_content_ok("kaspa", "gm"), Ok(()));
        assert_eq!(kaplay_content_ok("kaspa", &"x".repeat(100_000)), Ok(()));
    }
}

#[cfg(test)]
mod key_form_tests {
    use super::*;

    #[test]
    fn the_three_forms_of_a_key_are_one_key() {
        let x = [7u8; 32];
        let c02 = [&[2u8][..], &x].concat();
        let c03 = [&[3u8][..], &x].concat();
        for pk in [&x[..], &c02[..], &c03[..]] {
            let forms = key_forms(pk);
            assert_eq!(forms.len(), 3);
            assert!(forms.contains(&x.to_vec()) && forms.contains(&c02) && forms.contains(&c03));
            assert_eq!(xonly_of(pk), &x[..]);
            assert!(same_xonly(pk, &c03));
            // The lock key is the same for every form, so two forms serialise.
            assert_eq!(pair_lock_key(pk, b"poll"), pair_lock_key(&x, b"poll"));
        }
        assert!(!same_xonly(&c02, &[&[2u8][..], &[8u8; 32]].concat()));
        assert_ne!(pair_lock_key(&x, b"poll-a"), pair_lock_key(&x, b"poll-b"));
        // A malformed key only matches itself; an odd prefix byte keeps the key as given too.
        assert_eq!(key_forms(&[1, 2, 3]), vec![vec![1, 2, 3]]);
        let c04 = [&[4u8][..], &x].concat();
        assert!(key_forms(&c04).contains(&c04));
        // A relation target is what `substring(pk from 2)` stores.
        assert_eq!(relation_target(&c02), &x[..]);
        assert_eq!(relation_target(&[]), &[] as &[u8]);
    }

    #[test]
    fn other_services_kinds_are_not_unknown() {
        for kind in ["comm", "gcomm", "dm", "profile", "name", "pay", "self_stash", "gctl", "handshake"] {
            assert!(OTHER_SERVICES_ACTIONS.contains(&kind), "{kind}");
        }
        // The processor's own kinds are never on the list.
        for kind in ["post", "reply", "vote", "quote", "follow", "block", "broadcast", "tip", "poll", "pollvote"] {
            assert!(!OTHER_SERVICES_ACTIONS.contains(&kind), "{kind}");
        }
    }
}

/// ROOM_MESSAGE_DELETES.md against a real Postgres: `KACHAT_TEST_DB=postgres://… cargo test
/// room_deletes -- --ignored`. Uses its own tables in a fresh schema.
#[cfg(test)]
mod room_delete_tests {
    use super::*;

    const ROOM: &str = "kaspa";

    fn id(n: u8) -> Vec<u8> {
        vec![n; 32]
    }

    fn hexid(n: u8) -> String {
        hex::encode(id(n))
    }

    async fn store(p: &KProtocolProcessor, n: u8, room: &str, sender: &str, content: &str) -> Option<bool> {
        let envelope = crate::push_notify::room_envelope_target(content);
        p.store_room_message(&id(n), room, sender, content, n as i64, &envelope).await.unwrap()
    }

    async fn stored(p: &KProtocolProcessor) -> Vec<u8> {
        let rows: Vec<Vec<u8>> = sqlx::query_scalar("SELECT transaction_id FROM kachat_broadcasts ORDER BY id")
            .fetch_all(&p.db_pool)
            .await
            .unwrap();
        rows.into_iter().map(|t| t[0]).collect()
    }

    #[tokio::test]
    #[ignore]
    async fn room_deletes() {
        let url = std::env::var("KACHAT_TEST_DB").expect("KACHAT_TEST_DB");
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .after_connect(|conn, _| {
                Box::pin(async move {
                    sqlx::query("SET search_path TO room_delete_test").execute(conn).await.map(|_| ())
                })
            })
            .connect(&url)
            .await
            .unwrap();
        for sql in [
            "DROP SCHEMA IF EXISTS room_delete_test CASCADE",
            "CREATE SCHEMA room_delete_test",
            "CREATE TABLE kachat_broadcasts (id BIGSERIAL PRIMARY KEY, transaction_id BYTEA UNIQUE NOT NULL, \
             block_time BIGINT NOT NULL, channel VARCHAR(36) NOT NULL, sender_address TEXT NOT NULL, content TEXT NOT NULL, \
             target_tx BYTEA)",
            "CREATE TABLE kachat_room_deletes (transaction_id BYTEA PRIMARY KEY, target_tx BYTEA NOT NULL, \
             channel VARCHAR(36) NOT NULL, sender_address TEXT NOT NULL, block_time BIGINT NOT NULL, \
             applied BOOLEAN NOT NULL DEFAULT false)",
        ] {
            sqlx::query(sql).execute(&pool).await.unwrap();
        }
        let p = KProtocolProcessor::new(pool);
        let del = |n: u8| format!(r#"{{"type":"delete","targetTxId":"{}"}}"#, hexid(n));
        let react = |n: u8| format!(r#"{{"emoji":"👍","type":"reaction","targetTxId":"{}","action":"add"}}"#, hexid(n));
        let edit = |n: u8| format!(r#"{{"targetTxId":"{}","text":"fixed","type":"edit"}}"#, hexid(n));

        // Target first: the delete removes it, its reactions (in any case) and edits; the delete
        // row stays; a later reaction on it is not stored. A plain message naming the id stays.
        assert_eq!(store(&p, 1, ROOM, "alice", "hello").await, Some(true));
        store(&p, 2, ROOM, "bob", &react(1).replace(&hexid(1), &hexid(1).to_uppercase())).await;
        store(&p, 3, ROOM, "alice", &edit(1)).await;
        store(&p, 4, ROOM, "carol", &format!("see {}", hexid(1))).await;
        assert_eq!(stored(&p).await, [1, 2, 3, 4]);
        assert_eq!(store(&p, 5, ROOM, "alice", &del(1)).await, Some(true));
        assert_eq!(stored(&p).await, [4, 5]);
        assert_eq!(store(&p, 6, ROOM, "bob", &react(1)).await, None);
        // A repeat of the delete changes nothing.
        assert_eq!(store(&p, 5, ROOM, "alice", &del(1)).await, Some(false));

        // Delete first: kept, then the target is not stored and a reaction that came between
        // them is removed.
        store(&p, 7, ROOM, "alice", &del(8)).await;
        store(&p, 9, ROOM, "bob", &react(8)).await;
        assert_eq!(stored(&p).await, [4, 5, 7, 9]);
        assert_eq!(store(&p, 8, ROOM, "alice", "secret").await, None);
        assert_eq!(stored(&p).await, [4, 5, 7]);

        // Another sender's delete, or one sent in another room, removes nothing: before the
        // target or after it.
        store(&p, 10, ROOM, "alice", "mine").await;
        store(&p, 11, ROOM, "mallory", &del(10)).await;
        store(&p, 12, "other-room", "alice", &del(10)).await;
        store(&p, 13, ROOM, "mallory", &del(14)).await;
        assert_eq!(store(&p, 14, ROOM, "alice", "also mine").await, Some(true));
        assert_eq!(stored(&p).await, [4, 5, 7, 10, 11, 12, 13, 14]);
        // ...and a reaction on that message is still stored.
        assert_eq!(store(&p, 15, ROOM, "bob", &react(10)).await, Some(true));

        // KaPlay's rooms take no deletes.
        let stamp = r#"{"type":"arcade","v":1}"#;
        assert_eq!(store(&p, 16, "kplay-arcade", "alice", stamp).await, Some(true));
        assert_eq!(store(&p, 17, "kplay-arcade", "alice", &del(16)).await, None);
        assert_eq!(stored(&p).await, [4, 5, 7, 10, 11, 12, 13, 14, 15, 16]);

        // A blocked, timed-out or tombstoned sender: only a delete of their own message stored
        // in this room goes through, kept bare.
        let target = hexid(14);
        for (target, room, sender) in [
            (None, ROOM, "alice"),
            (Some(hexid(99)), ROOM, "alice"),
            (Some(target.clone()), ROOM, "mallory"),
            (Some(target.clone()), "other-room", "alice"),
        ] {
            assert_eq!(p.denied_sender_delete(target.as_deref(), room, sender).await.unwrap(), None, "{target:?} {room} {sender}");
        }
        let bare = p.denied_sender_delete(Some(&target), ROOM, "alice").await.unwrap().unwrap();
        assert_eq!(bare, del(14));
        let sent = format!(r#"{{"type":"delete","targetTxId":"{target}","text":"anything else"}}"#);
        assert_eq!(crate::push_notify::room_envelope_target(&sent), crate::push_notify::room_envelope_target(&bare));
        assert_eq!(store(&p, 18, ROOM, "alice", &bare).await, Some(true));
        assert_eq!(stored(&p).await, [4, 5, 7, 10, 11, 12, 13, 15, 16, 18]);
        let kept: String = sqlx::query_scalar("SELECT content FROM kachat_broadcasts WHERE transaction_id = $1")
            .bind(id(18))
            .fetch_one(&p.db_pool)
            .await
            .unwrap();
        assert_eq!(kept, del(14));
    }
}

#[cfg(test)]
mod retraction_tests {
    use super::*;

    fn parsed(payload: &str) -> KActionType {
        // The parser keeps no state; the pool is never connected.
        let pool = sqlx::postgres::PgPoolOptions::new().connect_lazy("postgres://localhost/none").unwrap();
        KProtocolProcessor::new(pool).parse_k_protocol_payload(payload).unwrap()
    }

    #[tokio::test]
    async fn only_retractions_pass_a_denied_author() {
        let (pk, sig, id) = ("02".to_string() + &"a".repeat(64), "b".repeat(128), "c".repeat(64));
        let cases = [
            (format!("kchat:1:delete:{pk}:{sig}:{id}"), true),
            (format!("kchat:1:unquote:{pk}:{sig}:{id}"), true),
            (format!("kchat:1:vote:{pk}:{sig}:{id}:unvote:{pk}"), true),
            (format!("kchat:1:follow:{pk}:{sig}:unfollow:{pk}"), true),
            (format!("kchat:1:block:{pk}:{sig}:unblock:{pk}"), true),
            (format!("kchat:1:vote:{pk}:{sig}:{id}:upvote:{pk}"), false),
            (format!("kchat:1:vote:{pk}:{sig}:{id}:downvote:{pk}"), false),
            (format!("kchat:1:follow:{pk}:{sig}:follow:{pk}"), false),
            (format!("kchat:1:block:{pk}:{sig}:block:{pk}"), false),
            (format!("kchat:1:post:{pk}:{sig}:aGk=:[]"), false),
            (format!("kchat:1:reply:{pk}:{sig}:{id}:aGk=:[]"), false),
            (format!("kchat:1:quote:{pk}:{sig}:{id}:aGk=:{pk}"), false),
            (format!("kchat:1:edit:{pk}:{sig}:{id}:aGk=:[]"), false),
            (format!("kchat:1:poll:{pk}:{sig}:aGk=:YQ==,Yg==:1:[]"), false),
            (format!("kchat:1:pollvote:{pk}:{sig}:{id}:1"), false),
            (format!("kchat:1:broadcast:{pk}:{sig}:aGk=::aGk="), false),
        ];
        for (payload, retraction) in &cases {
            assert_eq!(retracts_only(&parsed(payload)), *retraction, "{payload}");
            assert_eq!(payload_retracts_only(payload.as_bytes()), *retraction, "{payload}");
        }
        // The catch-up reads only the start of a tombstoned payload.
        let long = format!("kchat:1:vote:{pk}:{sig}:{id}:unvote:{pk}");
        assert!(payload_retracts_only(&long.as_bytes()[..long.len() - 10]));
        // Room messages: a sender delete only.
        let del = format!(r#"kchat:1:bcast:kaspa:{{"type":"delete","targetTxId":"{id}"}}"#);
        assert!(payload_retracts_only(del.as_bytes()));
        assert!(payload_retracts_only(del.replacen("kchat:1:", "ciph_msg:1:", 1).as_bytes()));
        for other in [
            format!(r#"kchat:1:bcast:kaspa:{{"type":"edit","targetTxId":"{id}","text":"x"}}"#),
            format!(r#"kchat:1:bcast:kaspa:{{"type":"delete","targetTxId":"nope"}}"#),
            "kchat:1:bcast:kaspa:hello".to_string(),
            "kchat:1:comm:whatever".to_string(),
            "k:1:delete:x".to_string(),
        ] {
            assert!(!payload_retracts_only(other.as_bytes()), "{other}");
        }
    }

    #[test]
    fn a_reaction_carries_a_short_emoji_only() {
        let react = |emoji: &str| format!(r#"{{"type":"reaction","targetTxId":"ab","emoji":{emoji},"action":"add"}}"#);
        for ok in [react(r#""👍""#), react(r#""👨‍👩‍👧‍👦""#), react(&format!(r#""{}""#, "x".repeat(MAX_REACTION_EMOJI_CHARS)))] {
            assert!(reaction_emoji_ok(&ok), "{ok}");
        }
        for long in [react(&format!(r#""{}""#, "x".repeat(MAX_REACTION_EMOJI_CHARS + 1))), react("[1]"), react("{}")] {
            assert!(!reaction_emoji_ok(&long), "{long}");
        }
        // Not a reaction, or one without an emoji: not this gate's.
        assert!(reaction_emoji_ok(&format!(r#"{{"type":"reply","emoji":"{}"}}"#, "x".repeat(500))));
        assert!(reaction_emoji_ok(r#"{"type":"reaction","targetTxId":"ab","action":"remove"}"#));
        assert!(reaction_emoji_ok("plain text"));
    }

    #[test]
    fn only_a_voice_note_gets_the_audio_cap() {
        let voice = r#"{"type":"file","name":"voice.webm","mimeType":"audio/webm","content":"DATA:audio/webm;base64,GkXf"}"#;
        assert!(is_audio_message(voice));
        assert!(is_audio_message(r#"{"type":"file","content":"data:audio/webm;codecs=opus;base64,GkXf+/==\r\nAAAA"}"#));
        for text in [
            "data:audio is what I typed".to_string(),
            r#"{"type":"reply","text":"data:audio/webm;base64,AAAA"}"#.to_string(),
            r#"{"type":"file","content":"see data:audio/webm"}"#.to_string(),
            // A voice note carrying a long text besides its audio.
            format!(r#"{{"type":"file","content":"data:audio/webm;base64,GkXf","text":"{}"}}"#, "a".repeat(MAX_BROADCAST_CONTENT_CHARS + 1)),
            // Text dressed as a voice note: the body is not base64.
            r#"{"type":"file","mimeType":"audio/webm","content":"data:audio/webm;base64,this is all text"}"#.to_string(),
            r#"{"type":"file","content":"data:audio/webm,GkXf"}"#.to_string(),
            r#"{"type":"file","content":"data:audio/;base64,GkXf"}"#.to_string(),
        ] {
            assert!(!is_audio_message(&text), "{text}");
        }
    }
}

/// What an author delete removes, against a real Postgres: `KACHAT_TEST_DB=postgres://… cargo
/// test author_delete -- --ignored`. Uses its own tables in a fresh schema.
#[cfg(test)]
mod author_delete_tests {
    use super::*;

    #[tokio::test]
    #[ignore]
    async fn author_delete_takes_what_hangs_off_the_post() {
        let url = std::env::var("KACHAT_TEST_DB").expect("KACHAT_TEST_DB");
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .after_connect(|conn, _| {
                Box::pin(async move {
                    sqlx::query("SET search_path TO author_delete_test").execute(conn).await.map(|_| ())
                })
            })
            .connect(&url)
            .await
            .unwrap();
        for sql in [
            "DROP SCHEMA IF EXISTS author_delete_test CASCADE",
            "CREATE SCHEMA author_delete_test",
            "CREATE TABLE k_contents (transaction_id BYTEA PRIMARY KEY, sender_pubkey BYTEA NOT NULL)",
            "CREATE TABLE k_votes (id BIGSERIAL, transaction_id BYTEA PRIMARY KEY, post_id BYTEA NOT NULL)",
            "CREATE TABLE k_polls (post_id BYTEA PRIMARY KEY)",
            "CREATE TABLE k_poll_votes (transaction_id BYTEA PRIMARY KEY, poll_id BYTEA NOT NULL)",
            "CREATE TABLE post_translations (post_id BYTEA NOT NULL, target_lang TEXT NOT NULL)",
            "CREATE TABLE k_edits (transaction_id BYTEA PRIMARY KEY, post_id BYTEA NOT NULL)",
            "CREATE TABLE k_mentions (id BIGSERIAL, content_id BYTEA NOT NULL, content_type TEXT NOT NULL)",
            // Post 1 by author A (with everything), post 2 by A (untouched).
            "INSERT INTO k_contents VALUES ('\\x01', '\\x0a'), ('\\x02', '\\x0a')",
            "INSERT INTO k_votes (transaction_id, post_id) VALUES ('\\x11', '\\x01'), ('\\x12', '\\x02')",
            "INSERT INTO k_polls VALUES ('\\x01'), ('\\x02')",
            "INSERT INTO k_poll_votes VALUES ('\\x21', '\\x01'), ('\\x22', '\\x02')",
            "INSERT INTO post_translations VALUES ('\\x01', 'de'), ('\\x02', 'de')",
            "INSERT INTO k_edits VALUES ('\\x31', '\\x01'), ('\\x32', '\\x02')",
            "INSERT INTO k_mentions (content_id, content_type) VALUES ('\\x01', 'post'), ('\\x11', 'vote'), \
             ('\\x02', 'post'), ('\\x12', 'vote'), ('\\x41', 'follow')",
        ] {
            sqlx::query(sql).execute(&pool).await.unwrap();
        }
        let p = KProtocolProcessor::new(pool);
        assert_eq!(p.hard_delete_content(&[1], &[0x0a]).await.unwrap(), 2);
        for (table, left) in [
            ("k_contents", vec![vec![2u8]]),
            ("k_votes", vec![vec![0x12]]),
            ("k_polls", vec![vec![2]]),
            ("k_poll_votes", vec![vec![0x22]]),
            ("k_edits", vec![vec![0x32]]),
        ] {
            let column = match table {
                "k_polls" => "post_id",
                _ => "transaction_id",
            };
            let rows: Vec<Vec<u8>> = sqlx::query_scalar(&format!("SELECT {column} FROM {table} ORDER BY 1"))
                .fetch_all(&p.db_pool)
                .await
                .unwrap();
            assert_eq!(rows, left, "{table}");
        }
        let translations: Vec<Vec<u8>> = sqlx::query_scalar("SELECT post_id FROM post_translations")
            .fetch_all(&p.db_pool)
            .await
            .unwrap();
        assert_eq!(translations, vec![vec![2u8]]);
        let mentions: Vec<Vec<u8>> = sqlx::query_scalar("SELECT content_id FROM k_mentions ORDER BY id")
            .fetch_all(&p.db_pool)
            .await
            .unwrap();
        assert_eq!(mentions, vec![vec![2u8], vec![0x12], vec![0x41]]);
    }
}

#[cfg(test)]
mod fourth_pass_tests {
    use super::*;

    #[test]
    fn k_network_signatures_are_read_for_replayable_actions_only() {
        let (pk, sig) = (format!("02{}", "a".repeat(64)), "B".repeat(128));
        for action in K_REPLAYABLE_ACTIONS {
            let payload = format!("k:1:{action}:{pk}:{sig}:rest:of:it");
            assert_eq!(k_network_signature(payload.as_bytes()), Some(vec![0xbb; 64]), "{action}");
        }
        for other in [
            format!("k:1:post:{pk}:{sig}:aGk=:[]"),
            format!("kchat:1:follow:{pk}:{sig}:follow:{pk}"),
            format!("k:1:follow:{pk}:{}:follow:{pk}", "b".repeat(127)),
            format!("k:1:follow:{pk}:{}:follow:{pk}", "z".repeat(128)),
            "k:1:follow".to_string(),
        ] {
            assert_eq!(k_network_signature(other.as_bytes()), None, "{other}");
        }
    }

    #[test]
    fn only_a_clearly_older_k_signature_is_a_replay() {
        let t = 1_000_000_000;
        assert!(is_k_replay(t, t + K_REPLAY_MIN_AGE_MS));
        assert!(is_k_replay(t, t + 30 * 86_400_000));
        assert!(!is_k_replay(t, t + K_REPLAY_MIN_AGE_MS - 1), "a front-run copy lands at about the same time");
        assert!(!is_k_replay(t, t - 60_000), "a K copy made after the KaChat action");
    }

    #[test]
    fn mentions_are_capped_deduped_and_well_formed() {
        let key = |n: usize| format!("02{:064x}", n);
        let mut list: Vec<String> = (0..50).map(key).collect();
        list.insert(1, key(0).replacen("02", "03", 1)); // the same person, other parity
        list.insert(2, "not-a-key".to_string());
        let capped = cap_mentions(&list);
        assert_eq!(capped.len(), MAX_MENTIONS);
        assert_eq!(capped[0], key(0));
        assert_eq!(capped[1], key(1));
        assert_eq!(cap_mentions(&[]), Vec::<String>::new());
        assert_eq!(cap_mentions(&["a".repeat(64)]), vec!["a".repeat(64)]);
    }

    #[test]
    fn a_missing_target_survives_the_error_chain() {
        let err: anyhow::Error = TargetMissing(vec![7; 32]).into();
        assert_eq!(err.downcast_ref::<TargetMissing>().map(|m| m.0.clone()), Some(vec![7; 32]));
        assert!(err.to_string().contains(&hex::encode([7u8; 32])));
    }
}

/// The fourth-pass fixes against a real Postgres, on the full schema as a start creates it:
/// `KACHAT_TEST_DB=postgres://… cargo test fourth_pass_db -- --ignored`. Creates (and drops
/// again first) its own database, `kachat_fourth_pass_test`, next to the one in the URL.
#[cfg(test)]
mod fourth_pass_db_tests {
    use super::*;
    use crate::tx_retry;
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use kaspa_wallet_core::message::{SignMessageOptions, sign_message};

    const SECRET: [u8; 32] = [7; 32];

    fn pubkey_hex() -> String {
        let keypair = secp256k1::Keypair::from_seckey_slice(secp256k1::SECP256K1, &SECRET).unwrap();
        hex::encode(keypair.public_key().serialize())
    }

    fn sign(message: &str) -> String {
        hex::encode(sign_message(&PersonalMessage(message), &SECRET, &SignMessageOptions { no_aux_rand: false }).unwrap())
    }

    fn tx(n: u8, payload: &str, block_time: i64) -> Transaction {
        Transaction {
            transaction_id: hex::encode([n; 32]),
            payload: Some(hex::encode(payload.as_bytes())),
            block_time: Some(block_time),
            ..Default::default()
        }
    }

    async fn count(pool: &DbPool, sql: &str) -> i64 {
        sqlx::query_scalar(sql).fetch_one(pool).await.unwrap()
    }

    async fn database() -> DbPool {
        let url = std::env::var("KACHAT_TEST_DB").expect("KACHAT_TEST_DB");
        let admin = sqlx::postgres::PgPoolOptions::new().max_connections(1).connect(&url).await.unwrap();
        sqlx::query("DROP DATABASE IF EXISTS kachat_fourth_pass_test").execute(&admin).await.unwrap();
        sqlx::query("CREATE DATABASE kachat_fourth_pass_test").execute(&admin).await.unwrap();
        let (base, _) = url.rsplit_once('/').unwrap();
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(4)
            .connect(&format!("{base}/kachat_fourth_pass_test"))
            .await
            .unwrap();
        // The ingester's table, as simply-kaspa creates the columns the processor reads.
        sqlx::query(
            "CREATE TABLE transactions (transaction_id BYTEA PRIMARY KEY, payload BYTEA, block_time BIGINT, block_hash BYTEA)",
        )
        .execute(&pool)
        .await
        .unwrap();
        pool
    }

    #[tokio::test]
    #[ignore]
    async fn fourth_pass_db() {
        let pool = database().await;
        let now = crate::bcast_pending::now_ms();
        // A K-network profile from two hours ago, in `transactions` before the schema exists:
        // the start's one-hour backfill does not reach it, the reindex walk would.
        let pk = pubkey_hex();
        let (nick, msg) = (STANDARD.encode("alice"), STANDARD.encode("hi"));
        let k_sig = sign(&format!("{nick}::{msg}"));
        sqlx::query("INSERT INTO transactions VALUES ($1, $2, $3, NULL)")
            .bind(vec![0x90u8; 32])
            .bind(format!("k:1:broadcast:{pk}:{k_sig}:{nick}::{msg}").as_bytes())
            .bind(now - 30 * 60_000)
            .execute(&pool)
            .await
            .unwrap();

        let client = crate::database::KDbClient::new(pool.clone()).with_channel("fourth_pass");
        client.create_schema(false).await.unwrap();
        // Idempotent: a second start changes nothing and still verifies.
        client.create_schema(false).await.unwrap();
        let body: String = sqlx::query_scalar("SELECT prosrc FROM pg_proc WHERE proname = 'notify_transaction'")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert!(body.contains("pg_notify('fourth_pass'"), "the trigger follows --channel");

        // #7: the start's backfill read the last hour; the trigger records new K actions.
        assert_eq!(count(&pool, "SELECT COUNT(*) FROM kachat_k_signatures").await, 1);
        let k_follow_sig = sign(&format!("follow:{pk}"));
        sqlx::query("INSERT INTO transactions VALUES ($1, $2, $3, NULL)")
            .bind(vec![0x91u8; 32])
            .bind(format!("k:1:follow:{pk}:{k_follow_sig}:follow:{pk}").as_bytes())
            .bind(now - 20 * 60_000)
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO transactions VALUES ($1, $2, $3, NULL)")
            .bind(vec![0x92u8; 32])
            .bind(format!("k:1:post:{pk}:{}:aGk=:[]", "c".repeat(128)).as_bytes())
            .bind(now)
            .execute(&pool)
            .await
            .unwrap();
        assert_eq!(count(&pool, "SELECT COUNT(*) FROM kachat_k_signatures").await, 2, "posts are not recorded");
        // The trigger notifies the configured channel, for KaChat payloads only.
        let mut listener = sqlx::postgres::PgListener::connect_with(&pool).await.unwrap();
        listener.listen("fourth_pass").await.unwrap();
        for (n, payload) in [
            (0x93u8, Some(b"k:1:vote:x".to_vec())),
            (0x94, None),
            (0x95, Some(b"ciph_msg:1:bcast:kaspa:hi".to_vec())),
            (0x96, Some(b"kchat:1:comm:x".to_vec())),
        ] {
            sqlx::query("INSERT INTO transactions VALUES ($1, $2, $3, NULL)")
                .bind(vec![n; 32])
                .bind(payload)
                .bind(now)
                .execute(&pool)
                .await
                .unwrap();
        }
        for n in [0x95u8, 0x96] {
            let heard = tokio::time::timeout(std::time::Duration::from_secs(5), listener.recv()).await.unwrap().unwrap();
            assert_eq!(heard.payload(), hex::encode([n; 32]));
        }
        drop(listener);

        let p = KProtocolProcessor::new(pool.clone());
        let run = |t: Transaction| {
            let p = &p;
            async move { crate::push_notify::QUIET.scope(true, p.process_k_transaction(&t)).await }
        };
        // The K profile copied into a kchat:1: transaction now is refused...
        run(tx(1, &format!("kchat:1:broadcast:{pk}:{k_sig}:{nick}::{msg}"), now)).await.unwrap();
        assert_eq!(count(&pool, "SELECT COUNT(*) FROM k_broadcasts").await, 0);
        // ...a KaChat profile of its own is stored...
        let (nick2, msg2) = (STANDARD.encode("bob"), STANDARD.encode("yo"));
        let own = sign(&format!("{nick2}::{msg2}"));
        run(tx(2, &format!("kchat:1:broadcast:{pk}:{own}:{nick2}::{msg2}"), now)).await.unwrap();
        assert_eq!(count(&pool, "SELECT COUNT(*) FROM k_broadcasts").await, 1);
        // ...and a K copy made after a KaChat action does not make the KaChat one a replay.
        let fresh = sign(&format!("{}::{}", STANDARD.encode("carol"), msg2));
        sqlx::query("INSERT INTO kachat_k_signatures VALUES ($1, $2)")
            .bind(hex::decode(&fresh).unwrap())
            .bind(now + 1)
            .execute(&pool)
            .await
            .unwrap();
        run(tx(3, &format!("kchat:1:broadcast:{pk}:{fresh}:{}::{msg2}", STANDARD.encode("carol")), now + 2))
            .await
            .unwrap();
        let nick_now: String = sqlx::query_scalar("SELECT nickname_text FROM k_broadcasts").fetch_one(&pool).await.unwrap();
        assert_eq!(nick_now, "carol");

        // #8: a vote before its post is a TargetMissing, parked, not consumed.
        let post_id = hex::encode([4u8; 32]);
        let vote_sig = sign(&format!("{post_id}:upvote:{pk}"));
        let vote = tx(5, &format!("kchat:1:vote:{pk}:{vote_sig}:{post_id}:upvote:{pk}"), now);
        let err = run(vote.clone()).await.unwrap_err();
        let missing = err.downcast_ref::<TargetMissing>().expect("target missing");
        assert_eq!(missing.0, vec![4u8; 32]);
        assert_eq!(
            tx_retry::park(&pool, &vote, tx_retry::REASON_TARGET, Some(&missing.0), false, "test").await.unwrap(),
            tx_retry::Parked::Kept
        );
        // Not in `transactions` (pruned): read from the retry table, marked parked.
        let fetched = crate::database::fetch_transaction(&pool, &vote.transaction_id).await.unwrap().unwrap();
        assert!(fetched.parked && !fetched.recovered);
        assert_eq!(fetched.payload, vote.payload);
        // The post comes (with 30 mentions: 20 are kept); what waits for it is due at once.
        let message = STANDARD.encode(format!("{KACHAT_MARKER}hello"));
        let mentions: Vec<String> = (0..30).map(|n| format!("02{:064x}", n + 1)).collect();
        let mentions_json = serde_json::to_string(&mentions).unwrap();
        let post_sig = sign(&format!("{message}:{mentions_json}"));
        run(tx(4, &format!("kchat:1:post:{pk}:{post_sig}:{message}:{mentions_json}"), now)).await.unwrap();
        assert_eq!(count(&pool, "SELECT COUNT(*) FROM k_mentions WHERE content_type = 'post'").await, MAX_MENTIONS as i64);
        tx_retry::target_arrived(&pool, &[4u8; 32]).await.unwrap();
        assert_eq!(count(&pool, "SELECT next_at FROM kachat_tx_retry").await, 0);
        run(fetched).await.unwrap();
        tx_retry::done(&pool, &vote.transaction_id).await.unwrap();
        assert_eq!(count(&pool, "SELECT COUNT(*) FROM k_votes").await, 1);
        assert_eq!(count(&pool, "SELECT COUNT(*) FROM kachat_tx_retry").await, 0);
        // A database error is given up after its tries.
        let mut kept = 0;
        while tx_retry::park(&pool, &vote, tx_retry::REASON_ERROR, None, false, "test").await.unwrap() == tx_retry::Parked::Kept {
            kept += 1;
        }
        assert_eq!(kept, tx_retry::MAX_ERROR_ATTEMPTS - 1);
        assert_eq!(count(&pool, "SELECT COUNT(*) FROM kachat_tx_retry").await, 0);

        // P3: a signed delete takes the post, its vote and its mentions in one transaction.
        let delete_sig = sign(&format!("delete:{post_id}"));
        run(tx(6, &format!("kchat:1:delete:{pk}:{delete_sig}:{post_id}"), now)).await.unwrap();
        assert_eq!(count(&pool, "SELECT COUNT(*) FROM k_contents").await, 0);
        assert_eq!(count(&pool, "SELECT COUNT(*) FROM k_votes").await, 0);
        assert_eq!(count(&pool, "SELECT COUNT(*) FROM k_deletes").await, 1);
        assert_eq!(count(&pool, "SELECT COUNT(*) FROM kachat_delete_tombstones").await, 1);

        // P3: a front-run tip (a copy that paid less) is replaced by the copy that paid more.
        let tip_sig = vec![0x55u8; 64];
        for sql in [
            "INSERT INTO k_tips (transaction_id, block_time, sender_pubkey, sender_signature, post_id, author_pubkey, amount) \
             VALUES ('\\x0101', 1, '\\x02', $1, '\\x04', '\\x03', 1)",
            "INSERT INTO k_mentions (content_id, content_type, mentioned_pubkey, block_time, sender_pubkey) \
             VALUES ('\\x0101', 'tip', '\\x03', 1, '\\x02')",
            "INSERT INTO kachat_used_signatures VALUES ($1, '\\x0101')",
        ] {
            sqlx::query(sql).bind(&tip_sig).execute(&pool).await.unwrap();
        }
        let real = Transaction { transaction_id: "0202".into(), block_time: Some(2), ..Default::default() };
        assert!(!p.replace_smaller_tip(&real, &tip_sig, &[2], 1).await.unwrap(), "not more");
        assert!(p.replace_smaller_tip(&real, &tip_sig, &[2], 500).await.unwrap());
        assert!(!p.replace_smaller_tip(&real, &tip_sig, &[2], 900).await.unwrap(), "the same tx again");
        let (id, amount): (Vec<u8>, i64) =
            sqlx::query_as("SELECT transaction_id, amount FROM k_tips").fetch_one(&pool).await.unwrap();
        assert_eq!((id, amount), (vec![2, 2], 500));
        assert_eq!(count(&pool, "SELECT COUNT(*) FROM k_mentions WHERE content_type = 'tip' AND content_id = '\\x0202'").await, 1);
        assert_eq!(count(&pool, "SELECT COUNT(*) FROM kachat_used_signatures WHERE transaction_id = '\\x0202'").await, 1);

        // P3: duplicate profile rows from before the lock are cleaned up once, newest kept.
        sqlx::query("DELETE FROM k_vars WHERE key = 'profiles_deduped'").execute(&pool).await.unwrap();
        sqlx::query(
            "INSERT INTO k_broadcasts (transaction_id, block_time, sender_pubkey, sender_signature, base64_encoded_message) \
             SELECT '\\x0909', 0, '\\x03' || substring(sender_pubkey from 2), '\\x09', '' FROM k_broadcasts",
        )
        .execute(&pool)
        .await
        .unwrap();
        assert_eq!(count(&pool, "SELECT COUNT(*) FROM k_broadcasts").await, 2);
        client.create_schema(false).await.unwrap();
        assert_eq!(count(&pool, "SELECT COUNT(*) FROM k_broadcasts").await, 1);
        let nick_now: String = sqlx::query_scalar("SELECT nickname_text FROM k_broadcasts").fetch_one(&pool).await.unwrap();
        assert_eq!(nick_now, "carol");
    }
}
