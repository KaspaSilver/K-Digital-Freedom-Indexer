# Push registration limits

From the K iOS app, 2026-12-03 (audit M14, M15). Open.

## What happens now

`validate_registration_limits` in `kasia-indexer/indexer/src/push.rs` refuses a whole registration when a
list is over its limit: `MAX_WATCHED_ADDRESSES`, `MAX_WATCHED_GROUP_IDS` and `MAX_ALIASES` are 256. K sends
one blinded id for every other member of every group, and a group holds up to 50 people, so someone in
about six full groups got no pushes of any kind: not chats, rooms, Posts or Received KAS.

`MAX_WATCH_ONLY_ADDRESSES` (200) keeps the first 200 it's given. A KasSigner multisig wallet, new in K, can
add a hundred addresses by itself.

## What to change

1. `MAX_WATCHED_GROUP_IDS` to 2,000 (40 full groups), `MAX_WATCHED_ADDRESSES` and `MAX_ALIASES` to 1,000.
2. `MAX_WATCH_ONLY_ADDRESSES` to 1,000.
3. A list still over its limit is cut to it, in the order sent, not refused. The signature is over the list as
   sent, so check it before cutting.
4. The same for updates, and for the tests that expect a refusal.

## The app meanwhile

K sends at most 256 chats, group ids and aliases (the most recently active), picks its own 200
`watch_only_addresses`, and waits longer between tries after a refusal. Its caps come off once this is live:
add a Status note here with the commit.
