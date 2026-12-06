# Address blocklist

The panel's **Indexer > Manage > Block**. Nothing a blocked address sends is stored, and adding an
address purges what is already stored from it. For a 24-hour block, see
[ADDRESS_TIMEOUTS.md](ADDRESS_TIMEOUTS.md).

## Admin API (kachat-admin, behind the panel's `/kachat/api` proxy)

```
GET  /api/blocklist
  -> { "addresses": [ { "address": "kaspa:q…", "note": "spam bot", "added_at": 1764000000000, "purged": 1234 } ] }
     newest first; purged = rows removed by every add of this address so far

POST /api/blocklist/add    { "address": "kaspa:q…", "note": "optional" }
  -> { "address": "kaspa:q…",
       "purged": { "kaposts": n, "public_chats": n, "chats": n, "groups": n, "profiles": n, "games": n },
       "total": n,
       "warning": "…" }      warning only when the chat indexer could not purge (see below)
  400 { "error": "…" }       not a valid address, or not this indexer's network (kaspa: / kaspatest:)

POST /api/blocklist/remove { "address": "kaspa:q…" }
  -> { "deleted": 0 | 1 }
```

- The address is stored in canonical form (lowercase). The note is trimmed and cut to 200
  characters.
- Adding an address that is already listed updates its note and purges again. This also clears
  anything stored in the seconds before every process reread the list.
- `chats` and `groups` count transactions. The other figures count rows.
- `warning`: the address is listed and blocked anyway, but its chat messages were not purged
  (the chat indexer was down or refused). Adding it again retries the purge.
- Removing an address only stops blocking. Purged data does not come back:
  - every transaction purged is tombstoned (`kachat_removed_txs`);
  - so is everything the processor and the profiles follower drop while the address is blocked;
  - a reindex or a restart's catch-up skips tombstoned transactions, so neither brings them
    back after the unblock.
- KaPosts purged by key match all three forms of the key (`02x`, `03x`, bare `x`). Others'
  votes on the purged posts go with them, with the vote notifications they gave the author.
- A second pass runs 20 seconds after an add, for what the processes stored before they reread
  the list (as for timeouts). It is skipped if the address was removed in between.

## What is blocked, and where

| Kind | Stored by | Matched on | Blocked at |
|---|---|---|---|
| Posts: posts, replies, quotes, votes, follows, blocks, tips, polls, poll votes, edits, broadcasts | transaction processor | the author's x-only key, taken from the address | the same gate as the KaPosts denylist |
| Public chats, chess (`#chess-arena`, `#chess-bots`), arcade (`#kplay-arcade`) | transaction processor | the verified sender address | before the `kachat_broadcasts` insert, so there is no push either |
| Profiles | profiles follower | the address the profile is stamped to | before the `profile_saves` and `names_profiles` writes |
| Direct chats (comm/dm), handshakes, payments, self-stash, group messages and controls | chat indexer | the sender address | see below |

What a blocked address takes back still goes through: deletes, unquotes, unvotes, unfollows,
unblocks, and room message deletes. These are never tombstoned, so a reindex applies them too.

How the chat indexer blocks:
- At the store gate, when the sender is known. A group message is matched by the sender key it
  carries, so it is caught even before the sender is known.
- When a pending sender resolves: the record is dropped instead of completed.
- On the history import.
- In push delivery, as a backstop.

The `.kachat` names live in the separate names stack and are not covered.

## Propagation

- The list is the `kachat_address_blocklist` table.
- The processor and the profiles follower reread it every 15 s.
- The chat indexer rereads `/app/data/blocked_addresses.txt` (`KASIA_BLOCKLIST_FILE`) every
  15 s. Admin rewrites that file on every change and at start.
- On add, admin calls the chat indexer's `POST /personal/purge-sender` (`x-internal-secret`).
  That call blocks the address at once and returns `{"chats": n, "groups": n}`.
- Messages sent *to* a blocked address are not affected.
- The posts denylist (`/api/kaposts/denylist`, keyed by pubkey) is separate: see below.

## The posts denylist: removing a block or mute undoes it

```
POST /api/kaposts/denylist/add    { "pubkey": "02…" | "03…" | x-only hex, "kind": "block" | "mute" }
  -> { "pubkey": "…", "kind": "block" | "mute",
       "purged": n,        rows deleted
       "archived": n,      rows saved to the archive (the same rows)
       "note": "…" }

POST /api/kaposts/denylist/remove { "pubkey": "…" }
  -> { "deleted": 0 | 1,   the entry removed
       "restored": n,      rows put back
       "restored_rows": { "k_contents": n, "k_polls": n, … },   per table, in restore order
       "untombstoned": n,  tombstones lifted
       "note": "…" }
  or, when nothing could be restored:
  -> { "deleted": 0 | 1, "restored": 0, "held": "why", "note": "…" }
```

`kind` is only a label: a block and a mute do the same.

Adding an author purges everything they posted, under all three forms of the key, with the same
statement as the blocklist and remove-author, and tombstones each transaction. In the same
transaction, every row it deletes is first saved whole in `kachat_denylist_archive` (by x-only
key, with its table and the transaction id it tombstones). The operator's own on-chain block in
personal mode does the same.

Removing the author (or the operator's on-chain unblock) undoes it, in one transaction:
- every archived row is put back as it was: posts, polls, translations, votes and poll votes
  (others' on the posts too), mentions, blocks, follows, tips, edits, deletes, hashtags, profile
  broadcasts and queued posts. A queued post whose time passed meanwhile is relayed at the
  scheduler's next tick. A row whose key was stored again since is left as it is;
- the tombstones the add wrote for them are lifted;
- the archive is emptied.

Posts the author made while listed were never stored (and are not tombstoned). They come back
only by the processor's restart catch-up, which covers the last hour, or by a reindex, which
reaches as far back as the node still holds blocks. Tombstones written by builds before this one
stay.

Nothing is restored, and the archive is kept (`held` says why), while:
- the author's address is on the blocklist or timed out: those purge for good;
- another form of the key (`02x`, `03x`, bare `x`) is still listed.

Removing the author again once that has ended restores it, even though the entry is already
gone. Adds and removals take a lock on the archive, so one runs at a time. The archive table is
created by the processor at start and by admin before its first change.

The address blocklist, timeouts and remove-author keep no archive: what they purge is gone.
