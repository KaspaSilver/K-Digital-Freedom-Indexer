# Public room messages kept for good

**For:** the indexer session. **From:** the K iOS app, 2026-12-02. **Status:** open.

## Why

The owner wants public chats kept forever, like posts. K iOS no longer removes a room's messages
for their age, and "Load earlier messages" pages past 30 days with
`GET /get-broadcasts?channel=<room>&limit=200&before=<blockTimeMs>` until `hasMore` is false.

The indexer still deletes them: the hourly pruner in `kachat-transaction-processor/src/main.rs`
removes `kachat_broadcasts` rows older than `--broadcast-retention-days` (default 30, and
`docker/kachat/app/run-processor.sh` passes 30). Until that stops, nobody who joins a room can read
past 30 days. **Every day it runs deletes another day for good**, so deploy this first.

## What to do

1. `--broadcast-retention-days`: make `0` mean never, make it the default, and pass `0` in
   `run-processor.sh`. With 0, skip **both** age deletes: `kachat_broadcasts` and
   `kachat_room_deletes` (a sender's delete must last as long as the message it removes, or a
   re-read of the chain would bring the message back). `0` with today's code is a cutoff of *now*
   and would delete everything, so the code must change before the flag does.
2. Keep the rest of that loop: the recovered-transactions clean-up and the picture purge
   (ROOM_IMAGES.md).
3. `GET /get-broadcasts`: nothing to change in the contract. Check that `before` has no age limit of
   its own and that a deep page stays fast (an index on `(channel, block_time DESC)`).
4. Update the texts that say 30 days: the pruner's comment, the flag's help, and
   `kachat-webserver/src/models.rs` ("it keeps each 30 days").

Optional: rows already pruned are gone from this database. If a backup or the chain can give them
back, rooms would show them with no app change.

## Check

- After a deploy, the oldest `block_time` of `#kaspa` in `kachat_broadcasts` stays the same for more
  than an hour.
- Paging `/get-broadcasts?channel=kaspa&before=` reaches that row and then answers `hasMore: false`.
