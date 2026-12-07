# Push when a Kaspa gift or invite is opened

**For:** the indexer session (push service). **From:** K iOS, 2026-12-05. **Status:** done (51ddc7e).

The owner, 2026-12-05: "for this alone we can introduce the indexer to have notifications when
closed". Until now no indexer had any part in gifts or invites (K finds them from the words and
the node alone), so a giver only learned their gift was opened the next time they opened K. This
is the one exception: a push when a link's Kaspa is taken. Nothing else about gifts or invites
moves to the indexer, and K never needs this to work: it is only the notice.

## What a gift and an invite are on chain

Both are a P2SH address holding one coin (a gift: any amount; an invite: 0.2 KAS). The giver
shares a link; whoever opens it first spends that coin to their own Chatting Address. The giver can
also take an unopened one back, which spends it to the giver's own address. Specks anyone sends
to the address afterwards can be spent with it or later; ignore them as described below.

## Registration

A new optional field on `POST /push/register` and the update, beside `watch_only_addresses`:

```json
"gift_addresses": ["kaspa:p...", "kaspa:p..."]
```

- The link addresses this device gave and that are still waiting to be opened (gifts and invites
  alike). K sends at most 100, and drops each one once it's opened or back.
- Treat it like `watch_only_addresses`: replace the stored list on every register and update,
  forget it on unregister, cap it (refuse nothing: keep the first 100).
- Missing or empty: nothing changes for that device.

## The push

When an accepted transaction spends an output that paid one of a device's `gift_addresses`
(the same outpoint-to-address map `watched_outpoint_spends` that the Received push uses),
send that device one push:

- `type`: `"gift_opened"`
- `tx_id`: the spending transaction's id
- `address`: the gift address it spent from
- `taken`: the sompi it spent from that address (sum of those inputs), as a string
- `outputs`: `[{"address": "kaspa:q...", "amount": "500000000"}, ...]`, every output of the
  transaction (amounts as strings). A push holds at most 4 KB: when the outputs take more than
  2,500 bytes, only the largest that fit are sent (in the transaction's order) and the push also
  carries `outputs_cut: true` (`"true"` in FCM and Web Push data).
- `aps`: `alert` title "Kaspa gift", body "Your gift was opened.", `mutable-content: 1`,
  `thread-id: "gifts"`, sound unless the device turned sound off (`notify_sound`), the device's
  badge as for any other push. K's notification extension rewrites the words (who opened it, how
  much, gift or invite) and silences a take-back.
- `apns-collapse-id`: the `tx_id`. When one transaction opens two or more links, none is set,
  so one link's push doesn't replace another's.

Rules:
- Only once per (device, address): the first accepted spend of the address's largest coin. A
  later spend of specks sent there after it was opened sends nothing. The simplest rule that meets
  this: push only when `taken` is at least 10,000,000 sompi (0.1 KAS) and no push for that address
  went to that device before; then drop the address from the device's list.
- Accepted only, on acceptance (as the coinbase fix in `RECEIVED_PUSH_COINBASE.md`): no push for a
  copy that isn't accepted.
- Send it even when the take-back paid the giver: the extension decides what to show.
- Not tied to Address Activity (`watch_only_addresses` being empty must not stop it) or to the
  chat kinds; the master switch is the app's, as for every push.

## Privacy

Registering these tells the push service which addresses are gift and invite links of this
device, which nothing on chain does. The owner accepted that for this notice. Don't log or expose
the list, and don't use it for anything else.

## Test

1. Give a gift in K (Transact > Send > Gift Kaspa), close K, open the link on another phone:
   one push on the giver's phone, "<name> opened your gift: X KAS".
2. Make an invite (Chats > Invite), close K, open it on another phone: one push, "<name> joined K
   with your invite" (or "Someone new").
3. A gift taken back (K open on the giver's phone when it ends): no visible notification.
4. Send 0.01 KAS to an opened link's address, then spend it: no push.

## Done (51ddc7e)

Built as asked, with these details:
- **Missing field:** a register or update without `gift_addresses` keeps the stored list, so an
  update that leaves it out doesn't forget waiting links. An empty list clears it. Addresses that
  aren't P2SH are skipped.
- **Links paid before they were registered:** the indexer only sees a link's coin if the address
  was already registered when the coin was paid. So on every register and update that carries
  `gift_addresses`, it also looks the addresses up in the node's UTXO index, once at once and once
  30 s later. This needs the node to run with `--utxoindex` (the KaChat node does). Without it,
  only links paid after registering are matched.
  - One worker does the lookups, one at a time, from a queue of 64; a full queue skips the lookup.
  - An address queued or looked up in the last 10 minutes isn't queued again (a heartbeat resending
    the same list costs nothing). A lookup the node refused leaves its addresses free for the next
    register.
  - An address holding more than 50 coins, or whose lookup timed out, is no gift link: its coins
    aren't recorded and it isn't looked up again for a day.
- **Where it's kept:** the coins sit in a new `gift_outpoints` partition until their spend is
  accepted, or until no device lists the address any more. If a reorg takes the accepting block
  away, the coins come back. A push already sent stays sent, and its device no longer lists the
  link, so the spend that wins rings only devices that still list it.
- **When the push goes out:** a spend is held from its block until the tx is accepted. Since
  2026-12-06 it is held in the store (`gift_pending_events`), so a restart between the block and
  the acceptance no longer loses the push, and the spent coin's row is still removed. A spend not
  accepted by the time the accepted chain is 9,000 DAA (15 minutes) past its block is dropped;
  counted in DAA, not wall time, an outage doesn't use the wait up. If a reorg takes the
  accepting block away, the push is held again with the coins.
- **Who gets it:** only K takes `gift_opened`. The push filter sends it to no other app.
  - Android gets it as a data-only message, so the app decides what to show.
  - No push from this indexer sets a badge, so this one doesn't either.
- **Payload:** `outputs` is in the APNs payload as an array. In the FCM and Web Push data it is a
  JSON string.
- **Privacy:** the log shows only how many gift addresses a device sent and the tx id of a push,
  never the addresses.
- **Not tested:** the push against a real gift on a phone (steps above).

