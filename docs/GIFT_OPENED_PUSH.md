# Push when a Kaspa gift or invite is opened

**For:** the indexer session (push service). **From:** K iOS, 2026-12-05. **Status:** open.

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
  transaction (amounts as strings)
- `aps`: `alert` title "Kaspa gift", body "Your gift was opened.", `mutable-content: 1`,
  `thread-id: "gifts"`, sound unless the device turned sound off (`notify_sound`), the device's
  badge as for any other push. K's notification extension rewrites the words (who opened it, how
  much, gift or invite) and silences a take-back.
- `apns-collapse-id`: the `tx_id`.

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
