# Push when someone asks for a gift through a request pot

**For:** the indexer session (push service). **From:** K iOS, 2026-12-05. **Status:** done (f8f7844); five per ten minutes done (a7cf9b6).

Gift Requests: a K user puts a permanent link in their bio; someone new to K taps it, makes an account and asks them
for a gift. The request is an on-chain transaction through the owner's **request pot**, a covenant
(`contracts/gift_request_pot.sil` in the iPhone repo; MESSAGING.md "Gift Requests"). K finds requests from the node
and the Kaspa REST API alone; this push is only the notice while K is closed, the same kind of exception as
`GIFT_OPENED_PUSH.md`. Nothing else about requests moves to the indexer.

## What a request is on chain

A transaction spending one coin of the pot's P2SH address straight back to that same address (one input, one output,
the output smaller by at most 250,000 sompi: the fee; the input at least 6,000 DAA old), with a payload starting
`kchat:1:giftask:` (a note sealed to the owner; the
indexer can't read it and needn't). Its input's signature script starts `04030e3147` (the `ask` entry's tag). The
owner taking Kaspa out (`takeOut`, tag `8e53bef6` after a 65-byte signature) is not a request.

## Registration

A new optional field on `POST /push/register` and the update, beside `gift_addresses`:

```json
"gift_request_pots": ["kaspa:p..."]
```

- This account's pot address, once it has held Kaspa (K sends at most one; accept up to 4).
- Replace on every register and update, forget on unregister. Missing or empty: nothing changes.

## The push

When an **accepted** transaction has an input spending an output of one of a device's `gift_request_pots`, the
input's signature script starts with `04030e3147`, and the payload starts with `kchat:1:giftask:`, send that device one
push:

- `type`: `"gift_request"`
- `tx_id`: the request's transaction id
- `address`: the pot address
- `payload`: the transaction's payload, hex (at most 700 bytes, so 1,400 hex characters; K caps it there). K's
  notification extension opens the note with the account's key and checks the asker's signature: a request it can't
  read is spam K won't list, and doesn't ring. Required: without it every garbage request would ring.
- `aps`: `alert` title "Gift Request", body "Someone new asked you for a gift.", `mutable-content: 1`,
  `thread-id: "gift-requests"`, sound unless the device turned sound off (`notify_sound`), the device's badge as for
  any other push. K's notification extension words it in the phone's language.
- `apns-collapse-id`: the `tx_id`.

Rules:
- Accepted only, once per (device, tx_id).
- At most five pushes per pot every ten minutes per device (changed 2026-12-07): K now keeps the pot as up to five
  coins, each taking one request every ten minutes, so five can come back to back. One per ten minutes would leave
  four of five unannounced. Past five, drop the extras (K reads them all when opened). Each push is still once per
  (device, tx_id).
- Not tied to Address Activity or the chat kinds; the master switch is the app's.

## Privacy

The pot address is worked out from the owner's chatting address by anyone, so registering it says nothing new
beyond the device wanting to hear of it. Don't log or expose the list, and don't use it for anything else.

## Test

1. In K: Wallet > Kaspa Gifts > Create or View Your Gift Request Link, Add Kaspa to the pot (0.2 KAS is plenty).
2. Close K. On another phone with a brand-new K account, open the link and Ask for a Gift.
3. One push on the owner's phone, "Gift Request: Someone new asked you for a gift.", opening Gift Requests.
4. Take Out on the owner's phone: no push.

## Done (f8f7844)

- `gift_request_pots` on `POST /push/register` and the update: P2SH addresses only, deduped, the first 4 kept. Replaced
  on every register and update; missing or empty keeps the stored list; unregister forgets it. The register and update
  logs show a count (`pots=`), never the addresses.
- The block processor holds a request when a transaction has one input and one output, the output pays a registered
  pot, the input's signature script starts `04030e3147`, the payload starts `kchat:1:giftask:` and is at most 700
  bytes, and the input's redeem script (its signature script's last push) hashes to the pot's script. That last check
  proves the coin spent is the pot's without keeping any pot coins. A take-out, someone else's script paying the pot,
  or another payload is not held.
- On acceptance the virtual chain processor hands it to the dispatcher (the same held set and channel as
  `gift_opened`). Each device that registered the pot gets one `gift_request` push: `type`, `tx_id`, `address`,
  `payload` (hex), the alert above, `thread-id` "gift-requests", `mutable-content` 1, sound unless `notify_sound` is
  off, `apns-collapse-id` the tx id. Android gets the same fields as data only.
- Once per tx, and at most five pushes per (device, pot) within nine minutes (five since a7cf9b6, one before; nine
  minutes since 2026-12-06, ten before): the extras are dropped. Five requests on K's five coins ring back to back; a
  sixth in the window doesn't. The pot's covenant takes one request per coin every 6,000 DAA, about ten minutes, but
  DAA can run a little fast and a push can go out a little late, so a ten-minute window could drop the next round the
  chain allows.
  Held requests survive a restart, like `gift_opened` (GIFT_OPENED_PUSH.md). K devices only, like
  `gift_opened`.
- Not tried on a phone yet; live once the KaChat image is rebuilt.
