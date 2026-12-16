# Push when Kaspa leaves a K vault

**For:** the indexer session (push service). **From:** K iOS, 2026-12-14. **Status:** done (f33a7f7).

K 5.6 adds a **Vault** (Wallet > Covenants): Kaspa that can only leave through a waiting period
(10 minutes to a week), during which a separate **Recovery Phrase** can cancel the withdrawal and
sweep everything to a Safe Address. The account's own words can start a withdrawal but never
finish one early, so if someone steals the words they still lose the race, as long as the owner
hears about the withdrawal in time. That is this push: the moment a vault address is spent from,
the owner's phone rings, even with K closed. K also checks every vault each time it opens, so
nothing depends on this push; it only makes the alert immediate.

As with gifts, this is the indexer's only part in vaults: K builds, signs, finds and follows every
vault from the words and the node alone.

## What a vault is on chain

A chain of P2SH addresses (contracts/vault.sil in K iPhone), one per withdrawal. Kaspa sits at
the first address whose key hasn't been shown. A withdrawal spends it: output 0 goes to a new
P2SH "hold" address (contracts/vault_hold.sil) for the recipient, the rest to the vault's next
address. A cancel or a sweep spends to the Safe Address. A spend of any kind means "act now if
this wasn't you".

## Registration

A new optional field on `POST /push/register` and the update, beside `gift_addresses`:

```json
"vault_addresses": ["kaspa:p...", "kaspa:p..."]
```

- Each vault's current address and the one after it (K moves the list on after every withdrawal
  and re-registers). K sends at most 24.
- Treat it exactly like `gift_addresses`: replace the stored list on every register and update,
  forget it on unregister, cap it (keep the first 24, refuse nothing).
- Missing or empty: nothing changes for that device.
- It is not in the device-auth signature today, like `gift_addresses`.

## The push

When an accepted transaction spends an output that paid one of a device's `vault_addresses`
(the same outpoint-to-address map the `gift_opened` push uses), send that device one push:

- `type`: `"vault_spent"`
- `tx_id`: the spending transaction's id
- `address`: the vault address it spent from
- APNs: thread-id `money-rules`, `mutable-content: 1`, a plain alert so it shows even if the
  extension can't run. Suggested text (K's extension rewrites it in the user's language):
  title "Vault Withdrawal Started", body "Kaspa is leaving your vault. Not you? Cancel it with
  your Recovery Phrase in Wallet > Covenants."
- FCM (K Android, later): the same fields as data.

Rules:
- **Always send it, including when the device itself made the transaction.** Unlike Received KAS,
  there is no self-send filter: the owner starting their own withdrawal gets a harmless notice,
  but a thief starting one must never be filtered out. One push per (transaction, device).
- Dust sent *to* a vault address isn't a spend and sends nothing.
- No rate limit beyond the usual per-device one: a burst of spends is exactly when it matters.

## Done (f33a7f7)

- `vault_addresses` on register and update: P2SH only, deduped, the first 24 kept, nothing
  refused. Absent **or empty** keeps the stored list (this doc's "Missing or empty: nothing
  changes"), so a list that goes missing never switches the alert off. Unregister forgets it.
- The block processor watches vault addresses with the gift links (`gift_outpoints`, the same
  held event until the spend is accepted, on mainnet and testnet-10). Coins paid before the device
  registered are looked up in the node's UTXO index, like gift links, but up to 1,000 coins per
  address (gift links: 50), so dust sent to a vault can't stop its coins being watched.
- One `vault_spent` push per (tx, device), with `tx_id` and `address`, the alert and thread-id
  above, `mutable-content: 1` and sound. No minimum amount, no self-send filter, and the address
  stays listed. No collapse id, so the same tx's `gift_opened` push to that device can't replace it.
  FCM gets the same fields as data, with a notification block so Android shows it with K closed.
- The vault address is never logged.

## Done when

A device that registered `vault_addresses` gets a `vault_spent` push within a few seconds of
a transaction spending from one of them being accepted, on mainnet and testnet-10, with K closed.
