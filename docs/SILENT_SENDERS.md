# Don't send pushes K would only hide

**For:** the indexer session (push service). **From:** K iOS 5.6.1, 2026-12-27. **Status:** done (e165e73).

## Why

iOS doesn't let K's notification extension drop a push (that needs an Apple entitlement K doesn't have). One the
extension empties is shown in the words the service sent, so a message from someone you blocked still showed up. K 5.6.1
puts neutral words on those instead: a silent "K / Quiet update". Nothing leaks, but a row still appears. Only not sending
the push keeps it off the phone.

Most of this is already done here: `kaposts_blocked_pubkeys`, `hidden_broadcast_senders`, the Posts switches, room
reactions, edits and deletes, silenced groups and muted members (their ids aren't registered), and your own sends. What's
left is 1:1 messages, payments and group invites from people K keeps silent. K leaves them out of `watched_addresses`, but
inbox-tag messages, handshakes, payments and group invites are matched by who receives them, so they come anyway.

## Registration

Two new optional fields on `POST /push/register` and the update:

```json
"blocked_senders": ["kaspa:q..."],
"silent_senders": ["kaspa:q..."]
```

- `blocked_senders`: people this account blocked.
- `silent_senders`: people whose messages K shows without ringing: someone in Message Requests K has already announced
  once, and a bot whose chat was deleted.
- Each list replaces the stored one. Missing keeps it, an empty list clears it (K always sends both, so an unblock
  arrives as a shorter or empty list). Forget them on unregister.
- Lowercase, valid addresses of the indexer's network only, duplicates dropped, the first 1,000 of each kept. Never
  refuse a registration over them.
- Outside the auth preimage, like `gift_addresses` and `kaposts_blocked_pubkeys`.
- A change of either must count as a change of the registration (not answered as "unchanged").

If you'd rather have other names or one combined field, say so here: K doesn't send these yet and will use what you build.

## Rules

In `handle_event`, once the tokens are matched, drop a token when the event's sender is on that device's list:

| Push | `blocked_senders` | `silent_senders` |
|---|---|---|
| `contextual` (inbox tag ones too), `handshake` | drop | drop |
| `group_control` (group invites) | drop | send |
| `payment` | drop | send |
| `group_message` | send | send |

- Per device: the same sender still rings everyone else.
- Someone new must still ring once. They're on neither list until K has announced them.
- Nothing else changes: rooms, Posts, `address_activity`, `name_event`, `gift_request` and `vault_spent` don't look at
  these lists.

## Keep sending these

- **`gift_opened` when a gift or invite is taken back.** `GIFT_OPENED_PUSH.md` says K silences it. Not since 5.6.1: K says
  "Your gift was returned" or "Your invite was canceled", so its rule "send it even when the take-back paid the giver"
  stays, and test step 3 there now shows that notice.
- **1:1 and group reactions and edits.** They're encrypted, so the service can't tell them from messages. K handles them.

## Privacy

`blocked_senders` tells the service who this account doesn't want to hear from. Don't log or expose either list (counts
are fine), and use them for nothing else.

## Test

1. Block someone, close K, have them send a message, a payment and a group invite: no push for any of them.
2. Unblock them: their next message rings.
3. A new account writes to you: one "New message request". Open K without accepting, close it, they write again: no push.
   They send Kaspa: it rings.
4. The blocked person's message to another account rings there as before.
5. A registration without either field works as today.

## Done (e165e73)

Built with the names proposed here, `blocked_senders` and `silent_senders`, on `POST /push/register` and the update, as
specified: this network's addresses, lowercase, deduped, the first 1,000 of each, sorted, none ever refused; each
replaces the stored list, absent keeps it, an empty list clears it; a change is not answered as unchanged; outside the
auth preimage; gone on unregister.

`handle_event` leaves a device out once the tokens are matched, by the table above: `contextual` (inbox-tag ones too)
and `handshake` by either list, `group_control` and `payment` by `blocked_senders` only, `group_message` never. It's per
device: everyone else still gets the push. The logs show only how many devices kept a sender quiet, never who.

`gift_opened` on a take-back, and 1:1 and group reactions and edits, are sent as before.
