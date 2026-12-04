# Room pushes: say who sent the message

From the K iOS app, 2026-12-03. Open.

K's notifications now show the sender's picture with K's icon in its corner, and the sender's name as K knows it. For that the app's notification
extension needs the sender's address. 1:1 and group pushes have it. A public chat (room) push has it only when it @'s the receiver.

## Asked

Send `sender` (the sender's full address) in **every** room push:

- `broadcast_push` in `kasia-indexer/indexer/src/push.rs` sets `sender` from `mention_sender`. Set it always; keep `mention: true` for mentions alone.
- The same in the FCM data mirror.
- `InternalBroadcastPush` already carries `sender_address`.

Nothing else changes: title, subtitle, body, thread id and collapse id stay as they are, and older apps ignore the field.

## Check

A room message that @'s nobody arrives with `"sender": "kaspa:..."` and no `mention`. Muted rooms must stay muted: the app lets a push through a
room's bell only for `mention: true`, never because `sender` is there.
