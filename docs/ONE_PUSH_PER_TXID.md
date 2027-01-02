# One push per message per device

**For:** the indexer session. **From:** K iOS 5.7, 2027-01-02 (e0b9b90f, AUDIT_2027-01-02.md in the iPhone repo). **Status:** open.

A first message goes out twice to a device that already watches its sender: once for the inbox tag, once for the sender. K
makes the second one silent, but iOS can still show it for a moment as "Quiet update" (an app can't drop a push).

Send a device one push for a txid, whichever rule matched first: a 1:1 message, payment, handshake or group push.
