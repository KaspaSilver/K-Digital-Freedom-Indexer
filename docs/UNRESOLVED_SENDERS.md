# Senders that were never worked out

**For:** the indexer session. **From:** K iOS 5.7, 2027-01-02 (e0b9b90f, AUDIT_2027-01-02.md in the iPhone repo). **Status:** open.

## 1. Try again

When looking a sender up fails to the end, the row is served with an empty sender and is tried again only at the next start.
Try those again about hourly while the row is kept.

## 2. Say so

Serve such a row with `"sender_unresolved": true`, so a reader can tell "not yet" from "given up". K waits a day for an empty
sender, then goes on without it.
