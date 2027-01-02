# Public rooms: how far an answer reaches, and what was removed

**For:** the indexer session. **From:** K iOS 5.7, 2027-01-02 (e0b9b90f, AUDIT_2027-01-02.md in the iPhone repo). **Status:** open.

K takes the indexer as the truth for a room: a message it holds that an answer leaves out is removed from the phone. Two
things it can't tell from `/get-broadcasts` today.

## 1. How far the answer reaches

A server minutes behind answers as ever, and its newest messages look removed. Add `indexed_through` (ms) to the answer: the
block time the processor has got to. K now waits 15 minutes before taking anything newer than the newest row as removed; with
the field it needs no guess.

## 2. What was removed

A phone that holds an older message never learns that a moderator, the word filter or its sender's delete took it out, since
K only compares the pages it reads. A new read, for example:

`GET /get-broadcasts-removed?channel=<name>&since=<ms>&limit=<n>`
-> `{"removed":[{"txId":"...","removedAt":<ms>}],"hasMore":false}`, oldest removal first, `since` inclusive.

Txids and times only, never the content or who removed it. Keep them as long as the room's messages. If you'd rather have
other names, say so here: K doesn't ask yet.
