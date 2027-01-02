# "Listed since" reads

**For:** the indexer session. **From:** K iOS 5.7, 2027-01-02 (e0b9b90f, AUDIT_2027-01-02.md in the iPhone repo). **Status:** open.

## Why

A row listed late (its sender worked out late, blocks read after an outage) keeps its block time, so it stands before rows a
phone has read already. Phones ask for what's newer than the newest they have, so nobody asks for it again. K now reads the
last days of each recent chat again every six hours to find such rows, which downloads what it already has.

The cursor pages (`paging.rs`) already add late rows, but only to a page with a new row, and only near the cursor. That's
right for a cursor; `listed_since` covers what it can't.

## Build

- Each row keeps when it was listed: `listed_at`, ms, set when it's first served to readers (for a row whose sender was
  unknown, when the sender was worked out).
- `/contextual-messages/by-sender`, `/contextual-messages/by-inbox`, `/group-messages/since` and `/group-control/since` take
  an optional `listed_since=<ms>` (in the body for the two POSTs): every row listed from then on, whatever its block time,
  in listing order, with the same page limits.
- The answer's rows carry `listed_at`, so a reader can go on from the last one. Several rows can share one `listed_at`: the
  bound is inclusive.
- Without the parameter nothing changes. Rows from before this can take their block time as `listed_at`.

K uses it once it's served and drops its own look back.
