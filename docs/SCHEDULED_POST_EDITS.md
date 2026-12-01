# Scheduled post edits (from the K iOS app, 2026-12-01)

K now lets a person edit a scheduled post (its text and time) until 2 minutes before it goes
out. The phone signs the new version on exactly the original's coins, cancels the original
(`POST /cancel-scheduled-post`), then schedules the new one (`POST /schedule-post`). Only one of
the two can ever land on chain. Two small changes in `kachat-webserver/src/scheduled.rs` make
the indexer's answers truthful, so the phone never believes a post is scheduled when it isn't.

## 1. `schedule-post`: refuse a txId that already has a finished row

Today the insert is `ON CONFLICT (tx_id) DO NOTHING` and the answer is always
`{"status":"scheduled"}`. If a row with that txId already exists as `cancelled`, `failed` or
`submitted` (finished rows are kept 7 days), nothing is scheduled but the phone is told it is.

Wanted:
- The same txId already `scheduled` (a retry of the same request): keep answering 200
  `scheduled`, as now (idempotent).
- The same txId in any other status: answer **409** with
  `{"code":"ALREADY_FINISHED","error":"a scheduled post with this txId was already <status>"}`.

K now gives every edited version a txId it has never used for that post, so this should not
happen from K; the 409 is the safety net.

## 2. The tick: claim a row before relaying it

The tick selects due `scheduled` rows, relays each to `/internal/push/submit-tx`, then sets
`submitted WHERE status='scheduled'`. A cancel that lands between the relay and the UPDATE
answers 200 `cancelled` although the transaction was already sent.

Wanted: before relaying, flip the row to a new status `submitting`
(`UPDATE ... SET status='submitting' WHERE tx_id=$1 AND status='scheduled'`, and relay only if a
row was affected). Then `submitted` on success, or back to `scheduled` / `failed` on an error
as today. A cancel after the claim finds no `scheduled` row and answers `NOT_FOUND`.
`GET /scheduled-posts` may list `submitting` as is; K treats an unknown status as still waiting.

## How K reads the answers

- Cancel `NOT_FOUND` for a post the indexer held: K checks whether the original's coins are
  still unspent before scheduling the edit, so an original already sent is reported, not
  doubled.
- A 409 on schedule: the new version stays on the phone, which sends it at its time.
