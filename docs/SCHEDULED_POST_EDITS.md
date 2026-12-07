# Scheduled post edits (from the K iOS app, 2026-12-01)

**Status:** done (2026-12-02), 99aa562. Live once the KaChat image is rebuilt.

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

Since 2026-12-05 (docs/AUDIT_2026-12-05.md):
- **The list hides unpublished text.** `GET /scheduled-posts?pubkey=` without the owner's
  signature leaves out `postContent` of every post not `submitted`. Rows, statuses, errors and
  times are listed as before; the apps read only those.
  - To get the text, a request adds `ts` (ms, within 5 minutes of the server's clock) and
    `signature`: the key's signature over `list-scheduled:<pubkey>:<ts>`, the same signing as
    cancel.
- **A post due while the node is down or restarting** is tried again on the next tick.
  - Before, the relay answered 502 for every error, and the scheduler failed the post for good.
  - Now the relay answers 422 when the node refused the transaction (the only answer that fails
    a post), and 503 for anything else.
  - A transaction the node already has counts as sent.
- **A post whose relay timed out after the node took it** is marked `submitted`, not `failed`:
  its spent coins are checked against the node's mempool and the key's own coins first.
- **A node that is still syncing** is not asked for coins: the tick relays unchecked.
- **A repeat of a waiting txId** is answered with the stored `notBefore`, not the new one.
- **The 50-post quota and the one-row-per-coin rule** count all three forms of the key. They
  are checked and stored in one transaction under a lock on the key.

Since 2026-12-06 (docs/AUDIT_2026-12-05b.md):
- **A post whose relay answer was unclear stays `submitting`.** After a 5xx or a timeout once the
  request was sent, the node may have the transaction. The post keeps `submitting`, so a cancel
  can't succeed while it is published. The next tick checks whether it landed (the key's coins,
  the indexer's tables, the node's mempool) before sending it again. A post goes back to
  `scheduled` only when the relay never got it (no connection, 401, 404, 413 or 429). A restart no
  longer resets `submitting` rows: they are checked the same way. So `submitting` can now last
  minutes, not seconds.
- **A post that landed is not failed.** Before calling a post failed because its coins were
  spent, or on a 422, the same landed check runs. A post whose outcome was unclear gets 10 minutes
  for the processor to store it.
- **Retries back off:** 1 minute, doubling, at most 30 minutes. A post still unsent 24 hours
  after it was due, after at least 5 tries since the webserver started, is marked `failed` with
  `not sent after N tries since it was due: <last reason>`.
- **A retry of a txId that is `submitting`** gets 200 with `status: "submitting"`, not 409.
- **Cancel takes any form of the key** (`x`, `02‖x`, `03‖x`). Cancelling a `submitting` post still
  answers 404 `NOT_FOUND`; the message says it is being sent. Each author gets one turn per round
  of a tick, whatever form of the key their posts were scheduled under.
- **The list proof may travel in headers:** `X-Scheduled-List-Ts` and
  `X-Scheduled-List-Signature`, so proxies don't log it. `ts` and `signature` in the query still
  work.

Since 2026-12-07 (docs/AUDIT_2026-12-07.md):
- **The landed check knows every kind.** Besides posts, edits, votes and tombstones it reads the
  tables of profile broadcasts, follows, blocks, deletes, tips, room messages and room deletes
  (and a reindex's consumed copy). For what the processor accepts but stores nowhere (an unfollow
  or unblock, a denylisted author's post), it asks the node: the block the ingester saw the
  transaction in, then whether the virtual chain accepted it within 300 blue scores of that block.
- **The 10 minutes count from the latest unclear send,** not the first unclear answer: a post sent
  again with no clear answer gets its full 10 minutes from that send.

## How K reads the answers

- Cancel `NOT_FOUND` for a post the indexer held: K checks whether the original's coins are
  still unspent before scheduling the edit, so an original already sent is reported, not
  doubled.
- A 409 on schedule: the new version stays on the phone, which sends it at its time.

## Done (99aa562)

1. `schedule-post` looks the txId up right after the request's signature and payload checks:
   - `scheduled`: 200 `scheduled`, as before.
   - Any other status, `submitting` included: 409 `ALREADY_FINISHED`,
     `a scheduled post with this txId was already <status>`.
   - The same answers if another request stores the txId between that check and the insert.
2. The tick claims each due row as `submitting` before relaying it. Then:
   - relayed: `submitted`;
   - the node rejects it: `failed`;
   - the relay can't be reached: back to `scheduled` for the next tick.
   - A cancel that lands first wins, and the row is skipped.
3. A row left `submitting` by a restart mid-relay goes back to `scheduled` when the webserver
   starts. If it had reached the node, the retry fails instead of sending it twice. (Changed
   2026-12-06: such rows stay `submitting` and are checked, see above.)
4. A `submitting` row counts toward the key's 50-post quota and still holds its coins.
   Clean-up never deletes or empties it.
5. `GET /api/scheduled-posts` (admin) lists and counts `submitting` too.

Tested on a throwaway database with a fake relay:
- a due post went `submitting` → `submitted`;
- a post left `submitting` was due again after a restart;
- with the relay down, the post went back to `scheduled`.
