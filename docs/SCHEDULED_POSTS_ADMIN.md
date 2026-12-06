# Scheduled posts in the admin panel

The owner asked on 2026-12-01, through the Kaspa Quick Start session, for the panel to show the
posts queued with the indexer's scheduler. **Status:** done. Read only: nothing is cancelled or
deleted from here.

The public `GET /scheduled-posts?pubkey=` lists one key's queue. This lists the whole table
(`k_scheduled_posts`).

## Admin API (kachat-admin, behind the panel's `/kachat/api` proxy)

```
GET /api/scheduled-posts?status=<scheduled|submitting|submitted|failed|cancelled|all>&limit=25&offset=0
  -> { "total": 12,
       "counts": { "scheduled": 3, "submitting": 0, "submitted": 8, "failed": 1, "cancelled": 0 },
       "items": [ { "tx_id": "<hex>", "sender_pubkey": "<hex>", "not_before": 1764600000000,
                    "created_at": 1764500000000, "status": "scheduled", "submitted_at": null,
                    "error": null, "post_content": "text or null" } ] }
  400 { "error": "…" }   an unknown status
```

- `status` defaults to `all`. `limit` defaults to 25 and is held to 1–100.
- `total` counts the rows matching the filter. `counts` covers the whole table.
- `submitting` (added 2026-12-02, SCHEDULED_POST_EDITS.md): the scheduler is relaying the post,
  or the relay's answer was unclear and the next tick checks whether it landed. Usually seconds;
  minutes while the node or relay is having trouble.
- **Order:** posts still `scheduled` or `submitting` first, soonest `not_before` first. Then the rest, most recent
  first, by `submitted_at`, or `not_before` when that is null.
- Times are ms, as stored.
- `sender_pubkey` is compressed hex (`02`/`03` + x), as in `/api/moderation/recent`. A key stored
  x-only is sent as `02` + x, which gives the same address.
- `transaction_json` is never sent.
- The webserver deletes finished rows 7 days after they were submitted (or due), so the list
  holds the last week's finished posts.

## Refusals in the log (2026-12-01)

The owner saw K's scheduled post refused, with nothing in the indexer log to say why. Every
refused `POST /schedule-post` is now logged by the webserver with the reason and status the app
gets:

```
[scheduled] refused deadbeefdeadbeef from 02ababababababab: 400 invalid schedule signature
```

- The tx id and key are cut to 16 characters. `?` means the request body could not be read.
- The transaction itself is never logged.
- At most 30 lines a minute. Past that, the next line after the minute says how many were not
  logged.
- The answers to the app are unchanged.
