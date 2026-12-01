# `/stats/names` fees: add `last30d`

**For:** the indexer session. **From:** the K iOS app (2026-12-01), Usernames > stats button
(`KachatFeeStatsView`, `KachatNamesRegistry.feeStats`). **Status:** done (2026-12-01):
`fees.last30d` is served, computed as asked.

K's Usernames screen now has a stats button that shows what usernames have paid the network over
the **last 7 days**, the **last 30 days** and **all time**. It reads `GET /names/activity/stats`
(the same handler as `/stats/names`, `names_api::names_stats`) and uses `fees.last7d` and
`fees.total` as served.

There is no 30-day figure, so for now K pages `/names/activity?length=200` back 30 days and adds
up the registry prices of the `register` / `renew` / `extend` events. That leaves out the network
fee (about 0.1%), so it doesn't exactly match the other two figures.

## What to build

Add `last30d` to the `fees` object, computed the same way as `last7d` (each transaction's inputs
minus outputs, once per transaction, `at > now - 30 days`):

```json
"fees": {
  "total": "3722239494194",
  "last24h": "3501677000",
  "last7d": "1088293111400",
  "last30d": "1549…",
  "transactions": 961,
  "pending": 0
}
```

The value is sompi as a decimal string, like the other fields. In `compute_names_stats`, add
`COALESCE(sum(fee) FILTER (WHERE at > $3), 0)::BIGINT AS d30` with `now - 30 * 86_400_000`
bound as `$3`.

Nothing else changes. K reads `fees.last30d` as soon as it's served and stops paging the activity.
An indexer without it keeps working, because K falls back to the price-based figure.
