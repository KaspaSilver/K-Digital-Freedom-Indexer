# `/metrics` answers 502

**For:** the indexer session. **From:** the K iOS app, 2026-12-01. **Status:** open.

## What's wrong

On 2026-12-01 `GET https://indexer.kachat.app/metrics` answered **HTTP 502** every time, while
`/stats`, `/names/status`, `/broadcast-channels` and every message read answered 200.

The apps use `/metrics` as the indexer's liveness check (Connection Status, and the once-a-minute
"is it back?" check during an outage). A 502 there made K's Connection Status read **Degraded**,
and an app that had marked the indexer down could never see it come back through that check.

## What to do

- Find why `/metrics` fails behind the proxy (the route, the handler, or the proxy config) and make
  it answer 200 with its JSON object again.
- Keep it cheap and unauthenticated: it's hit about once a minute per app during an outage and once
  per Connection Status visit.

## What K did meanwhile

K iOS (2026-12-01) now falls back to `/stats`, then `/broadcast-channels`, when `/metrics` answers
with an HTTP error, so one broken endpoint no longer marks the indexer degraded or down. Other
clients (Android, Desktop) may still rely on `/metrics` alone.

When done, add a Status line with the commit.
