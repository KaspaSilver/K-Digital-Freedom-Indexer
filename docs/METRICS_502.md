# `/metrics` answers 502

**For:** the indexer session. **From:** the K iOS app, 2026-12-01. **Status:** done (2026-12-02), 8fdd6d5. Live once the
KaChat image is rebuilt.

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

## Found (2026-12-02)

- `/metrics` is not the webserver's: the proxy sends it to the chat indexer (`kachat-app:8600`).
  So it fails whenever the chat indexer isn't listening, while the webserver's endpoints
  (`/stats`, `/broadcast-channels`, message reads) keep answering.
- It answered 200 again on 2026-12-02. The container was recreated at 00:43 UTC that day, so the
  logs from 2026-12-01 are gone and the exact cause that day can't be read back.
- **What was found:** after every restart, the chat indexer took about 2 minutes to open its API.
  About 1.5 minutes of that was two exact counts done before the API starts (chat messages,
  4.2 million; blocks, 4 million), each walking its whole partition. `/metrics` answered 502 the
  whole time. Several restarts or rebuilds in a row would look like a long outage.
- **Fix (8fdd6d5):** those two counts are approximate at startup, like the other counts. The
  periodic processor already replaced the message count with the approximate one every tick.
  The API now opens seconds after a start. The timing is from the 2026-12-02 restart's log; the
  new build hasn't been timed on the live data yet.
- The route needs no other change. It stays cheap and unauthenticated.
