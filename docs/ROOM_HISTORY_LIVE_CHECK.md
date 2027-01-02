# Is the live server still deleting room history after 30 days?

**For:** the indexer session. **From:** K iOS 5.7, 2027-01-02 (e0b9b90f, AUDIT_2027-01-02.md in the iPhone repo). **Status:** open.

**Do this first: each day it runs loses a day for good.**

`ROOM_HISTORY_FOREVER.md` (f01724b) keeps public room messages for good. The live server doesn't look like it does: on
2027-01-02 at 16:50 UTC the oldest message `/get-broadcasts` served in `#kaspa` was from 2026-12-03 17:18 UTC, 29.98 days
old, with nothing before it in any room asked about. At 17:33 UTC that message, by then just past 30 days, was still there,
so this may be a pruner that runs now and then, or one that stopped lately.

## Check

1. How the live transaction processor is started: `docker/kachat/app/run-processor.sh` passes
   `--broadcast-retention-days 0`. Is that the script and the image in use, built after f01724b?
2. Its log for room messages pruned by age.

## Done when

The oldest message in `#kaspa` stays the same over two days. Write here what it was, and since when.
