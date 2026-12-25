# Two push texts

**For:** the indexer session (push service). **From:** K iOS 5.6.1, 2026-12-25. **Status:** done (f152536).

K's notification extension words both of these itself, but iOS shows a push as it was sent whenever the extension can't
run in time or leaves the text empty. So what the service sends has to be right too.

1. **Posts pushes:** the title is "Posts", never "KaPosts" or "KaPost" (owner, 2026-12-25: no KaPost wording anywhere
   people see). The thread id (`kaposts...`) and every field name stay as they are.
2. **`gift_opened`:** it's also sent when the giver takes a gift or invite back, where "Your gift was opened." is wrong.
   Make its text neutral: title "K", body "There's news about one of your links.". The fields stay as they are.

## Done (f152536)

Posts pushes are titled "Posts" (APNs alert and FCM data). `gift_opened` is titled "K" with the body "There's news
about one of your links.". The thread ids and fields are unchanged. The scheduling API's one error that said "KaPosts"
now says "posts".
