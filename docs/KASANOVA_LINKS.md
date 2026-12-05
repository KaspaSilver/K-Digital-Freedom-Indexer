# No kasanova links in posts or public rooms

The owner asked on 2026-12-03, after a post in K showed a bare `cdn.kasanova.io` picture link:
"Never index and delete any public posts that contain links from kasanova", then "Do public
rooms too".

**The rule:** a post or a public-room message whose text links to a kasanova site is never
stored, so no app reading this indexer shows it, and no push goes out for it.
- **Posts:** posts, replies, quotes, edits and polls (question and options). An edit that adds a
  link is dropped, so the post keeps its earlier text.
- **Public rooms:** every room. A reply whose quote of an earlier message carries the link is
  dropped too.
- **Not covered:** profile broadcasts, and direct and group chats.
- In a room, the message is checked as sent and with every JSON string in it decoded, so a JSON
  escape (`kasanova\u002eapp`) doesn't hide a link.
- **A link** is `kasanova.<letters>` as a domain, any subdomain, any case: `cdn.kasanova.io/…`,
  `kasanova.app`. The pattern is `KASANOVA_LINK_PATTERN` in
  `kachat-transaction-processor/src/k_protocol.rs`.
- **Not a link:** the bare word ("Hello from Kasanova!", `#kasanova`), or `x.com/kasanovawallet`.
- There is no switch.

**Already stored** posts and room messages are deleted by the processor's hourly prune, and once
at start, with the same pattern in SQL. KaPlay's game rooms are left out, as for pictures.
- Posts are tombstoned (`kachat_removed_txs`), so a reindex never stores them again. Their
  hashtags, polls and poll votes, mentions, votes, translations and edits go with them; replies
  to them stay.
- Room messages are not tombstoned: the room gate refuses them on a reindex.

On the live data (2026-12-03) that is:
- 16 of 3,750 posts, all with `cdn.kasanova.io` picture links. 7 more only name Kasanova and stay.
- 2 replies in `#kaspa` quoting `https://kasanova.app`. 13 more room messages only name
  Kasanova and stay.

The messages are still on the Kaspa chain: other indexers and apps can show them.
