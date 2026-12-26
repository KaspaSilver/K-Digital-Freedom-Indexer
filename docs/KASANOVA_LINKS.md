# No kasanova links in posts or public rooms, no #KasanovaGames posts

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

## #KasanovaGames posts

The owner asked on 2026-12-15, after K's Posts feed filled with game results ("Link Dots · moves
· complete · Moves 30 · Score 1570 #KasanovaGames v1 · <id>"): "anything that has
#KasanovaGames don't show it in posts".

- **The rule:** a post, reply, quote, edit or poll whose text carries the `#KasanovaGames` tag is
  never stored, the same way as a kasanova link, and no push goes out for it.
- **The tag:** `#KasanovaGames` in any case, not a longer tag (`#KasanovaGamesFan`) and not the
  words without the `#`. The pattern is `KASANOVA_GAMES_TAG_PATTERN` in
  `kachat-transaction-processor/src/k_protocol.rs`.
- **Already stored** posts are deleted and tombstoned by the same hourly prune, with the same
  pattern in SQL.
- **Status:** done (aed88b4).
- Public rooms, profile broadcasts and chats are not covered; no room message carried the tag.
- There is no switch.

On the live data (2026-12-15): 9 posts, all from one address, and no room messages.

The messages are still on the Kaspa chain: other indexers and apps can show them.

### v2 results, without the tag (2026-12-25)

KasanovaGames v2 posts its results without the `#`, signed "KasanovaGames v2 · <game id>" ("Link Dots · level-9 ·
complete · Moves 5 · Points 5750 · Score 760 · KasanovaGames v2 · a07a7265-e25a-404f-93d7-3d406830e142"). The owner, on
2026-12-25: "These posts need to be filtered out cause they just clog up the feed".

- **The rule:** the same as for the tag. `KASANOVA_GAMES_TAG_PATTERN` now also matches the signature: `KasanovaGames`, a
  version (`v2`), then a full game id. The name in an ordinary sentence ("KasanovaGames v2 is out") is not matched.
- **Already stored:** 7 posts, all from one address (Link Dots, Minesweeper, 2048), deleted and tombstoned by the hourly
  prune. Its first run after a restart scans every post.
- **Status:** done (6f88cd9).
