# No pictures in public rooms

The owner asked on 2026-11-30, after a JPEG posted in `#kaspa` showed in K as a long run of text
instead of a picture.

**The rule:** a public-room message that carries a picture is never stored, so no app reading
this indexer shows it, and no push goes out for it. Applies in every room. KaPlay's rooms
already take only game data.

**What counts as a picture** (`carries_image` in `kachat-transaction-processor/src/k_protocol.rs`):
- `data:image/` anywhere in the message, in any case. This covers:
  - a file message (`{"type":"file","mimeType":"image/jpeg","content":"data:image/jpeg;base64,…"}`);
  - one pasted into a reply's text, which is what showed in `#kaspa`;
  - a data URL in plain text.
- Bare base64 picture data: the start of a JPEG (`/9j/`), PNG (`iVBORw0KGgo`) or GIF
  (`R0lGODdh`/`R0lGODlh`) at the start of a base64 run, followed by at least 100 more base64
  characters.
- Both are checked on the message as sent and, for a JSON message, on every string in it
  decoded, so a JSON escape (`\/9j\/`) doesn't hide one.

Voice notes (`data:audio/`) and text are not affected. Until 2026-12-05 the marker counted
anywhere, also by chance inside a voice note's base64, about once in 200 voice-note parts; none
of the 7 stored voice notes had it.

**Pictures already stored** are deleted by the processor's hourly prune, and once at start, with
the same pattern in SQL. On 2026-11-30 that covered two live messages, one in `#kaspa` and one in
`#kaspa-chinese`.
