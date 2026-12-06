# No pictures in public rooms

The owner asked on 2026-11-30, after a JPEG posted in `#kaspa` showed in K as a long run of text
instead of a picture.

**The rule:** a public-room message that carries a picture is never stored, so no app reading
this indexer shows it, and no push goes out for it. Applies in every room. KaPlay's rooms
already take only game data.

**What counts as a picture** (`carries_image` in `kachat-transaction-processor/src/k_protocol.rs`):
- A file part whose `mimeType` is `image/…`, whatever its content.
- `data:image/` anywhere in the message, in any case. This covers:
  - a file message (`{"type":"file","mimeType":"image/jpeg","content":"data:image/jpeg;base64,…"}`);
  - one pasted into a reply's text, which is what showed in `#kaspa`;
  - a data URL in plain text.
- Bare base64 picture data: the start of a JPEG (`/9j/`), PNG (`iVBORw0KGgo`) or GIF
  (`R0lGODdh`/`R0lGODlh`) anywhere in a base64 run, followed by at least 100 more base64
  characters. Line breaks are ignored (MIME wraps base64 at 76 characters), so wrapping or a
  character put before the marker doesn't hide it.
  - In the body of a `data:…;base64,` URL (a voice note) the marker counts only at the start:
    inside a long run it turns up by chance, in about 1 in 200 voice-note parts.
- `data:image/` is checked on the message as sent and, for a JSON message, on every string in it
  decoded. Base64 is read from a JSON message's strings decoded only, so a JSON escape (`\/9j\/`)
  doesn't hide a marker and escapes don't cut a voice note's run into pieces.

Voice notes (`data:audio/`) and text are not affected.

**Pictures already stored** are deleted by the processor's hourly prune, and once at start: SQL
picks the candidate rows, and the same `carries_image` decides. Each hourly pass reads only the
rows added since the last one (a full pass at start). On 2026-11-30 that covered two live messages, one in `#kaspa` and one in
`#kaspa-chinese`.
