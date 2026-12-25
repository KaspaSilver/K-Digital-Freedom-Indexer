# Blocks, Arcade's third game

**For:** the indexer session. **From:** K iOS 5.6.1, 2026-12-25. **Status:** done (f152536).

K's Arcade has a third game beside Snake and 2048 (`KPLAY_ARCADE_LEADERBOARD.md`): Blocks. Its stamps are the same
broadcast in the hidden room `#kplay-arcade`, with `"game":"blocks"`. Until this is served, K shows only the player's own
scores for it.

## What to build

- Check every `blocks` stamp by replaying it, as the other two are, and keep the ones whose score matches. Stamps from
  before this ships count too: go over the room's history once.
- Serve `GET /arcade/leaderboard?game=blocks&period=month|all&limit=100`, the same answer as the other games.

Seed, SplitMix64 and `below(n)` are the ones Snake and 2048 use.

## The rules (ARCADE.md §4b)

Falling pieces of four squares; a full row goes. Called Blocks, never by the well-known trademark.

- Board 10 wide, 18 high, x right, y down, `cells[y*10+x]`, all empty to start.
- Seven shapes, each in its own square box (squares as x,y), turn 0:

| # | box | squares | starts at x |
|---|---|---|---|
| 0 | 4 | 0,1 1,1 2,1 3,1 | 3 |
| 1 | 2 | 0,0 1,0 0,1 1,1 | 4 |
| 2 | 3 | 1,0 0,1 1,1 2,1 | 3 |
| 3 | 3 | 1,0 2,0 0,1 1,1 | 3 |
| 4 | 3 | 0,0 1,0 1,1 2,1 | 3 |
| 5 | 3 | 0,0 0,1 1,1 2,1 | 3 |
| 6 | 3 | 2,0 0,1 1,1 2,1 | 3 |

- A quarter turn clockwise in a box of n: (x,y) becomes (n-1-y, x). Turns are numbered 0 to 3.
- A piece's place is its box's top left corner; the box may hang over the side, its squares may not. It fits when every
  square is on the board and on an empty cell. A piece starts at turn 0, y 0.
- The order: a bag of `[0,1,2,3,4,5,6]` shuffled with `for i = 6 down to 1: swap(bag[i], bag[below(i+1)])`, dealt from
  the front; when it's empty, a new one. The piece falling and the one after it are both dealt at the start, and one more
  each time a piece is fixed. Chance is used for nothing else.
- Fixed: its squares fill, then every full row goes at once and what's above comes down. 1, 2, 3 or 4 rows at once score
  10, 30, 60 or 100, times the level before they went: `level = 1 + rows / 10` (whole number; rows cleared so far).
- Over when the next piece doesn't fit where it starts, or `m` has reached 12,000 characters.
- `m`: each piece in order, with nothing between them, as one of:
  - **One character**, a straight drop: its place in `0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcd` is
    `turn * 10 + the column of its leftmost square`. The piece is put there at y 0, must fit, and goes straight down as
    far as it can.
  - **Its moves in brackets**, when a straight drop wouldn't end there: from its start, `L` and `R` one column, `D` one
    row down, `C` a quarter turn clockwise. A turn that doesn't fit is tried moved by (-1,0), (1,0), (0,-1), (-2,0),
    (2,0), the first that fits. Every move must be possible, and the piece must have nothing under it to fall into at
    the end.
- Replay: play every piece; none may come after the game is over, the game must be over at the end, and the score must
  equal `score`.
- Test vector: seed `0000000000000157`, `m` = `"114I2AEHUX7BWWEYbXJ3HG3HBHbbAD1BHVFZ(CRDDDDDC)F24"` gives score 70, 4 rows,
  40 pieces, over.

## Done (f152536)

`replay_blocks` in `kachat-webserver/src/arcade.rs` checks every `blocks` stamp, and
`GET /arcade/leaderboard?game=blocks&period=month|all&limit=100` serves the boards. The test vector replays to 70 points,
4 rows, 40 pieces. The room is replayed from its history at each start, so stamps sent before this build count too
(there were none on chain on 2026-12-25).
