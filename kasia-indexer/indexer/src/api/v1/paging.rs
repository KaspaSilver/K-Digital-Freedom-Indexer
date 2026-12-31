//! Paging rules shared by the group reads (`/group-messages/*`, `/group-control/*`).
//!
//! Two gaps are closed here without changing what a reply looks like (docs/AUDIT_2026-12-31.md
//! #6); the apps are maintained elsewhere, so every change is one an existing client already
//! copes with:
//!
//! - **A cut inside one block time.** `/since` answers rows with `block_time > since` and reports
//!   the highest block time it returned. Cut at `limit` in the middle of rows sharing that block
//!   time, the rest were skipped by the next poll. Now the rest of that block time is sent too
//!   (`MAX_TIE_ROWS` more at most), so the reported time is a clean cut point.
//! - **A row indexed late.** A block can be indexed after blocks with later timestamps (parallel
//!   blocks, a slow peer); its rows sort before what a client already has, and `> since` or
//!   `> cursor` never returned them. Now a read also looks `LATE_ROW_MARGIN_MS` back and adds up
//!   to `MAX_LATE_ROWS` rows from there, on top of `limit`. A client has seen most of them
//!   already: every row carries its `tx_id`, the docs tell clients to dedupe on it
//!   (kasia-indexer/docs/GROUP_CHAT_API.md), and they already must, since a tx mined in two
//!   parallel blocks is stored once per block and comes back from both.
//!
//! Cursor pages add the late rows only when the cursor is recent (`RECENT_CURSOR_MS`: late rows
//! happen at the chain tip, so history paging is unchanged) and only when the page also has a
//! new row. The late rows come first, so the page stays oldest first and its last row, whose
//! cursor the client sends next, is always past the cursor it sent: a cursor never moves back.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashSet, VecDeque};

/// How far before `since`, or before a recent cursor, a read looks again for late rows.
pub(super) const LATE_ROW_MARGIN_MS: u64 = 10_000;
/// At most this many late rows are added to one reply.
pub(super) const MAX_LATE_ROWS: usize = 50;
/// A cursor within this of now is at the chain tip, where late rows happen.
pub(super) const RECENT_CURSOR_MS: u64 = 10 * 60 * 1000;
/// A `/since` reply cut inside one block time sends at most this many more rows of it. More than
/// that many rows of one block time in the asked lanes is past what a block holds; then the rest
/// of it is skipped, as before.
pub(super) const MAX_TIE_ROWS: usize = 500;

/// Now, in the milliseconds block times use.
pub(super) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis().min(u64::MAX as u128) as u64)
        .unwrap_or(0)
}

/// Where a cursor page starts reading, and from which block time it keeps late rows (None: no
/// late rows, the page reads exactly as before). Only a cursor sent without `block_time` gets
/// late rows; `block_time` is the older clients' inclusive form and is read as it was.
pub(super) fn cursor_read_start(
    cursor_block_time: Option<u64>,
    block_time: Option<u64>,
    now_ms: u64,
) -> (u64, Option<u64>) {
    if let Some(block_time) = block_time {
        return (block_time, None);
    }
    let Some(cursor_block_time) = cursor_block_time else {
        return (0, None);
    };
    if cursor_block_time.saturating_add(RECENT_CURSOR_MS) < now_ms {
        return (cursor_block_time, None);
    }
    let late_from = cursor_block_time.saturating_sub(LATE_ROW_MARGIN_MS);
    (late_from, Some(late_from))
}

/// One cursor page from `rows` (one lane, in key order, read from `cursor_read_start`): up to
/// `limit` rows past the cursor (`after_cursor`), each tx once, plus, when `late_from` is set and
/// the page has a new row, up to `MAX_LATE_ROWS` rows from `late_from` up to the cursor, first.
/// `build` turns a row into a reply row; None (its payload is gone) skips it and the page still
/// fills.
pub(super) fn cursor_page<T, R>(
    rows: impl Iterator<Item = anyhow::Result<T>>,
    limit: usize,
    late_from: Option<u64>,
    block_time: impl Fn(&T) -> u64,
    tx_id: impl Fn(&T) -> [u8; 32],
    after_cursor: impl Fn(&T) -> bool,
    mut build: impl FnMut(&T) -> anyhow::Result<Option<R>>,
) -> anyhow::Result<Vec<R>> {
    let mut seen = HashSet::new();
    let mut late: VecDeque<T> = VecDeque::new();
    let mut page = Vec::new();
    if limit == 0 {
        return Ok(page);
    }
    for row in rows {
        let row = row?;
        if !after_cursor(&row) {
            if late_from.is_some_and(|from| block_time(&row) >= from) {
                // The ones nearest the cursor are kept.
                late.push_back(row);
                if late.len() > MAX_LATE_ROWS {
                    late.pop_front();
                }
            }
            continue;
        }
        if !seen.insert(tx_id(&row)) {
            continue;
        }
        if let Some(built) = build(&row)? {
            page.push(built);
            if page.len() >= limit {
                break;
            }
        }
    }
    if page.is_empty() || late.is_empty() {
        return Ok(page);
    }
    let mut with_late = Vec::with_capacity(late.len() + page.len());
    for row in &late {
        if seen.insert(tx_id(row))
            && let Some(built) = build(row)?
        {
            with_late.push(built);
        }
    }
    with_late.extend(page);
    Ok(with_late)
}

/// A `/since` reply: its rows, oldest first, and the block time to send as the next `since`.
pub(super) struct SinceRows<R> {
    pub rows: Vec<R>,
    pub latest_block_time: u64,
}

/// One `/since` reply from `merged` (every asked lane, oldest first, read from
/// `since - LATE_ROW_MARGIN_MS`): rows with block time > `since`, each tx once, up to `limit`
/// plus the rest of the block time the cut fell in, plus up to `MAX_LATE_ROWS` late rows from
/// the margin. Only these are built: the limit is applied to the merged keys, not per lane.
/// `latest_block_time` is never below `since`. `order` sorts the reply as before:
/// (block time, tx id).
pub(super) fn since_rows<T, R>(
    merged: impl Iterator<Item = anyhow::Result<T>>,
    since: u64,
    limit: usize,
    block_time: impl Fn(&T) -> u64,
    tx_id: impl Fn(&T) -> [u8; 32],
    mut build: impl FnMut(&T) -> anyhow::Result<Option<R>>,
    order: impl FnMut(&R, &R) -> std::cmp::Ordering,
) -> anyhow::Result<SinceRows<R>> {
    let mut seen = HashSet::new();
    let mut late: VecDeque<T> = VecDeque::new();
    let mut rows = Vec::new();
    let mut latest_block_time = since;
    if limit == 0 {
        return Ok(SinceRows { rows, latest_block_time });
    }
    let late_from = since.saturating_sub(LATE_ROW_MARGIN_MS);
    let mut new_rows = 0;
    for row in merged {
        let row = row?;
        let time = block_time(&row);
        if time <= since {
            if since > 0 && time >= late_from {
                late.push_back(row);
                if late.len() > MAX_LATE_ROWS {
                    late.pop_front();
                }
            }
            continue;
        }
        // Past the limit, only rows of the block time the cut fell in are still taken, so the
        // next poll (`> latest_block_time`) skips none of them.
        if new_rows >= limit && (time != latest_block_time || new_rows >= limit + MAX_TIE_ROWS) {
            break;
        }
        if !seen.insert(tx_id(&row)) {
            continue;
        }
        if let Some(built) = build(&row)? {
            rows.push(built);
            new_rows += 1;
            latest_block_time = latest_block_time.max(time);
        }
    }
    for row in &late {
        if seen.insert(tx_id(row))
            && let Some(built) = build(row)?
        {
            rows.push(built);
        }
    }
    rows.sort_by(order);
    Ok(SinceRows { rows, latest_block_time })
}

/// Merges lanes that are each in block time order into one stream in block time order, reading
/// each lane only as far as the merged stream is taken. The first error ends it.
pub(super) fn merge_by_block_time<'a, T: 'a>(
    lanes: Vec<Box<dyn Iterator<Item = anyhow::Result<T>> + 'a>>,
    block_time: impl Fn(&T) -> u64 + 'a,
) -> impl Iterator<Item = anyhow::Result<T>> + 'a {
    MergeByBlockTime {
        heads: (0..lanes.len()).map(|_| None).collect(),
        lanes,
        heap: BinaryHeap::new(),
        block_time,
        started: false,
        refill: None,
        failed: false,
    }
}

struct MergeByBlockTime<'a, T, F> {
    lanes: Vec<Box<dyn Iterator<Item = anyhow::Result<T>> + 'a>>,
    /// The next row of each lane, once read.
    heads: Vec<Option<T>>,
    /// (block time, lane) of every lane with a head; the earliest on top, ties by lane.
    heap: BinaryHeap<Reverse<(u64, usize)>>,
    block_time: F,
    started: bool,
    /// The lane whose head was handed out last, read again on the next call.
    refill: Option<usize>,
    failed: bool,
}

impl<T, F: Fn(&T) -> u64> MergeByBlockTime<'_, T, F> {
    fn pull(&mut self, lane: usize) -> anyhow::Result<()> {
        if let Some(row) = self.lanes[lane].next().transpose()? {
            self.heap.push(Reverse(((self.block_time)(&row), lane)));
            self.heads[lane] = Some(row);
        }
        Ok(())
    }
}

impl<T, F: Fn(&T) -> u64> Iterator for MergeByBlockTime<'_, T, F> {
    type Item = anyhow::Result<T>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        let to_pull: Vec<usize> = if !self.started {
            self.started = true;
            (0..self.lanes.len()).collect()
        } else {
            self.refill.take().into_iter().collect()
        };
        for lane in to_pull {
            if let Err(err) = self.pull(lane) {
                self.failed = true;
                return Some(Err(err));
            }
        }
        let Reverse((_, lane)) = self.heap.pop()?;
        self.refill = Some(lane);
        self.heads[lane].take().map(Ok)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A test row: (block time, tx id byte).
    type Row = (u64, u8);

    fn lane(rows: &[Row]) -> Box<dyn Iterator<Item = anyhow::Result<Row>>> {
        Box::new(rows.to_vec().into_iter().map(Ok))
    }

    fn tx(row: &Row) -> [u8; 32] {
        [row.1; 32]
    }

    fn since(lanes: Vec<Box<dyn Iterator<Item = anyhow::Result<Row>>>>, since: u64, limit: usize) -> (Vec<Row>, u64) {
        let built = std::cell::Cell::new(0);
        let merged = merge_by_block_time(lanes, |row: &Row| row.0);
        let reply = since_rows(
            merged,
            since,
            limit,
            |row| row.0,
            tx,
            |row| {
                built.set(built.get() + 1);
                Ok(Some(*row))
            },
            |a, b| a.cmp(b),
        )
        .unwrap();
        // Only what is sent is built.
        assert_eq!(built.get(), reply.rows.len());
        (reply.rows, reply.latest_block_time)
    }

    #[test]
    fn lanes_merge_in_block_time_order() {
        let merged: Vec<Row> = merge_by_block_time(
            vec![lane(&[(1, 1), (5, 2), (9, 3)]), lane(&[]), lane(&[(2, 4), (5, 5)])],
            |row: &Row| row.0,
        )
        .map(Result::unwrap)
        .collect();
        assert_eq!(merged, vec![(1, 1), (2, 4), (5, 2), (5, 5), (9, 3)]);
    }

    #[test]
    fn a_lane_error_ends_the_merge() {
        let failing: Box<dyn Iterator<Item = anyhow::Result<Row>>> =
            Box::new(vec![Ok((1, 1)), Err(anyhow::anyhow!("read failed"))].into_iter());
        let mut merged = merge_by_block_time(vec![failing, lane(&[(3, 2)])], |row: &Row| row.0);
        assert_eq!(merged.next().unwrap().unwrap(), (1, 1));
        assert!(merged.next().unwrap().is_err());
        assert!(merged.next().is_none());
    }

    #[test]
    fn a_cut_inside_one_block_time_sends_the_rest_of_it() {
        // Three rows share block time 20; a limit of 2 cut between them, and the next poll
        // (`> 20`) skipped the third.
        let lanes = vec![lane(&[(10, 1), (20, 2), (30, 5)]), lane(&[(20, 3), (20, 4)])];
        let (rows, latest) = since(lanes, 0, 2);
        assert_eq!(rows, vec![(10, 1), (20, 2), (20, 3), (20, 4)]);
        assert_eq!(latest, 20);
        // A cut between block times is exact.
        let (rows, latest) = since(vec![lane(&[(10, 1), (20, 2), (30, 3)])], 0, 2);
        assert_eq!(rows, vec![(10, 1), (20, 2)]);
        assert_eq!(latest, 20);
    }

    #[test]
    fn the_limit_applies_across_lanes_before_any_row_is_built() {
        let many: Vec<Row> = (1..=100).map(|i| (i, i as u8)).collect();
        let lanes = (0..50).map(|_| lane(&many)).collect();
        // 50 lanes of 100 rows each, limit 10: ten rows are built, not 500.
        let (rows, latest) = since(lanes, 0, 10);
        assert_eq!(rows.len(), 10);
        assert_eq!(latest, 10);
    }

    #[test]
    fn a_late_row_just_before_since_is_sent_again_and_since_never_moves_back() {
        // The client polled up to 50_000; a row at 45_000 was indexed after that poll.
        let lanes = vec![lane(&[(39_000, 1), (45_000, 2), (50_000, 3)])];
        let (rows, latest) = since(lanes, 50_000, 100);
        assert_eq!(rows, vec![(45_000, 2), (50_000, 3)]);
        assert_eq!(latest, 50_000);
        // With new rows too: late ones first, the next since from the new ones only.
        let lanes = vec![lane(&[(45_000, 2), (50_000, 3), (60_000, 4)])];
        let (rows, latest) = since(lanes, 50_000, 1);
        assert_eq!(rows, vec![(45_000, 2), (50_000, 3), (60_000, 4)]);
        assert_eq!(latest, 60_000);
        // A first poll has no margin.
        let (rows, latest) = since(vec![lane(&[(0, 1), (5, 2)])], 0, 10);
        assert_eq!(rows, vec![(5, 2)]);
        assert_eq!(latest, 5);
    }

    #[test]
    fn a_tx_stored_twice_is_sent_once() {
        let (rows, _) = since(vec![lane(&[(10, 1), (12, 1)]), lane(&[(11, 2)])], 0, 10);
        assert_eq!(rows, vec![(10, 1), (11, 2)]);
    }

    fn page(rows: &[Row], cursor: Row, limit: usize, late_from: Option<u64>) -> Vec<Row> {
        cursor_page(
            rows.to_vec().into_iter().map(Ok),
            limit,
            late_from,
            |row: &Row| row.0,
            tx,
            |row| *row > cursor,
            |row| Ok(Some(*row)),
        )
        .unwrap()
    }

    #[test]
    fn a_recent_cursor_page_brings_late_rows_first_and_never_moves_the_cursor_back() {
        let now = 100_000_000;
        let cursor = (now - 1_000, 9);
        let (start, late_from) = cursor_read_start(Some(cursor.0), None, now);
        assert_eq!(start, cursor.0 - LATE_ROW_MARGIN_MS);
        // Indexed after the client's last page: a row 2 s before its cursor.
        let rows = [(cursor.0 - 2_000, 3), cursor, (cursor.0 + 10, 10), (cursor.0 + 20, 11)];
        let got = page(&rows, cursor, 1, late_from);
        // Late rows first; the last row, the next cursor, is past the one sent.
        assert_eq!(got, vec![(cursor.0 - 2_000, 3), cursor, (cursor.0 + 10, 10)]);
        assert!(*got.last().unwrap() > cursor);
        // Nothing new: nothing at all, as before, so the cursor stays where it is.
        assert!(page(&rows[..2], cursor, 10, late_from).is_empty());
    }

    #[test]
    fn history_pages_and_block_time_pages_read_as_before() {
        let now = 100_000_000;
        let old = now - RECENT_CURSOR_MS - 1;
        assert_eq!(cursor_read_start(Some(old), None, now), (old, None));
        assert_eq!(cursor_read_start(Some(now), Some(7), now), (7, None));
        assert_eq!(cursor_read_start(None, None, now), (0, None));
        let cursor = (old, 5);
        let rows = [(old, 4), cursor, (old + 1, 6), (old + 2, 7)];
        assert_eq!(page(&rows, cursor, 1, None), vec![(old + 1, 6)]);
        assert_eq!(page(&rows, cursor, 10, None), vec![(old + 1, 6), (old + 2, 7)]);
    }
}
