//! What the liveness heartbeat (main.rs) reports. The heartbeat used to be written every 30 s
//! whatever happened, so the dashboard showed the processor healthy while its listener had lost
//! the database for good or every worker sat on one transaction. Now it is written only while:
//!
//! - the listener hears its own ping: every heartbeat sends `PING` on the notification channel
//!   (`pg_notify`), and the listener records when one comes back (`listener_heard_ping`). That
//!   proves the whole path the ingester's notifications take, not just that a task is running;
//! - no worker has been on one transaction for longer than `WORKER_STUCK_MS`.
//!
//! When either fails the heartbeat is not written (the dashboard shows the processor down) and
//! the reason is logged.

use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicI64, Ordering};

/// The payload of the heartbeat's own notification: never a transaction id (64 hex).
pub const PING: &str = "kachat-heartbeat-ping";
/// The ping must have come back within this long.
pub const LISTENER_SILENT_MS: i64 = 120_000;
/// One transaction should never take a worker this long (the node lookups wait in the pending
/// queue now, not in the worker).
pub const WORKER_STUCK_MS: i64 = 600_000;

static LAST_PING_MS: AtomicI64 = AtomicI64::new(0);
static STARTED_MS: AtomicI64 = AtomicI64::new(0);
/// Worker id -> when it took the transaction it is on.
static BUSY: std::sync::LazyLock<Mutex<HashMap<usize, i64>>> = std::sync::LazyLock::new(Default::default);

pub fn started(now_ms: i64) {
    STARTED_MS.store(now_ms, Ordering::Relaxed);
}

pub fn listener_heard_ping(now_ms: i64) {
    LAST_PING_MS.store(now_ms, Ordering::Relaxed);
}

pub fn worker_busy(worker: usize, now_ms: i64) {
    if let Ok(mut busy) = BUSY.lock() {
        busy.insert(worker, now_ms);
    }
}

pub fn worker_idle(worker: usize) {
    if let Ok(mut busy) = BUSY.lock() {
        busy.remove(&worker);
    }
}

/// None when healthy, else why not.
pub fn problem(now_ms: i64) -> Option<String> {
    let longest = BUSY.lock().ok().and_then(|busy| busy.values().map(|since| now_ms - since).max());
    judge(now_ms, STARTED_MS.load(Ordering::Relaxed), LAST_PING_MS.load(Ordering::Relaxed), longest)
}

/// The rule, pure: `last_ping` 0 = none heard yet, which is fine for the first
/// `LISTENER_SILENT_MS` after the start; `longest_busy` = how long the busiest worker has been on
/// its transaction.
fn judge(now_ms: i64, started_ms: i64, last_ping_ms: i64, longest_busy_ms: Option<i64>) -> Option<String> {
    let heard = if last_ping_ms > 0 { last_ping_ms } else { started_ms };
    if now_ms - heard > LISTENER_SILENT_MS {
        return Some(format!(
            "the notification listener has not heard its ping for {} s",
            (now_ms - heard) / 1000
        ));
    }
    if let Some(busy) = longest_busy_ms.filter(|busy| *busy > WORKER_STUCK_MS) {
        return Some(format!("a worker has been on one transaction for {} s", busy / 1000));
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn healthy_only_while_the_ping_comes_back_and_no_worker_is_stuck() {
        let t0 = 10_000_000;
        assert_eq!(judge(t0 + 1_000, t0, 0, None), None, "just started");
        assert!(judge(t0 + LISTENER_SILENT_MS + 1, t0, 0, None).is_some(), "never heard");
        assert_eq!(judge(t0 + LISTENER_SILENT_MS + 1, t0, t0 + 60_000, None), None);
        assert!(judge(t0 + 10 * LISTENER_SILENT_MS, t0, t0 + 60_000, None).is_some(), "went silent");
        assert_eq!(judge(t0 + 1_000, t0, 0, Some(WORKER_STUCK_MS)), None);
        assert!(judge(t0 + 1_000, t0, 0, Some(WORKER_STUCK_MS + 1)).is_some(), "stuck worker");
    }
}
