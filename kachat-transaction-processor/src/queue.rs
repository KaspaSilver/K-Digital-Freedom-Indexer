use std::sync::Arc;
use tokio::sync::{Mutex, mpsc};

/// The one work queue every worker takes from. Transactions used to be dealt round-robin into a
/// queue per worker with no stealing: one slow transaction (a broadcast waiting on its sender, a
/// tip on its outputs) held up everything dealt to that worker while the others sat idle. Now
/// whichever worker is free takes the next one.
#[derive(Clone)]
pub struct SharedQueue {
    receiver: Arc<Mutex<mpsc::UnboundedReceiver<String>>>,
}

impl SharedQueue {
    pub fn new(receiver: mpsc::UnboundedReceiver<String>) -> Self {
        Self { receiver: Arc::new(Mutex::new(receiver)) }
    }

    /// The next transaction id, or None once every sender is gone. The lock is held only while
    /// waiting for one, never while it is processed.
    pub async fn next(&self) -> Option<String> {
        self.receiver.lock().await.recv().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_busy_taker_does_not_hold_up_the_others() {
        let (tx, rx) = mpsc::unbounded_channel();
        let queue = SharedQueue::new(rx);
        for n in 0..3 {
            tx.send(n.to_string()).unwrap();
        }
        // The first taker keeps its item (busy); a second one still gets the rest.
        let first = queue.next().await;
        let other = queue.clone();
        assert_eq!(first.as_deref(), Some("0"));
        assert_eq!(other.next().await.as_deref(), Some("1"));
        assert_eq!(other.next().await.as_deref(), Some("2"));
        drop(tx);
        assert_eq!(queue.next().await, None);
    }
}
