use crate::config::AppConfig;
use crate::database::DbPool;
use crate::reindex::CatchUp;
use anyhow::{Result, anyhow};
use sqlx::postgres::PgListener;
use tokio::sync::mpsc;
use tracing::{error, info, warn};

pub struct NotificationListener {
    config: AppConfig,
    notification_sender: mpsc::UnboundedSender<String>,
    pool: DbPool,
}

impl NotificationListener {
    pub fn new(config: AppConfig, notification_sender: mpsc::UnboundedSender<String>, pool: DbPool) -> Self {
        Self {
            config,
            notification_sender,
            pool,
        }
    }

    /// Listens for the life of the processor. A notification sent while no connection listens
    /// is lost (Postgres keeps none for a listener that is not there), so every time LISTEN is
    /// active again the transactions inserted meanwhile are read from `transactions` and queued
    /// (reindex.rs `catch_up`): the first time, the last hour (a restart); after a lost
    /// connection, from a while before it was lost. The catch-up runs only once LISTEN is active,
    /// so nothing falls between the two.
    pub async fn start(&self) -> Result<()> {
        // The catch-up the next LISTEN runs: the first one is the start's; once a connection
        // that listened is lost, a reconnect's from when it was lost (a failed attempt to
        // connect again keeps that time: the gap began then).
        let mut mode = CatchUp::Startup;
        loop {
            let mut listened = false;
            match self.connect_and_listen(mode, &mut listened).await {
                Ok(()) => {
                    info!("Notification listener stopped gracefully");
                    break;
                }
                Err(e) => {
                    if listened {
                        mode = CatchUp::Reconnect { lost_at: crate::bcast_pending::now_ms() };
                    }
                    error!("Notification listener error: {}", e);
                    warn!(
                        "Reconnecting in {} ms",
                        self.config.processing.retry_delay_ms
                    );
                    tokio::time::sleep(tokio::time::Duration::from_millis(
                        self.config.processing.retry_delay_ms,
                    ))
                    .await;
                }
            }
        }
        Ok(())
    }

    async fn connect_and_listen(&self, mode: CatchUp, listened: &mut bool) -> Result<()> {
        // Create connection string
        let connection_string = self.config.connection_string();

        // Create a PostgreSQL listener
        let mut listener = PgListener::connect(&connection_string).await?;

        info!("Connected to database for notifications");

        // Subscribe to the channel
        listener
            .listen(&self.config.processing.channel_name)
            .await?;
        *listened = true;
        info!(
            "Listening on channel: {}",
            self.config.processing.channel_name
        );

        // LISTEN is active: now read what was inserted while nothing listened. Detached, so the
        // notifications that arrive meanwhile are taken at once (a transaction both paths see is
        // queued once: reindex.rs `note_seen`).
        let (pool, sender) = (self.pool.clone(), self.notification_sender.clone());
        tokio::spawn(async move { crate::reindex::catch_up(&pool, sender, mode).await });

        let notification_sender = self.notification_sender.clone();

        info!("Notification listener is now active and waiting for database triggers");

        // Process notifications. `try_recv`, not `recv`: `recv` reconnects on its own when the
        // connection drops and gives no sign of it, so what was sent in the gap was lost without
        // a catch-up. `try_recv` returns None for a lost connection: this connection is dropped
        // and the loop in `start` connects again, LISTENs and catches up.
        loop {
            match listener.try_recv().await {
                Ok(Some(notification)) => {
                    let payload = notification.payload();
                    // The heartbeat's own ping (health.rs): proof this path works, not a tx.
                    if payload == crate::health::PING {
                        crate::health::listener_heard_ping(crate::bcast_pending::now_ms());
                        continue;
                    }
                    // Send the transaction ID to the processing queue (once: a catch-up may
                    // have queued it already).
                    if !crate::reindex::note_seen(payload) {
                        continue;
                    }
                    if let Err(e) = notification_sender.send(payload.to_string()) {
                        error!("Failed to send notification to queue: {}", e);
                        break;
                    }
                }
                Ok(None) => return Err(anyhow!("the database connection was lost")),
                Err(e) => return Err(anyhow!("receiving a notification: {e}")),
            }
        }

        Ok(())
    }
}
