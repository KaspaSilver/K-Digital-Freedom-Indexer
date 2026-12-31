use crate::block_processor::GapFillingProgress;
use crate::data_source::{Command, Request, RequestError};
use kaspa_rpc_core::RpcHash;
use std::time::Duration;
use tracing::{error, info, warn};

/// Manages historical data synchronization from Kaspa node
pub struct BlockGapFiller {
    from_block: [u8; 32],
    /// Target sync position
    target_block: [u8; 32],
    gap_result_tx: flume::Sender<GapFillingProgress>,
    command_tx: workflow_core::channel::Sender<Command>,
    interrupt_rx: tokio::sync::oneshot::Receiver<()>,
    /// How long to wait before the first request: a filler started again after an error.
    start_delay: Duration,
}

impl BlockGapFiller {
    pub fn new(
        from_block: [u8; 32],
        target_block: [u8; 32],
        gap_result_tx: flume::Sender<GapFillingProgress>,
        command_tx: workflow_core::channel::Sender<Command>,
        interrupt_rx: tokio::sync::oneshot::Receiver<()>,
    ) -> Self {
        Self {
            from_block,
            target_block,
            gap_result_tx,
            command_tx,
            interrupt_rx,
            start_delay: Duration::ZERO,
        }
    }

    /// Wait `delay` before the first request (still stopping at once when interrupted).
    pub fn with_start_delay(mut self, delay: Duration) -> Self {
        self.start_delay = delay;
        self
    }

    /// Starts the synchronization process. The interrupt is watched at every wait: while
    /// disconnected the data source parks a request until it reconnects, and a filler that only
    /// looked between requests never stopped, so a shutdown then waited for it forever.
    pub async fn sync(mut self) -> anyhow::Result<()> {
        let mut from_block = self.from_block;
        info!(
            from = %RpcHash::from_bytes(self.from_block),
            to = %RpcHash::from_bytes(self.target_block),
            delay_secs = self.start_delay.as_secs(),
            "Starting historical data synchronization",
        );
        if !self.start_delay.is_zero() {
            tokio::select! {
                biased;
                _ = &mut self.interrupt_rx => return self.interrupted().await,
                _ = tokio::time::sleep(self.start_delay) => {}
            }
        }

        loop {
            let (tx, rx) = tokio::sync::oneshot::channel();
            let command_tx = &self.command_tx;
            let request = async move {
                command_tx
                    .send(Command::Request(Request::RequestBlocks {
                        blocks_from: from_block,
                        response_channel: tx,
                    }))
                    .await?;
                anyhow::Ok(rx.await?)
            };
            let response = tokio::select! {
                biased;
                // Interrupted, or the block processor is gone (its sender dropped).
                _ = &mut self.interrupt_rx => return self.interrupted().await,
                response = request => response?,
            };
            match response {
                Err(RequestError::RpcError(err)) => {
                    self.gap_result_tx
                        .send_async(GapFillingProgress::Error {
                            target: self.target_block,
                            err,
                        })
                        .await?;
                    return Ok(());
                }
                Err(RequestError::ShuttingDown) => {
                    // The block processor interrupts every filler at shutdown: wait for it
                    // instead of asking again.
                    _ = (&mut self.interrupt_rx).await;
                    return self.interrupted().await;
                }
                Ok(blocks)
                    if blocks
                        .iter()
                        .any(|b| b.header.hash.as_bytes() == self.target_block) =>
                {
                    self.gap_result_tx
                        .send_async(GapFillingProgress::Finished {
                            target: self.target_block,
                            blocks,
                        })
                        .await?;
                    info!(
                        from = %RpcHash::from_bytes(self.from_block),
                        to = %RpcHash::from_bytes(self.target_block),
                        "Finished historical data synchronization"
                    );
                    return Ok(());
                }
                Ok(blocks) => {
                    let Some(last) = blocks.last() else {
                        // Nothing past `from_block` and the target not reached: ask again later
                        // rather than at once.
                        warn!(from = %RpcHash::from_bytes(from_block), "Empty blocks reply while filling a gap");
                        tokio::select! {
                            biased;
                            _ = &mut self.interrupt_rx => return self.interrupted().await,
                            _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                        }
                        continue;
                    };
                    from_block = last.header.hash.as_bytes();
                    self.gap_result_tx
                        .send_async(GapFillingProgress::Update {
                            target: self.target_block,
                            blocks,
                        })
                        .await?;
                    continue;
                }
            }
        }
    }

    /// Tell the block processor this filler stopped without finishing.
    async fn interrupted(&self) -> anyhow::Result<()> {
        info!(to = %RpcHash::from_bytes(self.target_block), "Gap filler interrupted, stopping sync");
        _ = self
            .gap_result_tx
            .send_async(GapFillingProgress::Interrupted {
                target: self.target_block,
            })
            .await
            .inspect_err(|err| error!(%err, "Error sending interrupted notification"));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A filler whose request the data source parked (disconnected) stops when interrupted.
    #[test]
    fn a_filler_waiting_on_a_parked_request_stops_when_interrupted() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .expect("runtime");
        let (gap_tx, gap_rx) = flume::bounded(4);
        let (command_tx, command_rx) = workflow_core::channel::bounded(4);
        let (interrupt_tx, interrupt_rx) = tokio::sync::oneshot::channel();
        let filler = BlockGapFiller::new([1; 32], [2; 32], gap_tx, command_tx, interrupt_rx);
        runtime.block_on(async move {
            let task = tokio::spawn(filler.sync());
            // The request arrives and is held, never answered.
            let parked = command_rx.recv().await.expect("a request");
            assert!(matches!(parked, Command::Request(Request::RequestBlocks { .. })));
            interrupt_tx.send(()).unwrap();
            task.await.unwrap().unwrap();
            assert!(matches!(
                gap_rx.recv_async().await,
                Ok(GapFillingProgress::Interrupted { target }) if target == [2; 32]
            ));
            drop(parked);
        });
    }

    /// A filler started again after an error waits first, and an interrupt cuts the wait short.
    #[test]
    fn a_delayed_filler_is_interrupted_during_its_wait() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .expect("runtime");
        let (gap_tx, gap_rx) = flume::bounded(4);
        let (command_tx, command_rx) = workflow_core::channel::bounded(4);
        let (interrupt_tx, interrupt_rx) = tokio::sync::oneshot::channel();
        let filler = BlockGapFiller::new([1; 32], [2; 32], gap_tx, command_tx, interrupt_rx)
            .with_start_delay(Duration::from_secs(3600));
        runtime.block_on(async move {
            let task = tokio::spawn(filler.sync());
            tokio::task::yield_now().await;
            interrupt_tx.send(()).unwrap();
            task.await.unwrap().unwrap();
            assert!(command_rx.try_recv().is_err(), "nothing asked during the wait");
            assert!(matches!(
                gap_rx.recv_async().await,
                Ok(GapFillingProgress::Interrupted { .. })
            ));
        });
    }
}
