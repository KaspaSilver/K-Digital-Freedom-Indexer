use crate::block_processor::GapFillingProgress;
use crate::data_source::{Command, Request, RequestError};
use kaspa_rpc_core::{RpcBlock, RpcHash};
use std::time::Duration;
use tracing::{error, info, warn};

/// What a request to the data source came back with.
enum Reply<T> {
    Interrupted,
    Answer(Result<T, RequestError>),
}

/// The node's "cannot find header <hash>" for `hash`: it does not have the block (pruned).
fn is_missing_header(err: &workflow_rpc::client::error::Error, hash: &[u8; 32]) -> bool {
    let message = err.to_string();
    message.contains("cannot find header") && message.contains(&RpcHash::from_bytes(*hash).to_string())
}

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
    ///
    /// A gap whose start the node no longer has (pruned: the gap is older than the node keeps)
    /// failed the same way forever, retried every 5 minutes. Now the filler asks whether the
    /// node still has the target: if so it resumes from the node's pruning point (the blocks
    /// before it are gone from the node), otherwise it reports the gap unfillable.
    pub async fn sync(mut self) -> anyhow::Result<()> {
        let mut from_block = self.from_block;
        // Resumed from the pruning point once already: a second miss is a plain error.
        let mut resumed = false;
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
            let response = match self.request_blocks(from_block).await? {
                Reply::Interrupted => return self.interrupted().await,
                Reply::Answer(response) => response,
            };
            match response {
                Err(RequestError::RpcError(err))
                    if !resumed && is_missing_header(&err, &from_block) =>
                {
                    resumed = true;
                    match self.resume_point().await? {
                        Reply::Interrupted => return self.interrupted().await,
                        Reply::Answer(Ok(Some(pruning_point))) => {
                            warn!(
                                from = %RpcHash::from_bytes(from_block),
                                to = %RpcHash::from_bytes(self.target_block),
                                pruning_point = %RpcHash::from_bytes(pruning_point),
                                "The node pruned the gap's start: filling from its pruning point, the blocks before it are gone"
                            );
                            from_block = pruning_point;
                        }
                        Reply::Answer(Ok(None)) => {
                            warn!(
                                from = %RpcHash::from_bytes(self.from_block),
                                to = %RpcHash::from_bytes(self.target_block),
                                "The node pruned the whole gap: dropping it"
                            );
                            self.gap_result_tx
                                .send_async(GapFillingProgress::Unfillable {
                                    target: self.target_block,
                                })
                                .await?;
                            return Ok(());
                        }
                        Reply::Answer(Err(err)) => return self.failed(err).await,
                    }
                }
                Err(err) => return self.failed(err).await,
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

    /// Where a gap whose start the node pruned resumes: the node's pruning point when the node
    /// still has the target, None when it pruned that too.
    async fn resume_point(&mut self) -> anyhow::Result<Reply<Option<[u8; 32]>>> {
        let target = self.target_block;
        match self.request_blocks(target).await? {
            Reply::Interrupted => return Ok(Reply::Interrupted),
            Reply::Answer(Err(RequestError::RpcError(err))) if is_missing_header(&err, &target) => {
                return Ok(Reply::Answer(Ok(None)));
            }
            Reply::Answer(Err(err)) => return Ok(Reply::Answer(Err(err))),
            Reply::Answer(Ok(_)) => {}
        }
        let (tx, rx) = tokio::sync::oneshot::channel();
        let reply = self
            .ask(Request::RequestPruningPoint {
                response_channel: tx,
            }, rx)
            .await?;
        Ok(match reply {
            Reply::Interrupted => Reply::Interrupted,
            Reply::Answer(answer) => Reply::Answer(answer.map(Some)),
        })
    }

    async fn request_blocks(
        &mut self,
        blocks_from: [u8; 32],
    ) -> anyhow::Result<Reply<Vec<RpcBlock>>> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.ask(
            Request::RequestBlocks {
                blocks_from,
                response_channel: tx,
            },
            rx,
        )
        .await
    }

    /// Send `request` to the data source and wait for its answer or the interrupt.
    async fn ask<T>(
        &mut self,
        request: Request,
        rx: tokio::sync::oneshot::Receiver<Result<T, RequestError>>,
    ) -> anyhow::Result<Reply<T>> {
        let command_tx = &self.command_tx;
        let request = async move {
            command_tx.send(Command::Request(request)).await?;
            anyhow::Ok(rx.await?)
        };
        tokio::select! {
            biased;
            // Interrupted, or the block processor is gone (its sender dropped).
            _ = &mut self.interrupt_rx => Ok(Reply::Interrupted),
            response = request => Ok(Reply::Answer(response?)),
        }
    }

    /// Report a failed request (retried by the block processor), or wait for the interrupt when
    /// shutting down.
    async fn failed(&mut self, err: RequestError) -> anyhow::Result<()> {
        match err {
            RequestError::RpcError(err) => {
                self.gap_result_tx
                    .send_async(GapFillingProgress::Error {
                        target: self.target_block,
                        err,
                    })
                    .await?;
                Ok(())
            }
            RequestError::ShuttingDown => {
                // The block processor interrupts every filler at shutdown: wait for it
                // instead of asking again.
                _ = (&mut self.interrupt_rx).await;
                self.interrupted().await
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

    fn block(hash: u8) -> RpcBlock {
        RpcBlock {
            header: kaspa_rpc_core::RpcHeader {
                hash: RpcHash::from_bytes([hash; 32]),
                version: 1,
                parents_by_level: Vec::new(),
                hash_merkle_root: RpcHash::from_bytes([0; 32]),
                accepted_id_merkle_root: RpcHash::from_bytes([0; 32]),
                utxo_commitment: RpcHash::from_bytes([0; 32]),
                timestamp: 0,
                bits: 0,
                nonce: 0,
                daa_score: hash as u64,
                blue_work: kaspa_consensus_core::BlueWorkType::from_u64(hash as u64),
                blue_score: 0,
                pruning_point: RpcHash::from_bytes([0; 32]),
            },
            transactions: Vec::new(),
            verbose_data: None,
        }
    }

    /// The node's error for a block it does not have, as it arrives over wRPC.
    fn missing(hash: u8) -> RequestError {
        RequestError::RpcError(workflow_rpc::client::error::Error::RpcCall(
            workflow_rpc::error::ServerError::Text(format!(
                "cannot find header {}",
                RpcHash::from_bytes([hash; 32])
            )),
        ))
    }

    /// What the data source answers: the block asked from (None for the pruning point), the
    /// blocks reply, and the pruning point.
    type Answer = (Option<u8>, Result<Vec<RpcBlock>, RequestError>, Option<u8>);

    /// Play the data source: answer each request the filler sends with the next of `answers`
    /// (blocks from a hash, or the pruning point), checking what it asked.
    async fn serve(
        command_rx: &workflow_core::channel::Receiver<Command>,
        answers: Vec<Answer>,
    ) {
        for (expected_from, blocks, pruning_point) in answers {
            match command_rx.recv().await.expect("a request") {
                Command::Request(Request::RequestBlocks {
                    blocks_from,
                    response_channel,
                }) => {
                    assert_eq!(Some(blocks_from), expected_from.map(|h| [h; 32]));
                    _ = response_channel.send(blocks);
                }
                Command::Request(Request::RequestPruningPoint { response_channel }) => {
                    assert!(expected_from.is_none(), "asked the pruning point out of turn");
                    _ = response_channel.send(Ok([pruning_point.expect("a pruning point"); 32]));
                }
                _ => panic!("unexpected command"),
            }
        }
    }

    fn run(
        answers: Vec<Answer>,
    ) -> Vec<GapFillingProgress> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .expect("runtime");
        let (gap_tx, gap_rx) = flume::unbounded();
        let (command_tx, command_rx) = workflow_core::channel::bounded(4);
        let (_interrupt_tx, interrupt_rx) = tokio::sync::oneshot::channel();
        let filler = BlockGapFiller::new([1; 32], [9; 32], gap_tx, command_tx, interrupt_rx);
        runtime.block_on(async move {
            let task = tokio::spawn(filler.sync());
            serve(&command_rx, answers).await;
            task.await.unwrap().unwrap();
        });
        gap_rx.drain().collect()
    }

    /// A gap whose start the node pruned resumes from the node's pruning point when the node
    /// still has the target.
    #[test]
    fn a_gap_whose_start_was_pruned_resumes_from_the_pruning_point() {
        let progress = run(vec![
            (Some(1), Err(missing(1)), None),
            // The target is still there.
            (Some(9), Ok(vec![block(9)]), None),
            (None, Ok(vec![]), Some(5)),
            (Some(5), Ok(vec![block(5), block(6)]), None),
            (Some(6), Ok(vec![block(6), block(9)]), None),
        ]);
        assert!(matches!(
            &progress[..],
            [
                GapFillingProgress::Update { blocks: first, .. },
                GapFillingProgress::Finished { target, .. },
            ] if first.len() == 2 && *target == [9; 32]
        ));
    }

    /// A gap whose target the node pruned too is reported unfillable, not retried forever.
    #[test]
    fn a_gap_the_node_pruned_entirely_is_unfillable() {
        let progress = run(vec![
            (Some(1), Err(missing(1)), None),
            (Some(9), Err(missing(9)), None),
        ]);
        assert!(matches!(
            &progress[..],
            [GapFillingProgress::Unfillable { target }] if *target == [9; 32]
        ));
    }

    /// Resumed once, a second missing start is a plain error (the block processor retries the
    /// stored gap later, which checks again); another error is never taken for a pruned block.
    #[test]
    fn only_the_first_missing_start_resumes_and_other_errors_are_errors() {
        let progress = run(vec![
            (Some(1), Err(missing(1)), None),
            (Some(9), Ok(vec![block(9)]), None),
            (None, Ok(vec![]), Some(5)),
            (Some(5), Err(missing(5)), None),
        ]);
        assert!(matches!(&progress[..], [GapFillingProgress::Error { .. }]));

        // Another block's "cannot find header" does not count as the start's.
        let progress = run(vec![(Some(1), Err(missing(2)), None)]);
        assert!(matches!(&progress[..], [GapFillingProgress::Error { .. }]));
    }
}
