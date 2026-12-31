use crate::data_source::{Command, Request};
use crate::util::ToHex64;
use crate::virtual_chain_processor::SyncVccNotification;
use kaspa_rpc_core::GetVirtualChainFromBlockResponse;
use anyhow::Context;
use futures_util::FutureExt;
use std::time::Duration;
use tracing::{error, info};

/// How long the syncer waits before asking again after a reply with nothing new: the chain has
/// not moved past the last accepting block yet. Asking again at once looped on the node.
const EMPTY_REPLY_DELAY: Duration = Duration::from_millis(500);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotificationAck {
    Continue,
    Stop,
}

pub struct VirtualChainSyncer {
    syncer_id: u64,
    from: [u8; 32],
    vcc_tx: flume::Sender<SyncVccNotification>,
    commands_tx: workflow_core::channel::Sender<Command>,
    ack_rx: workflow_core::channel::Receiver<NotificationAck>,
}

impl VirtualChainSyncer {
    pub fn new(
        syncer_id: u64,
        from: [u8; 32],
        vcc_tx: flume::Sender<SyncVccNotification>,
        ack_rx: workflow_core::channel::Receiver<NotificationAck>,
        commands_tx: workflow_core::channel::Sender<Command>,
    ) -> Self {
        Self {
            syncer_id,
            from,
            vcc_tx,
            commands_tx,
            ack_rx,
        }
    }

    pub async fn process(&self) -> anyhow::Result<()> {
        let mut from = self.from;
        info!(from = %from.to_hex_64(), "Starting VirtualChainSyncer");

        let (resp_tx, resp_rx) = tokio::sync::oneshot::channel();

        self.commands_tx
            .send(Command::Request(Request::RequestVirtualChain {
                vc_from: from,
                response_channel: resp_tx,
            }))
            .await?;
        let mut last_was_empty;
        tokio::select! {
            r = resp_rx => {
                let r = r??;
                last_was_empty = is_empty(&r);
                from = r.added_chain_block_hashes.last().map(|h| h.as_bytes()).unwrap_or(from);
                self.vcc_tx.send_async(SyncVccNotification::VirtualChain {syncer_id: self.syncer_id,virtual_chain: r}).await.context("Failed to send first virtual chain")?;
            },
            r = self.ack_rx.recv().fuse() => {
                let r = r.context("Failed to receive first ack")?;
                match r {
                    NotificationAck::Continue => unreachable!(),
                    NotificationAck::Stop => {
                        return Ok(())
                    }
                }
            }
        }
        loop {
            match self.ack_rx.recv().await.context("Failed to receive ack")? {
                NotificationAck::Stop => return Ok(()),
                NotificationAck::Continue => {
                    if last_was_empty {
                        tokio::select! {
                            _ = tokio::time::sleep(EMPTY_REPLY_DELAY) => {}
                            r = self.ack_rx.recv().fuse() => {
                                match r.context("Failed to receive ack")? {
                                    NotificationAck::Continue => unreachable!(),
                                    NotificationAck::Stop => return Ok(()),
                                }
                            }
                        }
                    }
                    let (resp_tx, resp_rx) = tokio::sync::oneshot::channel();
                    self.commands_tx
                        .send(Command::Request(Request::RequestVirtualChain {
                            vc_from: from,
                            response_channel: resp_tx,
                        }))
                        .await
                        .context("Failed to send request")?;
                    tokio::select! {
                        r = resp_rx => {
                            let r = r.context("Failed to receive response")?.context("Failed response")?;
                            last_was_empty = is_empty(&r);
                            from = r.added_chain_block_hashes.last().map(|h| h.as_bytes()).unwrap_or(from);
                            self.vcc_tx.send_async(SyncVccNotification::VirtualChain {syncer_id: self.syncer_id,virtual_chain: r}).await.context("Failed to send virtual chain")?;
                        },
                        r = self.ack_rx.recv().fuse() => {
                            let r = r.context("Failed to receive ack")?;
                            match r {
                                NotificationAck::Continue => unreachable!(),
                                NotificationAck::Stop => {
                                    return Ok(())
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// A reply with no chain change.
fn is_empty(r: &GetVirtualChainFromBlockResponse) -> bool {
    r.added_chain_block_hashes.is_empty() && r.removed_chain_block_hashes.is_empty()
}

impl Drop for VirtualChainSyncer {
    fn drop(&mut self) {
        _ = self
            .vcc_tx
            .send(SyncVccNotification::Stopped {
                syncer_id: self.syncer_id,
            })
            .inspect_err(|_| {
                error!("Error sending `Stopped` to mark VirtualChainSyncer sender closed")
            });
    }
}
