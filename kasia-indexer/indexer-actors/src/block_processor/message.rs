use kaspa_rpc_core::RpcBlock;
use std::sync::Arc;

#[derive(Debug)]
pub enum BlockNotification {
    Connected { sink: [u8; 32], pp: [u8; 32] },
    Disconnected,
    Shutdown,
    Notification(Arc<RpcBlock>),
}

#[derive(Debug)]
pub enum GapFillingProgress {
    Update {
        target: [u8; 32],
        blocks: Vec<RpcBlock>,
    },
    Interrupted {
        target: [u8; 32],
    },
    Finished {
        target: [u8; 32],
        blocks: Vec<RpcBlock>,
    },
    Error {
        target: [u8; 32],
        err: workflow_rpc::client::error::Error,
    },
    /// The node no longer has the gap's target either (pruned): every block of the gap is older
    /// than the node keeps, so nothing can fill it.
    Unfillable {
        target: [u8; 32],
    },
}
