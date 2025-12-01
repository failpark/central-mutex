use serde::{Deserialize, Serialize};

use crate::types::NodeId;

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct Message {
    pub term: u64,
    pub payload: MessagePayload,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub enum MessagePayload {
    Request { node_id: NodeId, timestamp: u64 },
    Grant { node_id: NodeId },
    GrantAck { node_id: NodeId },
    Release { node_id: NodeId },
    Heartbeat { state: CoordinatorState },
    HeartbeatAck,
    TermQuery,
    TermResponse { term: u64 },
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct CoordinatorState {
    pub term: u64,
    pub current_holder: Option<NodeId>,
    pub queue: Vec<(NodeId, u64)>, // (node_id, enqueued_timestamp_millis)
}