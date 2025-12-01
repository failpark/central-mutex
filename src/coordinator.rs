use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use log::{debug, warn, info};
use tokio::time::{interval, Duration};

use crate::config::{GRANT_ACK_TIMEOUT, QUEUE_ENTRY_TIMEOUT, HEARTBEAT_INTERVAL, RELEASE_TIMEOUT};
use crate::message::{Message, MessagePayload, CoordinatorState};
use crate::network::NetworkLayer;
use crate::types::NodeId;

#[derive(Debug, Clone)]
pub struct QueueEntry {
    pub node_id: NodeId,
    pub timestamp: u64,
    pub enqueued_at: u64,
}

pub struct Coordinator {
    pub node_id: NodeId,
    pub term: u64,
    pub request_queue: VecDeque<QueueEntry>,
    pub current_holder: Option<NodeId>,
    pub holder_grant_time: Option<u64>,
    pub pending_grant: Option<(NodeId, u64)>,
    pub backup_addr: SocketAddr,
    pub network: Arc<NetworkLayer>,
    pub node_addresses: HashMap<NodeId, SocketAddr>,
}

impl Coordinator {
    pub fn new(
        node_id: NodeId,
        term: u64,
        backup_addr: SocketAddr,
        network: Arc<NetworkLayer>,
    ) -> Self {
        Self {
            node_id,
            term,
            request_queue: VecDeque::new(),
            current_holder: None,
            holder_grant_time: None,
            pending_grant: None,
            backup_addr,
            network,
            node_addresses: HashMap::new(),
        }
    }

    pub async fn handle_message(&mut self, msg: Message, src: SocketAddr) {
        match msg.payload {
            MessagePayload::Request { node_id, timestamp } => {
                self.handle_request(node_id, timestamp, src).await;
            }
            MessagePayload::GrantAck { node_id } => {
                self.handle_grant_ack(node_id).await;
            }
            MessagePayload::Release { node_id } => {
                self.handle_release(node_id).await;
            }
            MessagePayload::TermQuery => {
                self.handle_term_query(src).await;
            }
            _ => {
                warn!("[COORD] Unexpected message payload: {:?}", msg.payload);
            }
        }
    }

    pub async fn handle_request(&mut self, node_id: NodeId, timestamp: u64, src: SocketAddr) {
        // Store source address for later GRANT sending
        self.node_addresses.insert(node_id, src);

        // CRITICAL: Follow the exact order from reference
        
        // 1. Reject old term messages
        if timestamp < self.term {
            debug!("[COORD] Rejecting old term REQUEST from node {}", node_id);
            return;
        }

        // 2. Check if node already in queue (return early)
        if self.request_queue.iter().any(|e| e.node_id == node_id) {
            debug!("[COORD] Duplicate REQUEST from queued node {}, ignoring", node_id);
            return;
        }

        // 3. Check if node is current holder (resend GRANT)
        if self.current_holder == Some(node_id) {
            debug!("[COORD] Duplicate REQUEST from holder, resending GRANT");
            self.send_grant(node_id).await;
            return;
        }

        // 4. Check pending_grant (handle lease expiry or resend)
        if let Some((pending_node, grant_time)) = self.pending_grant {
            if pending_node == node_id {
                if now_millis() - grant_time > GRANT_ACK_TIMEOUT.as_millis() as u64 {
                    debug!("[COORD] Pending grant lease expired for {}", node_id);
                    self.pending_grant = None;
                    // Fall through to normal processing
                } else {
                    debug!("[COORD] Duplicate REQUEST from {}, resending GRANT", node_id);
                    self.send_grant(node_id).await;
                    return;
                }
            }
            // Another node has pending grant, must queue this request
        }

        // 5. Grant if available, else queue
        if self.current_holder.is_none() && self.pending_grant.is_none() {
            self.pending_grant = Some((node_id, now_millis()));
            self.send_grant(node_id).await;
            info!("[COORD] GRANTED to {} (awaiting ACK)", node_id);
        } else {
            info!("[COORD] Queueing REQUEST from {}", node_id);
            self.request_queue.push_back(QueueEntry {
                node_id,
                timestamp,
                enqueued_at: now_millis(),
            });
        }
    }

    pub async fn handle_grant_ack(&mut self, node_id: NodeId) {
        if let Some((pending_node, _)) = self.pending_grant {
            if pending_node == node_id {
                info!("[COORD] Received GRANT_ACK from {}", node_id);
                self.current_holder = Some(node_id);
                self.holder_grant_time = Some(now_millis());
                self.pending_grant = None;
            } else {
                warn!("[COORD] Spurious GRANT_ACK from {}, ignoring", node_id);
            }
        } else {
            warn!("[COORD] GRANT_ACK from {} with no pending grant, ignoring", node_id);
        }
    }

    pub async fn handle_release(&mut self, node_id: NodeId) {
        if self.current_holder == Some(node_id) {
            info!("[COORD] RELEASE from holder {}", node_id);
            self.current_holder = None;
            self.holder_grant_time = None;
            self.grant_next_in_queue().await;
        } else {
            warn!("[COORD] Spurious RELEASE from {}, ignoring", node_id);
        }
    }

    pub async fn handle_term_query(&self, src: SocketAddr) {
        let msg = Message {
            term: self.term,
            payload: MessagePayload::TermResponse { term: self.term },
        };
        self.network.send_message(&msg, src).await;
        debug!("[COORD] Sent TERM_RESPONSE({}) to {:?}", self.term, src);
    }

    pub async fn grant_next_in_queue(&mut self) {
        self.cleanup_stale_queue_entries();

        if let Some(entry) = self.request_queue.pop_front() {
            self.pending_grant = Some((entry.node_id, now_millis()));
            self.send_grant(entry.node_id).await;
            info!("[COORD] Granted to {} from queue (awaiting GRANT_ACK)", entry.node_id);
        }
    }

    pub fn cleanup_stale_queue_entries(&mut self) {
        let now = now_millis();
        let timeout_ms = QUEUE_ENTRY_TIMEOUT.as_millis() as u64;

        self.request_queue.retain(|entry| {
            if now - entry.enqueued_at > timeout_ms {
                debug!("[COORD] Removing stale queue entry for {}", entry.node_id);
                false
            } else {
                true
            }
        });
    }

    async fn send_grant(&self, node_id: NodeId) {
        if let Some(&addr) = self.node_addresses.get(&node_id) {
            let msg = Message {
                term: self.term,
                payload: MessagePayload::Grant { node_id },
            };
            self.network.send_message(&msg, addr).await;
            debug!("[COORD] Sent GRANT to node {} at {}", node_id, addr);
        } else {
            warn!("[COORD] No address found for node {} when sending GRANT", node_id);
        }
    }

    pub async fn run(&mut self) {
        let mut heartbeat_interval = interval(HEARTBEAT_INTERVAL);
        let mut timeout_check_interval = interval(Duration::from_secs(1));

        loop {
            tokio::select! {
                msg_result = self.network.receive_message() => {
                    if let Ok((msg, src)) = msg_result {
                        self.handle_message(msg, src).await;
                    }
                }
                _ = heartbeat_interval.tick() => {
                    self.send_heartbeat().await;
                }
                _ = timeout_check_interval.tick() => {
                    self.check_timeouts().await;
                }
            }
        }
    }

    async fn send_heartbeat(&self) {
        let state = CoordinatorState {
            term: self.term,
            current_holder: self.current_holder,
            queue: self.request_queue.iter()
                .map(|e| (e.node_id, e.enqueued_at))
                .collect(),
        };

        let msg = Message {
            term: self.term,
            payload: MessagePayload::Heartbeat { state },
        };

        self.network.send_message(&msg, self.backup_addr).await;
        info!("[COORD-{}] Sent heartbeat to backup", self.node_id);
    }

    async fn check_timeouts(&mut self) {
        let now = now_millis();

        // Check pending_grant timeout
        if let Some((pending_node, grant_time)) = self.pending_grant {
            if now - grant_time > GRANT_ACK_TIMEOUT.as_millis() as u64 {
                warn!("[COORD-{}] TIMEOUT: Node {} failed to ACK GRANT", self.node_id, pending_node);
                self.pending_grant = None;
                self.grant_next_in_queue().await;
            }
        }

        // Check holder_grant_time timeout  
        if let Some(grant_time) = self.holder_grant_time {
            if now - grant_time > RELEASE_TIMEOUT.as_millis() as u64 {
                warn!("[COORD-{}] TIMEOUT: Holder {:?} failed to RELEASE", self.node_id, self.current_holder);
                self.current_holder = None;
                self.holder_grant_time = None;
                self.grant_next_in_queue().await;
            }
        }

        // Cleanup stale queue entries
        self.cleanup_stale_queue_entries();
    }
}

fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}