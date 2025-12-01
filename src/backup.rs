use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use log::{debug, warn, info};
use tokio::time::{interval, Duration};

use crate::config::{HEARTBEAT_INTERVAL, HEARTBEAT_TIMEOUT};
use crate::message::{Message, MessagePayload, CoordinatorState};
use crate::network::NetworkLayer;
use crate::types::NodeId;
use crate::coordinator::{Coordinator, QueueEntry};

pub struct Backup {
    node_id: NodeId,
    term: u64,
    is_primary: bool,
    primary_addr: SocketAddr,
    last_heartbeat: u64,
    shadow_holder: Option<NodeId>,
    shadow_queue: VecDeque<(NodeId, u64)>,
    network: Arc<NetworkLayer>,
    coordinator: Option<Coordinator>,
}

impl Backup {
    pub fn new(
        node_id: NodeId,
        term: u64,
        primary_addr: SocketAddr,
        network: Arc<NetworkLayer>,
    ) -> Self {
        Self {
            node_id,
            term,
            is_primary: false,
            primary_addr,
            last_heartbeat: now_millis(),
            shadow_holder: None,
            shadow_queue: VecDeque::new(),
            network,
            coordinator: None,
        }
    }

    pub async fn run(&mut self) {
        let mut heartbeat_check_interval = interval(HEARTBEAT_INTERVAL);

        loop {
            tokio::select! {
                msg_result = self.network.recv_message() => {
                    if let Some((msg, src)) = msg_result {
                        self.handle_message(msg, src).await;
                    }
                }
                _ = heartbeat_check_interval.tick() => {
                    self.check_heartbeat().await;
                }
            }

            if self.is_primary {
                if let Some(ref mut coordinator) = self.coordinator {
                    // If we're now primary, delegate to coordinator logic for other messages
                    // The coordinator will handle its own event loop
                    coordinator.run().await;
                }
            }
        }
    }

    async fn handle_message(&mut self, msg: Message, src: SocketAddr) {
        if self.is_primary {
            // If we're primary, delegate to coordinator
            if let Some(ref mut coordinator) = self.coordinator {
                coordinator.handle_message(msg, src).await;
            }
            return;
        }

        match msg.payload {
            MessagePayload::Heartbeat { state } => {
                self.handle_heartbeat(state).await;
            }
            MessagePayload::TermQuery => {
                if self.is_primary {
                    self.handle_term_query(src).await;
                }
                // If not primary, ignore - let primary respond
            }
            _ => {
                // Other messages are ignored when we're not primary
                debug!("[BACKUP-{}] Ignoring {:?} while not primary", self.node_id, msg.payload);
            }
        }
    }

    async fn handle_heartbeat(&mut self, state: CoordinatorState) {
        self.last_heartbeat = now_millis();

        // Update shadow state for warm failover
        self.shadow_holder = state.current_holder;
        
        // Store queue entries with timestamps preserved
        self.shadow_queue = state.queue.into_iter().collect();

        info!("[BACKUP-{}] Heartbeat received (holder={:?}, queue_len={})", 
              self.node_id, self.shadow_holder, self.shadow_queue.len());

        // Send acknowledgment
        let msg = Message {
            term: self.term,
            payload: MessagePayload::HeartbeatAck,
        };
        self.network.send_message(&msg, self.primary_addr).await;
        debug!("[BACKUP-{}] Sent HeartbeatAck to primary", self.node_id);
    }

    async fn handle_term_query(&self, src: SocketAddr) {
        if self.is_primary {
            let msg = Message {
                term: self.term,
                payload: MessagePayload::TermResponse { term: self.term },
            };
            self.network.send_message(&msg, src).await;
            info!("[BACKUP-{}] Sent TermResponse({}) to {:?}", self.node_id, self.term, src);
        }
    }

    async fn check_heartbeat(&mut self) {
        if self.is_primary {
            return; // Primary doesn't check heartbeat
        }

        let now = now_millis();
        let elapsed = now - self.last_heartbeat;

        if elapsed > HEARTBEAT_TIMEOUT.as_millis() as u64 {
            warn!("[BACKUP-{}] *** PRIMARY FAILURE DETECTED *** ({}ms since last heartbeat)", 
                  self.node_id, elapsed);
            self.promote_to_primary().await;
        }
    }

    async fn promote_to_primary(&mut self) {
        self.is_primary = true;
        self.term += 1;

        info!("[BACKUP-{}] *** PROMOTED TO PRIMARY (term={}) ***", self.node_id, self.term);

        // Restore queue from shadow state with preserved timestamps
        let restored_queue: VecDeque<QueueEntry> = self.shadow_queue
            .iter()
            .map(|(node_id, enqueued_at)| QueueEntry {
                node_id: *node_id,
                timestamp: 0, // Reset timestamp since we're in a new term
                enqueued_at: *enqueued_at, // Preserve original enqueue time
            })
            .collect();

        // Create coordinator with shadow state
        let mut coordinator = Coordinator::new(
            self.node_id,
            self.term,
            SocketAddr::from(([0, 0, 0, 0], 0)), // No backup for now
            self.network.clone(),
        );

        // Set the restored state
        coordinator.request_queue = restored_queue;
        coordinator.current_holder = None; // Conservative: require re-grant
        coordinator.holder_grant_time = None;
        coordinator.pending_grant = None;

        info!("[BACKUP-{}] Restored queue with {} entries from shadow state", 
              self.node_id, coordinator.request_queue.len());

        if let Some(holder) = self.shadow_holder {
            info!("[BACKUP-{}] Previous holder {} will need to re-request", self.node_id, holder);
        }

        // Store coordinator instance
        self.coordinator = Some(coordinator);

        // Clear shadow state as we're now primary
        self.shadow_holder = None;
        self.shadow_queue.clear();
    }
}

fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}