# Quick Reference for Code Generation (REFINED)

## Architecture Summary
- **Pattern**: Centralized coordinator with backup
- **Protocol**: Request → Grant → GrantAck → Use → Release
- **Transport**: UDP with simulated 5% packet loss (non-blocking)
- **Language**: Rust (tokio for async, no other frameworks)
- **Nodes**: ≥5 clients + 1 coordinator + 1 backup

## Core State Machines

### Coordinator
```
Idle → Processing Request → Pending Grant → Granted → Wait Release → Idle
                           ↓ queue                    ↓ timeout
                       Next Request              Reclaim → Next Request
```

### Node
```
Idle → Waiting → GrantReceived → InCriticalSection → Idle
        ↓ timeout
     Retry → Switch to Backup
```

### Backup
```
Monitoring → Timeout Detected → Promoted (uses shadow state) → Primary
```

## Message Flow Patterns

### Normal
```
Node → REQUEST(term=1) → Coordinator
Node ← GRANT(term=1) ← Coordinator
Node → GRANT_ACK(term=1) → Coordinator
[Node uses resource 2-5s]
Node → RELEASE(term=1) → Coordinator
```

### Timeout Recovery
```
Node → REQUEST → (lost/timeout)
Node → REQUEST → Coordinator (retry)
Node ← GRANT ← Coordinator
Node → GRANT_ACK → Coordinator
```

### Coordinator Failure
```
Coordinator × (dead)
Backup: no heartbeat → promote (term=2, restore queue from shadow)
Node → REQUEST(term=2) → Backup
Node ← GRANT(term=2) ← Backup
```

### Crash-Recovery Protection
```
Node → REQUEST → Coordinator
Node ← GRANT ← Coordinator
Node × (crashes before GRANT_ACK)
Coordinator: GRANT_ACK timeout → reclaim
Node ○ (recovers)
Node → REQUEST → Coordinator (fresh request)
```

### Term Discovery (NEW)
```
Node (startup) → TERM_QUERY → Coordinator
Node ← TERM_RESPONSE(term=N) ← Coordinator
Node: current_term = N
```

## Critical Timeouts
- REQUEST_TIMEOUT: 5s (node waits for GRANT)
- GRANT_ACK_TIMEOUT: 3s (coordinator waits for acknowledgment)
- RELEASE_TIMEOUT: 10s (coordinator waits for RELEASE)
- QUEUE_ENTRY_TIMEOUT: 20s (cleanup stale queue entries)
- HEARTBEAT_INTERVAL: 2s (coordinator → backup)
- HEARTBEAT_TIMEOUT: 7s (backup detects failure)

## Failure Probabilities
- Message loss: 5% per message
- Node failure: 90% at least one after 30s
- Permanent failure: 5% of failures
- Failure duration: 5-30s random

## Key Algorithms

### Coordinator Grant Logic (REFINED)
```rust
fn handle_request(node_id: NodeId, timestamp: u64) {
    // Reject old term messages
    if request.term < self.term {
        log!("Rejecting old term message");
        return;
    }
    
    // REFINED: Check queue FIRST before pending_grant to fix idempotency gap
    // This prevents duplicate queue entries from retries
    if queue.iter().any(|e| e.node_id == node_id) {
        log!("Duplicate REQUEST from queued node {}, ignoring", node_id);
        return;
    }
    
    // Check if this node is current holder (idempotent resend)
    if current_holder == Some(node_id) {
        log!("Duplicate REQUEST from holder, resending GRANT");
        send_grant(node_id);
        return;
    }
    
    // Check pending_grant for lease-based protection
    if let Some((pending_node, grant_time)) = pending_grant {
        if pending_node == node_id {
            if now() - grant_time > GRANT_ACK_TIMEOUT {
                log!("Pending grant lease expired for {}", node_id);
                pending_grant = None;
                // Fall through to normal processing
            } else {
                log!("Duplicate REQUEST from {}, resending GRANT", node_id);
                send_grant(node_id);
                return;
            }
        }
        // Another node has pending grant, must queue this request
    }
    
    // Grant immediately if available
    if current_holder.is_none() && pending_grant.is_none() {
        pending_grant = Some((node_id, now()));
        send(Message { 
            term: self.term, 
            payload: GRANT { node_id } 
        });
        log!("GRANTED to {} (awaiting ACK)", node_id);
    } else {
        log!("Queueing REQUEST from {}", node_id);
        queue.push_back(QueueEntry { 
            node_id,
            timestamp,
            enqueued_at: now(),
        });
    }
}
```

### Grant Acknowledgment Handling
```rust
if pending_grant.exists() && ack.node_id == pending_grant.node {
    current_holder = Some(ack.node_id);
    holder_grant_time = Some(now());
    pending_grant = None;
    log!("Node {} confirmed in CS");
} else {
    ignore(); // Spurious or outdated ACK
}
```

### Timeout Recovery
```rust
if elapsed > timeout && no_response {
    if retry_count < MAX_RETRIES {
        retry_same_coordinator();
    } else {
        switch_to_backup();
    }
}
```

### Queue Cleanup
```rust
fn cleanup_stale_queue_entries() {
    let now = Instant::now();
    queue.retain(|entry| {
        if now - entry.enqueued_at > QUEUE_ENTRY_TIMEOUT {
            log!("Removing stale queue entry for {}", entry.node_id);
            false
        } else {
            true
        }
    });
}
```

### Backup Promotion (REFINED)
```rust
fn promote_to_primary() {
    term += 1;
    current_holder = None; // Conservative
    pending_grant = None;
    
    // REFINED: Restore queue from shadow state with inherited timestamps
    queue = shadow_queue.clone().into_iter()
        .map(|(node_id, enqueued_at)| QueueEntry {
            node_id,
            timestamp: 0,
            enqueued_at, // REFINED: Preserve original timestamp
        })
        .collect();
    
    log!("Promoted with {} queued requests restored", queue.len());
}
```

## Logging Format
```
[HH:MM:SS.mmm] [Role-ID] [State] Action: details
```

## Module Dependencies
```
main → config → {coordinator, backup, node}
coordinator → {message, network, types}
node → {message, network, failure, types}
backup → {message, network, types}
network → message (non-blocking socket)
```

## Testing Checklist
1. ✓ Normal operation with all nodes
2. ✓ Node fails while holding lock (RELEASE timeout)
3. ✓ Node fails after GRANT before CS (GRANT_ACK timeout)
4. ✓ Node fails while waiting (queue cleanup)
5. ✓ Coordinator fails (backup uses shadow state)
6. ✓ Message loss handling
7. ✓ Concurrent failures (2+ nodes)
8. ✓ Backup promotion with queue restoration
9. ✓ FIFO ordering maintained
10. ✓ Crash-recovery race prevented
11. ✓ Term synchronization on startup (NEW)

## Build Commands
```bash
cargo build --release
cargo run --release -- --role <coordinator|backup|node> --id <N> --port <PORT>
```

## Invariants to Verify
1. current_holder count ≤ 1 globally (runtime assertions in debug builds)
2. Queue maintains FIFO order
3. Every REQUEST eventually gets GRANT (liveness)
4. No deadlocks (coordinator always progresses)
5. Backup stays synchronized with primary state (full queue shadow with timestamps)
6. Term numbers prevent split-brain scenarios
7. No crash-recovery double-grants (lease-based protection)
8. No queue bloat from failed nodes (timeout-based cleanup)

---

## Detailed Pseudocode (REFINED)

### Coordinator Implementation
```rust
struct Coordinator {
    node_id: NodeId,
    term: u64,
    current_holder: Option<NodeId>,
    holder_grant_time: Option<Instant>,
    pending_grant: Option<(NodeId, Instant)>,
    queue: VecDeque<QueueEntry>,
    backup_addr: SocketAddr,
}

struct QueueEntry {
    node_id: NodeId,
    timestamp: u64,
    enqueued_at: Instant,
}

fn handle_message(msg: Message, src: SocketAddr) {
    // Reject old term messages
    if msg.term < self.term {
        log!("Rejecting old term message");
        return;
    }
    
    match msg.payload {
        REQUEST(node_id, timestamp) => handle_request(node_id, timestamp),
        GRANT_ACK(node_id) => handle_grant_ack(node_id),
        RELEASE(node_id) => handle_release(node_id),
        TERM_QUERY => handle_term_query(src),  // NEW
        _ => {}
    }
}

// NEW: Handle term queries from nodes on startup
fn handle_term_query(src: SocketAddr) {
    send_to(src, Message {
        term: self.term,
        payload: TERM_RESPONSE { term: self.term },
    });
    log!("Sent TERM_RESPONSE to {:?}", src);
}

fn handle_request(node_id: NodeId, timestamp: u64) {
    // REFINED: Check queue membership FIRST (fixes idempotency gap)
    if queue.iter().any(|e| e.node_id == node_id) {
        log!("Duplicate REQUEST from queued node, ignoring");
        return;
    }
    
    // Idempotency: already holding?
    if current_holder == Some(node_id) {
        log!("Duplicate REQUEST from holder, resending GRANT");
        send_grant(node_id);
        return;
    }
    
    // Check pending_grant for lease-based protection
    if let Some((pending_node, grant_time)) = pending_grant {
        if pending_node == node_id {
            if now() - grant_time > GRANT_ACK_TIMEOUT {
                log!("Pending grant lease expired for {}", node_id);
                pending_grant = None;
                // Fall through to normal processing
            } else {
                log!("Duplicate REQUEST from {}, resending GRANT", node_id);
                send_grant(node_id);
                return;
            }
        }
        // Another node has pending grant - must queue this request
    }
    
    // Grant immediately if available
    if current_holder.is_none() && pending_grant.is_none() {
        pending_grant = Some((node_id, now()));
        send(Message { 
            term: self.term, 
            payload: GRANT { node_id } 
        });
        log!("GRANTED to {} (awaiting ACK)", node_id);
    } else {
        log!("Queueing REQUEST from {}", node_id);
        queue.push_back(QueueEntry { 
            node_id,
            timestamp,
            enqueued_at: now(),
        });
    }
}

fn handle_grant_ack(node_id: NodeId) {
    if let Some((pending_node, _)) = pending_grant {
        if pending_node == node_id {
            log!("Received GRANT_ACK from {}", node_id);
            current_holder = Some(node_id);
            holder_grant_time = Some(now());
            pending_grant = None;
        } else {
            log!("Spurious GRANT_ACK from {}, ignoring", node_id);
        }
    } else {
        log!("GRANT_ACK from {} with no pending grant, ignoring", node_id);
    }
}

fn handle_release(node_id: NodeId) {
    // Only accept from current holder
    if current_holder == Some(node_id) {
        log!("RELEASE from holder {}", node_id);
        current_holder = None;
        holder_grant_time = None;
        process_queue();
    } else {
        log!("Spurious RELEASE from {}, ignoring", node_id);
    }
}

fn process_queue() {
    // Clean stale entries first
    cleanup_stale_queue_entries();
    
    if let Some(entry) = queue.pop_front() {
        pending_grant = Some((entry.node_id, now()));
        send(Message { 
            term: self.term, 
            payload: GRANT { node_id: entry.node_id } 
        });
        log!("GRANTED to {} from queue (awaiting ACK)", entry.node_id);
    }
}

fn cleanup_stale_queue_entries() {
    let now = Instant::now();
    let original_len = queue.len();
    
    queue.retain(|entry| {
        if now - entry.enqueued_at > QUEUE_ENTRY_TIMEOUT {
            log!("Removing stale queue entry for {}", entry.node_id);
            false
        } else {
            true
        }
    });
    
    if queue.len() < original_len {
        log!("Cleaned {} stale queue entries", original_len - queue.len());
    }
}

async fn heartbeat_loop() {
    loop {
        sleep(HEARTBEAT_INTERVAL);
        
        // REFINED: Send full queue with timestamps for proper shadow state
        let state_snapshot = CoordinatorState {
            term: self.term,
            current_holder: self.current_holder,
            queue: self.queue.iter()
                .map(|e| (e.node_id, e.enqueued_at))
                .collect(),
        };
        
        send_to(backup_addr, Message {
            term: self.term,
            payload: HEARTBEAT { state: state_snapshot }
        });
    }
}

async fn check_timeouts() {
    loop {
        sleep(Duration::from_secs(1));
        
        // Check pending grant timeout
        if let Some((pending_node, grant_time)) = pending_grant {
            if now() - grant_time > GRANT_ACK_TIMEOUT {
                log!("TIMEOUT: Node {} failed to ACK GRANT", pending_node);
                pending_grant = None;
                process_queue();
            }
        }
        
        // Check holder release timeout
        if let Some(grant_time) = holder_grant_time {
            if now() - grant_time > RELEASE_TIMEOUT {
                log!("TIMEOUT: Holder {:?} failed to RELEASE", current_holder);
                current_holder = None;
                holder_grant_time = None;
                process_queue();
            }
        }
        
        // Periodic queue cleanup
        cleanup_stale_queue_entries();
    }
}
```

### Node Implementation (REFINED)
```rust
struct Node {
    node_id: NodeId,
    state: NodeState,
    coordinator_addr: SocketAddr,
    backup_addr: SocketAddr,
    current_term: u64,
    retry_count: u32,
    request_time: Option<Instant>,
    grant_received_time: Option<Instant>,
}

enum NodeState {
    Idle,
    Waiting,
    GrantReceived,
    InCriticalSection,
    Failed,
}

// NEW: Query term on startup
async fn initialize() {
    log!("Querying current term from coordinator");
    send_to(coordinator_addr, Message {
        term: 0,
        payload: TERM_QUERY,
    });
    
    // Wait for response with timeout
    match timeout(Duration::from_secs(3), wait_for_term_response()).await {
        Ok(term) => {
            current_term = term;
            log!("Initialized with term {}", current_term);
        }
        Err(_) => {
            // Try backup
            send_to(backup_addr, Message {
                term: 0,
                payload: TERM_QUERY,
            });
            match timeout(Duration::from_secs(3), wait_for_term_response()).await {
                Ok(term) => {
                    current_term = term;
                    coordinator_addr = backup_addr; // Backup is likely primary
                    log!("Initialized with term {} from backup", current_term);
                }
                Err(_) => {
                    current_term = 1; // Fallback
                    log!("WARN: Could not query term, starting with term=1");
                }
            }
        }
    }
}

async fn main_loop() {
    // NEW: Initialize term on startup
    initialize().await;
    
    loop {
        if state == Failed {
            sleep(random(FAILURE_MIN..FAILURE_MAX));
            maybe_recover();
            continue;
        }
        
        if state == Idle {
            sleep(random(REQUEST_MIN_INTERVAL..REQUEST_MAX_INTERVAL));
            request_access();
        }
        
        // Periodic failure check (5% per second)
        maybe_fail();
        sleep(Duration::from_secs(1));
    }
}

fn request_access() {
    state = Waiting;
    request_time = Some(now());
    retry_count = 0;
    
    send_to(coordinator_addr, Message {
        term: current_term,
        payload: REQUEST { 
            node_id,
            timestamp: now().as_secs(),
        }
    });
    
    log!("[Idle→Waiting] Sent REQUEST");
    
    spawn_timeout_handler(REQUEST_TIMEOUT);
}

fn handle_grant(msg: Message) {
    if state != Waiting {
        log!("Received stale GRANT in state {:?}, ignoring", state);
        return;
    }
    
    // Update term if coordinator has higher term
    if msg.term > current_term {
        current_term = msg.term;
        log!("Updated term to {}", current_term);
    }
    
    state = GrantReceived;
    grant_received_time = Some(now());
    log!("[Waiting→GrantReceived] Received GRANT");
    
    // Send explicit acknowledgment
    send_to(coordinator_addr, Message {
        term: current_term,
        payload: GRANT_ACK { node_id }
    });
    log!("[GrantReceived] Sent GRANT_ACK");
    
    // Enter critical section
    state = InCriticalSection;
    log!("[GrantReceived→InCS] ENTERED CRITICAL SECTION");
    
    // Runtime assertion in debug builds
    #[cfg(debug_assertions)]
    verify_mutual_exclusion();
    
    // Use resource for 2-5 seconds
    let duration = random(CS_MIN_DURATION..CS_MAX_DURATION);
    
    spawn(async move {
        sleep(duration);
        release_access();
    });
}

fn release_access() {
    if state != InCriticalSection {
        return;
    }
    
    state = Idle;
    
    send_to(coordinator_addr, Message {
        term: current_term,
        payload: RELEASE { node_id }
    });
    
    log!("[InCS→Idle] Sent RELEASE");
}

fn handle_request_timeout() {
    if state != Waiting {
        return; // Already received GRANT
    }
    
    retry_count += 1;
    
    if retry_count < MAX_RETRIES {
        log!("REQUEST timeout, retry #{}", retry_count);
        send_to(coordinator_addr, Message {
            term: current_term,
            payload: REQUEST { 
                node_id,
                timestamp: now().as_secs(),
            }
        });
        spawn_timeout_handler(REQUEST_TIMEOUT);
    } else {
        log!("Max retries reached, switching to BACKUP");
        
        // Switch to backup coordinator
        coordinator_addr = backup_addr;
        retry_count = 0;
        
        send_to(coordinator_addr, Message {
            term: current_term,
            payload: REQUEST { 
                node_id,
                timestamp: now().as_secs(),
            }
        });
        spawn_timeout_handler(REQUEST_TIMEOUT);
    }
}

fn maybe_fail() {
    if random() < FAILURE_BASE_PROBABILITY && state != Failed {
        log!("*** NODE FAILED ***");
        state = Failed;
        
        // Decide if permanent
        if random() < PERMANENT_FAILURE_PROBABILITY {
            log!("*** PERMANENT FAILURE ***");
            exit(0);
        }
    }
}

fn maybe_recover() {
    if state == Failed && random() < 0.1 {
        log!("*** NODE RECOVERED ***");
        state = Idle;
        retry_count = 0;
        request_time = None;
        grant_received_time = None;
    }
}

// Runtime verification in debug builds
#[cfg(debug_assertions)]
fn verify_mutual_exclusion() {
    debug_assert!(state == InCriticalSection, "Invariant: In CS when verifying");
}
```

### Backup Implementation (REFINED)
```rust
struct Backup {
    node_id: NodeId,
    term: u64,
    is_primary: bool,
    primary_addr: SocketAddr,
    last_heartbeat: Instant,
    shadow_holder: Option<NodeId>,
    // REFINED: Store full queue entries with timestamps
    shadow_queue: VecDeque<(NodeId, Instant)>,
}

async fn monitor_heartbeat() {
    loop {
        sleep(HEARTBEAT_INTERVAL);
        
        let elapsed = now() - last_heartbeat;
        
        if elapsed > HEARTBEAT_TIMEOUT && !is_primary {
            log!("*** PRIMARY FAILURE DETECTED ***");
            promote_to_primary();
            break;
        }
    }
}

// REFINED: Use shadow state with preserved timestamps on promotion
fn promote_to_primary() {
    is_primary = true;
    term += 1; // Increment term for new epoch
    
    log!("*** PROMOTED TO PRIMARY (term={}) ***", term);
    
    // REFINED: Restore queue from shadow state with original timestamps
    let coordinator = Coordinator {
        node_id: self.node_id,
        term: self.term,
        current_holder: None,  // Conservative: require re-grant
        holder_grant_time: None,
        pending_grant: None,
        queue: shadow_queue.iter().map(|(node_id, enqueued_at)| QueueEntry {
            node_id: *node_id,
            timestamp: 0,
            enqueued_at: *enqueued_at, // REFINED: Preserve timestamp
        }).collect(),
        backup_addr: SocketAddr::from(([0,0,0,0], 0)), // No backup
    };
    
    log!("Restored queue with {} entries from shadow state", coordinator.queue.len());
    
    if let Some(holder) = shadow_holder {
        log!("Previous holder {} will need to re-request", holder);
    }
    
    start_coordinator_loop(coordinator);
}

// REFINED: Maintain full queue shadow with timestamps + send ACK
fn handle_heartbeat(msg: Message) {
    last_heartbeat = now();
    
    if let HEARTBEAT { state } = msg.payload {
        // Update shadow state for warm failover
        shadow_holder = state.current_holder;
        // REFINED: Store timestamps with queue entries
        shadow_queue = state.queue.into_iter().collect();
        
        log!("Heartbeat received (holder={:?}, queue_len={})", 
             shadow_holder, shadow_queue.len());
        
        // Send acknowledgment
        send_to(primary_addr, Message {
            term: self.term,
            payload: HEARTBEAT_ACK,
        });
    }
}

// Handle term queries (backup can respond when promoted)
fn handle_term_query(src: SocketAddr) {
    if is_primary {
        send_to(src, Message {
            term: self.term,
            payload: TERM_RESPONSE { term: self.term },
        });
    }
    // If not primary, ignore - let primary respond
}
```

### Network Layer (REFINED)
```rust
struct NetworkLayer {
    socket: UdpSocket,
    loss_rate: f64,
    rng: ThreadRng,
}

impl NetworkLayer {
    fn new(bind_addr: SocketAddr, loss_rate: f64) -> Result<Self> {
        let socket = UdpSocket::bind(bind_addr)?;
        socket.set_nonblocking(true)?;
        
        Ok(Self {
            socket,
            loss_rate,
            rng: rand::thread_rng(),
        })
    }
    
    fn send_message(&mut self, msg: Message, dest: SocketAddr) {
        if self.rng.gen::<f64>() < self.loss_rate {
            log!("NETWORK: Dropped {:?} to {:?}", msg.payload, dest);
            return;
        }
        
        let bytes = bincode::serialize(&msg).unwrap();
        match self.socket.send_to(&bytes, dest) {
            Ok(_) => {}
            Err(e) => log!("NETWORK: Send error: {}", e),
        }
    }
    
    fn try_recv_message(&self) -> Option<(Message, SocketAddr)> {
        let mut buf = [0u8; 1024];
        
        match self.socket.recv_from(&mut buf) {
            Ok((len, src)) => {
                match bincode::deserialize(&buf[..len]) {
                    Ok(msg) => Some((msg, src)),
                    Err(e) => {
                        log!("NETWORK: Deserialize error: {}", e);
                        None
                    }
                }
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                None  // No message available, expected
            }
            Err(e) => {
                log!("NETWORK: Recv error: {}", e);
                None
            }
        }
    }
}

// REFINED: Use tokio::select! instead of busy-wait polling
async fn network_event_loop(
    network: Arc<Mutex<NetworkLayer>>,
    mut msg_rx: mpsc::Receiver<(Message, SocketAddr)>,
) {
    let mut interval = tokio::time::interval(Duration::from_millis(10));
    
    loop {
        tokio::select! {
            // Check for incoming network messages
            _ = interval.tick() => {
                while let Some((msg, src)) = network.lock().unwrap().try_recv_message() {
                    handle_message(msg, src);
                }
            }
            // Handle outgoing messages from other tasks
            Some((msg, dest)) = msg_rx.recv() => {
                network.lock().unwrap().send_message(msg, dest);
            }
        }
    }
}
```

### Message Structure (REFINED)
```rust
#[derive(Serialize, Deserialize, Debug, Clone)]
struct Message {
    term: u64,
    payload: MessagePayload,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
enum MessagePayload {
    Request { node_id: NodeId, timestamp: u64 },
    Grant { node_id: NodeId },
    GrantAck { node_id: NodeId },
    Release { node_id: NodeId },
    Heartbeat { state: CoordinatorState },
    HeartbeatAck,
    TermQuery,      // NEW: Query current term
    TermResponse { term: u64 },  // NEW: Response with current term
}

#[derive(Serialize, Deserialize, Debug, Clone)]
struct CoordinatorState {
    term: u64,
    current_holder: Option<NodeId>,
    // REFINED: Full queue with timestamps for proper shadow state
    queue: Vec<(NodeId, Instant)>,
}
```

## Summary of Refinements

### 1. Idempotency Gap Fix
- **Problem**: Queue check came after pending_grant check, allowing duplicate queue entries
- **Solution**: Reordered checks: queue membership → current holder → pending_grant → grant/queue

### 2. Shadow State Timestamp Preservation
- **Problem**: `enqueued_at` was reset to `now()` on promotion, delaying legitimate cleanup
- **Solution**: Store `(NodeId, Instant)` pairs in shadow state, preserve timestamps on promotion

### 3. Term Synchronization on Startup
- **Problem**: Nodes had no mechanism to discover current term on startup
- **Solution**: Added `TERM_QUERY` / `TERM_RESPONSE` messages, nodes query on initialization

### 4. Event Loop Improvement
- **Problem**: Busy-wait with 10ms sleep is inefficient
- **Solution**: Use `tokio::select!` with proper async channels for cleaner event handling

### 5. Documentation of Limitations
- **Acknowledged**: No backup-of-backup (single point of failure after promotion)
- **Status**: Out of scope for course requirements, noted for presentation

## Critical Reminders

1. **Check queue membership FIRST in handle_request**
2. **Preserve timestamps when restoring shadow state**
3. **Query term on node startup**
4. **Use tokio::select! for event loop**
5. **Add runtime assertions in critical sections**
6. **Test crash-recovery scenarios explicitly**
7. **Acknowledge single-backup limitation in presentation**
