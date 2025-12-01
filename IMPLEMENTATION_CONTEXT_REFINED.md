# Centralized Mutual Exclusion - Implementation Context (REFINED)

## Project Overview
**Course**: Algorithms for Distributed Systems
**Task**: Group 2 - Central Mutual Exclusion
**Implementation**: Rust + UDP (no frameworks)
**Requirements**: ≥5 nodes on different machines

## Core Algorithm (from course materials)
Based on centralized mutual exclusion with coordinator (Ch. 4 pp.16++):
- One coordinator manages access to critical section
- Nodes send REQUEST → Coordinator responds with GRANT
- Node uses resource → sends RELEASE
- FIFO queue at coordinator ensures fairness
- 3 messages per access: REQUEST, GRANT, RELEASE (+ GRANT_ACK for crash safety)
- 2 MTTU delay before entry

## System Components

### 1. Coordinator
**Responsibilities:**
- Maintain FIFO request queue with timeout-based cleanup
- Track current holder with lease expiration
- Grant access to next in queue
- Send periodic heartbeats to backup
- Detect holder timeouts
- Reclaim resource on timeout
- Clean stale queue entries
- Respond to term queries from nodes

**State:**
```rust
struct Coordinator {
    node_id: NodeId,
    term: u64,
    request_queue: VecDeque<QueueEntry>,
    current_holder: Option<NodeId>,
    holder_grant_time: Option<Instant>,
    backup_addr: SocketAddr,
    pending_grant: Option<(NodeId, Instant)>,
}

struct QueueEntry {
    node_id: NodeId,
    timestamp: Instant,
    enqueued_at: Instant,
}
```

### 2. Backup Coordinator
**Responsibilities:**
- Monitor primary via heartbeat
- Detect failure (3x missed heartbeats)
- Promote to primary on failure
- Use shadow state for warm failover (preserving timestamps)
- Send heartbeat acknowledgments
- Respond to term queries when promoted

**State:**
```rust
struct BackupCoordinator {
    node_id: NodeId,
    term: u64,
    primary_addr: SocketAddr,
    last_heartbeat_received: Instant,
    is_active: bool,
    timeout_threshold: Duration,
    // Shadow state for warm failover (USED on promotion)
    shadow_holder: Option<NodeId>,
    // REFINED: Full queue shadow WITH timestamps
    shadow_queue: VecDeque<(NodeId, Instant)>,
}
```

### 3. Node (Client)
**Responsibilities:**
- Query current term on startup
- Request access at random intervals
- Use resource for 2-5 seconds
- Release after use
- Retry on timeout
- Switch to backup on coordinator failure
- Simulate failures
- Send explicit acknowledgment after receiving GRANT

**State Machine:**
```
Init → Idle → Waiting → GrantReceived → InCriticalSection → Idle
                     ↓ (timeout)
                  Retry/Switch
```

**State:**
```rust
struct Node {
    node_id: NodeId,
    state: NodeState, // Idle, Waiting, GrantReceived, InCriticalSection, Failed
    current_term: u64, // Track coordinator term
    coordinator_addr: SocketAddr,
    backup_addr: SocketAddr,
    request_timestamp: Option<Instant>,
    retry_count: u32,
    grant_received_time: Option<Instant>,
}

enum NodeState {
    Idle,
    Waiting,
    GrantReceived,
    InCriticalSection,
    Failed,
}
```

### 4. Message Protocol
```rust
struct Message {
    term: u64, // Epoch number for coordinator elections
    payload: MessagePayload,
}

enum MessagePayload {
    Request { node_id: NodeId, timestamp: u64 },
    Grant { node_id: NodeId },
    GrantAck { node_id: NodeId },
    Release { node_id: NodeId },
    Heartbeat { state: CoordinatorState },
    HeartbeatAck,
    TermQuery,                    // NEW: Query current term
    TermResponse { term: u64 },   // NEW: Response with current term
}

struct CoordinatorState {
    term: u64,
    current_holder: Option<NodeId>,
    // REFINED: Full queue WITH timestamps for proper shadow state
    queue: Vec<(NodeId, Instant)>,
}
```

Serialization: bincode or serde_json over UDP

**Term Numbers**: Each coordinator promotion increments term. Messages with old terms are rejected to prevent split-brain scenarios.

### 5. Network Layer
```rust
struct NetworkLayer {
    socket: UdpSocket,  // Set to non-blocking mode
    message_loss_rate: f64, // 0.05 for 95% success
}
```

**Responsibilities:**
- Wrap UdpSocket in non-blocking mode
- Simulate packet loss (5%)
- Apply to ALL outgoing messages
- Use try_recv() for non-blocking receive
- Integrate with tokio::select! for efficient event loop

### 6. Failure Simulator
```rust
struct FailureSimulator {
    failure_probability: f64,
    min_duration: Duration,
    max_duration: Duration,
    permanent_probability: f64,
}
```

**Configuration:**
- 90% probability of ≥1 node failing after 30s
- Random failure duration with bounds
- Low chance of permanent failure (fail-stop vs fail-stop-return)
- Independent failures (concurrent possible)

## Failure Scenarios

### Scenario 1: Fail-Stop(-Return) Only
**Node Failure While Holding Lock:**
1. Node enters critical section
2. Node fails (stops processing)
3. Coordinator waits for RELEASE
4. Timeout expires (e.g., 10s)
5. Coordinator reclaims resource
6. Coordinator grants to next in queue

**Node Failure While Waiting:**
1. Node sends REQUEST, added to queue
2. Node fails before receiving GRANT
3. Coordinator sends GRANT (lost or ignored by failed node)
4. Coordinator timeout on expected GRANT_ACK or RELEASE
5. Coordinator reclaims and continues

**Node Failure After GRANT Before CS:**
1. Node receives GRANT
2. Node crashes before sending GRANT_ACK
3. Coordinator has pending_grant timeout
4. Coordinator reclaims and re-grants to next in queue
5. Node recovers, sends fresh REQUEST

**Coordinator Failure:**
1. Coordinator stops sending heartbeats
2. Backup detects 3x missed heartbeats
3. Backup promotes to primary with term increment
4. Backup uses shadow state (preserves queue timestamps)
5. Nodes timeout on pending requests
6. Nodes retry to backup coordinator
7. System resumes

### Scenario 2: Node Failures + Message Loss (5%)
**All message types can be lost:**
- REQUEST lost → Node timeout → Retry
- GRANT lost → Node timeout → Retry (coordinator handles duplicate via pending_grant)
- GRANT_ACK lost → Coordinator lease timeout → Reclaim
- RELEASE lost → Coordinator timeout → Reclaim
- Heartbeat lost → Backup tolerates (requires 3x consecutive)
- HeartbeatAck lost → Primary continues (informational only)
- TermQuery lost → Node retries or uses fallback
- TermResponse lost → Node retries or uses fallback

**Key Mechanisms:**
- Timeout on every message wait
- Retry with limited attempts before switching to backup
- Duplicate REQUEST detection with correct order of checks
- GRANT_ACK ensures node is alive before entering CS
- Lease-based holder tracking prevents crash-recovery races

## Configuration Parameters

### Timing
```rust
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const RELEASE_TIMEOUT: Duration = Duration::from_secs(10);
const GRANT_ACK_TIMEOUT: Duration = Duration::from_secs(3);
const QUEUE_ENTRY_TIMEOUT: Duration = Duration::from_secs(20);
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(2);
const HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(7); // 3x + margin
const CS_MIN_DURATION: Duration = Duration::from_secs(2);
const CS_MAX_DURATION: Duration = Duration::from_secs(5);
const REQUEST_MIN_INTERVAL: Duration = Duration::from_secs(5);
const REQUEST_MAX_INTERVAL: Duration = Duration::from_secs(15);
const MAX_RETRIES: u32 = 3;
const TERM_QUERY_TIMEOUT: Duration = Duration::from_secs(3);  // NEW
```

### Failure Simulation
```rust
const FAILURE_CHECK_INTERVAL: Duration = Duration::from_secs(1);
const FAILURE_BASE_PROBABILITY: f64 = 0.05; // per check
const FAILURE_MIN_DURATION: Duration = Duration::from_secs(5);
const FAILURE_MAX_DURATION: Duration = Duration::from_secs(30);
const PERMANENT_FAILURE_PROBABILITY: f64 = 0.05;
const MESSAGE_LOSS_RATE: f64 = 0.05; // 95% success
```

## Implementation Structure

### File Organization
```
src/
├── main.rs              // Entry point, CLI args
├── config.rs            // Configuration structs
├── message.rs           // Message enum + serialization
├── network.rs           // NetworkLayer with packet loss (non-blocking)
├── failure.rs           // FailureSimulator
├── coordinator.rs       // Coordinator implementation
├── backup.rs            // BackupCoordinator implementation
├── node.rs              // Node implementation
└── types.rs             // Common types (NodeId, etc.)
```

### Dependencies (Cargo.toml)
```toml
[dependencies]
tokio = { version = "1", features = ["full"] }
serde = { version = "1", features = ["derive"] }
bincode = "1"
rand = "0.8"
clap = { version = "4", features = ["derive"] }
log = "0.4"
env_logger = "0.11"
```

## Execution Model

### Running System
```bash
# Terminal 1: Coordinator
cargo run --release -- --role coordinator --id 0 --port 8000 --backup 127.0.0.1:8001

# Terminal 2: Backup
cargo run --release -- --role backup --id 1 --port 8001 --primary 127.0.0.1:8000

# Terminals 3-7: Nodes
cargo run --release -- --role node --id 2 --port 8002 --coord 127.0.0.1:8000 --backup 127.0.0.1:8001
cargo run --release -- --role node --id 3 --port 8003 --coord 127.0.0.1:8000 --backup 127.0.0.1:8001
cargo run --release -- --role node --id 4 --port 8004 --coord 127.0.0.1:8000 --backup 127.0.0.1:8001
cargo run --release -- --role node --id 5 --port 8005 --coord 127.0.0.1:8000 --backup 127.0.0.1:8001
cargo run --release -- --role node --id 6 --port 8006 --coord 127.0.0.1:8000 --backup 127.0.0.1:8001
```

### Logging Format
```
[TIMESTAMP] [NODE_ID] [STATE] ACTION
Example:
[12:34:56.789] [Node-2] [Init] Querying term from coordinator
[12:34:56.790] [Coord-0] [Processing] Sent TERM_RESPONSE to Node-2
[12:34:56.791] [Node-2] [Idle] Initialized with term 1
[12:34:56.792] [Node-2] [Idle] Requesting access
[12:34:56.793] [Coord-0] [Processing] Granted to Node-2
[12:34:56.794] [Node-2] [GrantReceived] Sent GRANT_ACK
[12:34:56.795] [Coord-0] [Processing] Received GRANT_ACK from Node-2
[12:34:56.796] [Node-2] [InCS] Entered critical section
[12:35:01.234] [Node-2] [Idle] Released resource
```

## Critical Invariants to Maintain

1. **Safety**: At most one node in critical section (verified via assertions)
2. **Liveness**: Every request eventually granted (no starvation)
3. **Fairness**: FIFO ordering respected
4. **Recovery**: System continues after single node failure
5. **Coordinator Recovery**: Backup promotion works with state preservation
6. **Lease Safety**: No grant-crash-recovery race conditions
7. **Queue Correctness**: No duplicate entries from retries

## Testing Scenarios

### Test 1: Normal Operation (30s)
- All nodes operational
- Observe FIFO ordering
- Verify mutual exclusion (debug assertions)
- Check message counts

### Test 2: Node Failure While Holding (at t=15s)
- Kill node in critical section
- Verify coordinator timeout (10s)
- Check next node gets access
- Measure recovery time

### Test 3: Node Failure While Waiting (at t=20s)
- Kill node in queue
- Verify queue cleanup on timeout
- Check system continues

### Test 4: Coordinator Failure (at t=25s)
- Kill primary coordinator
- Verify backup promotion (term increment)
- Check backup uses shadow state correctly (with timestamps)
- Verify nodes retry to backup

### Test 5: Message Loss (enabled throughout)
- 5% packet loss active
- Verify retry mechanisms work
- Check no deadlocks
- Measure increased latency

### Test 6: Concurrent Failures (at t=30s)
- Kill 2 nodes simultaneously
- Verify system degrades gracefully
- Check remaining nodes continue

### Test 7: Crash-Recovery Race
- Node receives GRANT
- Node crashes before GRANT_ACK
- Node recovers and sends new REQUEST
- Verify no double-grant

### Test 8: Term Synchronization (NEW)
- Start nodes after coordinator is running
- Verify nodes query and receive correct term
- Test fallback to backup when coordinator unreachable

## Detailed Pseudocode (REFINED)

### Coordinator Request Handling (REFINED)
```rust
fn handle_request(request: Request) {
    // Reject old term messages
    if request.term < self.term {
        log!("Rejecting old term REQUEST (term={})", request.term);
        return;
    }
    
    // REFINED: Check queue membership FIRST to fix idempotency gap
    // This prevents duplicate queue entries from retries
    if queue.iter().any(|e| e.node_id == request.node_id) {
        log!("Duplicate REQUEST from queued node {}, ignoring", request.node_id);
        return;
    }
    
    // Case 1: Requester is current holder (idempotent resend)
    if current_holder == Some(request.node_id) {
        log!("Duplicate REQUEST from holder, resending GRANT");
        send_grant(request.node_id);
        return;
    }
    
    // Check pending_grant for lease-based protection
    if let Some((pending_node, grant_time)) = pending_grant {
        if pending_node == request.node_id {
            // Node requesting again - either retry or recovery
            if now() - grant_time > GRANT_ACK_TIMEOUT {
                log!("Pending grant lease expired, treating as fresh REQUEST");
                pending_grant = None;
                // Fall through to normal processing
            } else {
                log!("Duplicate REQUEST with pending grant, resending GRANT");
                send_grant(request.node_id);
                return;
            }
        }
        // Another node has pending grant - must queue this request
    }
    
    // Case 2: Lock available, grant immediately
    if current_holder.is_none() && pending_grant.is_none() {
        pending_grant = Some((request.node_id, now()));
        send_grant(request.node_id);
        log!("Granted to {} (awaiting GRANT_ACK)", request.node_id);
    } 
    // Case 3: Lock held or pending, add to queue
    else {
        queue.push_back(QueueEntry {
            node_id: request.node_id,
            timestamp: request.timestamp,
            enqueued_at: now(),
        });
        log!("Queued REQUEST from {}", request.node_id);
    }
}

// NEW: Handle term queries from nodes
fn handle_term_query(src: SocketAddr) {
    send_to(src, Message {
        term: self.term,
        payload: TERM_RESPONSE { term: self.term },
    });
    log!("Sent TERM_RESPONSE({}) to {:?}", self.term, src);
}

fn handle_grant_ack(ack: GrantAck) {
    if let Some((pending_node, _)) = pending_grant {
        if pending_node == ack.node_id {
            log!("Received GRANT_ACK from {}", ack.node_id);
            current_holder = Some(ack.node_id);
            holder_grant_time = Some(now());
            pending_grant = None;
        } else {
            log!("Spurious GRANT_ACK from {}, ignoring", ack.node_id);
        }
    } else {
        log!("GRANT_ACK from {} with no pending grant, ignoring", ack.node_id);
    }
}

fn handle_release(release: Release) {
    // Only accept RELEASE from current holder
    if current_holder == Some(release.node_id) {
        log!("RELEASE from holder {}", release.node_id);
        current_holder = None;
        holder_grant_time = None;
        grant_next_in_queue();
    } else {
        log!("Spurious RELEASE from {:?}, ignoring", release.node_id);
    }
}

fn grant_next_in_queue() {
    // Clean stale entries first
    cleanup_stale_queue_entries();
    
    if let Some(entry) = queue.pop_front() {
        pending_grant = Some((entry.node_id, now()));
        send_grant(entry.node_id);
        log!("Granted to {} from queue (awaiting GRANT_ACK)", entry.node_id);
    }
}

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

// REFINED: Send full queue with timestamps in heartbeat
async fn heartbeat_loop() {
    loop {
        tokio::time::sleep(HEARTBEAT_INTERVAL).await;
        
        let state_snapshot = CoordinatorState {
            term: self.term,
            current_holder: self.current_holder,
            // REFINED: Include timestamps for proper shadow state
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

// Background task: detect holder timeout
async fn check_holder_timeout() {
    loop {
        tokio::time::sleep(Duration::from_secs(1)).await;
        
        // Check pending grant timeout
        if let Some((pending_node, grant_time)) = pending_grant {
            if now() - grant_time > GRANT_ACK_TIMEOUT {
                log!("TIMEOUT: Node {} failed to ACK GRANT", pending_node);
                pending_grant = None;
                grant_next_in_queue();
            }
        }
        
        // Check holder release timeout
        if let Some(grant_time) = holder_grant_time {
            if now() - grant_time > RELEASE_TIMEOUT {
                log!("TIMEOUT: Holder {:?} failed to RELEASE", current_holder);
                current_holder = None;
                holder_grant_time = None;
                grant_next_in_queue();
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
    log!("[Init] Querying current term from coordinator");
    
    send_to(coordinator_addr, Message {
        term: 0,
        payload: TERM_QUERY,
    });
    
    // Wait for response with timeout
    match timeout(TERM_QUERY_TIMEOUT, wait_for_term_response()).await {
        Ok(term) => {
            current_term = term;
            log!("[Init] Initialized with term {}", current_term);
        }
        Err(_) => {
            log!("[Init] Coordinator unreachable, trying backup");
            send_to(backup_addr, Message {
                term: 0,
                payload: TERM_QUERY,
            });
            
            match timeout(TERM_QUERY_TIMEOUT, wait_for_term_response()).await {
                Ok(term) => {
                    current_term = term;
                    coordinator_addr = backup_addr; // Backup is likely primary
                    log!("[Init] Initialized with term {} from backup", current_term);
                }
                Err(_) => {
                    current_term = 1; // Fallback assumption
                    log!("[Init] WARN: Could not query term, starting with term=1");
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
    
    // ASSERTION: Verify we're the only holder (debug builds)
    debug_assert_only_holder();
    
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
    // REFINED: Store full queue entries WITH timestamps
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
    
    // REFINED: Restore queue from shadow state WITH original timestamps
    let coordinator = Coordinator {
        node_id: self.node_id,
        term: self.term,
        current_holder: None,  // Conservative: require re-grant
        holder_grant_time: None,
        pending_grant: None,
        queue: shadow_queue.iter().map(|(node_id, enqueued_at)| QueueEntry {
            node_id: *node_id,
            timestamp: 0,
            enqueued_at: *enqueued_at, // REFINED: Preserve original timestamp
        }).collect(),
        backup_addr: SocketAddr::from(([0,0,0,0], 0)), // No backup for now
    };
    
    log!("Restored queue with {} entries from shadow state", coordinator.queue.len());
    
    // If there was a shadow holder, they'll retry and get re-granted
    if let Some(holder) = shadow_holder {
        log!("Previous holder {} will need to re-request", holder);
    }
    
    start_coordinator_loop(coordinator);
}

// REFINED: Update full shadow state WITH timestamps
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
        log!("Sent TERM_RESPONSE({}) to {:?}", self.term, src);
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
                // No message available, this is expected
                None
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
    mut outgoing_rx: mpsc::Receiver<(Message, SocketAddr)>,
) {
    let mut poll_interval = tokio::time::interval(Duration::from_millis(10));
    
    loop {
        tokio::select! {
            // Poll for incoming messages
            _ = poll_interval.tick() => {
                while let Some((msg, src)) = network.lock().unwrap().try_recv_message() {
                    handle_message(msg, src);
                }
            }
            // Handle outgoing messages from other tasks
            Some((msg, dest)) = outgoing_rx.recv() => {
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
    TermQuery,                    // NEW
    TermResponse { term: u64 },   // NEW
}

#[derive(Serialize, Deserialize, Debug, Clone)]
struct CoordinatorState {
    term: u64,
    current_holder: Option<NodeId>,
    // REFINED: Full queue WITH timestamps for proper shadow state
    queue: Vec<(NodeId, Instant)>,
}
```

## Presentation Demo Flow

1. **Start System** (5 nodes + coordinator + backup)
2. **Show Term Initialization** - nodes query term on startup (NEW)
3. **Normal Operation** (30s) - show logs, queue, GRANT_ACK flow
4. **Trigger Node Failure** (holder) - show GRANT_ACK timeout recovery
5. **Trigger Node Failure** (after GRANT before CS) - show lease protection
6. **Trigger Coordinator Failure** - show backup takeover with shadow state (with timestamps)
7. **Enable Message Loss** - show retries
8. **Concurrent Failures** - show system limits
9. **Q&A** - explain design decisions, acknowledge limitations

## Success Criteria

✓ Mutual exclusion maintained (verified via runtime assertions)
✓ FIFO ordering respected
✓ Node failure recovery (holder & waiting)
✓ Coordinator failover works with state preservation (including timestamps)
✓ Message loss handled via retries
✓ No deadlocks
✓ No crash-recovery race conditions (lease-based protection)
✓ Stale queue entries cleaned up automatically
✓ System continues after single failure
✓ Term synchronization on startup (NEW)

## Edge Cases Handled

1. **Duplicate REQUEST (from retry)** → Check queue FIRST, then pending_grant, then holder
2. **GRANT to failed node** → GRANT_ACK timeout detects, reclaim and continue
3. **Node crashes after GRANT before CS** → Lease expires, coordinator reclaims
4. **Node recovers after crash** → Fresh REQUEST treated as new entry
5. **RELEASE from non-holder** → Ignore spurious release
6. **Multiple concurrent failures** → Best effort, system degrades gracefully
7. **Backup promoted while node in CS** → Conservative approach, node retries
8. **Message reordering (UDP)** → Term numbers prevent stale messages
9. **Split-brain scenario** → Term numbers ensure only one coordinator per epoch
10. **Stale queue entries** → Timeout-based cleanup prevents queue bloat (with preserved timestamps)
11. **Node starts after coordinator** → Term query mechanism ensures correct initialization (NEW)

## Refinements Made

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
- **Solution**: Use `tokio::select!` with async channels for cleaner event handling

### 5. Documentation of Known Limitations
- **Acknowledged**: No backup-of-backup (single point of failure after promotion)
- **Status**: Out of scope for course requirements, noted for presentation Q&A

## Non-Goals (Out of Scope)

- 100% fault tolerance with multiple failures
- Byzantine fault tolerance
- Network partitions
- Persistent state
- Dynamic membership
- Load balancing
- Backup chain (only single backup) ← **Explicitly acknowledged as limitation**
