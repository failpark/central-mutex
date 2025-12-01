use std::time::Duration;

pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
pub const RELEASE_TIMEOUT: Duration = Duration::from_secs(10);
pub const GRANT_ACK_TIMEOUT: Duration = Duration::from_secs(3);
pub const QUEUE_ENTRY_TIMEOUT: Duration = Duration::from_secs(20);
pub const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(2);
pub const HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(7);
pub const CS_MIN_DURATION: Duration = Duration::from_secs(2);
pub const CS_MAX_DURATION: Duration = Duration::from_secs(5);
pub const REQUEST_MIN_INTERVAL: Duration = Duration::from_secs(5);
pub const REQUEST_MAX_INTERVAL: Duration = Duration::from_secs(15);
pub const MAX_RETRIES: u32 = 3;
pub const TERM_QUERY_TIMEOUT: Duration = Duration::from_secs(3);
pub const MESSAGE_LOSS_RATE: f64 = 0.05;
pub const FAILURE_BASE_PROBABILITY: f64 = 0.05;
pub const PERMANENT_FAILURE_PROBABILITY: f64 = 0.05;
pub const FAILURE_MIN_DURATION: Duration = Duration::from_secs(5);
pub const FAILURE_MAX_DURATION: Duration = Duration::from_secs(30);
