use std::{
	net::SocketAddr,
	process,
	sync::Arc,
	time::{
		Duration,
		Instant,
	},
};

use log::{
	debug,
	error,
	info,
	warn,
};
use rand::Rng;
use tokio::time::{
	interval,
	sleep,
	timeout,
};

use crate::{
	config::*,
	message::{
		Message,
		MessagePayload,
	},
	network::NetworkLayer,
	types::NodeId,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeState {
	Idle,
	Waiting,
	GrantReceived,
	InCriticalSection,
	Failed,
}

pub struct Node {
	node_id: NodeId,
	state: NodeState,
	current_term: u64,
	coordinator_addr: SocketAddr,
	backup_addr: SocketAddr,
	request_time: Option<Instant>,
	grant_received_time: Option<Instant>,
	retry_count: u32,
	network: Arc<NetworkLayer>,
}

impl Node {
	pub fn new(
		node_id: NodeId,
		bind_addr: SocketAddr,
		coordinator_addr: SocketAddr,
		backup_addr: SocketAddr,
		network: Arc<NetworkLayer>,
	) -> Self {
		Self {
			node_id,
			state: NodeState::Idle,
			current_term: 1,
			coordinator_addr,
			backup_addr,
			request_time: None,
			grant_received_time: None,
			retry_count: 0,
			network,
		}
	}

	pub async fn run(&mut self) {
		info!("[Node {}] Starting", self.node_id);

		self.initialize().await;

		let mut idle_timer = interval(Duration::from_secs(1));
		let mut timeout_timer = interval(Duration::from_secs(1));
		let mut failure_timer = interval(Duration::from_secs(1));

		loop {
			tokio::select! {
					Some((msg, src)) = self.network.recv_message() => {
							self.handle_message(msg, src).await;
					}

					_ = idle_timer.tick() => {
							if self.state == NodeState::Idle {
									if rand::thread_rng().gen_range(0..15) == 0 {
											self.request_access().await;
									}
							}
					}

					_ = timeout_timer.tick() => {
							self.check_timeout().await;
					}

					_ = failure_timer.tick() => {
							self.maybe_fail();
							if self.state == NodeState::Failed {
									self.maybe_recover();
							}
					}
			}

			if self.state == NodeState::Failed {
				let failure_duration =
					rand::thread_rng().gen_range(FAILURE_MIN_DURATION..FAILURE_MAX_DURATION);
				sleep(failure_duration).await;
			}
		}
	}

	async fn initialize(&mut self) {
		info!(
			"[Node {}] Querying current term from coordinator",
			self.node_id
		);

		let query_msg = Message {
			term: 0,
			payload: MessagePayload::TermQuery,
		};

		self
			.network
			.send_message(&query_msg, self.coordinator_addr)
			.await;

		let start_time = Instant::now();
		while start_time.elapsed() < TERM_QUERY_TIMEOUT {
			if let Some((msg, _)) = self.network.recv_message().await {
				if let MessagePayload::TermResponse { term } = msg.payload {
					self.current_term = term;
					info!("[Node {}] Initialized with term {}", self.node_id, term);
					return;
				}
			}
			sleep(Duration::from_millis(100)).await;
		}

		warn!(
			"[Node {}] Coordinator unreachable, trying backup",
			self.node_id
		);
		self
			.network
			.send_message(&query_msg, self.backup_addr)
			.await;

		let start_time = Instant::now();
		while start_time.elapsed() < TERM_QUERY_TIMEOUT {
			if let Some((msg, _)) = self.network.recv_message().await {
				if let MessagePayload::TermResponse { term } = msg.payload {
					self.current_term = term;
					self.coordinator_addr = self.backup_addr;
					info!(
						"[Node {}] Initialized with term {} from backup",
						self.node_id, term
					);
					return;
				}
			}
			sleep(Duration::from_millis(100)).await;
		}

		self.current_term = 1;
		warn!(
			"[Node {}] Could not query term, starting with term=1",
			self.node_id
		);
	}

	async fn request_access(&mut self) {
		if self.state != NodeState::Idle {
			return;
		}

		self.state = NodeState::Waiting;
		self.request_time = Some(Instant::now());
		self.retry_count = 0;

		let request_msg = Message {
			term: self.current_term,
			payload: MessagePayload::Request {
				node_id: self.node_id,
				timestamp: Instant::now().elapsed().as_secs(),
			},
		};

		self
			.network
			.send_message(&request_msg, self.coordinator_addr)
			.await;
		info!("[Node {}] [Idle→Waiting] Sent REQUEST", self.node_id);
	}

	async fn handle_message(&mut self, msg: Message, _src: SocketAddr) {
		match msg.payload {
			MessagePayload::Grant { node_id } => {
				if node_id == self.node_id && self.state == NodeState::Waiting {
					self.handle_grant(msg).await;
				}
			}
			MessagePayload::TermResponse { term } => {
				if msg.term > self.current_term {
					self.current_term = term;
					debug!("[Node {}] Updated term to {}", self.node_id, term);
				}
			}
			_ => {
				debug!(
					"[Node {}] Ignoring message: {:?}",
					self.node_id, msg.payload
				);
			}
		}
	}

	async fn handle_grant(&mut self, msg: Message) {
		if self.state != NodeState::Waiting {
			warn!(
				"[Node {}] Received stale GRANT in state {:?}, ignoring",
				self.node_id, self.state
			);
			return;
		}

		if msg.term > self.current_term {
			self.current_term = msg.term;
			debug!("[Node {}] Updated term to {}", self.node_id, msg.term);
		}

		self.state = NodeState::GrantReceived;
		self.grant_received_time = Some(Instant::now());
		info!(
			"[Node {}] [Waiting→GrantReceived] Received GRANT",
			self.node_id
		);

		let ack_msg = Message {
			term: self.current_term,
			payload: MessagePayload::GrantAck {
				node_id: self.node_id,
			},
		};

		self
			.network
			.send_message(&ack_msg, self.coordinator_addr)
			.await;
		debug!("[Node {}] [GrantReceived] Sent GRANT_ACK", self.node_id);

		self.state = NodeState::InCriticalSection;
		info!(
			"[Node {}] [GrantReceived→InCS] ENTERED CRITICAL SECTION",
			self.node_id
		);

		let cs_duration = rand::thread_rng().gen_range(CS_MIN_DURATION..CS_MAX_DURATION);

		let node_id = self.node_id;
		let network = Arc::clone(&self.network);
		let coordinator_addr = self.coordinator_addr;
		let current_term = self.current_term;

		tokio::spawn(async move {
			sleep(cs_duration).await;

			let release_msg = Message {
				term: current_term,
				payload: MessagePayload::Release { node_id },
			};

			network.send_message(&release_msg, coordinator_addr).await;
			info!("[Node {}] [InCS→Idle] Sent RELEASE", node_id);
		});

		self.state = NodeState::Idle;
		self.request_time = None;
		self.grant_received_time = None;
	}

	async fn check_timeout(&mut self) {
		if self.state != NodeState::Waiting {
			return;
		}

		if let Some(request_time) = self.request_time {
			if request_time.elapsed() > REQUEST_TIMEOUT {
				self.handle_request_timeout().await;
			}
		}
	}

	async fn handle_request_timeout(&mut self) {
		if self.state != NodeState::Waiting {
			return;
		}

		self.retry_count += 1;

		if self.retry_count < MAX_RETRIES {
			warn!(
				"[Node {}] REQUEST timeout, retry #{}",
				self.node_id, self.retry_count
			);

			let request_msg = Message {
				term: self.current_term,
				payload: MessagePayload::Request {
					node_id: self.node_id,
					timestamp: Instant::now().elapsed().as_secs(),
				},
			};

			self
				.network
				.send_message(&request_msg, self.coordinator_addr)
				.await;
			self.request_time = Some(Instant::now());
		} else {
			warn!(
				"[Node {}] Max retries reached, switching to BACKUP",
				self.node_id
			);
			self.switch_to_backup().await;
		}
	}

	async fn switch_to_backup(&mut self) {
		self.coordinator_addr = self.backup_addr;
		self.retry_count = 0;

		let request_msg = Message {
			term: self.current_term,
			payload: MessagePayload::Request {
				node_id: self.node_id,
				timestamp: Instant::now().elapsed().as_secs(),
			},
		};

		self
			.network
			.send_message(&request_msg, self.coordinator_addr)
			.await;
		self.request_time = Some(Instant::now());
		info!("[Node {}] Switched to backup coordinator", self.node_id);
	}

	fn maybe_fail(&mut self) {
		if rand::thread_rng().gen::<f64>() < FAILURE_BASE_PROBABILITY && self.state != NodeState::Failed
		{
			error!("[Node {}] *** NODE FAILED ***", self.node_id);
			self.state = NodeState::Failed;

			if rand::thread_rng().gen::<f64>() < PERMANENT_FAILURE_PROBABILITY {
				error!("[Node {}] *** PERMANENT FAILURE ***", self.node_id);
				process::exit(0);
			}
		}
	}

	fn maybe_recover(&mut self) {
		if self.state == NodeState::Failed && rand::thread_rng().gen::<f64>() < 0.1 {
			info!("[Node {}] *** NODE RECOVERED ***", self.node_id);
			self.state = NodeState::Idle;
			self.retry_count = 0;
			self.request_time = None;
			self.grant_received_time = None;
		}
	}
}
