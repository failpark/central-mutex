use std::time::{
	Duration,
	SystemTime,
	UNIX_EPOCH,
};

use rand::Rng;

#[derive(Debug, Clone, PartialEq)]
pub enum FailureEvent {
	None,
	TemporaryFailure,
	PermanentFailure,
	AlreadyFailed,
}

pub struct FailureSimulator {
	failure_probability: f64,
	min_duration_ms: u64,
	max_duration_ms: u64,
	permanent_probability: f64,
	is_failed: bool,
	recovery_time: Option<u64>,
}

impl FailureSimulator {
	pub fn new(failure_prob: f64, min_dur: Duration, max_dur: Duration, perm_prob: f64) -> Self {
		Self {
			failure_probability: failure_prob,
			min_duration_ms: min_dur.as_millis() as u64,
			max_duration_ms: max_dur.as_millis() as u64,
			permanent_probability: perm_prob,
			is_failed: false,
			recovery_time: None,
		}
	}

	pub fn check_failure(&mut self) -> FailureEvent {
		if self.is_failed {
			return FailureEvent::AlreadyFailed;
		}

		let mut rng = rand::thread_rng();
		if rng.gen::<f64>() < self.failure_probability {
			if rng.gen::<f64>() < self.permanent_probability {
				self.is_failed = true;
				self.recovery_time = None;
				FailureEvent::PermanentFailure
			} else {
				let now_ms = SystemTime::now()
					.duration_since(UNIX_EPOCH)
					.unwrap()
					.as_millis() as u64;

				let duration_ms = rng.gen_range(self.min_duration_ms..=self.max_duration_ms);
				self.recovery_time = Some(now_ms + duration_ms);
				self.is_failed = true;
				FailureEvent::TemporaryFailure
			}
		} else {
			FailureEvent::None
		}
	}

	pub fn check_recovery(&mut self) -> bool {
		if !self.is_failed {
			return false;
		}

		if let Some(recovery_time) = self.recovery_time {
			let now_ms = SystemTime::now()
				.duration_since(UNIX_EPOCH)
				.unwrap()
				.as_millis() as u64;

			if now_ms >= recovery_time {
				self.is_failed = false;
				self.recovery_time = None;
				true
			} else {
				false
			}
		} else {
			false
		}
	}

	pub fn is_failed(&self) -> bool {
		self.is_failed
	}
}
