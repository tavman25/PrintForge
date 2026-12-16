use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BreakerState {
    Closed,
    HalfOpen,
    Open,
}

pub struct CircuitBreaker {
    state: BreakerState,
    failures: u32,
    threshold: u32,
    opened_at: Option<Instant>,
    cooldown: Duration,
}

impl CircuitBreaker {
    pub fn new(threshold: u32, cooldown: Duration) -> Self {
        Self {
            state: BreakerState::Closed,
            failures: 0,
            threshold,
            opened_at: None,
            cooldown,
        }
    }

    pub fn state(&mut self) -> BreakerState {
        if self.state == BreakerState::Open {
            if let Some(opened_at) = self.opened_at {
                if opened_at.elapsed() >= self.cooldown {
                    self.state = BreakerState::HalfOpen;
                }
            }
        }
        self.state
    }

    pub fn on_success(&mut self) {
        self.failures = 0;
        self.opened_at = None;
        self.state = BreakerState::Closed;
    }

    pub fn on_failure(&mut self) {
        self.failures = self.failures.saturating_add(1);
        match self.state {
            BreakerState::HalfOpen => {
                self.trip();
            }
            BreakerState::Closed if self.failures >= self.threshold => {
                self.trip();
            }
            _ => {}
        }
    }

    /// Isolate the printer after the local AI node decides it cannot recover.
    pub fn isolate(&mut self) {
        self.trip();
    }

    pub fn allow_request(&mut self) -> bool {
        matches!(self.state(), BreakerState::Closed | BreakerState::HalfOpen)
    }

    fn trip(&mut self) {
        self.state = BreakerState::Open;
        self.opened_at = Some(Instant::now());
    }
}
