//! Test seams (CONTRIBUTING.md R10, R31): the wall clock a test sets (`clock.rs`).

use crate::clock::Clock;
use std::sync::atomic::{AtomicU64, Ordering};

/// A clock a test sets.
#[derive(Debug, Default)]
pub struct ManualClock {
    now: AtomicU64,
}

impl ManualClock {
    /// A clock at `now`, unix seconds.
    pub fn new_for_test(now: u64) -> Self {
        Self {
            now: AtomicU64::new(now),
        }
    }

    /// Moves it to `now`.
    pub fn set_for_test(&self, now: u64) {
        self.now.store(now, Ordering::Relaxed);
    }
}

impl Clock for ManualClock {
    fn unix_now(&self) -> u64 {
        self.now.load(Ordering::Relaxed)
    }
}
