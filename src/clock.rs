//! The wall clock (CONTRIBUTING.md R10, R12): used only for a provider's head age (SYNC.md 3.2), quarantine,
//! health, heartbeats, command waits and metrics, never in the state or a row the state rests on (STATE.md 1). A test
//! seam: tests set the time.

use std::time::{SystemTime, UNIX_EPOCH};

/// The wall clock, in unix seconds.
pub trait Clock: Send + Sync {
    /// Now, unix seconds.
    fn unix_now(&self) -> u64;
}

/// The system's clock.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn unix_now(&self) -> u64 {
        // a clock before 1970 reads 0: every head then looks fresh, which only delays a quarantine
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.as_secs())
    }
}
