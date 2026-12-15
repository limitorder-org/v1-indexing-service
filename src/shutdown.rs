//! Stopping (SYNC.md 7.6, 7.8): a process is asked to stop by `SIGTERM` or `SIGINT`, a planned stop before which a
//! writer hands over, or at once, by a second signal (or a test that wants today's stop). Two cancellation tokens: one
//! fires at any stop, the other at a stop at once only.

use tokio_util::sync::CancellationToken;

/// A process's stop.
#[derive(Clone, Debug)]
pub struct Shutdown {
    now: CancellationToken,
    asked: CancellationToken,
}

impl Default for Shutdown {
    fn default() -> Self {
        Self::at_once(CancellationToken::new())
    }
}

impl From<CancellationToken> for Shutdown {
    /// A stop that `now` makes at once (a test's).
    fn from(now: CancellationToken) -> Self {
        Self::at_once(now)
    }
}

impl Shutdown {
    /// A stop made at once when `now` fires; a planned one by [`Shutdown::terminate`].
    pub fn at_once(now: CancellationToken) -> Self {
        let asked = now.child_token();
        Self { now, asked }
    }

    /// `SIGTERM`: a planned stop, before which a writer hands over (SYNC.md 7.8).
    pub fn terminate(&self) {
        self.asked.cancel();
    }

    /// A second signal: a stop at once (SYNC.md 7.6).
    pub fn stop_now(&self) {
        self.now.cancel();
    }

    /// Fires at any stop.
    pub fn asked(&self) -> &CancellationToken {
        &self.asked
    }

    /// Fires at a stop at once.
    pub fn now(&self) -> &CancellationToken {
        &self.now
    }

    /// Whether the stop asked is at once.
    pub fn is_now(&self) -> bool {
        self.now.is_cancelled()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Spec: SYNC 7.6 (a second signal while a writer hands over stops it at once), 7.8 (`SIGTERM` is a planned stop)
    #[test]
    fn a_planned_stop_then_a_stop_at_once() {
        let shutdown = Shutdown::default();
        assert!(!shutdown.asked().is_cancelled());
        shutdown.terminate();
        assert!(shutdown.asked().is_cancelled() && !shutdown.is_now());
        shutdown.stop_now();
        assert!(shutdown.is_now());
        let test = CancellationToken::new();
        let at_once = Shutdown::from(test.clone());
        test.cancel();
        assert!(
            at_once.asked().is_cancelled() && at_once.is_now(),
            "a test's token stops at once"
        );
    }
}
