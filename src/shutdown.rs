//! Stopping (SYNC.md 7.6, 7.8): a process asked to stop by `SIGTERM` or `SIGINT` is leaving: it goes on as before for
//! `service.stop_delay_ms`, but claims no planned handover, then makes its planned stop, before which a writer hands
//! over; a second signal (or a test that wants no handover) stops it at once. Three cancellation tokens: one fires as
//! the process is leaving, one at any stop, one at a stop at once only; each fires those before it.

use futures_util::{Stream, StreamExt};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// A process's stop.
#[derive(Clone, Debug)]
pub struct Shutdown {
    now: CancellationToken,
    asked: CancellationToken,
    leaving: CancellationToken,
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
        let leaving = asked.child_token();
        Self {
            now,
            asked,
            leaving,
        }
    }

    /// Acts on the process's `signals`, a stream that never ends, each a `SIGTERM` or a `SIGINT` (SYNC.md 7.6): from
    /// the first the process is leaving, and goes on for `delay`, `service.stop_delay_ms`, before its planned stop; the
    /// second, during the delay or after it, stops it at once.
    pub async fn on_signals(&self, delay: Duration, signals: impl Stream<Item = ()>) {
        let mut signals = std::pin::pin!(signals);
        signals.next().await;
        self.leaving.cancel();
        let planned = async {
            if !delay.is_zero() {
                // a delay is at most 60 s (CONFIG.md 3.1)
                let stop_delay_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX);
                tracing::info!(stop_delay_ms, "leaving");
                tokio::time::sleep(delay).await;
            }
            tracing::info!("shutting down");
            self.terminate();
            std::future::pending::<()>().await;
        };
        tokio::select! {
            () = planned => {}
            _ = signals.next() => {}
        }
        tracing::info!("stopping at once");
        self.stop_now();
    }

    /// A planned stop, before which a writer hands over (SYNC.md 7.8).
    pub fn terminate(&self) {
        self.asked.cancel();
    }

    /// A second signal: a stop at once (SYNC.md 7.6).
    pub fn stop_now(&self) {
        self.now.cancel();
    }

    /// Fires once the process is asked to stop, `service.stop_delay_ms` before its planned stop: from then on it claims
    /// no planned handover (SYNC.md 7.6, 7.8).
    pub fn leaving(&self) -> &CancellationToken {
        &self.leaving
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
    use tokio::sync::mpsc;

    /// How a process stands: whether it is leaving, is stopping, and is stopping at once.
    fn stands(shutdown: &Shutdown) -> [bool; 3] {
        [
            shutdown.leaving().is_cancelled(),
            shutdown.asked().is_cancelled(),
            shutdown.is_now(),
        ]
    }

    /// A process whose signals are taken with `delay`, and what sends them.
    fn signalled(delay: Duration) -> (Shutdown, mpsc::Sender<()>) {
        let shutdown = Shutdown::default();
        let (send, mut signals) = mpsc::channel(2);
        let taken = shutdown.clone();
        tokio::spawn(async move {
            let signals = futures_util::stream::poll_fn(move |cx| signals.poll_recv(cx));
            taken.on_signals(delay, signals).await;
        });
        (shutdown, send)
    }

    /// Spec: SYNC 7.6 ("Leaving": from its first signal a process is leaving, and goes on for `stop_delay_ms` before
    /// its planned stop; a second signal while a writer hands over stops it at once)
    #[tokio::test(start_paused = true)]
    async fn a_first_signal_stops_once_the_delay_has_passed_and_a_second_at_once() {
        let (shutdown, send) = signalled(Duration::from_secs(10));
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(stands(&shutdown), [false; 3], "no signal yet");
        send.send(()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(9_990)).await;
        assert_eq!(stands(&shutdown), [true, false, false], "leaving");
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(stands(&shutdown), [true, true, false], "a planned stop");
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert!(!shutdown.is_now(), "one signal never stops at once");
        send.send(()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert_eq!(stands(&shutdown), [true; 3], "stopped at once");
    }

    /// Spec: SYNC 7.6 (a second signal during the delay stops the process at once)
    #[tokio::test(start_paused = true)]
    async fn a_second_signal_during_the_delay_stops_at_once() {
        let (shutdown, send) = signalled(Duration::from_secs(10));
        send.send(()).await.unwrap();
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(stands(&shutdown), [true, false, false], "leaving");
        send.send(()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert_eq!(stands(&shutdown), [true; 3], "stopped at once");
    }

    /// Spec: SYNC 7.6 (with `stop_delay_ms` 0 a process stops at the signal), CONFIG 3.1 (`stop_delay_ms` 0)
    #[tokio::test(start_paused = true)]
    async fn with_no_delay_the_first_signal_is_a_planned_stop() {
        let (shutdown, send) = signalled(Duration::ZERO);
        let start = tokio::time::Instant::now();
        send.send(()).await.unwrap();
        shutdown.asked().cancelled().await;
        assert_eq!(start.elapsed(), Duration::ZERO, "at the signal");
        assert_eq!(stands(&shutdown), [true, true, false], "a planned stop");
        send.send(()).await.unwrap();
        shutdown.now().cancelled().await;
    }

    /// Spec: SYNC 7.6 (a second signal while a writer hands over stops it at once), 7.8 (a planned stop)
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
