//! The metrics of a test's process (SYNC.md 9): one Prometheus recorder per process, which nextest gives each test, and
//! the wait for the live mode that the tests of the live mode start with.

use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

/// The process's recorder, installed by its first call.
pub(crate) fn recorder() -> PrometheusHandle {
    static HANDLE: OnceLock<PrometheusHandle> = OnceLock::new();
    HANDLE
        .get_or_init(|| PrometheusBuilder::new().install_recorder().unwrap())
        .clone()
}

/// The value of the series `series` (name and labels as rendered), if it exists.
pub(crate) fn value_of(rendered: &str, series: &str) -> Option<f64> {
    rendered
        .lines()
        .find_map(|line| line.strip_prefix(series)?.trim().parse().ok())
}

/// Waits until the devnet deployment is in the live mode (`olobook_live_mode` 1, SYNC.md 9, 10.1), at most 30 s: what
/// a test does next happens to the live mode, not to the catch-up round before it. The recorder must be installed
/// before the task starts, or the gauge set as it enters the live mode is not recorded.
pub(crate) async fn until_live_mode() {
    let metrics = recorder();
    let start = Instant::now();
    while value_of(&metrics.render(), "olobook_live_mode{chain=\"31337\"}") != Some(1.0) {
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "not in the live mode"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Waits until the series `series` of the devnet chain has `value`, at most 30 s: a gauge set as a publish ends, just
/// after the commit a test sees in the database.
pub(crate) async fn until_value(series: &str, value: f64) {
    let metrics = recorder();
    let start = Instant::now();
    while value_of(&metrics.render(), series) != Some(value) {
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "{series} is not {value}: {:?}",
            value_of(&metrics.render(), series)
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}
