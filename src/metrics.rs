//! Metrics (SYNC.md 9): a Prometheus exporter on `service.metrics`, and the functions that record each metric. Per
//! deployment the label `chain` is API.md 1.7's `{chain}` of its chain id; per instance, none. No wall-clock reading
//! here is part of the state (STATE.md 1).

pub(crate) mod labels;
pub(crate) mod zero;

use metrics::{counter, gauge, histogram};
use metrics_exporter_prometheus::{Matcher, PrometheusBuilder};
use std::net::SocketAddr;

/// Histogram buckets in seconds: batches and a head's way to the API.
const SECONDS: [f64; 12] = [
    0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 4.0, 8.0, 15.0, 30.0, 60.0, 120.0,
];

/// Histogram buckets in seconds: an API request's answer, up to API.md 7's 30 s.
const REQUEST_SECONDS: [f64; 12] = [
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0,
];

/// An API request's time (SYNC.md 9).
const HTTP_REQUEST_SECONDS: &str = "olobook_http_request_seconds";

/// The exporter's settings: every histogram with the buckets of [`SECONDS`], an API request's with those of
/// [`REQUEST_SECONDS`].
fn exporter() -> Result<PrometheusBuilder, String> {
    let requests = Matcher::Full(HTTP_REQUEST_SECONDS.to_owned());
    PrometheusBuilder::new()
        .set_buckets(&SECONDS)
        .and_then(|builder| builder.set_buckets_for_metric(requests, &REQUEST_SECONDS))
        .map_err(|e| e.to_string())
}

/// Starts the exporter on `addr` (`service.metrics`).
pub fn install(addr: SocketAddr) -> Result<(), String> {
    exporter()?
        .with_http_listener(addr)
        .install()
        .map_err(|e| e.to_string())
}

/// A count as a gauge's value: exact below 2^53, which blocks, rows and lags stay far below.
pub fn value(n: u64) -> f64 {
    let (high, low) = (
        u32::try_from(n >> 32).unwrap_or(u32::MAX),
        u32::try_from(n & 0xffff_ffff).unwrap_or(0),
    );
    f64::from(high).mul_add(4_294_967_296.0, f64::from(low))
}

/// The label of a deployment's chain.
pub fn chain(chain_id: u64) -> String {
    chain_id.to_string()
}

/// After a publish: `olobook_cursor_block`, `olobook_finalized_block`, `olobook_head_block`, `olobook_lag_blocks`.
pub fn cursor(chain: &str, (block, finalized, head): (u64, u64, u64)) {
    gauge!("olobook_cursor_block", "chain" => chain.to_owned()).set(value(block));
    gauge!("olobook_finalized_block", "chain" => chain.to_owned()).set(value(finalized));
    gauge!("olobook_head_block", "chain" => chain.to_owned()).set(value(head));
    // a head behind the cursor reads as no lag
    gauge!("olobook_lag_blocks", "chain" => chain.to_owned())
        .set(value(head.saturating_sub(block)));
}

/// A committed batch: `olobook_batch_seconds`, `olobook_batch_logs`.
pub fn batch(chain: &str, seconds: f64, logs: u64) {
    histogram!("olobook_batch_seconds", "chain" => chain.to_owned()).record(seconds);
    gauge!("olobook_batch_logs", "chain" => chain.to_owned()).set(value(logs));
}

/// Per chain, each head first learned and when (a round's head read, SYNC.md 3.3): the start of a block's way to the
/// API. A head number seen once keeps its first time.
static HEADS: std::sync::Mutex<std::collections::BTreeMap<String, Vec<(u64, std::time::Instant)>>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

/// The most heads kept per chain: the blocks waiting to be published are far fewer; a long backfill, which publishes
/// nothing live, only drops the oldest.
const HEADS_KEPT: usize = 4_096;

/// The chain's head was first learned to be at `head` (a `newHeads` notification, or a head read before any agreement,
/// SYNC.md 9) at `at`.
pub fn head_seen_at(chain: &str, head: u64, at: std::time::Instant) {
    let mut heads = HEADS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let seen = heads.entry(chain.to_owned()).or_default();
    if seen.last().is_none_or(|(last, _)| head > *last) {
        seen.push((head, at));
        if seen.len() > HEADS_KEPT {
            seen.remove(0);
        }
    }
}

/// The first notices of numbers above `head` are forgotten: a number named in error, which the known head no longer
/// counts (SYNC.md 10.1), times no block (SYNC.md 9).
pub fn forget_heads_above(chain: &str, head: u64) {
    let mut heads = HEADS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(seen) = heads.get_mut(chain) {
        seen.retain(|(number, _)| *number <= head);
    }
}

/// The chain's head was first learned to be at `head` now.
pub fn head_seen(chain: &str, head: u64) {
    head_seen_at(chain, head, std::time::Instant::now());
}

/// When a head at or above `block` was first learned, if one was (SYNC.md 9, `olobook_phase_seconds{phase="fetch"}`).
pub fn first_seen(chain: &str, block: u64) -> Option<std::time::Instant> {
    let heads = HEADS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    heads
        .get(chain)?
        .iter()
        .find(|(head, _)| *head >= block)
        .map(|(_, at)| *at)
}

/// The blocks `(from, to]` were published while live: each one's time since a head at or above it was first learned.
/// The times stay (`HEADS_KEPT` bounds them): a block a reorg replaced keeps its number's first notice.
pub fn published(chain: &str, from: u64, to: u64) {
    let mut heads = HEADS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let Some(seen) = heads.get_mut(chain) else {
        return;
    };
    // blocks of one batch: far below u64::MAX
    for block in from.saturating_add(1)..=to {
        if let Some((_, first)) = seen.iter().find(|(head, _)| *head >= block) {
            head_to_api(chain, first.elapsed().as_secs_f64());
        }
    }
}

/// A block's way from the head to the API (`olobook_head_to_api_seconds`).
pub fn head_to_api(chain: &str, seconds: f64) {
    histogram!("olobook_head_to_api_seconds", "chain" => chain.to_owned()).record(seconds);
}

/// `olobook_live_mode`: 1 while the pipeline is in the live mode, 0 in catch-up mode (SYNC.md 10.1).
pub fn live_mode(chain: &str, live: bool) {
    gauge!("olobook_live_mode", "chain" => chain.to_owned()).set(if live { 1.0 } else { 0.0 });
}

/// `olobook_sources_missing`: the routers and factories the configuration lists and the state does not (SYNC.md 7.9).
pub fn sources_missing(chain: &str, refused: usize) {
    let refused = u64::try_from(refused).unwrap_or(u64::MAX);
    gauge!("olobook_sources_missing", "chain" => chain.to_owned()).set(value(refused));
}

/// `olobook_tokens_pending`: the tokens whose metadata is not read yet (SYNC.md 5.3).
pub fn tokens_pending(chain: &str, tokens: usize) {
    let tokens = u64::try_from(tokens).unwrap_or(u64::MAX);
    gauge!("olobook_tokens_pending", "chain" => chain.to_owned()).set(value(tokens));
}

/// `olobook_live_handovers_total{reason}`: `lag`, `queue` or `failure` (SYNC.md 10.1).
pub fn live_handover(chain: &str, reason: &'static str) {
    counter!("olobook_live_handovers_total", "chain" => chain.to_owned(), "reason" => reason)
        .increment(1);
}

/// `olobook_live_blocks_total{reason}`: a block applied in the live mode, `fetched` or `prepared` (SYNC.md 9).
pub fn live_block(chain: &str, reason: &'static str) {
    counter!("olobook_live_blocks_total", "chain" => chain.to_owned(), "reason" => reason)
        .increment(1);
}

/// `olobook_phase_seconds{phase}`: `fetch`, `apply`, `reads`, `commit` or `publish` of a live commit (SYNC.md 9,
/// 10.6).
pub fn phase(chain: &str, phase: &'static str, seconds: f64) {
    histogram!("olobook_phase_seconds", "chain" => chain.to_owned(), "phase" => phase)
        .record(seconds);
}

/// `olobook_chain_finalized_block`: the latest agreed `Fz` (SYNC.md 3.4), beside `olobook_finalized_block` (`fc`).
pub fn chain_finalized(chain: &str, block: u64) {
    gauge!("olobook_chain_finalized_block", "chain" => chain.to_owned()).set(value(block));
}

/// `olobook_writer_queue_blocks`: block inputs taken and waiting to be applied (SYNC.md 10.2).
pub fn writer_queue(chain: &str, blocks: u64) {
    gauge!("olobook_writer_queue_blocks", "chain" => chain.to_owned()).set(value(blocks));
}

/// `olobook_ws_connected{provider}`: 1 while the provider's WebSocket is connected and subscribed (SYNC.md 10.3).
pub fn ws_connected(chain: &str, provider: usize, connected: bool) {
    gauge!("olobook_ws_connected", "chain" => chain.to_owned(), "provider" => provider.to_string())
        .set(if connected { 1.0 } else { 0.0 });
}

/// `olobook_ws_reconnects_total{provider}`: a reconnect, silence included (SYNC.md 10.3).
pub fn ws_reconnect(chain: &str, provider: usize) {
    counter!("olobook_ws_reconnects_total", "chain" => chain.to_owned(), "provider" => provider.to_string())
        .increment(1);
}

/// `olobook_head_notices_total{provider}`: a `newHeads` notification received (SYNC.md 9, 10.3).
pub fn head_notice(chain: &str, provider: usize) {
    counter!("olobook_head_notices_total", "chain" => chain.to_owned(), "provider" => provider.to_string())
        .increment(1);
}

/// `olobook_head_arrival_seconds{provider}`: per block, from its first head from any provider to this provider's
/// header (SYNC.md 9, 10.3).
pub fn head_arrival(chain: &str, provider: usize, seconds: f64) {
    histogram!("olobook_head_arrival_seconds", "chain" => chain.to_owned(), "provider" => provider.to_string())
        .record(seconds);
}

/// A rollback: `olobook_reorgs_total`, `olobook_reorg_depth`.
pub fn reorg(chain: &str, depth: u64) {
    counter!("olobook_reorgs_total", "chain" => chain.to_owned()).increment(1);
    histogram!("olobook_reorg_depth", "chain" => chain.to_owned()).record(value(depth));
}

/// `olobook_paused`: 1 while paused, whatever the reason, `rpc_unavailable` included (SYNC.md 9, 6.4).
pub fn paused(chain: &str, paused: bool) {
    gauge!("olobook_paused", "chain" => chain.to_owned()).set(if paused { 1.0 } else { 0.0 });
}

/// `olobook_anomalies_total{kind}`.
pub fn anomaly(chain: &str, kind: &str) {
    counter!("olobook_anomalies_total", "chain" => chain.to_owned(), "kind" => kind.to_owned())
        .increment(1);
}

/// `olobook_reconcile_total{account,outcome}`: `account` is `clone` or `router`.
pub fn reconcile(chain: &str, account: &'static str, outcome: &'static str) {
    counter!("olobook_reconcile_total", "chain" => chain.to_owned(), "account" => account, "outcome" => outcome)
        .increment(1);
}

/// `olobook_attribution_unknown_total{kind}`: `transfer` or `router_take`.
pub fn attribution_unknown(chain: &str, kind: &'static str, n: u64) {
    counter!("olobook_attribution_unknown_total", "chain" => chain.to_owned(), "kind" => kind)
        .increment(n);
}

/// `olobook_balance_reads_pending`: pairs whose read is missing or older than their last touch.
pub fn balance_reads_pending(chain: &str, pending: u64) {
    gauge!("olobook_balance_reads_pending", "chain" => chain.to_owned()).set(value(pending));
}

/// An API request answered (SYNC.md 9): `olobook_http_requests_total{route,method,status,role}`, and its time to the
/// answer's head, `olobook_http_request_seconds{route,method,role}`.
pub fn http_request(
    (route, method, status): (&str, &'static str, u16),
    role: &'static str,
    seconds: f64,
) {
    counter!(
        "olobook_http_requests_total",
        "route" => route.to_owned(),
        "method" => method,
        "status" => status.to_string(),
        "role" => role
    )
    .increment(1);
    histogram!(HTTP_REQUEST_SECONDS, "route" => route.to_owned(), "method" => method, "role" => role).record(seconds);
}

/// `olobook_stream_subscribers`.
pub fn stream_subscribers(chain: &str, n: u64) {
    gauge!("olobook_stream_subscribers", "chain" => chain.to_owned()).set(value(n));
}

/// `olobook_snapshot_age_seconds`: the wall clock minus the time of the block the stack's manifest names.
pub fn snapshot_age(chain: &str, seconds: u64) {
    gauge!("olobook_snapshot_age_seconds", "chain" => chain.to_owned()).set(value(seconds));
}

/// `olobook_rpc_requests_total{provider,method,result}`.
pub fn rpc_request(chain: &str, (provider, method, result): (usize, &str, &'static str)) {
    counter!(
        "olobook_rpc_requests_total",
        "chain" => chain.to_owned(),
        "provider" => provider.to_string(),
        "method" => method.to_owned(),
        "result" => result
    )
    .increment(1);
}

/// `olobook_rpc_batch_fallbacks_total{provider,reason}`: a batch whose calls went as single requests, refused or sent
/// while a refusal's wait ran (SYNC.md 9, 2.5).
pub fn rpc_batch_fallback(chain: &str, provider: usize, reason: &'static str) {
    counter!(
        "olobook_rpc_batch_fallbacks_total",
        "chain" => chain.to_owned(),
        "provider" => provider.to_string(),
        "reason" => reason
    )
    .increment(1);
}

/// `olobook_fetch_hedges_total{provider,trigger,outcome}`: a hedged ask of the per-block fetch or of a live commit's
/// balances (SYNC.md 9, 10.4).
pub fn fetch_hedge(chain: &str, (provider, trigger, outcome): (usize, &'static str, &'static str)) {
    counter!(
        "olobook_fetch_hedges_total",
        "chain" => chain.to_owned(),
        "provider" => provider.to_string(),
        "trigger" => trigger,
        "outcome" => outcome
    )
    .increment(1);
}

/// `olobook_logs_bloom_misses_total`: a block with a log that its `logsBloom` does not hold, or one the logs bloom's gate
/// excluded that has a log, either of which turned the gate off for the chain (SYNC.md 9, 10.4).
pub fn logs_bloom_miss(chain: &str) {
    counter!("olobook_logs_bloom_misses_total", "chain" => chain.to_owned()).increment(1);
}

/// `olobook_rpc_quarantined{provider}`: 1 while quarantined, 0 once its quarantine is over (SYNC.md 9, 3.2).
pub fn rpc_quarantined(chain: &str, provider: usize, quarantined: bool) {
    gauge!("olobook_rpc_quarantined", "chain" => chain.to_owned(), "provider" => provider.to_string())
        .set(if quarantined { 1.0 } else { 0.0 });
}

/// `olobook_rpc_disagreements_total`.
pub fn rpc_disagreement(chain: &str) {
    counter!("olobook_rpc_disagreements_total", "chain" => chain.to_owned()).increment(1);
}

/// `olobook_command_running{command}` (with `chain` but for `drop-history-month`).
pub fn command_running(command: &str, chain: Option<&str>, running: bool) {
    let value = if running { 1.0 } else { 0.0 };
    match chain {
        Some(chain) => gauge!("olobook_command_running", "command" => command.to_owned(), "chain" => chain.to_owned())
            .set(value),
        None => gauge!("olobook_command_running", "command" => command.to_owned()).set(value),
    }
}

/// `olobook_commands_total{command,outcome}`: `succeeded` or `failed`.
pub fn command_ended(command: &str, outcome: &'static str) {
    counter!("olobook_commands_total", "command" => command.to_owned(), "outcome" => outcome)
        .increment(1);
}

/// `olobook_takeovers_total{path}`: a writer started the deployment's pipeline, `live` (a planned handover's prepared
/// deployment, in the live mode at once) or `catch_up` (SYNC.md 9, 7.8).
pub fn takeover(chain: &str, path: &'static str) {
    counter!("olobook_takeovers_total", "chain" => chain.to_owned(), "path" => path).increment(1);
}

/// `olobook_planned_handovers_total{outcome}`: `ready`, `not_ready` and `unclaimed`, the instance's planned handovers
/// of earlier epochs by what their rows show, set by a writer once registered (SYNC.md 9, 7.8). A counter is only
/// ever raised, so the value never goes down within the process.
pub fn planned_handovers(outcomes: &crate::store::handovers::Outcomes) {
    for (outcome, count) in [
        ("ready", outcomes.ready),
        ("not_ready", outcomes.not_ready),
        ("unclaimed", outcomes.unclaimed),
    ] {
        counter!("olobook_planned_handovers_total", "outcome" => outcome).absolute(count);
    }
}

/// `olobook_command_queue_age_seconds`: how long the oldest queued command has waited; 0 when none.
pub fn command_queue_age(seconds: u64) {
    gauge!("olobook_command_queue_age_seconds").set(value(seconds));
}

/// `olobook_resync_remaining_rows` and `olobook_resync_remaining_blocks`.
pub fn resync_remaining(chain: &str, rows: Option<u64>, blocks: Option<u64>) {
    if let Some(rows) = rows {
        gauge!("olobook_resync_remaining_rows", "chain" => chain.to_owned()).set(value(rows));
    }
    if let Some(blocks) = blocks {
        gauge!("olobook_resync_remaining_blocks", "chain" => chain.to_owned()).set(value(blocks));
    }
}

/// A committed and published batch (SYNC.md 9): its time, its logs, the cursor's gauges, and its anomalies and unknown
/// attributions by kind.
pub fn committed(
    chain: &str,
    (seconds, cursor, head): (f64, &olobook_core::state::types::Cursor, u64),
    applied: &[crate::apply::AppliedBlock],
) {
    let logs = applied.iter().map(|b| b.logs.len()).sum::<usize>();
    batch(chain, seconds, u64::try_from(logs).unwrap_or(u64::MAX));
    cursor_of(chain, cursor, head);
    for block in applied {
        let rows = &block.output.rows;
        for anomaly_row in &rows.anomalies {
            anomaly(chain, anomaly_row.kind.as_str());
        }
        let transfers = rows
            .broker_transfers
            .iter()
            .filter(|t| !t.attributed)
            .count();
        let takes = rows
            .takes
            .iter()
            .filter(|t| t.flows_known == Some(false))
            .count();
        attribution_unknown(
            chain,
            labels::attribution::TRANSFER,
            u64::try_from(transfers).unwrap_or(u64::MAX),
        );
        attribution_unknown(
            chain,
            labels::attribution::ROUTER_TAKE,
            u64::try_from(takes).unwrap_or(u64::MAX),
        );
    }
}

/// The cursor's gauges from a state's cursor and the chain's head.
pub fn cursor_of(chain: &str, at: &olobook_core::state::types::Cursor, head: u64) {
    cursor(chain, (at.block, at.finalized_block, head.max(at.block)));
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Spec: SYNC 9 (counts and blocks as gauges: exact below 2^53)
    #[test]
    fn counts_become_exact_values() {
        assert!((value(140_000_001) - 140_000_001.0).abs() < f64::EPSILON);
        assert!((value((1 << 40) + 7) - 1_099_511_627_783.0).abs() < f64::EPSILON);
        assert!(value(0).abs() < f64::EPSILON);
    }

    /// Spec: SYNC 9 (`olobook_head_to_api_seconds` from the first notice of the block's number, by any provider; a block
    /// a reorg replaced keeps that first notice)
    #[test]
    fn a_published_number_keeps_its_first_notice() {
        let chain = "a published number";
        let first = std::time::Instant::now();
        head_seen_at(chain, 10, first);
        published(chain, 9, 10);
        // the block replaced: its number noticed again, later
        let later = first
            .checked_add(std::time::Duration::from_secs(5))
            .unwrap();
        head_seen_at(chain, 10, later);
        assert_eq!(first_seen(chain, 10), Some(first));
    }

    /// Spec: SYNC 9 (`olobook_http_requests_total{route,method,status,role}`; `olobook_http_request_seconds`, buckets
    /// from 5 ms to 30 s, API 7's timeout, where every other histogram's go from 50 ms to 120 s)
    #[test]
    fn a_request_is_counted_and_timed_in_the_request_buckets() {
        let recorder = exporter().unwrap().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            http_request(("/v1/{chain}/snapshot", "GET", 503), "follower", 0.003);
            batch("1", 0.003, 1);
        });
        let rendered = handle.render();
        let bounds = |name: &str| -> Vec<String> {
            let prefix = format!("{name}_bucket{{");
            rendered
                .lines()
                .filter(|line| line.starts_with(&prefix))
                .filter_map(|line| line.split(",le=\"").nth(1)?.split('"').next())
                .map(str::to_owned)
                .collect()
        };
        assert_eq!(
            bounds("olobook_http_request_seconds"),
            [
                "0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "5", "10",
                "30", "+Inf"
            ]
        );
        assert_eq!(
            bounds("olobook_batch_seconds"),
            [
                "0.05", "0.1", "0.25", "0.5", "1", "2", "4", "8", "15", "30", "60", "120", "+Inf"
            ]
        );
        let counted = rendered
            .lines()
            .find(|line| line.starts_with("olobook_http_requests_total{"));
        assert_eq!(
            counted,
            Some(
                r#"olobook_http_requests_total{route="/v1/{chain}/snapshot",method="GET",status="503",role="follower"} 1"#
            )
        );
    }
}
