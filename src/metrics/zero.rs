//! The series exported at 0 from the writer's start (SYNC.md 9, "Series at 0 from the start"). A counter's or a
//! histogram's series that appeared only at its first observation would appear at 1, and `increase()` and `rate()`,
//! which count from a series' first sample, would not see that observation. A deployment's series are exported as its
//! task starts (SYNC.md 7.2 step 4), for its providers and the label values SYNC.md 9 names; the instance's as the
//! writer registers (7.2 step 2). Only the writer exports them: each process's series are its own, and a follower
//! counts in these only while it prepares a planned handover (SYNC.md 9). Each series has the name and the labels its
//! recording function in `metrics.rs` gives it, so it is the one that function counts in. The label values are the ones
//! the recording sites name. For the enums whose labels the code records, every variant: each list is compared in its
//! tests with the variants a `match` without a wildcard names, so that a variant added to the code fails them until it
//! is exported at 0. For the string labels, by convention: the recording sites name the lists of `labels.rs` and the
//! typed calls' methods, never a literal, which no test checks.

use metrics::{counter, histogram};
use olobook_core::state::rows::AnomalyKind;

use super::labels;
use crate::config::ChainConfig;
use crate::pipeline::instructions::Reason;
use crate::pipeline::live::Handover;
use crate::pipeline::reconcile::Outcome as Reconciled;
use crate::rpc::agree::Trigger;

/// Every kind of anomaly the core reports (SCHEMA.md 4.6 `anomalies.kind`).
const ANOMALY_KINDS: [AnomalyKind; 7] = [
    AnomalyKind::Decode,
    AnomalyKind::RegistrationMismatch,
    AnomalyKind::SeatMissing,
    AnomalyKind::GenerationMismatch,
    AnomalyKind::InflowAboveRemaining,
    AnomalyKind::FlipLegMismatch,
    AnomalyKind::PairMismatch,
];

/// `olobook_live_blocks_total{reason}` (SYNC.md 9).
const REASONS: [Reason; 3] = [Reason::Fetched, Reason::Prepared, Reason::Pushed];

/// `olobook_live_handovers_total{reason}` (SYNC.md 10.1).
const LIVE_HANDOVERS: [Handover; 3] = [Handover::Lag, Handover::Queue, Handover::Failure];

/// `olobook_reconcile_total{outcome}` (SYNC.md 5.4).
const RECONCILED: [Reconciled; 5] = [
    Reconciled::Ok,
    Reconciled::Mismatch,
    Reconciled::SkippedUnread,
    Reconciled::SkippedUnknown,
    Reconciled::SkippedUnexpected,
];

/// `olobook_fetch_hedges_total{trigger}` (SYNC.md 9, 10.4).
const TRIGGERS: [Trigger; 2] = [Trigger::NotFound, Trigger::Time];

/// A deployment's series at 0, as its task starts (SYNC.md 9): those of the deployment, of each provider of `rpc_http`,
/// and of each provider with a WebSocket in `rpc_ws`.
pub(crate) fn deployment(chain: &ChainConfig) {
    let label = super::chain(chain.chain_id);
    let at = || label.clone();
    for name in ["olobook_reorgs_total", "olobook_rpc_disagreements_total"] {
        counter!(name, "chain" => at()).absolute(0);
    }
    if chain.live_settings().logs_bloom {
        counter!("olobook_logs_bloom_misses_total", "chain" => at()).absolute(0);
    }
    if chain.live_settings().push_empty_blocks {
        for reason in labels::push_inconsistency::ALL {
            counter!("olobook_push_inconsistencies_total", "chain" => at(), "reason" => reason)
                .absolute(0);
        }
    }
    for name in [
        "olobook_reorg_depth",
        "olobook_batch_seconds",
        "olobook_head_to_api_seconds",
    ] {
        drop(histogram!(name, "chain" => at()));
    }
    for phase in labels::phase::ALL {
        drop(histogram!("olobook_phase_seconds", "chain" => at(), "phase" => phase));
    }
    for kind in ANOMALY_KINDS {
        counter!("olobook_anomalies_total", "chain" => at(), "kind" => kind.as_str().to_owned())
            .absolute(0);
    }
    for (account, outcome) in labels::account::ALL
        .into_iter()
        .flat_map(|account| RECONCILED.map(|outcome| (account, outcome.label())))
    {
        counter!("olobook_reconcile_total", "chain" => at(), "account" => account, "outcome" => outcome)
            .absolute(0);
    }
    for kind in labels::attribution::ALL {
        counter!("olobook_attribution_unknown_total", "chain" => at(), "kind" => kind).absolute(0);
    }
    for reason in LIVE_HANDOVERS {
        counter!("olobook_live_handovers_total", "chain" => at(), "reason" => reason.label())
            .absolute(0);
    }
    for path in labels::path::ALL {
        counter!("olobook_takeovers_total", "chain" => at(), "path" => path).absolute(0);
    }
    for reason in REASONS {
        counter!("olobook_live_blocks_total", "chain" => at(), "reason" => reason.label())
            .absolute(0);
    }
    for provider in 0..chain.rpc_http.len() {
        provider_series(&label, provider);
    }
    for (provider, ws) in chain.rpc_ws.entries().iter().enumerate() {
        if ws.is_some() {
            websocket_series(&label, provider);
        }
    }
}

/// One provider's series of `rpc_http`: its requests by method and result, its batches sent as single requests by
/// reason, and its hedged asks by trigger and outcome.
fn provider_series(chain: &str, provider: usize) {
    let at = || (chain.to_owned(), provider.to_string());
    for (method, result) in crate::rpc::calls::METHODS
        .into_iter()
        .flat_map(|method| labels::result::ALL.map(|result| (method, result)))
    {
        let (chain, provider) = at();
        counter!(
            "olobook_rpc_requests_total",
            "chain" => chain,
            "provider" => provider,
            "method" => method.to_owned(),
            "result" => result
        )
        .absolute(0);
    }
    for reason in labels::batch_fallback::ALL {
        let (chain, provider) = at();
        counter!(
            "olobook_rpc_batch_fallbacks_total",
            "chain" => chain,
            "provider" => provider,
            "reason" => reason
        )
        .absolute(0);
    }
    for (trigger, outcome) in TRIGGERS
        .into_iter()
        .flat_map(|trigger| labels::hedge_outcome::ALL.map(|outcome| (trigger.label(), outcome)))
    {
        let (chain, provider) = at();
        counter!(
            "olobook_fetch_hedges_total",
            "chain" => chain,
            "provider" => provider,
            "trigger" => trigger,
            "outcome" => outcome
        )
        .absolute(0);
    }
}

/// One provider's series of its WebSocket: its reconnects, its notifications and their arrival.
fn websocket_series(chain: &str, provider: usize) {
    let at = || (chain.to_owned(), provider.to_string());
    let (label, index) = at();
    counter!("olobook_ws_reconnects_total", "chain" => label, "provider" => index).absolute(0);
    let (label, index) = at();
    counter!("olobook_head_notices_total", "chain" => label, "provider" => index).absolute(0);
    let (label, index) = at();
    drop(histogram!("olobook_head_arrival_seconds", "chain" => label, "provider" => index));
}

/// The instance's series at 0, as the writer registers (SYNC.md 9): its commands by command and outcome.
/// `olobook_planned_handovers_total` is set from the database then (`crate::handover::count_planned`).
pub(crate) fn instance() {
    for (command, outcome) in crate::commands::names::ALL
        .into_iter()
        .flat_map(|command| labels::command_outcome::ALL.map(|outcome| (command, outcome)))
    {
        counter!("olobook_commands_total", "command" => command, "outcome" => outcome).absolute(0);
    }
}

#[cfg(test)]
#[path = "zero_tests.rs"]
mod tests;
