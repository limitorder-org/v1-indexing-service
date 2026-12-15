//! Tests of the series at 0 from the writer's start (SYNC.md 9), rendered by the exporter as the service sets it up:
//! a deployment's and the instance's, each the series its observation counts in, and the planned handovers' count.

use std::collections::{BTreeMap, BTreeSet};

use super::*;

/// One rendered series: its name and labels.
type Series = (String, BTreeMap<String, String>);

/// What `record` exports, rendered by the exporter as `metrics::install` sets it up: each series and its value.
fn rendered(record: impl FnOnce()) -> BTreeMap<Series, f64> {
    let recorder = super::super::exporter().unwrap().build_recorder();
    let handle = recorder.handle();
    metrics::with_local_recorder(&recorder, record);
    let mut out = BTreeMap::new();
    for line in (handle.render().lines()).filter(|l| !l.is_empty() && !l.starts_with('#')) {
        let (series, value) = line.rsplit_once(' ').unwrap();
        let (name, labels) = match series.split_once('{') {
            Some((name, labels)) => (name, labels.trim_end_matches('}')),
            None => (series, ""),
        };
        let labels = labels
            .split(',')
            .filter_map(|pair| pair.split_once('='))
            .map(|(k, v)| (k.to_owned(), v.trim_matches('"').to_owned()))
            .collect();
        let again = out.insert((name.to_owned(), labels), value.parse().unwrap());
        assert!(again.is_none(), "one series per label set: {line}");
    }
    out
}

/// A series' key from its name and labels.
fn series(name: &str, labels: &[(&str, &str)]) -> Series {
    let labels = labels
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    (name.to_owned(), labels)
}

/// A deployment of chain 31337 with two providers, the first with a WebSocket.
fn chain() -> ChainConfig {
    let text = "[database]\nurl = \"postgres://localhost:1/none\"\n[[chains]]\nchain_id = 31337\nname = \"a\"\n\
                rpc_http = [\"http://127.0.0.1:1\", \"http://127.0.0.1:2\"]\nrpc_ws = [\"ws://127.0.0.1:1\", \"\"]\n\
                [chains.book]\naddress = \"0x1111111111111111111111111111111111111111\"\nstart_block = 1\n";
    crate::config::parse(text, &BTreeMap::<String, String>::new())
        .unwrap()
        .chains
        .remove(0)
}

/// A histogram's series at 0: its 12 buckets and `+Inf` (SYNC.md 9: "A histogram has the buckets of the others"),
/// its sum and its count.
fn histogram_at_0(name: &str, labels: &[(&str, &str)]) -> Vec<Series> {
    let les = [
        "0.05", "0.1", "0.25", "0.5", "1", "2", "4", "8", "15", "30", "60", "120", "+Inf",
    ];
    let mut out: Vec<Series> = les
        .iter()
        .map(|le| {
            let mut with = labels.to_vec();
            with.push(("le", le));
            series(&format!("{name}_bucket"), &with)
        })
        .collect();
    out.push(series(&format!("{name}_sum"), labels));
    out.push(series(&format!("{name}_count"), labels));
    out
}

/// SYNC 9's series of the deployment of [`chain`] at 0, worked out by hand from its lists.
fn deployment_at_0() -> BTreeSet<Series> {
    let c = ("chain", "31337");
    let mut out = BTreeSet::new();
    for name in ["olobook_reorgs_total", "olobook_rpc_disagreements_total"] {
        out.insert(series(name, &[c]));
    }
    for name in [
        "olobook_reorg_depth",
        "olobook_batch_seconds",
        "olobook_head_to_api_seconds",
    ] {
        out.extend(histogram_at_0(name, &[c]));
    }
    for phase in ["fetch", "apply", "reads", "commit", "publish"] {
        out.extend(histogram_at_0(
            "olobook_phase_seconds",
            &[c, ("phase", phase)],
        ));
    }
    for kind in [
        "decode",
        "registration_mismatch",
        "seat_missing",
        "generation_mismatch",
        "inflow_above_remaining",
        "flip_leg_mismatch",
        "pair_mismatch",
    ] {
        out.insert(series("olobook_anomalies_total", &[c, ("kind", kind)]));
    }
    for account in ["clone", "router"] {
        for outcome in [
            "ok",
            "mismatch",
            "skipped_unread",
            "skipped_unknown",
            "skipped_unexpected",
        ] {
            out.insert(series(
                "olobook_reconcile_total",
                &[c, ("account", account), ("outcome", outcome)],
            ));
        }
    }
    for kind in ["transfer", "router_take"] {
        out.insert(series(
            "olobook_attribution_unknown_total",
            &[c, ("kind", kind)],
        ));
    }
    for reason in ["lag", "queue", "failure"] {
        out.insert(series(
            "olobook_live_handovers_total",
            &[c, ("reason", reason)],
        ));
    }
    for path in ["live", "catch_up"] {
        out.insert(series("olobook_takeovers_total", &[c, ("path", path)]));
    }
    for reason in ["fetched", "prepared", "pushed"] {
        out.insert(series(
            "olobook_live_blocks_total",
            &[c, ("reason", reason)],
        ));
    }
    out.extend(providers_at_0(c));
    out
}

/// SYNC 9's series of [`chain`]'s providers at 0: each provider's of `rpc_http`, its hedged asks included, and provider
/// 0's of its WebSocket.
fn providers_at_0(c: (&str, &str)) -> BTreeSet<Series> {
    let mut out = BTreeSet::new();
    for provider in ["0", "1"] {
        for method in [
            "eth_blockNumber",
            "eth_call",
            "eth_chainId",
            "eth_getBlockByNumber",
            "eth_getLogs",
            "eth_getTransactionByHash",
            "eth_getTransactionReceipt",
        ] {
            for result in ["ok", "error", "not_found"] {
                out.insert(series(
                    "olobook_rpc_requests_total",
                    &[
                        c,
                        ("provider", provider),
                        ("method", method),
                        ("result", result),
                    ],
                ));
            }
        }
        for reason in ["refused", "waiting"] {
            out.insert(series(
                "olobook_rpc_batch_fallbacks_total",
                &[c, ("provider", provider), ("reason", reason)],
            ));
        }
        for trigger in ["not_found", "time"] {
            for outcome in ["used", "abandoned", "failed", "outvoted"] {
                out.insert(series(
                    "olobook_fetch_hedges_total",
                    &[
                        c,
                        ("provider", provider),
                        ("trigger", trigger),
                        ("outcome", outcome),
                    ],
                ));
            }
        }
    }
    // only provider 0 has a WebSocket
    let p = ("provider", "0");
    out.insert(series("olobook_ws_reconnects_total", &[c, p]));
    out.insert(series("olobook_head_notices_total", &[c, p]));
    out.extend(histogram_at_0("olobook_head_arrival_seconds", &[c, p]));
    out
}

/// Spec: SYNC 9 ("Series at 0 from the start": a deployment's counters and histograms exported at 0 as its task
/// starts, for each label value SYNC 9 names, each provider of `rpc_http`, and each provider with a WebSocket in
/// `rpc_ws` only), CONFIG 3.4 (`rpc_ws`: `""` is a provider without a WebSocket)
#[test]
fn a_deployments_series_are_at_0_from_its_start() {
    let chain = chain();
    let exported = rendered(|| deployment(&chain));
    let expected = deployment_at_0();
    let names: BTreeSet<&Series> = exported.keys().collect();
    assert_eq!(names, expected.iter().collect(), "exactly SYNC 9's series");
    for (series, value) in &exported {
        assert!(value.abs() < f64::EPSILON, "{series:?} at {value}");
    }
}

/// Spec: SYNC 9 (each series exported at 0 is the one its observation counts in: one series per label set, at 1 after
/// one observation; the recording functions' names and labels, `olobook_head_to_api_seconds`,
/// `olobook_head_arrival_seconds` and `olobook_reorg_depth` as histograms)
#[test]
fn an_observation_counts_in_the_series_exported_at_0() {
    let chain = chain();
    let c = "31337";
    let exported = rendered(|| {
        deployment(&chain);
        crate::metrics::reorg(c, 2);
        crate::metrics::rpc_disagreement(c);
        crate::metrics::batch(c, 0.2, 3);
        crate::metrics::head_to_api(c, 0.7);
        crate::metrics::phase(c, "reads", 0.01);
        crate::metrics::anomaly(c, "pair_mismatch");
        crate::metrics::reconcile(c, "router", "mismatch");
        crate::metrics::attribution_unknown(c, "router_take", 1);
        crate::metrics::live_handover(c, "queue");
        crate::metrics::takeover(c, "catch_up");
        crate::metrics::live_block(c, "prepared");
        crate::metrics::rpc_request(c, (1, "eth_getLogs", "error"));
        crate::metrics::rpc_batch_fallback(c, 1, "waiting");
        crate::metrics::fetch_hedge(c, (0, "time", "abandoned"));
        crate::metrics::ws_reconnect(c, 0);
        crate::metrics::head_notice(c, 0);
        crate::metrics::head_arrival(c, 0, 0.3);
    });
    let mut expected = deployment_at_0();
    // a batch's logs are a gauge, set at each batch (SYNC 9), beside the counters and histograms
    expected.insert(series("olobook_batch_logs", &[("chain", c)]));
    let names: BTreeSet<&Series> = exported.keys().collect();
    assert_eq!(
        names,
        expected.iter().collect(),
        "no series beside those exported at 0"
    );
    for series in &counted_once(c) {
        assert_eq!(exported.get(series), Some(&1.0), "{series:?}");
    }
}

/// The series of [`an_observation_counts_in_the_series_exported_at_0`]'s observations, each counted once.
fn counted_once(c: &str) -> Vec<Series> {
    let ch = ("chain", c);
    let p0 = ("provider", "0");
    let p1 = ("provider", "1");
    vec![
        series("olobook_reorgs_total", &[ch]),
        series("olobook_reorg_depth_count", &[ch]),
        series("olobook_rpc_disagreements_total", &[ch]),
        series("olobook_batch_seconds_count", &[ch]),
        series("olobook_head_to_api_seconds_count", &[ch]),
        series("olobook_phase_seconds_count", &[ch, ("phase", "reads")]),
        series("olobook_anomalies_total", &[ch, ("kind", "pair_mismatch")]),
        series(
            "olobook_reconcile_total",
            &[ch, ("account", "router"), ("outcome", "mismatch")],
        ),
        series(
            "olobook_attribution_unknown_total",
            &[ch, ("kind", "router_take")],
        ),
        series("olobook_live_handovers_total", &[ch, ("reason", "queue")]),
        series("olobook_takeovers_total", &[ch, ("path", "catch_up")]),
        series("olobook_live_blocks_total", &[ch, ("reason", "prepared")]),
        series(
            "olobook_rpc_requests_total",
            &[ch, p1, ("method", "eth_getLogs"), ("result", "error")],
        ),
        series(
            "olobook_rpc_batch_fallbacks_total",
            &[ch, p1, ("reason", "waiting")],
        ),
        series(
            "olobook_fetch_hedges_total",
            &[ch, p0, ("trigger", "time"), ("outcome", "abandoned")],
        ),
        series("olobook_ws_reconnects_total", &[ch, p0]),
        series("olobook_head_notices_total", &[ch, p0]),
        series("olobook_head_arrival_seconds_count", &[ch, p0]),
    ]
}

/// Spec: SYNC 9 ("Series at 0 from the start": the instance's `olobook_commands_total` for each command of SYNC 7.4
/// and each outcome, `succeeded` and `failed`, exported at 0 as the writer registers)
#[test]
fn the_instances_series_are_at_0_from_the_writers_registration() {
    let exported = rendered(|| {
        instance();
        crate::metrics::command_ended("resync-chain", "failed");
    });
    let mut expected = BTreeMap::new();
    for command in [
        "unpause",
        "resync-chain",
        "drop-history-month",
        "export-snapshot",
        "retire-chain",
    ] {
        for outcome in ["succeeded", "failed"] {
            expected.insert(
                series(
                    "olobook_commands_total",
                    &[("command", command), ("outcome", outcome)],
                ),
                0.0,
            );
        }
    }
    expected.insert(
        series(
            "olobook_commands_total",
            &[("command", "resync-chain"), ("outcome", "failed")],
        ),
        1.0,
    );
    assert_eq!(exported, expected);
}

/// Spec: SYNC 9 (`olobook_planned_handovers_total{outcome}`: each outcome exported, at 0 too, set from the rows; never
/// lower within the process)
#[test]
fn the_planned_handovers_never_go_down_within_the_process() {
    let outcomes = |ready, not_ready, unclaimed| crate::store::handovers::Outcomes {
        ready,
        not_ready,
        unclaimed,
    };
    let exported = rendered(|| {
        crate::metrics::planned_handovers(&outcomes(2, 0, 1));
        crate::metrics::planned_handovers(&outcomes(1, 0, 3));
    });
    let expected: BTreeMap<Series, f64> = [("ready", 2.0), ("not_ready", 0.0), ("unclaimed", 3.0)]
        .into_iter()
        .map(|(outcome, value)| {
            (
                series("olobook_planned_handovers_total", &[("outcome", outcome)]),
                value,
            )
        })
        .collect();
    assert_eq!(exported, expected);
}

/// Every variant of `$t`, named once for both a `match` without a wildcard and the array it returns: a variant added to
/// the code fails to compile here until it is named, and once it is, the comparison with the list exported at 0 fails
/// until the list holds it, at the same place (a list of another length does not compile).
macro_rules! every {
    ($t:ident: $($v:ident),+ $(,)?) => {{
        let _exhaustive = |x: $t| match x {
            $($t::$v)|+ => (),
        };
        [$($t::$v),+]
    }};
}

/// Spec: SYNC 9 (`olobook_anomalies_total{kind}` at 0 for every kind of the core's, SCHEMA 4.6 `anomalies.kind`): a
/// kind the core adds fails to compile here until it is listed
#[test]
fn every_anomaly_kind_of_the_core_is_listed() {
    assert_eq!(
        ANOMALY_KINDS,
        every!(
            AnomalyKind: Decode,
            RegistrationMismatch,
            SeatMissing,
            GenerationMismatch,
            InflowAboveRemaining,
            FlipLegMismatch,
            PairMismatch,
        )
    );
}

/// Spec: SYNC 9 (each label value of `olobook_live_blocks_total{reason}`, `olobook_live_handovers_total{reason}`,
/// `olobook_reconcile_total{outcome}` and `olobook_fetch_hedges_total{trigger}` exported at 0), 10.1, 10.4, 5.4, 7.8
#[test]
fn every_outcome_and_reason_the_code_records_is_listed() {
    assert_eq!(REASONS, every!(Reason: Fetched, Prepared, Pushed));
    assert_eq!(LIVE_HANDOVERS, every!(Handover: Lag, Queue, Failure));
    assert_eq!(
        RECONCILED,
        every!(
            Reconciled: Ok,
            Mismatch,
            SkippedUnread,
            SkippedUnknown,
            SkippedUnexpected,
        )
    );
    assert_eq!(TRIGGERS, every!(Trigger: NotFound, Time));
}

/// Spec: SYNC 9 ("Series at 0 from the start": `olobook_logs_bloom_misses_total` at 0 as the task of a deployment whose
/// chain sets `live.logs_bloom` starts, none without it; a miss counts in it), CONFIG 3.4 (`live.logs_bloom`)
#[test]
fn the_logs_blooms_misses_are_at_0_where_its_gate_is_set() {
    let mut chain = chain();
    let key = series("olobook_logs_bloom_misses_total", &[("chain", "31337")]);
    assert!(!rendered(|| deployment(&chain)).contains_key(&key));
    chain.live.logs_bloom = true;
    assert_eq!(rendered(|| deployment(&chain)).get(&key), Some(&0.0));
    let counted = rendered(|| {
        deployment(&chain);
        crate::metrics::logs_bloom_miss("31337");
    });
    assert_eq!(counted.get(&key), Some(&1.0));
}

/// Spec: SYNC 9 ("Series at 0 from the start": `olobook_push_inconsistencies_total` at 0 for each reason as the task of
/// a deployment whose chain sets `live.push_empty_blocks` starts, none without it; one counts in it), CONFIG 3.4
#[test]
fn the_pushes_inconsistencies_are_at_0_where_they_are_set() {
    let mut chain = chain();
    let name = "olobook_push_inconsistencies_total";
    let at = |exported: &BTreeMap<Series, f64>| -> BTreeMap<String, f64> {
        (exported.iter())
            .filter(|((series, _), _)| series == name)
            .map(|((_, labels), value)| {
                assert_eq!(labels["chain"], "31337");
                (labels["reason"].clone(), *value)
            })
            .collect()
    };
    assert!(at(&rendered(|| deployment(&chain))).is_empty());
    chain.live.push_empty_blocks = true;
    let zero = [
        ("fields", 0.0),
        ("hash", 0.0),
        ("header", 0.0),
        ("logs", 0.0),
    ];
    let mut expected: BTreeMap<String, f64> = zero
        .map(|(reason, value)| (reason.to_owned(), value))
        .into();
    assert_eq!(at(&rendered(|| deployment(&chain))), expected);
    let counted = rendered(|| {
        deployment(&chain);
        crate::metrics::push_inconsistent("31337", "logs");
    });
    expected.insert("logs".to_owned(), 1.0);
    assert_eq!(at(&counted), expected);
}
