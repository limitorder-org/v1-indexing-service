//! The provider probe's checks of what a block taken from pushed headers rests on (VERIFICATION.md 7; SYNC.md 10.4): the
//! logs of a hash no block has, the pushed headers against the blocks over HTTP, and a block's logs asked as its push
//! comes, against the local providers of the probe's tests (support/probe_provider.rs).

use std::time::Duration;

use super::{Behaviour, Verdict, good, of, run};
use crate::support::probe_provider::{LogsByHash, Pushed};

fn says(evidence: &str, part: &str) {
    assert!(evidence.contains(part), "{part:?} not in {evidence:?}");
}

/// Spec: VERIFICATION 7 (the logs of a block the provider does not have: an error passes, a list fails), SYNC 10.4 (a
/// block's logs are read by its hash)
#[tokio::test]
async fn no_logs_for_an_unknown_hash_fail_and_an_error_passes() {
    let indexed = Behaviour {
        logs: LogsByHash::EmptyForUnknown,
        ..good()
    };
    let (report, _providers) = run(vec![good(), indexed]).await;
    let erring = of(&report, Some(0), "unknown hash");
    let all = "30 of 30 that it lacks the block, 0 a list";
    assert_eq!(
        (erring.verdict, erring.evidence.as_str()),
        (
            Verdict::Pass,
            format!("asked alone: {all}; beside a header: {all}").as_str()
        )
    );
    let listing = of(&report, Some(1), "unknown hash");
    let none = "0 of 30 that it lacks the block, 30 a list";
    assert_eq!(
        (listing.verdict, listing.evidence.as_str()),
        (
            Verdict::Fail,
            format!("asked alone: {none}; beside a header: {none}").as_str()
        )
    );
}

/// Spec: VERIFICATION 7 (a pushed header whose field differs from its block's over HTTP fails; one that lacks a field
/// needs judgement, its hash not to be told), SYNC 10.4 (a header counts only when its fields give its hash)
#[tokio::test]
async fn a_pushed_field_that_differs_fails_and_one_that_lacks_needs_judgement() {
    let less = Behaviour {
        pushed: Pushed::Less,
        ..good()
    };
    let other = Behaviour {
        pushed: Pushed::Other,
        ..good()
    };
    let (report, _providers) = run(vec![good(), less, other]).await;
    for (provider, verdict, fields) in [
        (
            0,
            Verdict::Judge,
            "fields that differ: none, not pushed: none",
        ),
        (
            1,
            Verdict::Judge,
            "fields that differ: none, not pushed: gasUsed",
        ),
        (
            2,
            Verdict::Fail,
            "fields that differ: gasUsed, not pushed: none",
        ),
    ] {
        let found = of(&report, Some(provider), "pushed headers");
        assert_eq!(found.verdict, verdict, "{found:?}");
        // the local chain's headers have no field but these, so none gives its hash
        says(&found.evidence, "0 of ");
        says(&found.evidence, " lack a field of it, 0 give another");
        says(&found.evidence, fields);
    }
    says(
        &of(&report, Some(0), "push delay").evidence,
        "after the first provider's push of a block: half within ",
    );
}

/// Spec: VERIFICATION 7 (a block's logs asked as the provider's push of it comes: its logs pass, none for a block that
/// has some fails), SYNC 10.4 (a provider is asked for a block's logs once it has pushed the block)
#[tokio::test]
async fn no_logs_for_a_block_that_has_some_fail() {
    let late = Behaviour {
        logs: LogsByHash::EmptyFor(Duration::from_secs(1)),
        ..good()
    };
    let (report, _providers) = run(vec![good(), late]).await;
    let ready = of(&report, Some(0), "logs at a push");
    assert_eq!(ready.verdict, Verdict::Pass, "{ready:?}");
    says(&ready.evidence, "0 none though it has some");
    let late = of(&report, Some(1), "logs at a push");
    assert_eq!(late.verdict, Verdict::Fail, "{late:?}");
    says(
        &late.evidence,
        "0 answered them, 0 that it lacks the block, ",
    );
}
