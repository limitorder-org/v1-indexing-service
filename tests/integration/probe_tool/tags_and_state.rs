//! The provider probe's finality tags and state depth (VERIFICATION.md 7; SYNC.md 3.4; STATE.md 9.2), against the
//! local providers of the probe's tests (support/probe_provider.rs), and the deployments it probes (the deployments
//! file, tools/deployments.rs).

use alloy_primitives::address;
use std::time::Duration;

use super::deployments::Deployments;
use super::{Behaviour, DEPTH, Verdict, good, of, run};
use crate::support::probe_provider::{BURNING, Burn, FINALIZED, Failures, Gas, Kept, SAFE};

/// The head an evidence names: the number after `marker`, up to the next `;` or `,`.
fn head(evidence: &str, marker: &str) -> u64 {
    let (_, after) = evidence.split_once(marker).unwrap();
    after.split([';', ',']).next().unwrap().parse().unwrap()
}

/// Spec: SYNC 3.4 (a `finality` tag reads `safe` or `finalized`; a provider without the tag is read as its latest block
/// less the depth, 64 for a tag; a depth reads no tag); VERIFICATION 7 (both tags answered, how far behind its head
/// each is, in blocks and seconds)
#[tokio::test]
async fn both_tags_answered_pass_with_how_far_behind_and_refused_ones_need_judgement() {
    let untagged = Behaviour {
        tags: false,
        ..good()
    };
    let (report, _providers) = run(vec![good(), untagged]).await;
    let tagged = of(&report, Some(0), "finality tags");
    let at = head(&tagged.evidence, "head #");
    // block n's time is 1,800,000,000 + n: as many seconds behind as blocks
    let (safe, finalized) = (at - SAFE, at - FINALIZED);
    let expected = format!(
        "head #{at}; safe #{SAFE}, {safe} blocks and {safe} s behind it; finalized #{FINALIZED}, {finalized} \
         blocks and {finalized} s behind it"
    );
    assert_eq!(
        (tagged.verdict, tagged.evidence.as_str()),
        (Verdict::Pass, expected.as_str())
    );
    let untagged = of(&report, Some(1), "finality tags");
    let at = head(&untagged.evidence, "head #");
    let refused = "(JSON-RPC error -32602: invalid argument 0: hex string without 0x prefix)";
    let expected = format!(
        "head #{at}; safe: {refused}; finalized: {refused}: a provider without the tag `finality` names is read as \
         its latest block less the depth, 64 for a tag; a `finality` depth reads no tag (SYNC.md 3.4)"
    );
    assert_eq!(
        (untagged.verdict, untagged.evidence.as_str()),
        (Verdict::Judge, expected.as_str())
    );
}

/// Spec: STATE 9.2 (the verification reads the state at the confirmed block, by `eth_call` pinned by its hash), SYNC
/// 3.3 ("Pinning"); VERIFICATION 7 (the state of the block the chain's depth below the head is served; a provider
/// that serves a recent block's but not that one's fails, one whose every call fails needs judgement)
#[tokio::test]
async fn state_the_depth_back_passes_a_shorter_window_fails_and_no_calls_need_judgement() {
    let pruned = Behaviour {
        state: Kept::Latest(DEPTH / 2),
        ..good()
    };
    let callless = Behaviour {
        state: Kept::NoCalls,
        ..good()
    };
    let (report, _providers) = run(vec![good(), pruned, callless]).await;
    let asked = |evidence: &str| {
        let at = head(evidence, "below its head ");
        (
            at - 5,
            format!(
                "an eth_call at block {}, {DEPTH} below its head {at},",
                at - DEPTH
            ),
        )
    };
    let archive = of(&report, Some(0), "state depth");
    let (_, call) = asked(&archive.evidence);
    assert_eq!(
        (archive.verdict, archive.evidence.as_str()),
        (Verdict::Pass, format!("{call} answered").as_str())
    );
    let pruned = of(&report, Some(1), "state depth");
    let (recent, call) = asked(&pruned.evidence);
    let expected = format!(
        "{call} failed (JSON-RPC error -32000: historical state 0x.. is not available), one at block {recent} \
         answered: it does not serve the state {DEPTH} blocks back, where the verification reads it (STATE.md 9.2)"
    );
    assert_eq!(
        (pruned.verdict, pruned.evidence.as_str()),
        (Verdict::Fail, expected.as_str())
    );
    assert!(report.failed(), "a failed check fails the run");
    let callless = of(&report, Some(2), "state depth");
    let (recent, call) = asked(&callless.evidence);
    let missing = "JSON-RPC error -32601: the method does not exist/is not available";
    let expected = format!(
        "{call} failed ({missing}), one at block {recent} too ({missing}): the errors may not be about the state"
    );
    assert_eq!(
        (callless.verdict, callless.evidence.as_str()),
        (Verdict::Judge, expected.as_str())
    );
}

/// Spec: tools/deployments.example.toml (its probe deployments: the example contracts at one address on every chain;
/// the heads' wait and the state's depth by chain); VERIFICATION 7; tools/probe/README.md ("Running it")
#[test]
fn the_example_deployments_are_probed_with_their_waits_and_depths() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tools/deployments.example.toml"
    );
    let file = Deployments::read(std::path::Path::new(path)).unwrap();
    let probed = |name: &str| {
        let deployment = file.probe(name).unwrap();
        let config = deployment.config;
        (
            config.chain_id,
            [
                Some(config.book),
                config.router,
                config.broker_factory,
                config.flip_factory,
            ],
            deployment.wait,
            deployment.state_depth,
        )
    };
    let example = [
        Some(address!("0x00000000000000000000000000000000000000b0")),
        Some(address!("0x00000000000000000000000000000000000000a0")),
        Some(address!("0x00000000000000000000000000000000000000bf")),
        Some(address!("0x00000000000000000000000000000000000000ff")),
    ];
    assert_eq!(
        probed("ethereum"),
        (1, example, Duration::from_secs(90), 100)
    );
    assert_eq!(
        probed("robinhood"),
        (4663, example, Duration::from_secs(10), 2_000)
    );
    assert_eq!(
        probed("base"),
        (8453, example, Duration::from_secs(20), 1_000)
    );
    assert_eq!(
        file.probe("bsc").unwrap_err(),
        "no probe deployment \"bsc\": base, ethereum, robinhood"
    );
}

/// Spec: SYNC 5.3 (each metadata call names its gas, 30,000,000, so every provider runs it alike; a provider that
/// refuses it gives no answer, so the token stays pending); VERIFICATION 7 (a call naming that gas answered and
/// starting with 29,000,000 gas or more passes; one refused while the same naming no gas answers fails; one the
/// provider runs with less, or whose gas no state override shows, needs judgement)
#[tokio::test]
async fn the_metadata_gas_taken_passes_refused_fails_and_capped_needs_judgement() {
    let refusing = Behaviour {
        gas: Gas::Refuses(25_000_000),
        ..good()
    };
    let capping = Behaviour {
        gas: Gas::Caps(25_000_000),
        ..good()
    };
    let callless = Behaviour {
        state: Kept::NoCalls,
        ..good()
    };
    let (report, _providers) = run(vec![good(), refusing, capping, callless]).await;
    let at = |evidence: &str| {
        let (_, after) = evidence.split_once("at block ").unwrap();
        after.split(' ').next().unwrap().parse::<u64>().unwrap()
    };
    let taking = of(&report, Some(0), "metadata gas");
    let block = at(&taking.evidence);
    assert_eq!(
        (taking.verdict, taking.evidence.as_str()),
        (
            Verdict::Pass,
            format!(
                "an eth_call at block {block} naming 30000000 gas answered; one so naming its gas starts with \
                 29978998 gas"
            )
            .as_str()
        )
    );
    let refused = of(&report, Some(1), "metadata gas");
    let block = at(&refused.evidence);
    let expected = format!(
        "an eth_call at block {block} naming 30000000 gas failed (JSON-RPC error -32000: gas limit too high: \
         30000000 above 25000000), the same naming no gas answered: it refuses the gas, so a token's metadata \
         call gets no answer from it (SYNC.md 5.3)"
    );
    assert_eq!(
        (refused.verdict, refused.evidence.as_str()),
        (Verdict::Fail, expected.as_str())
    );
    let capped = of(&report, Some(2), "metadata gas");
    assert_eq!(capped.verdict, Verdict::Judge, "{}", capped.evidence);
    assert!(
        capped
            .evidence
            .contains("starts with 24978998 gas, below 29000000"),
        "{}",
        capped.evidence
    );
    let callless = of(&report, Some(3), "metadata gas");
    assert_eq!(callless.verdict, Verdict::Judge, "{}", callless.evidence);
    assert!(
        callless
            .evidence
            .ends_with("the errors may not be about the gas"),
        "{}",
        callless.evidence
    );
}

/// Spec: SYNC 5.3 (a failure in execution, a revert with or without data or an invalid opcode, is the token's answer,
/// null; any other error is no answer); VERIFICATION 7 (each provider's errors for the three read as failures in
/// execution, or it fails; without state overrides it needs judgement)
#[tokio::test]
async fn failures_in_execution_read_as_such_pass_and_others_fail() {
    let opaque = Behaviour {
        failures: Failures::Opaque,
        ..good()
    };
    let callless = Behaviour {
        state: Kept::NoCalls,
        ..good()
    };
    let (report, _providers) = run(vec![good(), opaque, callless]).await;
    let read = of(&report, Some(0), "execution failures");
    assert_eq!(read.verdict, Verdict::Pass, "{}", read.evidence);
    assert!(
        read.evidence.ends_with(
            "each read as a failure in execution: a revert with no data (JSON-RPC error -32000: execution reverted); \
             a revert with data (JSON-RPC error 3: execution reverted); an invalid opcode (JSON-RPC error -32000: \
             invalid opcode: INVALID)"
        ),
        "{}",
        read.evidence
    );
    let unread = of(&report, Some(1), "execution failures");
    assert_eq!(unread.verdict, Verdict::Fail, "{}", unread.evidence);
    assert!(
        unread.evidence.contains(
            "answered with an error that does not read as a failure in execution: a revert with no data \
             (JSON-RPC error -32000: call failed); a revert with data"
        ),
        "{}",
        unread.evidence
    );
    let callless = of(&report, Some(2), "execution failures");
    assert_eq!(callless.verdict, Verdict::Judge, "{}", callless.evidence);
    assert!(
        callless.evidence.ends_with("the failures are not asked"),
        "{}",
        callless.evidence
    );
}

/// Spec: SYNC 5.3 (a metadata call names 30,000,000 gas; an error that does not say it failed in execution is no
/// answer); VERIFICATION 7 (how long a call that burns all of that gas takes: one run to its end passes, one the
/// provider stops, or a provider without state overrides, needs judgement)
#[tokio::test]
async fn a_metadata_call_that_burns_its_gas_is_timed() {
    let stopping = Behaviour {
        burn: Burn::Stops,
        ..good()
    };
    let callless = Behaviour {
        state: Kept::NoCalls,
        ..good()
    };
    let (report, _providers) = run(vec![good(), stopping, callless]).await;
    // the seconds after `marker`
    let seconds = |evidence: &str, marker: &str| {
        let (_, after) = evidence.split_once(marker).unwrap();
        after.split(' ').next().unwrap().parse::<f64>().unwrap()
    };
    let ran = of(&report, Some(0), "metadata time");
    assert_eq!(ran.verdict, Verdict::Pass, "{}", ran.evidence);
    let says = |evidence: &str, text: &str| assert!(evidence.contains(text), "{evidence}");
    says(
        &ran.evidence,
        "a call that burns 30000000 gas ran to its end in ",
    );
    says(&ran.evidence, " s (JSON-RPC error -32000: out of gas: ");
    assert!(seconds(&ran.evidence, "to its end in ") >= BURNING.as_secs_f64());
    assert!(seconds(&ran.evidence, "burns nothing took ") >= 0.0);
    let stopped = of(&report, Some(1), "metadata time");
    assert_eq!(stopped.verdict, Verdict::Judge, "{}", stopped.evidence);
    says(&stopped.evidence, "was not run to its end: after ");
    says(
        &stopped.evidence,
        "JSON-RPC error -32000: execution aborted (timeout = 5s)",
    );
    assert!(seconds(&stopped.evidence, "its end: after ") >= BURNING.as_secs_f64());
    let callless = of(&report, Some(2), "metadata time");
    assert_eq!(callless.verdict, Verdict::Judge, "{}", callless.evidence);
    says(&callless.evidence, "the time is not taken");
}
