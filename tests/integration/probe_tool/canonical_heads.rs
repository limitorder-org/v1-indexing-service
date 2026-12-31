//! The provider probe's canonical heads (VERIFICATION.md 7; SYNC.md 10.3): the heads a provider's WebSocket sends,
//! each read over its HTTP side afterwards, against the local providers of the probe's tests
//! (support/probe_provider.rs): one that sends the blocks it keeps, one that sends preconfirmations of other hashes.

use super::{Behaviour, Verdict, good, of, run};
use crate::support::probe_provider::{hash, preconfirmed};

/// Spec: SYNC 10.4 ("Pushed headers": a block's header is taken from its pushes), CONFIG 3.4 (`live.push_headers` off for
/// providers that push blocks the chain may not keep); VERIFICATION 7 (each head notified is the block its number reads as
/// over HTTP, else a person judges it)
#[tokio::test]
async fn heads_of_the_kept_blocks_pass_and_preconfirmations_need_judgement() {
    let preconfirming = Behaviour {
        preconfirmed: true,
        ..good()
    };
    let (report, _providers) = run(vec![good(), preconfirming]).await;
    let kept = of(&report, Some(0), "canonical heads");
    assert_eq!(
        (kept.verdict, kept.evidence.as_str()),
        (
            Verdict::Pass,
            "3 heads notified, each the block its number reads as over HTTP 3 s later"
        )
    );
    let replaced = of(&report, Some(1), "canonical heads");
    let first: u64 = replaced
        .evidence
        .split_once("the first #")
        .and_then(|(_, after)| after.split(':').next())
        .unwrap()
        .parse()
        .unwrap();
    let expected = format!(
        "3 of 3 heads notified are not the block their number reads as over HTTP 3 s later, the first #{first}: \
         notified {}, read {}: it pushes blocks the chain may not keep, such as Flashblocks preconfirmations, which \
         enough such providers would have the service take: set live.push_headers = false (CONFIG.md 3.4)",
        preconfirmed(first),
        hash(first)
    );
    assert_eq!(
        (replaced.verdict, replaced.evidence.as_str()),
        (Verdict::Judge, expected.as_str())
    );
}
