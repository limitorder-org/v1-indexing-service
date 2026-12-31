//! The probe's `eth_getCode` pinned by a block's hash (VERIFICATION.md 7; SYNC.md 7.9).

use super::report::Verdict;
use super::{good, of, run};
use crate::support::probe_provider::{Behaviour, Code};

/// Spec: VERIFICATION 7 (`eth_getCode` pinned by a block's hash: the book's code, none for an address without, an error
/// for a hash of no block), SYNC 7.9 (an address without code at the block asked is listed)
#[tokio::test]
async fn code_by_a_blocks_hash_passes_and_an_empty_or_refused_answer_fails() {
    let with = |code| Behaviour { code, ..good() };
    let behaviours = vec![
        good(),
        with(Code::EmptyWithoutTheBlock),
        with(Code::NumbersOnly),
    ];
    let (report, _providers) = run(behaviours).await;
    let ends = [
        (
            Verdict::Pass,
            "at a hash of no block: (JSON-RPC error -32000: header for hash not found)",
        ),
        (Verdict::Fail, "at a hash of no block: 0 bytes"),
        (
            Verdict::Fail,
            "at a hash of no block: (JSON-RPC error -32602: invalid argument 1: a block number)",
        ),
    ];
    for (index, (verdict, end)) in ends.into_iter().enumerate() {
        let finding = of(&report, Some(index), "code by hash");
        assert_eq!(finding.verdict, verdict, "{finding:?}");
        assert!(finding.evidence.ends_with(end), "{finding:?}");
    }
    let node = of(&report, Some(0), "code by hash");
    let codes = "the book's code 2 bytes, an address without code 0 bytes";
    assert!(node.evidence.contains(codes), "{node:?}");
}
