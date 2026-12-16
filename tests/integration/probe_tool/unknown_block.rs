//! The provider probe's unknown block (VERIFICATION.md 7; SYNC.md 2.5, 10.4): a block above the provider's head
//! answered with `null`, with a not-found error, with a rate limit, or with errors that quote the block asked or the
//! key, against the local providers of the probe's tests (support/probe_provider.rs).

use super::{Behaviour, UnknownBlock, Verdict, good, mask, of, run};

/// The evidence's opening, with `lacking` of the five blocks asked answered as lacking.
fn lacking(lacking: u32) -> String {
    format!("{lacking} of 5 blocks above its head answered that it lacks them")
}

/// Spec: SYNC 2.5 ("Not found": `null`, or an error that names the block or header as not found), 10.4 ("Hedged
/// asks": such an answer asks a provider that has named the block at once); VERIFICATION 7
#[tokio::test]
async fn a_block_it_lacks_answered_null_or_not_found_passes() {
    let not_found = Behaviour {
        unknown_block: UnknownBlock::NotFound,
        ..good()
    };
    let (report, _providers) = run(vec![good(), not_found]).await;
    for provider in [0, 1] {
        let unknown = of(&report, Some(provider), "unknown block");
        assert_eq!(unknown.verdict, Verdict::Pass, "{unknown:?}");
        assert!(
            unknown
                .evidence
                .starts_with(&format!("{}; block ", lacking(5))),
            "{unknown:?}"
        );
        assert!(
            unknown.evidence.ends_with(" answered its header"),
            "{unknown:?}"
        );
    }
    let print = |provider: usize| {
        report
            .fingerprints
            .iter()
            .find(|print| print.name == "eth_getBlockByNumber of an unknown block")
            .and_then(|print| print.values[provider].clone())
    };
    assert_eq!(
        (print(0), print(1)),
        (
            Some("null".to_owned()),
            Some("error JSON-RPC error -32000: header not found".to_owned())
        )
    );
}

/// Spec: SYNC 2.5 (a rate limit is a `retry` error, not a block not found: it says nothing of the block, which is asked
/// again, and, still such, left to a person; a rate limit that has ended by then gives `null`), 10.4 (such a provider's
/// read of a block it lacks waits for `live.fetch_hedge_ms`); VERIFICATION 7
#[tokio::test]
async fn a_rate_limit_for_an_unknown_block_needs_judgement() {
    let limited = Behaviour {
        unknown_block: UnknownBlock::Limited,
        ..good()
    };
    let briefly = Behaviour {
        unknown_block: UnknownBlock::LimitedFirst(5),
        ..good()
    };
    let (report, _providers) = run(vec![limited, briefly]).await;
    let ended = of(&report, Some(1), "unknown block");
    assert_eq!(ended.verdict, Verdict::Pass, "{ended:?}");
    assert!(
        ended
            .evidence
            .starts_with(&format!("{}; block ", lacking(5))),
        "{ended:?}"
    );
    let unknown = of(&report, Some(0), "unknown block");
    assert_eq!(unknown.verdict, Verdict::Judge, "{unknown:?}");
    let unclear = format!(
        "{}; 5, asked again 3 s later, an error that says nothing of the block; block ",
        lacking(0)
    );
    let errors = "; nothing of the block: (JSON-RPC error -32005: limit exceeded)";
    assert!(unknown.evidence.starts_with(&unclear), "{unknown:?}");
    assert!(unknown.evidence.ends_with(errors), "{unknown:?}");
}

/// Spec: VERIFICATION 7 (the evidence a person judges by: its counts and the known block's answer first, within the
/// 240 characters a report prints, then every distinct error, the numbers of nine hex digits they quote written
/// `0x..`, so that five errors that differ only by the block asked are one; an error for a block it has too means the
/// errors may not be about the block); SYNC 2.5 (method not found, -32601, says nothing of the block)
#[tokio::test]
async fn errors_quoting_the_block_asked_count_as_one() {
    let quoting = Behaviour {
        unknown_block: UnknownBlock::NumberQuoted,
        ..good()
    };
    let (report, _providers) = run(vec![quoting]).await;
    let unknown = of(&report, Some(0), "unknown block");
    assert_eq!(unknown.verdict, Verdict::Judge, "{unknown:?}");
    let worst = format!(
        "{}; 5, asked again 3 s later, an error that says nothing of the block; a block it has failed too, so the \
         errors may not be about the block",
        lacking(0)
    );
    let error = "JSON-RPC error -32601: eth_getBlockByNumber is not available for block 0x..";
    let listed = format!("{worst}; nothing of the block: ({error}); the known block: (");
    assert!(unknown.evidence.starts_with(&listed), "{unknown:?}");
    let printed = mask::Mask::new([]).unwrap().text(&unknown.evidence);
    assert!(printed.starts_with(&worst), "{printed}");
}

/// Spec: VERIFICATION 7 (a provider that answers `null` for every block, one 5 below its own head too, does not pass
/// the unknown block check: its `null`s may not be about the block, so the check needs judgement), SYNC 2.5, 10.4
/// step 1 (the per-block fetch reads the header by number)
#[tokio::test]
async fn null_for_a_block_it_has_too_needs_judgement() {
    let nulls = Behaviour {
        unknown_block: UnknownBlock::NullEverywhere,
        ..good()
    };
    let (report, _providers) = run(vec![nulls]).await;
    let unknown = of(&report, Some(0), "unknown block");
    assert_eq!(unknown.verdict, Verdict::Judge, "{unknown:?}");
    let known = format!(
        "{}; a block it has failed too, so the errors may not be about the block; the known block: (",
        lacking(5)
    );
    assert!(unknown.evidence.starts_with(&known), "{unknown:?}");
}

/// Spec: CONFIG 1 (a provider's URL is a secret: an error that quotes its key is masked whole before the probe cuts the
/// error short, in the evidence and in the fingerprints, so that no part of the key is printed); VERIFICATION 7
#[tokio::test]
async fn an_error_quoting_the_key_is_masked_before_it_is_cut() {
    let quoting = Behaviour {
        unknown_block: UnknownBlock::KeyQuoted,
        ..good()
    };
    let (report, providers) = run(vec![quoting]).await;
    let unknown = of(&report, Some(0), "unknown block");
    assert_eq!(unknown.verdict, Verdict::Judge, "{unknown:?}");
    let print = report
        .fingerprints
        .iter()
        .find(|print| print.name == "eth_getBlockByNumber of an unknown block")
        .and_then(|print| print.values[0].clone())
        .unwrap();
    // the probe's own texts, before a report masks them again: the key, cut at 80, would print its first characters
    for text in [&unknown.evidence, &print] {
        assert!(text.contains("API key <redact"), "{text}");
        assert!(!text.contains("sekret"), "{text}");
    }
    let mask = mask::Mask::new([providers[0].http.as_str(), providers[0].ws.as_str()]).unwrap();
    let rendered = report.render(&mask);
    assert!(!rendered.contains("sekret"), "{rendered}");
}
