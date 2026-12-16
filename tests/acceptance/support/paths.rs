//! The random test's checks of its two syncs (VERIFICATION.md 8): the follower's full hash at every block against the
//! reference's, and the path each took, by its metrics (SYNC.md 9).

use std::collections::BTreeMap;

use super::metrics::{handovers, live_blocks};
use super::recorder::Recorder;

/// The full hash of every block the recorded stream left standing.
fn full_hashes(recorder: &Recorder) -> BTreeMap<u64, String> {
    (recorder.standing().into_iter())
        .map(|(number, message)| (number, message["fullHash"].as_str().unwrap().to_owned()))
        .collect()
}

/// The follower applied the `applied` blocks in the live mode, each fetched on its own or, some of them when `pushes`,
/// taken from its pushed header, with no handover to catch-up mode; the reference none, and handed over once, at its
/// resume (SYNC.md 9, 10.1, 10.4).
pub(crate) async fn check_paths(what: &str, metrics: &[String; 2], (applied, pushes): (u64, bool)) {
    let mut texts = Vec::new();
    for url in metrics {
        texts.push(reqwest::get(url).await.unwrap().text().await.unwrap());
    }
    let mut taken = live_blocks(&texts[0]);
    let pushed = taken.remove("pushed").unwrap_or(0);
    eprintln!("{what}: {pushed} of {applied} blocks taken from pushed headers");
    assert_eq!(pushed > 0, pushes, "{what}: {pushed} pushed");
    if pushes {
        *taken.entry("fetched".to_owned()).or_default() += pushed;
    }
    assert_eq!(
        (
            (taken, handovers(&texts[0])),
            (live_blocks(&texts[1]), handovers(&texts[1]))
        ),
        (
            ([("fetched".to_owned(), applied)].into(), BTreeMap::new()),
            (BTreeMap::new(), [("lag".to_owned(), 1)].into())
        ),
        "{what}: the follower's blocks in the live mode, the reference's by catch-up rounds alone"
    );
}

/// Every block the reference published since `start` was published by the follower too, with the same full hash.
pub(crate) fn compare(
    what: &str,
    (followed, replayed): (&Recorder, &Recorder),
    start: u64,
) -> usize {
    let (ours, reference) = (full_hashes(followed), full_hashes(replayed));
    let mut compared = 0;
    for (number, hash) in reference.range(start + 1..) {
        assert_eq!(
            ours.get(number),
            Some(hash),
            "{what}: block {number}'s full hash"
        );
        compared += 1;
    }
    assert!(compared > 0, "{what}: no block compared");
    compared
}
