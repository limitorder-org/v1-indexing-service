//! The differential fuzzing harness of docs/VERIFICATION.md 2: the real contracts of VERIFICATION.md 1 on a local anvil
//! chain (the frozen fixture of `tests/attribution/fixtures/`, made by `tools/attribution/generate.sh`), transactions
//! drawn from a seed or replayed from the corpus, whose true money movements the chain's call trees give, and the
//! service's rows, from a process of its binary synced over that chain, checked against that truth.
//!
//! The runs (VERIFICATION.md 2, "Runs"): the smoke set, the corpus and a short run of the first fixed seed, on every
//! run of the gate; the full set, every fixed seed's longer run and the corpus, with `OLOBOOK_ATTRIBUTION_FULL=1`, which
//! `scripts/check.sh` sets when the change moves the pinned olobook-core or changes the reconciliation or the harness;
//! and the long run (`nightly.rs`), which a scheduler may run as shards.

mod book_logs;
mod chain;
mod corpus;
mod generator;
mod invariance;
mod nightly;
mod pairs;
mod precision;
mod properties;
mod report;
mod rows;
mod run;
mod sender;
mod support;
mod truth;

use sender::Plan;

/// The transactions of the first fixed seed's run in the smoke set.
const SMOKE: usize = 60;
/// The transactions of each fixed seed's run in the full set: 2,000 in all.
const FULL: usize = 250;

/// Whether this is the full set (`OLOBOOK_ATTRIBUTION_FULL=1`).
fn full() -> bool {
    std::env::var("OLOBOOK_ATTRIBUTION_FULL").as_deref() == Ok("1")
}

/// Fixed seed `seed`'s run: the first seed's in the smoke set, every seed's in the full set.
async fn fixed(seed: u64) {
    let count = match (full(), seed) {
        (true, _) => FULL,
        (false, 1) => SMOKE,
        (false, _) => {
            eprintln!("fixed seed {seed} runs in the full set only (OLOBOOK_ATTRIBUTION_FULL=1)");
            return;
        }
    };
    let plan = Plan::Drawn {
        seed,
        count,
        forced: false,
    };
    run::run(&format!("fixed_seed_{seed}/{count}"), plan).await;
}

/// Spec: VERIFICATION 2 (P1 to P7 and the precision baseline: a fixed seed's run); EVENTS 5.6, 7.3, 7.4; SYNC 5.4; ALGORITHMS 10.1, 11.4
#[tokio::test]
async fn fixed_seed_1() {
    fixed(1).await;
}

/// Spec: VERIFICATION 2 (P1 to P7 and the precision baseline: a fixed seed's run); EVENTS 5.6, 7.3, 7.4; SYNC 5.4; ALGORITHMS 10.1, 11.4
#[tokio::test]
async fn fixed_seed_2() {
    fixed(2).await;
}

/// Spec: VERIFICATION 2 (P1 to P7 and the precision baseline: a fixed seed's run); EVENTS 5.6, 7.3, 7.4; SYNC 5.4; ALGORITHMS 10.1, 11.4
#[tokio::test]
async fn fixed_seed_3() {
    fixed(3).await;
}

/// Spec: VERIFICATION 2 (P1 to P7 and the precision baseline: a fixed seed's run); EVENTS 5.6, 7.3, 7.4; SYNC 5.4; ALGORITHMS 10.1, 11.4
#[tokio::test]
async fn fixed_seed_4() {
    fixed(4).await;
}

/// Spec: VERIFICATION 2 (P1 to P7 and the precision baseline: a fixed seed's run); EVENTS 5.6, 7.3, 7.4; SYNC 5.4; ALGORITHMS 10.1, 11.4
#[tokio::test]
async fn fixed_seed_5() {
    fixed(5).await;
}

/// Spec: VERIFICATION 2 (P1 to P7 and the precision baseline: a fixed seed's run); EVENTS 5.6, 7.3, 7.4; SYNC 5.4; ALGORITHMS 10.1, 11.4
#[tokio::test]
async fn fixed_seed_6() {
    fixed(6).await;
}

/// Spec: VERIFICATION 2 (P1 to P7 and the precision baseline: a fixed seed's run); EVENTS 5.6, 7.3, 7.4; SYNC 5.4; ALGORITHMS 10.1, 11.4
#[tokio::test]
async fn fixed_seed_7() {
    fixed(7).await;
}

/// Spec: VERIFICATION 2 (P1 to P7 and the precision baseline: a fixed seed's run); EVENTS 5.6, 7.3, 7.4; SYNC 5.4; ALGORITHMS 10.1, 11.4
#[tokio::test]
async fn fixed_seed_8() {
    fixed(8).await;
}

/// Every run of the corpus replayed as written, each checked as a drawn run is; with `OLOBOOK_ATTRIBUTION_CORPUS=write`,
/// the scenarios' run made instead (corpus.rs).
///
/// Spec: VERIFICATION 2 ("Corpus"; P1 to P7 and the precision baseline; "Scenarios": S1 to S6, S8); EVENTS 7.3, 7.4
#[tokio::test]
async fn corpus() {
    if std::env::var("OLOBOOK_ATTRIBUTION_CORPUS").as_deref() == Ok("write") {
        corpus::write_scenarios().await;
        return;
    }
    for path in corpus::files() {
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        let plan = Plan::Written(corpus::read(&path));
        if name == corpus::SCENARIOS {
            run::run_with(&format!("corpus/{name}"), plan, corpus::scenarios).await;
        } else {
            run::run(&format!("corpus/{name}"), plan).await;
        }
    }
}

/// A shard of the long run: the seeds `OLOBOOK_ATTRIBUTION_SEEDS` names, each of `OLOBOOK_ATTRIBUTION_TXS`
/// transactions (nightly.rs); nothing without them, as in the gate.
///
/// Spec: VERIFICATION 2 ("Runs": the long run; P1 to P7)
#[tokio::test]
async fn nightly() {
    nightly::shard().await;
}
