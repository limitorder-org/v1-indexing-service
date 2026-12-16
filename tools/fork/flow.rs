//! The fork test's run (VERIFICATION.md 6): the fork, the two services, the scenario mined while the follower follows
//! and the reference is stopped, the reference's catch-up, and the checks. `main.rs` runs it on a mainnet's
//! deployment; the acceptance tests run it on the acceptance chain (`tests/acceptance/fork_tool.rs`).

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::Path;

use super::chain::{Deployment, Fork};
use super::pg::TestDb;
use super::recorder::Recorder;
use super::runs::{
    Service, Way, assert_equal, config, deployment_config, history_from, live_counts, outcome,
    snapshot_block, verify, wait_for_block, wait_for_finalized,
};
use super::scenario::Scenario;

/// The fork's finality lag: `2 × SLOTS` blocks, as the acceptance chain's (tests/acceptance/fixtures/params.json).
const SLOTS: u64 = 2;

/// What a run that passed reports: the head it ended at, the blocks it compared, the block of the snapshot its
/// processes imported (none for a replay from the start blocks), and the first block they hold history from.
pub(crate) struct Report {
    pub(crate) head: u64,
    pub(crate) compared: usize,
    pub(crate) snapshot: Option<u64>,
    pub(crate) history_from: u64,
}

/// One of the run's services: its process, its database, its config and its metrics' URL.
struct Run {
    service: Service,
    db: TestDb,
    config: String,
    metrics: String,
}

impl Run {
    /// A process of `binary` on a new database, following `fork` the `way` it says, its output in `log`.
    async fn start(dep: &Deployment, (fork, way): (&Fork, Way), binary: &Path, log: &Path) -> Run {
        let db = (TestDb::new().await)
            .unwrap_or_else(|| panic!("no PostgreSQL server (OLOBOOK_TEST_PG_URL)"));
        let (config, base, metrics) = config(dep, &fork.url, &db, way);
        let service = Service::start(binary, &config, &base, log);
        Run {
            service,
            db,
            config,
            metrics,
        }
    }

    fn base(&self) -> &str {
        &self.service.base
    }
}

/// Runs the fork test of `dep` on a fork of `upstream` at `block` with the service's `binary`, its files in `dir`; it
/// fails at the first check that does not hold.
pub(crate) async fn run(
    dep: &Deployment,
    (upstream, block): (&str, u64),
    dir: &Path,
    binary: &Path,
) -> Report {
    let snapshot = started_at(dep, block).await;
    let fork = Fork::start(upstream, block, SLOTS, &dir.join("anvil.log")).await;
    let mut follower = Run::start(
        dep,
        (&fork, Way::PerBlock),
        binary,
        &dir.join("follower.log"),
    )
    .await;
    let mut reference = Run::start(
        dep,
        (&fork, Way::CatchUp),
        binary,
        &dir.join("reference.log"),
    )
    .await;
    let start = fork.head().await;
    for run in [&follower, &reference] {
        wait_for_block(run.base(), dep.chain_id, (start.0, &start.1)).await;
    }
    let recorders = [&follower, &reference].map(|run| Recorder::start(run.base(), dep.chain_id));
    for recorder in &recorders {
        recorder.loaded().await;
    }
    // the reference syncs the scenario's blocks only once they are mined, by catch-up rounds
    reference.service.pause();
    let record = mine(&fork, dep, &[follower.base()]).await;
    std::fs::write(dir.join("run.txt"), &record).unwrap();
    reference.service.resume();
    let head = fork.head().await;
    wait_for_block(reference.base(), dep.chain_id, (head.0, &head.1)).await;
    let finalized = fork.finalized().await;
    for run in [&follower, &reference] {
        wait_for_finalized(run.base(), dep.chain_id, finalized).await;
    }
    let compared = compare(&recorders, start.0);
    check_paths((&follower.metrics, &reference.metrics), head.0 - start.0).await;
    let (verified, verdict) = verify(binary, &follower.config, dep.chain_id, follower.base()).await;
    let history_from = check_history(follower.base(), dep, snapshot).await;
    std::fs::write(dir.join("verify.txt"), &verdict).unwrap();
    for run in [&mut follower, &mut reference] {
        run.service.terminate().await;
    }
    check_outcomes(dep, [&follower, &reference]).await;
    assert!(
        verified,
        "the follower's state differs from the fork's: {verdict}"
    );
    Report {
        head: head.0,
        compared,
        snapshot,
        history_from,
    }
}

/// The block of the snapshot `dep`'s processes import, none when they replay from the start blocks: read before any of
/// them starts, so that a snapshot they would refuse fails the run at once (`snapshot_block`).
async fn started_at(dep: &Deployment, block: u64) -> Option<u64> {
    match &dep.snapshot {
        Some(snapshot) => Some(snapshot_block(snapshot, block).await),
        None => None,
    }
}

/// The first block the follower at `base` holds history from, which is where the run meant its processes to begin:
/// the imported `snapshot`'s block + 1, or the book's start block (STATE.md 8.6).
async fn check_history(base: &str, dep: &Deployment, snapshot: Option<u64>) -> u64 {
    let from = history_from(base, dep.chain_id).await;
    assert_eq!(
        from,
        snapshot.map_or(dep.book.1, |at| at + 1),
        "the follower's history from"
    );
    from
}

/// The follower and the reference (`runs`, in that order, stopped) end with the same state and tables (ACCEPTANCE.md
/// 1).
async fn check_outcomes(dep: &Deployment, [follower, reference]: [&Run; 2]) {
    let config = deployment_config(dep);
    assert_equal(
        &outcome(&follower.db, config).await,
        &outcome(&reference.db, config).await,
        "the follower against the reference",
    );
}

/// Mines the scenario, each block once the `live` processes serve the one before, then the finality lag's empty blocks.
/// Its record.
async fn mine(fork: &Fork, dep: &Deployment, live: &[&str]) -> String {
    let mut scenario = Scenario::new(fork, dep).await;
    let mut record = String::new();
    while let Some(step) = scenario.next(fork).await {
        let ok = fork.mine(&step.txs).await;
        let number = served(fork, dep, live).await;
        for ((tx, _), ok) in step.txs.iter().zip(&ok) {
            let outcome = if *ok { "ok" } else { "reverted" };
            writeln!(record, "{number} {}: {} {outcome}", step.what, tx.what).unwrap();
        }
        assert!(
            ok.iter().all(|ok| *ok),
            "block {number} ({}): a transaction reverted\n{record}",
            step.what
        );
    }
    for _ in 0..2 * SLOTS {
        fork.mine(&[]).await;
    }
    served(fork, dep, live).await;
    record
}

/// Waits until every process at `live` serves the fork's head; its number.
async fn served(fork: &Fork, dep: &Deployment, live: &[&str]) -> u64 {
    let (number, hash) = fork.head().await;
    for base in live {
        wait_for_block(base, dep.chain_id, (number, &hash)).await;
    }
    number
}

/// The follower applied the `mined` blocks in the live mode by the per-block fetch, with no handover to catch-up mode;
/// the reference applied none in the live mode, and handed over once, at its resume (SYNC.md 9, 10.1, 10.4).
async fn check_paths((follower, reference): (&str, &str), mined: u64) {
    let (ours, theirs) = (live_counts(follower).await, live_counts(reference).await);
    assert_eq!(
        (ours, theirs),
        (
            ([("fetched".to_owned(), mined)].into(), BTreeMap::new()),
            (BTreeMap::new(), [("lag".to_owned(), 1)].into())
        ),
        "the follower's blocks by the per-block fetch, the reference's by catch-up rounds alone"
    );
}

/// Every block the reference (the second of `recorders`, after the follower) published above `start`, the follower
/// published too with the same full hash: the follower every block, the reference those its catch-up rounds publish.
/// The reference's count.
fn compare(recorders: &[Recorder; 2], start: u64) -> usize {
    let hashes = |recorder: &Recorder| -> BTreeMap<u64, String> {
        (recorder.standing().into_iter())
            .filter(|(number, _)| *number > start)
            .map(|(number, message)| (number, message["fullHash"].as_str().unwrap().to_owned()))
            .collect()
    };
    let [followed, replayed] = recorders.each_ref().map(hashes);
    for (number, hash) in &replayed {
        assert_eq!(
            followed.get(number),
            Some(hash),
            "block {number}'s full hash"
        );
    }
    assert!(!replayed.is_empty(), "no block compared");
    replayed.len()
}
