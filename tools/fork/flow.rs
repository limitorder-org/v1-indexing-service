//! The fork test's run (VERIFICATION.md 6): the fork, the two services, the scenario mined while the follower follows
//! and the reference is stopped, the reference's catch-up, and the checks. `main.rs` runs it on a mainnet's
//! deployment; the acceptance tests run it on the acceptance chain (`tests/acceptance/fork_tool.rs`).

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::Path;
use std::time::{Duration, Instant};

use olobook_core::state::Sources;

use super::chain::{Deployment, Fork};
use super::pg::TestDb;
use super::recorder::Recorder;
use super::runs::{
    LiveCounts, Service, Way, assert_equal, config, deployment_config, history_from, live_counts,
    outcome, snapshot_block, tokens_pending, verify, wait_for_block, wait_for_finalized,
};
use super::scenario::Scenario;
use super::second::SecondSet;

/// The fork's finality lag: `2 × SLOTS` blocks, as the acceptance chain's (tests/acceptance/fixtures/params.json).
const SLOTS: u64 = 2;

/// How long the run mines for the tokens whose metadata is pending (`settle`).
const SETTLE: Duration = Duration::from_secs(60);

/// What a run that passed reports: the head it ended at, the blocks it compared, the empty blocks it mined while a
/// token's metadata was pending, before the scenario and after it, the block of the snapshot its processes imported
/// (none for a replay from the start blocks), and the first block they hold history from.
pub(crate) struct Report {
    pub(crate) head: u64,
    pub(crate) compared: usize,
    pub(crate) waited: [u64; 2],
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
    /// A process of `binary` on a new database, listing `sources` and following `fork` the `way` it says, its output in
    /// `log`.
    async fn start(
        (dep, sources): (&Deployment, &Sources),
        (fork, way): (&Fork, Way),
        binary: &Path,
        log: &Path,
    ) -> Run {
        let db = (TestDb::new().await)
            .unwrap_or_else(|| panic!("no PostgreSQL server (OLOBOOK_TEST_PG_URL)"));
        let (config, base, metrics) = config(dep, sources, &fork.url, &db, way);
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
    let second = SecondSet::of(upstream, dep).await;
    let listed = second.sources(dep);
    let added = second.addresses();
    let fork = Fork::start(upstream, block, SLOTS, &dir.join("anvil.log")).await;
    let mut follower = Run::start(
        (dep, &listed),
        (&fork, Way::PerBlock),
        binary,
        &dir.join("follower.log"),
    )
    .await;
    let mut reference = Run::start(
        (dep, &listed),
        (&fork, Way::CatchUp),
        binary,
        &dir.join("reference.log"),
    )
    .await;
    // a token of the history may be pending too, and the reference, once stopped, reads none
    let both = [&follower, &reference];
    served(&fork, dep, &both).await;
    let before = settle(&fork, dep, &both).await;
    let start = fork.head().await;
    let recorders = [&follower, &reference].map(|run| Recorder::start(run.base(), dep.chain_id));
    for recorder in &recorders {
        recorder.loaded().await;
    }
    let counts = [
        live_counts(&follower.metrics).await,
        live_counts(&reference.metrics).await,
    ];
    // the reference syncs the scenario's blocks only once they are mined, by catch-up rounds
    reference.service.pause();
    let (record, after) = mine(&fork, (dep, second), &[&follower]).await;
    std::fs::write(dir.join("run.txt"), &record).unwrap();
    reference.service.resume();
    let head = fork.head().await;
    wait_for_block(reference.base(), dep.chain_id, (head.0, &head.1)).await;
    let finalized = fork.finalized().await;
    for run in [&follower, &reference] {
        wait_for_finalized(run.base(), dep.chain_id, finalized).await;
    }
    check_settled([&follower, &reference]).await;
    let compared = compare(&recorders, start.0);
    check_paths([&follower, &reference], &counts, head.0 - start.0).await;
    let (verified, verdict) = verify(binary, &follower.config, dep.chain_id, follower.base()).await;
    let history_from = check_history(follower.base(), dep, snapshot).await;
    std::fs::write(dir.join("verify.txt"), &verdict).unwrap();
    for run in [&mut follower, &mut reference] {
        run.service.terminate().await;
    }
    let sources = check_outcomes(dep, [&follower, &reference]).await;
    for address in added {
        assert!(
            sources.kind(address).is_some(),
            "the second set's {address:#x} is not among the state's routers and factories"
        );
    }
    assert!(
        verified,
        "the follower's state differs from the fork's: {verdict}"
    );
    Report {
        head: head.0,
        compared,
        waited: [before, after],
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
/// 1); the routers and factories that state lists.
async fn check_outcomes(dep: &Deployment, [follower, reference]: [&Run; 2]) -> Sources {
    let config = deployment_config(dep);
    let followed = outcome(&follower.db, config).await;
    assert_equal(
        &followed,
        &outcome(&reference.db, config).await,
        "the follower against the reference",
    );
    followed.sources
}

/// Mines the scenario, each block once the `live` processes serve the one before, then empty blocks while one of them
/// has a token pending (`settle`), then the finality lag's empty blocks. Its record, and how many `settle` mined.
async fn mine(
    fork: &Fork,
    (dep, second): (&Deployment, SecondSet),
    live: &[&Run],
) -> (String, u64) {
    let mut scenario = Scenario::new(fork, dep, second).await;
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
    let waited = settle(fork, dep, live).await;
    for _ in 0..2 * SLOTS {
        fork.mine(&[]).await;
    }
    served(fork, dep, live).await;
    (record, waited)
}

/// Mines an empty block a second, each once the `live` processes serve the one before, while one of them has a token
/// whose metadata is pending (SYNC.md 5.3): a token's first read goes through the fork to the provider and can outlast
/// the second a batch gives it, and what is read later comes only with a later block. How many it mined.
async fn settle(fork: &Fork, dep: &Deployment, live: &[&Run]) -> u64 {
    let (mut mined, since) = (0, Instant::now());
    while pending(live).await > 0 {
        assert!(
            since.elapsed() <= SETTLE,
            "olobook_tokens_pending is not 0 after {SETTLE:?} and {mined} empty blocks: a token's metadata is not read"
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
        fork.mine(&[]).await;
        served(fork, dep, live).await;
        mined += 1;
    }
    mined
}

/// The tokens pending in the processes of `runs`, summed.
async fn pending(runs: &[&Run]) -> u64 {
    let mut sum = 0;
    for run in runs {
        sum += tokens_pending(&run.metrics).await;
    }
    sum
}

/// The follower and the reference hold every token's metadata, so that their states can be the same: the reference
/// reads the new market's token from what the fork has of it since the follower's reads, within its batch's second.
async fn check_settled([follower, reference]: [&Run; 2]) {
    for (run, name) in [(follower, "follower"), (reference, "reference")] {
        assert_eq!(
            tokens_pending(&run.metrics).await,
            0,
            "the {name}'s olobook_tokens_pending at the last block"
        );
    }
}

/// Waits until every process of `live` serves the fork's head; its number.
async fn served(fork: &Fork, dep: &Deployment, live: &[&Run]) -> u64 {
    let (number, hash) = fork.head().await;
    for run in live {
        wait_for_block(run.base(), dep.chain_id, (number, &hash)).await;
    }
    number
}

/// The follower applied the `mined` blocks in the live mode by the per-block fetch, with no handover to catch-up mode;
/// the reference applied none in the live mode, and handed over once, at its resume (SYNC.md 9, 10.1, 10.4): what each
/// one's counts grew by since `before`, when the reference was stopped.
async fn check_paths([follower, reference]: [&Run; 2], before: &[LiveCounts; 2], mined: u64) {
    let ours = grown(live_counts(&follower.metrics).await, &before[0]);
    let theirs = grown(live_counts(&reference.metrics).await, &before[1]);
    assert_eq!(
        (ours, theirs),
        (
            ([("fetched".to_owned(), mined)].into(), BTreeMap::new()),
            (BTreeMap::new(), [("lag".to_owned(), 1)].into())
        ),
        "the follower's blocks by the per-block fetch, the reference's by catch-up rounds alone"
    );
}

/// What each of `after`'s counts is above its value in `before`, one that did not grow left out.
fn grown(after: LiveCounts, before: &LiveCounts) -> LiveCounts {
    let above = |after: BTreeMap<String, u64>, before: &BTreeMap<String, u64>| {
        (after.into_iter())
            .map(|(reason, n)| {
                let was = before.get(&reason).copied().unwrap_or(0);
                (reason, n - was)
            })
            .filter(|(_, n)| *n > 0)
            .collect()
    };
    (above(after.0, &before.0), above(after.1, &before.1))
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
