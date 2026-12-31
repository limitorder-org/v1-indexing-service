//! The random test of the two paths (VERIFICATION.md 8): runs drawn from a seed (support/generator.rs) on the
//! acceptance chain, each followed while it is mined by a service whose live mode takes every block by the per-block
//! fetch, and once mined synced again by catch-up rounds alone (a reference that never saw a block a reorg replaced).
//! The syncs must give one state: the same full hash at every block both published, the same state and tables at the
//! end (ACCEPTANCE.md 1). Each process's metrics show the path it took (SYNC.md 9). A block that creates a clone is
//! followed at once by one that calls it, which the follower reads before it knows the creation and reads again
//! (SYNC.md 10.4, "Discovery in flight").
//!
//! The gate runs fixed seeds of `BLOCKS` blocks. `OLOBOOK_LIVE_RANDOM_SEEDS` (`7`, `1,5,9` or `1-50`) and
//! `OLOBOOK_LIVE_RANDOM_BLOCKS` run others, by hand, each seed in every way the follower's live mode takes a block
//! (`Empty`); a failure names its seed and that way, and every run writes its transactions, their outcomes and its
//! reorgs to `run.txt` in its scratch directory.

use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::time::Duration;

use crate::scenario_a::{assert_equal, outcome};
use crate::support::anvil::{Anvil, Fixture, quantity};
use crate::support::generator::{Drawn, Effect, Generator};
use crate::support::live_run::{Empty, catch_up_only, taking};
use crate::support::paths::{check_paths, compare};
use crate::support::pg::TestDb;
use crate::support::recorder::Recorder;
use crate::support::service::{
    self, Options, Process, Progress, database_url, scratch, wait_for_finalized,
};

/// The acceptance chain's id, its API path (API.md 1.2).
const CHAIN: u64 = 31337;

/// Blocks a gate run draws after its opening.
const BLOCKS: u64 = 30;

/// A run's record: every block's transactions and their outcomes, and every reorg.
#[derive(Default)]
struct Record {
    text: String,
    sent: BTreeMap<&'static str, (u32, u32)>,
    /// The blocks reorgs replaced, those whose hash changed: each was applied, and so is its replacement.
    replaced: u64,
}

impl Record {
    fn note(&mut self, block: u64, drawn: &[Drawn], ok: &[bool]) {
        for (one, ok) in drawn.iter().zip(ok) {
            writeln!(
                self.text,
                "{block} {} {}",
                one.tx.what,
                if *ok { "ok" } else { "reverted" }
            )
            .unwrap();
            let counts = self.sent.entry(one.tx.what).or_default();
            if *ok {
                counts.0 += 1;
            } else {
                counts.1 += 1;
            }
        }
    }
}

/// The seeds and the length of the runs: the environment's, else the gate's.
fn runs(gate: u64) -> (Vec<u64>, u64) {
    let blocks = std::env::var("OLOBOOK_LIVE_RANDOM_BLOCKS").map_or(BLOCKS, |b| b.parse().unwrap());
    let Ok(seeds) = std::env::var("OLOBOOK_LIVE_RANDOM_SEEDS") else {
        return (vec![gate], blocks);
    };
    let seeds = seeds
        .split(',')
        .flat_map(|part| match part.split_once('-') {
            Some((from, to)) => (from.parse().unwrap()..=to.parse().unwrap()).collect::<Vec<u64>>(),
            None => vec![part.parse().unwrap()],
        })
        .collect();
    (seeds, blocks)
}

/// Waits until the process at `base` serves `block` with `hash` (`meta.syncedBlock`, `meta.syncedHash`); with its
/// `process`, its exit fails the wait at once.
async fn wait_for_block(base: &str, (block, hash): (u64, &str), mut process: Option<&mut Process>) {
    let what = format!("{base} on its way to block {block} {hash}");
    let mut progress = Progress::new(what.clone());
    loop {
        match service::read(&format!("{base}/v1/31337/takes?limit=1")).await {
            Ok(body) => {
                let synced = (body.pointer("/meta/syncedBlock").and_then(Value::as_u64)).zip(
                    body.pointer("/meta/syncedHash")
                        .and_then(Value::as_str)
                        .map(str::to_owned),
                );
                if synced
                    .as_ref()
                    .is_some_and(|(b, h)| *b == block && h == hash)
                {
                    return;
                }
                progress.note(synced.map(|(b, _)| b));
            }
            Err(why) => progress.failed(why),
        }
        if let Some(process) = process.as_deref_mut() {
            process.running(&what);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The chain's head: its number and hash.
async fn head(anvil: &Anvil) -> (u64, String) {
    let block = anvil.block(anvil.head().await).await;
    (
        quantity(block["number"].as_str().unwrap()),
        block["hash"].as_str().unwrap().to_owned(),
    )
}

/// Sends `drawn` for the next block, mines it, and returns the outcome of each.
async fn mine(anvil: &Anvil, drawn: &[Drawn]) -> Vec<bool> {
    let hashes = send(anvil, drawn).await;
    anvil.mine(1).await;
    outcomes(anvil, &hashes).await
}

/// Sends `drawn` for the next block; their hashes.
async fn send(anvil: &Anvil, drawn: &[Drawn]) -> Vec<String> {
    let mut hashes = Vec::new();
    for one in drawn {
        let hash: String = anvil
            .call("eth_sendTransaction", json!([one.tx.json()]))
            .await;
        hashes.push(hash);
    }
    hashes
}

/// The processes the run waits for at each block.
struct Following<'a> {
    /// `run.txt`, written before each wait so that a run that stalls leaves its record.
    run: std::path::PathBuf,
    bases: [&'a str; 1],
}

impl Following<'_> {
    /// Waits until each serves the head.
    async fn caught_up(&self, anvil: &Anvil, record: &Record) {
        std::fs::write(&self.run, &record.text).unwrap();
        caught_up(anvil, &self.bases).await;
    }
}

async fn outcomes(anvil: &Anvil, hashes: &[String]) -> Vec<bool> {
    let mut ok = Vec::new();
    for hash in hashes {
        let receipt: Value = anvil.call("eth_getTransactionReceipt", json!([hash])).await;
        assert!(!receipt.is_null(), "transaction {hash} was not mined");
        ok.push(receipt["status"] == "0x1");
    }
    ok
}

fn effects(drawn: &[Drawn], ok: &[bool]) -> Vec<(Effect, bool)> {
    drawn
        .iter()
        .map(|d| d.effect.clone())
        .zip(ok.iter().copied())
        .collect()
}

/// `anvil_reorg` of the newest `depth` blocks, each replaced by a block of transactions drawn for it; every
/// replacement block's outcomes noted. A replacement can come out as the very block it replaced (both empty, on the
/// same parent at the same time): the chain then changes only from the first block whose hash differs, and only the
/// blocks from it on are replaced, which the syncs roll back and apply again (SYNC.md 4.3).
async fn reorg(anvil: &Anvil, generator: &mut Generator, record: &mut Record, depth: u64) {
    let head = anvil.head().await;
    let fork = head - depth;
    let mut before = Vec::new();
    for number in fork + 1..=head {
        before.push(anvil.block(number).await["hash"].clone());
    }
    generator.reorged(fork);
    writeln!(record.text, "reorg: blocks above {fork} replaced").unwrap();
    let blocks: Vec<Vec<Drawn>> = (0..depth).map(|_| generator.replacement()).collect();
    let pairs: Vec<Value> = (blocks.iter().enumerate())
        .flat_map(|(offset, drawn)| drawn.iter().map(move |d| json!([d.tx.json(), offset])))
        .collect();
    let _: Value = anvil.call("anvil_reorg", json!([depth, pairs])).await;
    let mut after = Vec::new();
    for (number, drawn) in (fork + 1..).zip(&blocks) {
        let block: Value = anvil
            .call(
                "eth_getBlockByNumber",
                json!([format!("{number:#x}"), false]),
            )
            .await;
        after.push(block["hash"].clone());
        let hashes: Vec<String> = (block["transactions"].as_array().unwrap().iter())
            .map(|h| h.as_str().unwrap().to_owned())
            .collect();
        assert_eq!(
            hashes.len(),
            drawn.len(),
            "block {number}'s replacement transactions"
        );
        let ok = outcomes(anvil, &hashes).await;
        record.note(number, drawn, &ok);
        generator.mined(anvil, number, effects(drawn, &ok)).await;
    }
    let kept = (before.iter().zip(&after))
        .take_while(|(before, after)| before == after)
        .count();
    let kept = u64::try_from(kept).unwrap();
    if kept > 0 {
        writeln!(
            record.text,
            "reorg: the first {kept} came out as they were: blocks above {} replaced",
            fork + kept
        )
        .unwrap();
    }
    record.replaced += depth - kept;
}

/// Mines the run of `seed` while the processes at `following` follow it, each block mined once they all serve the
/// head; then `finalLag` empty blocks. Its record.
async fn drive(
    seed: u64,
    blocks: u64,
    (fixture, anvil): (&Fixture, &Anvil),
    following: &Following<'_>,
) -> Record {
    let mut generator = Generator::new(seed, fixture, anvil).await;
    let mut record = Record::default();
    anvil.automine(false).await;
    let opening = generator.opening();
    for drawn in &opening {
        let ok = mine(anvil, drawn).await;
        let number = anvil.head().await;
        record.note(number, drawn, &ok);
        generator.mined(anvil, number, effects(drawn, &ok)).await;
        following.caught_up(anvil, &record).await;
    }
    // a block that creates a clone, unless a reorg follows it
    let mut creation = None;
    for i in 0..blocks {
        let number = anvil.head().await + 1;
        // the block mined at once after a creation holds only the calls to the new clones, which move no balance: the
        // processes read the creation block's balances while it is mined, and anvil may answer those reads with the
        // state after it (support/service.rs, `Stepwise`)
        let drawn = match creation.take() {
            Some(created) => generator.calls_to_new_clones(created),
            None => generator.block(anvil, number).await,
        };
        let hashes = send(anvil, &drawn).await;
        anvil.mine(1).await;
        let ok = outcomes(anvil, &hashes).await;
        record.note(number, &drawn, &ok);
        generator.mined(anvil, number, effects(&drawn, &ok)).await;
        let reorged = generator.reorg();
        // never into the opening, whose funding the model does not hold
        if let Some(depth) = reorged.filter(|depth| i >= *depth + 2) {
            following.caught_up(anvil, &record).await;
            reorg(anvil, &mut generator, &mut record, depth).await;
        } else if generator.created(number) {
            // the next block, which calls the new clones, is mined at once: the follower reads it before it knows
            // this block's creations, and reads it again with them (SYNC.md 10.4, "Discovery in flight")
            writeln!(record.text, "{} mined at once after {number}", number + 1).unwrap();
            creation = Some(number);
            continue;
        }
        following.caught_up(anvil, &record).await;
    }
    following.caught_up(anvil, &record).await;
    for _ in 0..fixture.params["anvil"]["finalLag"].as_u64().unwrap() {
        mine(anvil, &[]).await;
    }
    following.caught_up(anvil, &record).await;
    record
}

async fn caught_up(anvil: &Anvil, following: &[&str]) {
    let (number, hash) = head(anvil).await;
    for base in following {
        wait_for_block(base, (number, &hash), None).await;
    }
}

/// A run's processes: the follower and the reference, each with its database, its metrics' URL and its stream's
/// recorder.
struct Runs {
    processes: [Process; 2],
    dbs: [TestDb; 2],
    metrics: [String; 2],
    recorders: [Recorder; 2],
}

/// The processes of a run, both serving `start`, the reference stopped: the follower, its live mode taking every block
/// by the per-block fetch; the reference, catch-up rounds alone once resumed.
async fn start_runs(
    (fixture, anvil): (&Fixture, &Anvil),
    start: &(u64, String),
    (dir, empty): (&std::path::Path, Empty),
) -> Option<Runs> {
    let dbs = [TestDb::new().await?, TestDb::new().await?];
    let options = Options {
        metrics: true,
        ..Options::default()
    };
    // only a WebSocket pushes headers
    let follower = Options {
        ws: (empty == Empty::Pushed).then(|| anvil.ws_url()),
        metrics: true,
        ..Options::default()
    };
    let config = |db: &TestDb, options: &Options| {
        service::config(fixture, (&anvil.url, &database_url(db)), options)
    };
    let mut configs = [config(&dbs[0], &follower), config(&dbs[1], &options)];
    catch_up_only(&mut configs[1]);
    taking(&mut configs[0], empty);
    let names = ["follower", "reference"];
    let mut started = Vec::new();
    for (config, name) in configs.iter().zip(names) {
        started.push(Process::start(config, &[], &dir.join(format!("{name}.log"))).await);
    }
    let Ok(mut processes): Result<[Process; 2], _> = started.try_into() else {
        unreachable!("two processes")
    };
    for process in &mut processes {
        let base = process.base.clone();
        wait_for_block(&base, (start.0, &start.1), Some(process)).await;
    }
    let recorders = processes
        .each_ref()
        .map(|p| Recorder::start(&p.base, CHAIN));
    for recorder in &recorders {
        recorder.loaded().await;
    }
    // the reference stops until the chain is mined: it then syncs it by catch-up rounds, and never sees a block a reorg
    // replaced
    processes[1].pause();
    let metrics = processes.each_ref().map(|p| p.metrics.clone().unwrap());
    Some(Runs {
        processes,
        dbs,
        metrics,
        recorders,
    })
}

/// One run: the follower while it is mined, then the reference by catch-up rounds; compared. The follower's live mode
/// takes a block that cannot hold the deployment's logs as `empty` says (SYNC.md 10.4), and nothing it checks fails.
/// The `eth_getLogs` calls the follower made while the run was mined; none without anvil or PostgreSQL.
async fn one_run(seed: u64, blocks: u64, empty: Empty) -> Option<f64> {
    let fixture = Fixture::load();
    let anvil = Anvil::start(&fixture).await?;
    let dir = scratch(&format!("live-random-{seed}-{empty:?}"));
    let start = head(&anvil).await;
    let mut runs = start_runs((&fixture, &anvil), &start, (&dir, empty)).await?;
    let following = Following {
        run: dir.join("run.txt"),
        bases: [&runs.processes[0].base],
    };
    let logs_before = log_asks(&runs.metrics[0]).await;
    let record = drive(seed, blocks, (&fixture, &anvil), &following).await;
    std::fs::write(dir.join("run.txt"), &record.text).unwrap();
    runs.processes[1].resume();
    let (number, hash) = head(&anvil).await;
    let reference = &mut runs.processes[1];
    wait_for_block(&reference.base.clone(), (number, &hash), Some(reference)).await;
    // both confirm the chain's finalized block: the live mode moves fc on its timer (SYNC.md 3.4)
    let finalized = anvil.finalized().await;
    for process in &runs.processes {
        wait_for_finalized(&process.base, finalized).await;
    }
    let what = format!(
        "seed {seed}, {empty:?} (its run: {})",
        dir.join("run.txt").display()
    );
    let end = head(&anvil).await.0;
    let compared = compare(&what, (&runs.recorders[0], &runs.recorders[1]), start.0);
    let applied = end - start.0 + record.replaced;
    check_paths(&what, &runs.metrics, (applied, empty == Empty::Pushed)).await;
    let asked = log_asks(&runs.metrics[0]).await - logs_before;
    eprintln!("{what}: the follower asked eth_getLogs {asked} times for {applied} blocks applied");
    no_check_failed(&what, &runs.metrics[0]).await;
    for process in &mut runs.processes {
        assert!(
            process.terminate().await.success(),
            "{what}: a process stops"
        );
    }
    let reference = outcome(&runs.dbs[1], &fixture).await;
    assert_equal(&outcome(&runs.dbs[0], &fixture).await, &reference, &what);
    eprintln!("{what}: {compared} blocks compared; sent {:?}", record.sent);
    Some(asked)
}

/// Spec: VERIFICATION 8 (one state: a run followed while mined by the live mode's per-block fetch and the reference's
/// catch-up rounds give the same full hash at every block both published, and the same state and tables at the end);
/// ACCEPTANCE 1 (what "equal" means); SYNC 6.1 (catch-up skips final blocks with no log); SYNC 9, 10.1, 10.4 (the
/// follower's every block, a reorg's replacements included, by the per-block fetch with no handover; the reference's
/// none, its one handover at its resume)
#[tokio::test]
async fn a_random_run_gives_one_state_by_both_paths() {
    let (seeds, blocks) = runs(1);
    // seeds given by hand run here in every mode, and the other tests leave them to this one
    let modes: &[Empty] = if std::env::var("OLOBOOK_LIVE_RANDOM_SEEDS").is_ok() {
        &[Empty::Read, Empty::Bloom, Empty::Pushed]
    } else {
        &[Empty::Read]
    };
    for seed in seeds {
        for &empty in modes {
            one_run(seed, blocks, empty).await;
        }
    }
}

/// Spec: VERIFICATION 8 (as `a_random_run_gives_one_state_by_both_paths`, another seed)
#[tokio::test]
async fn another_random_run_gives_one_state_by_both_paths() {
    let (seeds, blocks) = runs(2);
    if std::env::var("OLOBOOK_LIVE_RANDOM_SEEDS").is_ok() {
        return;
    }
    for seed in seeds {
        one_run(seed, blocks, Empty::Read).await;
    }
}

/// Spec: VERIFICATION 8 (as `a_random_run_gives_one_state_by_both_paths`, the follower's live mode with the logs
/// bloom), SYNC 10.4 ("The logs bloom": the same state with fewer blocks' logs read; every log read held by its block's
/// bloom), CONFIG 3.4 (`live.logs_bloom`)
#[tokio::test]
async fn a_random_run_with_the_logs_bloom_gives_one_state_by_both_paths() {
    let (_, blocks) = runs(3);
    if std::env::var("OLOBOOK_LIVE_RANDOM_SEEDS").is_ok() {
        return;
    }
    let Some(without) = one_run(3, blocks, Empty::Read).await else {
        return;
    };
    let Some(with) = one_run(3, blocks, Empty::Bloom).await else {
        return;
    };
    // the same seed's blocks, those whose bloom holds none of the follower's addresses read with no eth_getLogs
    assert!(
        with < without,
        "seed 3: {with} eth_getLogs with the logs bloom, {without} without"
    );
}

/// Spec: VERIFICATION 8 (as `a_random_run_gives_one_state_by_both_paths`, the follower's live mode taking the blocks
/// that cannot hold the deployment's logs with no request, every header from its pushes), SYNC 10.4 ("Pushed headers": the
/// same state), CONFIG 3.4 (`live.push_headers`, on by default)
#[tokio::test]
async fn a_random_run_with_pushed_blocks_gives_one_state_by_both_paths() {
    let (_, blocks) = runs(3);
    if std::env::var("OLOBOOK_LIVE_RANDOM_SEEDS").is_ok() {
        return;
    }
    one_run(3, blocks, Empty::Pushed).await;
}

/// The sum of the series of the process's metrics at `metrics` whose line starts with `prefix`.
async fn sum(metrics: &str, prefix: &str) -> f64 {
    let text = reqwest::get(metrics).await.unwrap().text().await.unwrap();
    text.lines()
        .filter(|line| line.starts_with(prefix))
        .filter_map(|line| line.rsplit_once(' '))
        .map(|(_, value)| value.parse::<f64>().unwrap())
        .sum()
}

/// The `eth_getLogs` calls the process's provider has made, of every result.
async fn log_asks(metrics: &str) -> f64 {
    let prefix = format!(
        "olobook_rpc_requests_total{{chain=\"{CHAIN}\",provider=\"0\",method=\"eth_getLogs\""
    );
    sum(metrics, &prefix).await
}

/// The follower's check (SYNC.md 10.4, 9): no log its block's bloom leaves out.
async fn no_check_failed(what: &str, metrics: &str) {
    let misses = sum(metrics, "olobook_logs_bloom_misses_total").await;
    assert_eq!(misses, 0.0, "{what}");
}
