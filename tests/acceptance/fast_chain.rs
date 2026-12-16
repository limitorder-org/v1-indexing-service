//! A fast chain (CONFIG.md 3.5, Robinhood Chain's column; SYNC.md 10.1, 3.4, 9): the acceptance chain under chain id
//! 4663, a block mined every 100 ms with transactions drawn by the random test's generator (support/generator.rs),
//! followed by a process with `finality = 64` and every other live key at the chain's default, stopped and started
//! again while the chain goes on; then synced again by catch-up rounds alone by a reference that slept meanwhile. The
//! live mode never hands over for its lag or its queue, the restarted process returns to it, and the two paths give
//! one full hash at every block both published. No assertion depends on the wall clock: the mining paces the chain,
//! each wait ends on what the processes serve, and the run ends within `DEADLINE` or fails.

use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

use crate::support::anvil::{Anvil, Fixture, quantity};
use crate::support::generator::Generator;
use crate::support::live_run::catch_up_only;
use crate::support::metrics::{handovers, live_blocks, series};
use crate::support::pg::TestDb;
use crate::support::recorder::Recorder;
use crate::support::service::{
    self, Config, Options, Process, Progress, database_url, scratch, wait_for_finalized,
    wait_for_synced,
};

/// Robinhood Chain's id: the deployment takes its column of CONFIG.md 3.5.
const CHAIN: u64 = 4663;

/// A block mined every this long, about Robinhood Chain's pace.
const BLOCK: Duration = Duration::from_millis(100);

/// Blocks mined while the first process is live, and again once the restarted one is.
const LIVE_BLOCKS: u64 = 100;

/// The run's bound: a wait that never ends fails here.
const DEADLINE: Duration = Duration::from_secs(600);

/// The generator's seed.
const SEED: u64 = 4663;

/// The chain's head: its number and hash.
async fn head(anvil: &Anvil) -> (u64, String) {
    let block = anvil.block(anvil.head().await).await;
    (
        quantity(block["number"].as_str().unwrap()),
        block["hash"].as_str().unwrap().to_owned(),
    )
}

/// `config` as the fast chain's: chain id 4663 and `finality = 64`, with the keys the acceptance config sets for its
/// slow chain (`fetch.poll_ms`, `live.finalized_poll_ms`) left to the chain's defaults (CONFIG.md 3.5).
fn fast(mut config: Config) -> Config {
    for (from, to) in [
        (
            "chain_id = 31337\n",
            format!("chain_id = {CHAIN}\nfinality = 64\n"),
        ),
        (
            "  [chains.live]\n  finalized_poll_ms = 500\n",
            "  [chains.live]\n".to_owned(),
        ),
        ("  [chains.fetch]\n  poll_ms = 100\n", String::new()),
    ] {
        assert_eq!(config.text.matches(from).count(), 1, "{}", config.text);
        config.text = config.text.replacen(from, &to, 1);
    }
    config
}

/// The process's metrics, as Prometheus text.
async fn metrics(process: &Process) -> String {
    let url = process.metrics.as_deref().expect("the metrics endpoint");
    reqwest::get(url).await.unwrap().text().await.unwrap()
}

/// Waits until the process is in the live mode (`olobook_live_mode` 1, SYNC.md 9); its exit fails the wait at once.
async fn until_live(process: &mut Process) {
    let live: BTreeMap<String, u64> = [(CHAIN.to_string(), 1)].into();
    while series(&metrics(process).await, "olobook_live_mode", &["chain"]) != live {
        process.running("the live mode");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Waits until the chain's head is at least `block`.
async fn until_head(anvil: &Anvil, block: u64) {
    let mut progress = Progress::new(format!("the chain on its way to block {block}"));
    loop {
        let at = anvil.head().await;
        if at >= block {
            return;
        }
        progress.note(at);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The block and hash the process at `base` serves (`meta.syncedBlock`, `meta.syncedHash`), or why the read failed.
async fn served(base: &str) -> Result<Option<(u64, String)>, String> {
    let body = service::read(&format!("{base}/v1/{CHAIN}/takes?limit=1")).await?;
    Ok(
        (body.pointer("/meta/syncedBlock").and_then(Value::as_u64)).zip(
            body.pointer("/meta/syncedHash")
                .and_then(Value::as_str)
                .map(str::to_owned),
        ),
    )
}

/// Waits until the process at `base` serves `block` or a later one, on a chain that goes on.
async fn until_served(base: &str, block: u64) {
    let mut progress = Progress::new(format!("{base} on its way to block {block}"));
    loop {
        match served(base).await {
            Ok(synced) => {
                let at = synced.map(|(b, _)| b);
                if at >= Some(block) {
                    return;
                }
                progress.note(at);
            }
            Err(why) => progress.failed(why),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Waits until the process at `base` serves `block` with `hash`, on a chain that stopped there.
async fn wait_for_block(base: &str, (block, hash): (u64, &str)) {
    let mut progress = Progress::new(format!("{base} on its way to block {block} {hash}"));
    loop {
        match served(base).await {
            Ok(synced) => {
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
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The full hash of every block the recorded stream left standing.
fn full_hashes(recorder: &Recorder) -> BTreeMap<u64, String> {
    (recorder.standing().into_iter())
        .map(|(number, message)| (number, message["fullHash"].as_str().unwrap().to_owned()))
        .collect()
}

/// Waits until `recorder` has heard block `block`, a moment after its process served it.
async fn until_recorded(recorder: &Recorder, block: u64) {
    let mut progress = Progress::new(format!("the stream on its way to block {block}"));
    loop {
        let heard = full_hashes(recorder).keys().next_back().copied();
        if heard >= Some(block) {
            return;
        }
        progress.note(heard);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Mines a block every `BLOCK` until `stop`: the generator's opening, then its draws, a block that creates a clone
/// followed by one that calls it; no reorg. The blocks it mined.
async fn mine(anvil: &Anvil, generator: &mut Generator, stop: &CancellationToken) -> u64 {
    anvil.automine(false).await;
    let mut opening = generator.opening().into_iter();
    let mut tick = tokio::time::interval(BLOCK);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let (mut mined, mut creation) = (0, None);
    while !stop.is_cancelled() {
        tick.tick().await;
        let number = anvil.head().await + 1;
        let drawn = match (opening.next(), creation.take()) {
            (Some(drawn), _) => drawn,
            (None, Some(created)) => generator.calls_to_new_clones(created),
            (None, None) => generator.block(anvil, number).await,
        };
        let mut hashes = Vec::new();
        for one in &drawn {
            let hash: String = anvil
                .call("eth_sendTransaction", json!([one.tx.json()]))
                .await;
            hashes.push(hash);
        }
        anvil.mine(1).await;
        let mut outcomes = Vec::new();
        for (one, hash) in drawn.iter().zip(&hashes) {
            let receipt: Value = anvil.call("eth_getTransactionReceipt", json!([hash])).await;
            assert_eq!(
                receipt["blockNumber"],
                json!(format!("{number:#x}")),
                "{hash}'s block"
            );
            outcomes.push((one.effect.clone(), receipt["status"] == "0x1"));
        }
        generator.mined(anvil, number, outcomes).await;
        if generator.created(number) {
            creation = Some(number);
        }
        mined += 1;
    }
    mined
}

/// The follower and the reference, each on its database and serving `start`, the reference stopped (SIGSTOP) until the
/// chain stops, the follower in the live mode; the follower's config, and the processes' recorders.
struct Runs {
    follower: Process,
    reference: Process,
    dbs: [TestDb; 2],
    config: Config,
    recorders: [Recorder; 2],
}

async fn start_runs(
    (fixture, anvil): (&Fixture, &Anvil),
    start: u64,
    dir: &std::path::Path,
) -> Option<Runs> {
    let dbs = [TestDb::new().await?, TestDb::new().await?];
    let options = Options {
        metrics: true,
        ws: Some(anvil.ws_url()),
        handover_wait_ms: Some(0),
        ..Options::default()
    };
    let urls = dbs.each_ref().map(database_url);
    let config = fast(service::config(fixture, (&anvil.url, &urls[0]), &options));
    let mut reference = fast(service::config(fixture, (&anvil.url, &urls[1]), &options));
    catch_up_only(&mut reference);
    let mut follower = Process::start(&config, &[], &dir.join("follower.log")).await;
    let reference = Process::start(&reference, &[], &dir.join("reference.log")).await;
    for process in [&follower, &reference] {
        wait_for_synced(&process.base, start).await;
    }
    let recorders = [&follower, &reference].map(|p| Recorder::start(&p.base, CHAIN));
    for recorder in &recorders {
        recorder.loaded().await;
    }
    reference.pause();
    until_live(&mut follower).await;
    Some(Runs {
        follower,
        reference,
        dbs,
        config,
        recorders,
    })
}

/// What the follower did before its stop: its blocks in the live mode and handovers (SYNC.md 9), and the full hashes
/// its stream published.
struct Before {
    paths: (BTreeMap<String, u64>, BTreeMap<String, u64>),
    hashes: BTreeMap<u64, String>,
}

/// The first process takes `LIVE_BLOCKS` blocks in the live mode from `start` and stops while the chain goes on; it is
/// started again on its database, catches up from its cursor and returns to the live mode, for `LIVE_BLOCKS` more;
/// then the mining stops. What the first did, the second, and the second's recorder.
async fn stop_and_restart(
    anvil: &Anvil,
    (mut first, recorder): (Process, Recorder),
    (config, dir, start): (&Config, &std::path::Path, u64),
    stop: &CancellationToken,
) -> (Before, Process, Recorder) {
    until_head(anvil, start + LIVE_BLOCKS).await;
    let at = anvil.head().await;
    until_served(&first.base, at).await;
    until_recorded(&recorder, at).await;
    let text = metrics(&first).await;
    let paths = (live_blocks(&text), handovers(&text));
    assert!(first.terminate().await.success(), "the first process stops");
    let before = Before {
        paths,
        hashes: full_hashes(&recorder),
    };
    drop(recorder);
    let mut second = Process::start(config, &[], &dir.join("follower-again.log")).await;
    let recorder = Recorder::start(&second.base, CHAIN);
    recorder.loaded().await;
    until_live(&mut second).await;
    until_head(anvil, anvil.head().await + LIVE_BLOCKS).await;
    stop.cancel();
    (before, second, recorder)
}

/// The checks once the chain stopped at `end` and every process serves it: the follower's paths before its stop and
/// after its start, the reference's, and one full hash at every block the reference published from `start` on, but
/// those the second process published before its stream was heard. The blocks compared.
async fn check(
    (before, second, second_recorder): (&Before, &Process, &Recorder),
    (reference, reference_recorder): (&Process, &Recorder),
    start: u64,
) -> usize {
    // the live mode took blocks by the per-block fetch and never handed over, before the stop and after the start
    let text = metrics(second).await;
    let after = (live_blocks(&text), handovers(&text));
    let fetched = |paths: &(BTreeMap<String, u64>, _)| paths.0.keys().cloned().collect::<Vec<_>>();
    assert_eq!(
        (
            (fetched(&before.paths), &before.paths.1),
            (fetched(&after), &after.1)
        ),
        (
            (vec!["fetched".to_owned()], &BTreeMap::new()),
            (vec!["fetched".to_owned()], &BTreeMap::new())
        ),
        "the follower's blocks in the live mode, and its handovers, before its stop and after its start"
    );
    // the reference synced by catch-up rounds alone, handing over once, at its resume
    let text = metrics(reference).await;
    assert_eq!(
        (live_blocks(&text), handovers(&text)),
        (BTreeMap::new(), [("lag".to_owned(), 1)].into()),
        "the reference's blocks by catch-up rounds alone"
    );
    // the first process's blocks up to its stop, the second's from its first block heard
    let after_hashes = full_hashes(second_recorder);
    let (last_before, first_after) = (
        *before.hashes.keys().next_back().unwrap(),
        *after_hashes.keys().next().unwrap(),
    );
    let mut compared = 0;
    for (number, replayed) in full_hashes(reference_recorder).range(start + 1..) {
        if *number > last_before && *number < first_after {
            continue;
        }
        let ours = before.hashes.get(number).or(after_hashes.get(number));
        assert_eq!(
            ours,
            Some(replayed),
            "block {number}'s full hash by the live mode and by catch-up rounds"
        );
        compared += 1;
    }
    compared
}

async fn run() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start_on(&fixture, Some(CHAIN)).await else {
        return;
    };
    let dir = scratch("fast-chain");
    let (start, _) = head(&anvil).await;
    let Some(runs) = start_runs((&fixture, &anvil), start, &dir).await else {
        return;
    };
    let Runs {
        follower,
        mut reference,
        dbs,
        config,
        recorders: [first_recorder, reference_recorder],
    } = runs;
    let mut generator = Generator::new(SEED, &fixture, &anvil).await;
    let stop = CancellationToken::new();
    let (mined, (before, mut second, second_recorder)) = tokio::join!(
        mine(&anvil, &mut generator, &stop),
        stop_and_restart(
            &anvil,
            (follower, first_recorder),
            (&config, &dir, start),
            &stop
        )
    );
    let (end, hash) = head(&anvil).await;
    wait_for_block(&second.base, (end, &hash)).await;
    reference.resume();
    wait_for_block(&reference.base, (end, &hash)).await;
    for recorder in [&second_recorder, &reference_recorder] {
        until_recorded(recorder, end).await;
    }
    // SYNC 3.4: with `finality = 64`, `Fz` is the head less 64, which each confirms once the chain stopped
    for process in [&second, &reference] {
        wait_for_finalized(&process.base, end - 64).await;
    }
    let compared = check(
        (&before, &second, &second_recorder),
        (&reference, &reference_recorder),
        start,
    )
    .await;
    eprintln!("fast chain: {mined} blocks mined to {end}, {compared} of the reference's compared");
    for process in [&mut second, &mut reference] {
        assert!(process.terminate().await.success(), "a process stops");
    }
    drop(dbs);
}

/// Spec: CONFIG 3.5 (Robinhood Chain's column: a lag of 300 blocks, a queue of 512, the head poll at 250 ms, the
/// finalized block read every second; `finality = 64`); SYNC 10.1 (no handover for the lag or the queue once live; a
/// round at its head hands over to the live mode, after a restart too), 3.4 (`Fz` the known head less the depth: each
/// process confirms the stopped chain's head less 64), 9
/// (`olobook_live_mode`, `olobook_live_handovers_total`, `olobook_live_blocks_total`); VERIFICATION 8 (one full hash
/// at every block by the per-block fetch and by catch-up rounds)
#[tokio::test]
async fn a_fast_chain_stays_live_returns_to_it_after_a_restart_and_gives_one_state() {
    tokio::time::timeout(DEADLINE, run())
        .await
        .unwrap_or_else(|_| panic!("the fast chain's run did not end within {DEADLINE:?}"));
}
