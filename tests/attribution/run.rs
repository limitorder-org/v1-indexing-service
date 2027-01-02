//! One run of the harness (VERIFICATION.md 2), drawn from a seed or replayed from the corpus: the frozen chain loaded
//! into a fresh anvil, the run's transactions sent one a block in two parts (sender.rs), and the service's syncs of it
//! as processes of the binary.
//!
//! - The reference: synced over the first part, one block a batch with balances read and reconciled in each
//!   (`reconcile_in_backfill`), then live while the chain's time passes the daily export's and the second part is
//!   sent, each transaction once the process committed the block before it (sender.rs); its rows are checked against
//!   the truth (P1 to P4 and P7), and its export is the snapshot of P6.
//! - The import (P6): a process that imports that snapshot and syncs on to the chain's end.
//! - The splits (P5): the chain generated again from the plan on a second anvil, synced a few blocks a batch (the seed
//!   draws how many), and the first chain synced again in one range.
//!
//! Every failure is printed with the run, and the transaction when it has one (report.rs).

use alloy_primitives::Address;
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::book_logs::View;
use crate::chain::{self, Deployment};
use crate::invariance::{self, Outcome};
use crate::pairs;
use crate::precision::{self, Share};
use crate::properties::{self, Failure, FeeToken, Findings, SwapTruth};
use crate::report::{self, Tables};
use crate::rows;
use crate::sender::{Chain, EXPORT_AT_SECS, Plan, Sender};
use crate::support::anvil::{Anvil, Fixture};
use crate::support::metrics::series;
use crate::support::pg::TestDb;
use crate::support::service::{self, Options, Process};
use crate::truth::{Flip, RouterTake};

/// The chain's id, its API path (API.md 1.2).
const CHAIN: u64 = 31337;
/// The widest range the service reads (CONFIG.md `fetch.range_max`): the whole chain in one.
const WHOLE: u32 = 1_000_000;
/// How long the reference's export may take once the chain's time passed its time.
const EXPORT_WITHIN: Duration = Duration::from_secs(120);

/// What the reference served once synced to the end: its metrics, its swap rows, and its strategies' flips.
struct Served {
    metrics: String,
    swaps: Vec<rows::SwapRow>,
    hostings: invariance::FlipCounts,
}

/// The reference's export of P6: the manifest, and the blocks mined while it was awaited (a chain generated again
/// mines as many).
struct Export {
    manifest: Value,
    mined: u64,
}

/// The manifest the reference's daily export wrote for a block at or after `at`; a block is mined every second while
/// it is awaited, as scenario C does (a commit that finds the day due while an export still runs leaves it to the next),
/// or, for a corpus run that names them (`fixed`), the blocks its run mined at once, and none after, so that it
/// replays the same chain.
async fn exported(
    anvil: &Anvil,
    store: &Path,
    (book, at): (Address, u64),
    fixed: Option<u64>,
) -> Export {
    let path = store.join(format!("{CHAIN}/{book:#x}/stacks/s1/latest.json"));
    let mut mined = 0;
    if let Some(n) = fixed {
        anvil.mine(n).await;
        mined = n;
    }
    let start = std::time::Instant::now();
    for poll in 1_u64.. {
        if let Ok(text) = std::fs::read_to_string(&path) {
            let manifest: Value = serde_json::from_str(&text).unwrap();
            if manifest["blockTime"].as_u64().unwrap() >= at {
                return Export { manifest, mined };
            }
        }
        assert!(
            start.elapsed() <= EXPORT_WITHIN,
            "no manifest of a block at or after {at} within {EXPORT_WITHIN:?}"
        );
        if fixed.is_none() && poll % 20 == 0 {
            anvil.mine(1).await;
            mined += 1;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    unreachable!()
}

/// The options every process of a run shares: the fixture's lists of routers and factories in its configuration.
fn options(d: &Deployment) -> Options {
    Options {
        sources: Some(d.sources()),
        ..Options::default()
    }
}

/// A process of the binary over `anvil` with `options` on `db`, its log `name.log` under `dir`.
async fn start(
    fixture: &Fixture,
    (anvil, db): (&Anvil, &TestDb),
    dir: &Path,
    (options, name): (&Options, &str),
) -> Process {
    let config = service::config(fixture, (&anvil.url, &service::database_url(db)), options);
    let mut process = Process::start(&config, &[], &dir.join(format!("{name}.log"))).await;
    process.running(name);
    process
}

/// The reference and the chain it syncs: the first part sent, the reference started and synced, the chain's time moved
/// past the daily export's and the export awaited, the second part sent, the reference synced to the end and stopped.
async fn reference<'a>(
    fixture: &Fixture,
    (anvil, db): (&'a Anvil, &TestDb),
    dir: &Path,
    plan: &Plan,
) -> (Sender<'a>, Served, Export) {
    let d = Deployment::read(fixture, anvil).await;
    let book = d.book;
    let mut sender = Sender::new(anvil, d, plan).await;
    sender.send_until(plan.first_part(), None).await;
    let options = Options {
        reconcile_in_backfill: true,
        range: Some(1),
        metrics: true,
        export: Some((dir.to_owned(), format!("{:02}:00Z", EXPORT_AT_SECS / 3_600))),
        ..options(&sender.d)
    };
    pairs::record_bindings(&db.pool).await;
    let mut process = start(fixture, (anvil, db), dir, (&options, "reference")).await;
    service::wait_for_synced(&process.base, anvil.head().await).await;
    let (_, at) = sender.pass_export_time(final_lag(fixture) + 1).await;
    let export = exported(anvil, &dir.join("store"), (book, at), plan.mined()).await;
    sender.send_until(plan.count(), Some(&process.base)).await;
    service::wait_for_synced(&process.base, anvil.head().await).await;
    let metrics = reqwest::get(process.metrics.clone().unwrap())
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    let senders: Vec<Address> = ["O1", "O2", "O3", "W1", "W2", "T", "X"]
        .iter()
        .map(|a| sender.d.actor(a))
        .collect();
    let swaps = rows::swap_rows(&process.base, CHAIN, &senders).await;
    let hostings = invariance::hostings(&process.base, CHAIN, &sender.d).await;
    process.terminate().await;
    (
        sender,
        Served {
            metrics,
            swaps,
            hostings,
        },
        export,
    )
}

fn final_lag(fixture: &Fixture) -> u64 {
    fixture.params["anvil"]["finalLag"].as_u64().unwrap()
}

/// A run's findings, its precision by tag and what its report prints.
pub(crate) struct Ran {
    pub(crate) chain: Chain,
    pub(crate) findings: Findings,
    pub(crate) shares: BTreeMap<String, Share>,
    pub(crate) tables: Tables,
    pub(crate) d: Deployment,
    /// Its scratch directory: the processes' logs, `run.txt`, a failing run's `candidate.json`.
    pub(crate) dir: PathBuf,
    /// The blocks the reference mined while it awaited the daily export (a corpus file keeps them).
    pub(crate) mined: u64,
}

/// Runs `plan` and checks P1 to P7, the assumptions and the precision baseline of `test`; none when anvil or
/// PostgreSQL is missing and not required (CONTRIBUTING.md R28).
pub(crate) async fn run(test: &str, plan: Plan) {
    run_with(test, plan, |_| Vec::new()).await;
}

/// `run`, with `more` checks of what the run found (the corpus's scenarios: corpus.rs).
pub(crate) async fn run_with(test: &str, plan: Plan, more: impl Fn(&Ran) -> Vec<Failure>) {
    let Some(mut ran) = checked(test, &plan).await else {
        return;
    };
    precision::check(test, &ran.shares, &mut ran.findings.failures);
    let more = more(&ran);
    ran.findings.failures.extend(more);
    report::report(test, &plan, &ran);
}

/// `plan`'s run and its checks but the precision baseline (above): what it found.
pub(crate) async fn checked(test: &str, plan: &Plan) -> Option<Ran> {
    let fixture = chain::fixture();
    let anvil = chain::start(&fixture).await?;
    let db = TestDb::new().await?;
    let dir = service::scratch(&format!(
        "attribution-{}",
        test.replace(['/', ' ', '.'], "-")
    ));
    let pem = service::store_and_key(&dir, 7);
    let (sender, served, export) = reference(&fixture, (&anvil, &db), &dir, plan).await;
    report::record(&dir, &sender.chain);
    let (d, chain, fee) = (sender.d, sender.chain, sender.fee);
    let (mut findings, tables) = rows_checked(&db, (&chain, &served, &fee), &d).await;
    let shares = precision::shares(&chain, (&tables.rows, &tables.takes), &findings.counted);
    eprintln!("attribution {test}: unknown of rows and of router takes, by scenario {shares:?}");
    let replayed = invariance::outcome(&db, &fixture).await;
    drop(db);
    imported(
        &fixture,
        &anvil,
        (&dir, &pem),
        (&export, &replayed, &served, &chain, &d),
        &mut findings.failures,
    )
    .await;
    splits(
        &fixture,
        &anvil,
        &dir,
        (plan, &export),
        (&chain, &replayed),
        &mut findings.failures,
    )
    .await;
    Some(Ran {
        chain,
        findings,
        shares,
        tables,
        d,
        dir,
        mined: export.mined,
    })
}

/// The reference's rows: P1 to P4, P7 and P6's flips against the truth, and the counts the report prints.
async fn rows_checked(
    db: &TestDb,
    (chain, served, fee): (&Chain, &Served, &FeeToken),
    d: &Deployment,
) -> (Findings, Tables) {
    let rows = rows::broker_transfers(&db.pool).await;
    let mismatches = rows::mismatches(&db.pool).await;
    let takes = rows::router_takes(&db.pool, &d.every_router()).await;
    let mut findings = Findings::default();
    let view = View {
        truth: &chain.truth,
        logs: &chain.book_logs,
        d,
    };
    properties::p1(&rows, &view, &mut findings);
    properties::p2(&rows, &view, &mut findings);
    properties::p3_takes(&takes, (&chain.takes, &chain.truth), d, &mut findings);
    properties::p3_swaps(
        &served.swaps,
        &swap_truth(chain, &findings, d),
        d,
        &mut findings,
    );
    properties::p4(&mismatches, fee, d, &mut findings);
    let blocks: Vec<u64> = chain.sent.iter().map(|s| s.block).collect();
    let pairs = pairs::served(&db.pool).await;
    let paired = pairs::p7(
        &chain.pairs,
        &pairs,
        (&blocks, &chain.book_logs),
        &mut findings,
    );
    let before = |flip: &Flip| {
        let of = (d.strategies.iter()).find(|(strategy, _)| *strategy == flip.strategy);
        let of = (flip, of.unwrap().1.clone);
        pairs::Before::of(&chain.pairs, &pairs, &chain.book_logs, of)
    };
    let flips = rows::flips(&db.pool).await;
    invariance::p6_rows(&chain.flips, &flips, before, &mut findings);
    let outcomes = series(
        &served.metrics,
        "olobook_reconcile_total",
        &["account", "outcome"],
    );
    let tables = Tables {
        rows,
        takes,
        swaps: served.swaps.len(),
        paired,
        outcomes,
    };
    (findings, tables)
}

/// P6: a process that imports the reference's export and syncs on to the chain's end.
async fn imported(
    fixture: &Fixture,
    anvil: &Anvil,
    (dir, pem): (&Path, &str),
    (export, replayed, served, chain, d): (&Export, &Outcome, &Served, &Chain, &Deployment),
    out: &mut Vec<Failure>,
) {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let files = service::serve_files(dir.join("store")).await;
    let options = Options {
        import: Some((
            format!("{files}/{CHAIN}/{:#x}/stacks/s1/latest.json", d.book),
            pem.to_owned(),
        )),
        ..options(d)
    };
    let mut process = start(fixture, (anvil, &db), dir, (&options, "imported")).await;
    service::wait_for_synced(&process.base, anvil.head().await).await;
    let hostings = invariance::hostings(&process.base, CHAIN, d).await;
    process.terminate().await;
    let outcome = invariance::outcome(&db, fixture).await;
    let logged = invariance::counted(&chain.flips, d);
    eprintln!(
        "attribution: imported at block {} of {}; flips and round trips by strategy {logged:?}",
        export.manifest["block"], replayed.block
    );
    invariance::p6(
        (&hostings, &served.hostings, &logged),
        (outcome.full, replayed.full),
        out,
    );
}

/// P5: the chain generated again from the plan on a second anvil (the same transactions), synced a few blocks a batch;
/// and the first chain synced again in one range. Both are the reference's.
async fn splits(
    fixture: &Fixture,
    anvil: &Anvil,
    dir: &Path,
    (plan, export): (&Plan, &Export),
    (chain, replayed): (&Chain, &Outcome),
    out: &mut Vec<Failure>,
) {
    let Some(second) = chain::start(fixture).await else {
        return;
    };
    let d = Deployment::read(fixture, &second).await;
    let base = options(&d);
    let mut again = Sender::new(&second, d, plan).await;
    again.send_until(plan.first_part(), None).await;
    again.pass_export_time(final_lag(fixture) + 1).await;
    second.mine(export.mined).await;
    again.send_until(plan.count(), None).await;
    let ours: Vec<&str> = chain.sent.iter().map(|s| s.hash.as_str()).collect();
    let theirs: Vec<&str> = again.chain.sent.iter().map(|s| s.hash.as_str()).collect();
    if let Some(i) = (0..ours.len()).find(|i| ours.get(*i) != theirs.get(*i)) {
        out.push(Failure {
            property: "P5",
            tx: Some(i),
            why: format!(
                "the chain generated again sent {:?} for {}",
                theirs.get(i),
                ours[i]
            ),
        });
        return;
    }
    let few = fastrand::Rng::with_seed(plan.seed() ^ 0xba7c).u32(2..=8);
    for (anvil, range, what) in [
        (&second, few, "the chain generated again"),
        (anvil, WHOLE, "the chain"),
    ] {
        let Some(db) = TestDb::new().await else {
            return;
        };
        let options = Options {
            range: Some(range),
            ..base.clone()
        };
        let mut process = start(
            fixture,
            (anvil, &db),
            dir,
            (&options, &format!("range-{range}")),
        )
        .await;
        service::wait_for_synced(&process.base, anvil.head().await).await;
        process.terminate().await;
        let outcome = invariance::outcome(&db, fixture).await;
        invariance::p5(
            &outcome,
            replayed,
            &format!("{what} synced {range} blocks a batch"),
            out,
        );
    }
}

/// Each transaction's swap truth, by its hash ([`SwapTruth`]).
fn swap_truth<'a>(
    chain: &'a Chain,
    findings: &Findings,
    d: &Deployment,
) -> BTreeMap<String, SwapTruth<'a>> {
    (chain.sent.iter().enumerate())
        .map(|(i, s)| {
            let (trades, calls) = (chain.routers.iter())
                .filter(|(tx, _)| *tx == i)
                .map(|(_, call)| call)
                .partition(|call| call.trade.is_some());
            let without = |t: &&RouterTake| t.tx == i && t.router != d.event_router;
            let truth = SwapTruth {
                takes: chain.takes.iter().filter(without).collect(),
                calls,
                trades,
                account: chain.accounts.get(&i).map(|after| {
                    let before = chain.accounts.range(..i).next_back();
                    [
                        before.map_or_else(BTreeMap::new, |(_, held)| held.clone()),
                        after.clone(),
                    ]
                }),
                s5_payers: (findings.counted.iter())
                    .filter(|c| c.case == properties::S5 && c.block == s.block)
                    .filter_map(|c| c.payer)
                    .collect(),
            };
            (s.hash.clone(), truth)
        })
        .collect()
}
