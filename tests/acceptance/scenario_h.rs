//! Scenario H (ACCEPTANCE.md 7): a writer stopped by `SIGTERM` hands over to a follower that prepared while it went on
//! writing (SYNC.md 7.8). Writer `P1`, whose providers go through a JSON-RPC proxy the script can hold, and follower
//! `P2`, on scenario A's chain, each step sent once the writer serves the block before it; a thick client `K`; a
//! reference process on a database of its own, stopped while the chain is mined, which then syncs it by catch-up rounds
//! alone (ACCEPTANCE.md 1). H1: `P1` held with A8 mined, so that `P2` alone reads it: `P2` takes over with no catch-up
//! round, A8 its first commit, from the input it prepared, and `K`, moved to `P2` by the announcement's 1012, goes on
//! without a reload. H2: `P2` cannot prepare and `P1` stops when its wait runs out; H2b: `P1` alone. H3: `P2` behind
//! `P1`'s stream at the lock, caught up by its wait; H3b: its stream cut, so that 7.3 starts it. The runs H4 and H6 to
//! H9 are in `scenario_h_more.rs`, on this setup, H10 in `scenario_h_race.rs`, H11 in `scenario_h_chains.rs`, and H12,
//! on this setup, H13 and H14 in `scenario_h_leaving.rs`. `P1` and `P2` are two releases (`OLOBOOK_VERSION`), and each
//! one's `/v1/info` names its own (API.md 2.1).

use serde_json::Value;
use std::time::Duration;

use crate::reads::config as deployment_config;
use crate::scenario_a::{assert_equal, outcome};
use crate::support::anvil::{Anvil, Fixture};
use crate::support::client::{Client, Seen};
use crate::support::live_run::catch_up_only;
use crate::support::metrics::{live_blocks, series};
use crate::support::pg::TestDb;
use crate::support::rpc_proxy::RpcProxy;
use crate::support::service::{
    self, Options, Process, Stepwise, database_url, get, logged, scratch, seconds_between,
    seconds_of_day, wait_for_finalized, wait_for_role, wait_for_synced,
};
use crate::support::tcp_hold::TcpHold;

/// The releases `P1` and `P2` are, as their `OLOBOOK_VERSION` (ACCEPTANCE.md 7, H1; API.md 2.1).
pub(crate) const P1_RELEASE: (&str, &str) = ("OLOBOOK_VERSION", "0.4.1");
const P2_RELEASE: (&str, &str) = ("OLOBOOK_VERSION", "0.5.0");

/// The process at `base` reports `release`'s version and `role` in its `/v1/info` (API.md 2.1).
async fn assert_release(base: &str, release: (&str, &str), role: &str) {
    let (_, info) = get(&format!("{base}/v1/info")).await;
    let field = |name: &str| info["service"][name].as_str().map(str::to_owned);
    assert_eq!(
        (field("version"), field("role")),
        (Some(release.1.to_owned()), Some(role.to_owned())),
        "{base}"
    );
}

/// H12's `service.stop_delay_ms` of the two processes it stops.
pub(crate) const STOP_DELAY_MS: u32 = 10_000;

/// The variants of ACCEPTANCE.md 7.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Variant {
    H1,
    H2,
    H3,
    H3b,
    H4,
    H7,
    H8,
    H9,
    H12,
}

/// A run: the chain, the tested database and the reference's, the two processes, the proxies, the client.
pub(crate) struct Run {
    pub(crate) fixture: Fixture,
    pub(crate) anvil: Anvil,
    pub(crate) db: TestDb,
    pub(crate) reference_db: TestDb,
    pub(crate) reference: Process,
    pub(crate) p1: Process,
    pub(crate) p2: Process,
    pub(crate) rpc1: RpcProxy,
    pub(crate) rpc2: Option<RpcProxy>,
    pub(crate) hold: Option<TcpHold>,
    pub(crate) k: Client,
    pub(crate) p1_epoch: i64,
}

/// `P1`'s config: its providers through `rpc1`, its WebSocket anvil's own; in H3 and H9 its advertised endpoint a TCP
/// proxy in front of its API, so that `P2` follows it through the proxy.
async fn p1_config(
    (fixture, anvil, db): (&Fixture, &Anvil, &TestDb),
    rpc1: &RpcProxy,
    variant: Variant,
) -> (service::Config, Option<TcpHold>) {
    let options = Options {
        ws: Some(anvil.ws_url()),
        metrics: true,
        stop_delay_ms: if variant == Variant::H12 {
            STOP_DELAY_MS
        } else {
            0
        },
        handover_wait_ms: match variant {
            Variant::H3 | Variant::H3b | Variant::H4 | Variant::H7 | Variant::H9 | Variant::H12 => {
                Some(30_000)
            }
            // A8 is mined and published during the wait
            Variant::H2 | Variant::H8 => Some(10_000),
            Variant::H1 => None,
        },
        ..Options::default()
    };
    if !matches!(variant, Variant::H3 | Variant::H3b | Variant::H9) {
        return (
            service::config(fixture, (&rpc1.url, &database_url(db)), &options),
            None,
        );
    }
    // bound first: the process's ports are picked after it, so none is the proxy's
    let hold = TcpHold::start().await;
    let options = Options {
        advertise: Some(hold.url.clone()),
        ..options
    };
    (
        service::config(fixture, (&rpc1.url, &database_url(db)), &options),
        Some(hold),
    )
}

/// The processes started and serving the prologue's last block, the reference stopped, `K` following.
pub(crate) async fn setup(variant: Variant) -> Option<Run> {
    let fixture = Fixture::load();
    let anvil = Anvil::start(&fixture).await?;
    let (db, reference_db) = (TestDb::new().await?, TestDb::new().await?);
    let dir = scratch(&format!("scenario-{variant:?}"));
    let rpc1 = RpcProxy::start(&anvil.url).await;
    let (config, hold) = p1_config((&fixture, &anvil, &db), &rpc1, variant).await;
    let p1 = Process::start(&config, &[P1_RELEASE], &dir.join("p1.log")).await;
    if let Some(hold) = &hold {
        hold.forward_to(&p1.base);
    }
    let start = anvil.head().await;
    wait_for_synced(&p1.base, start).await;
    // H2 to H4, H7 to H9: P2's providers held, so that it prepares only once the script lets it
    let rpc2 = match variant {
        Variant::H1 | Variant::H12 => None,
        Variant::H2
        | Variant::H3
        | Variant::H3b
        | Variant::H4
        | Variant::H7
        | Variant::H8
        | Variant::H9 => Some(RpcProxy::start(&anvil.url).await),
    };
    if let Some(rpc2) = &rpc2 {
        rpc2.hold_all(true);
    }
    let p2_rpc = rpc2
        .as_ref()
        .map_or(anvil.url.clone(), |rpc2| rpc2.url.clone());
    let p2_options = Options {
        ws: Some(anvil.ws_url()),
        metrics: true,
        ..Options::default()
    };
    let p2_config = service::config(&fixture, (&p2_rpc, &database_url(&db)), &p2_options);
    let p2 = Process::start(&p2_config, &[P2_RELEASE], &dir.join("p2.log")).await;
    wait_for_role(&p2.base, "follower").await;
    wait_for_synced(&p2.base, start).await;
    let mut reference_config = service::config(
        &fixture,
        (&anvil.url, &database_url(&reference_db)),
        &Options::default(),
    );
    catch_up_only(&mut reference_config);
    let reference = Process::start(&reference_config, &[], &dir.join("reference.log")).await;
    wait_for_synced(&reference.base, start).await;
    reference.pause();
    let k = match variant {
        // H3: K on P2's stream from the start, as scenario D's
        Variant::H3 | Variant::H3b => Client::start(&p2.base, deployment_config(&fixture)),
        Variant::H1
        | Variant::H2
        | Variant::H4
        | Variant::H7
        | Variant::H8
        | Variant::H9
        | Variant::H12 => Client::moving(&p1.base, &p2.base, deployment_config(&fixture)),
    };
    k.until_at(start).await;
    let p1_epoch: i64 = sqlx::query_scalar("SELECT epoch FROM instance_writer")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    Some(Run {
        fixture,
        anvil,
        db,
        reference_db,
        reference,
        p1,
        p2,
        rpc1,
        rpc2,
        hold,
        k,
        p1_epoch,
    })
}

/// Scenario A's steps `labels`, each once the processes at `live` serve the block before it.
pub(crate) async fn send(run: &Run, live: &[&str], labels: std::ops::Range<usize>) {
    let chain = Stepwise::new(&run.anvil, live);
    for label in &run.fixture.params["scenarioA"].as_array().unwrap()[labels] {
        chain.send(run.fixture.step(label.as_str().unwrap())).await;
    }
    chain.caught_up().await;
}

/// The handover row of `P1`'s epoch: its successor, and whether `ready_at` and `taken_at` are set.
pub(crate) async fn row(run: &Run) -> Option<(Option<String>, bool, bool)> {
    sqlx::query_as(
        "SELECT successor, ready_at IS NOT NULL, taken_at IS NOT NULL FROM handovers WHERE epoch = $1",
    )
    .bind(run.p1_epoch)
    .fetch_optional(&run.db.pool)
    .await
    .unwrap()
}

/// Waits until the row holds `done`.
pub(crate) async fn until_row(
    run: &Run,
    what: &str,
    done: impl Fn(&(Option<String>, bool, bool)) -> bool,
) {
    for _ in 0..1_200 {
        if row(run).await.as_ref().is_some_and(&done) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("the handover row never showed {what}: {:?}", row(run).await);
}

/// How many times [`in_time`] makes a run that comes too late.
const RUNS: usize = 3;

/// A run of `what`, `made` from its setup on, and made again, at most [`RUNS`] times, when it came too late for one of
/// the service's own waits, which a loaded machine can make it (ACCEPTANCE.md 7): then `made` gives what was late. One
/// that is late every time fails.
pub(crate) async fn in_time<T>(
    what: &str,
    made: impl AsyncFn() -> Option<Result<T, String>>,
) -> Option<T> {
    let mut late = Vec::new();
    for run in 1..=RUNS {
        match made().await? {
            Ok(done) => return Some(done),
            Err(why) => {
                eprintln!("{what}, run {run}: {why}");
                late.push(why);
            }
        }
    }
    panic!("{what}: too late in {RUNS} runs: {late:?}");
}

/// A run of `variant`: [`setup`], `before`, `SIGTERM` to `P1`, then `P2`'s claim, which `P1` read within the 1 s of
/// SYNC.md 7.8 (the writer's step 3, its `claimed` step), so that it goes on writing while `P2` prepares; and what
/// `before` returned. A claim later than that, which a loaded machine can make (the follower's statements each taking a
/// second), stops `P1` at once as unclaimed, H2b's end and not this run's: the run is then made again ([`in_time`]).
pub(crate) async fn claimed<T>(
    variant: Variant,
    before: impl AsyncFn(&Run) -> T,
) -> Option<(Run, T)> {
    claimed_after(variant, async |run: &Run| {
        let before = before(run).await;
        run.p1.signal_term();
        Ok(before)
    })
    .await
}

/// [`claimed`] of a run whose `stopped` sends `P1` its `SIGTERM` itself, or gives what was late.
pub(crate) async fn claimed_after<T>(
    variant: Variant,
    stopped: impl AsyncFn(&Run) -> Result<T, String>,
) -> Option<(Run, T)> {
    in_time(&format!("{variant:?}"), async || {
        let run = setup(variant).await?;
        let stopped = match stopped(&run).await {
            Ok(stopped) => stopped,
            Err(late) => return Some(Err(late)),
        };
        let read = claim_read(&run.db, &run.p1, run.p1_epoch).await;
        Some(read.map(|()| (run, stopped)))
    })
    .await
}

/// [`claimed`]'s `before` of most runs: scenario A to A7, served by both processes.
pub(crate) async fn at_a7(run: &Run) {
    send(run, &[&run.p1.base, &run.p2.base], 0..7).await;
}

/// Waits until `writer`, of `epoch`, read a follower's claim of its handover, its `claimed` step, or stopped without
/// one: then when the claim was made after the announcement, by the database's clock, or that it was not by then.
pub(crate) async fn claim_read(db: &TestDb, writer: &Process, epoch: i64) -> Result<(), String> {
    // a process logs `claimed` as the successor of the handover before its own too
    let logged = |step: &str, of: &str| {
        (steps(writer, step).iter()).any(|fields| fields[of].as_i64() == Some(epoch))
    };
    for _ in 0..1_200 {
        if logged("claimed", "handover") {
            return Ok(());
        }
        if logged("stopping", "epoch") {
            let after: Option<f64> = sqlx::query_scalar(
                "SELECT EXTRACT(EPOCH FROM claimed_at - announced_at)::float8 FROM handovers WHERE epoch = $1",
            )
            .bind(epoch)
            .fetch_optional(&db.pool)
            .await
            .unwrap()
            .flatten();
            let made = after.map_or_else(
                || "not made by then".to_owned(),
                |after| format!("made {after} s after the announcement"),
            );
            return Err(format!(
                "the writer of epoch {epoch} read no claim within 1 s, the claim {made}"
            ));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("{} neither read a claim nor stopped", writer.base);
}

/// Waits until a writer of a newer epoch than `P1`'s registered: `P2` holds the lock.
pub(crate) async fn until_taken_over(run: &Run) {
    until_epoch_above(&run.db, run.p1_epoch).await;
}

/// Waits until a writer of a newer epoch than `epoch` registered on `db`.
pub(crate) async fn until_epoch_above(db: &TestDb, epoch: i64) {
    for _ in 0..12_000 {
        let current: i64 = sqlx::query_scalar("SELECT epoch FROM instance_writer")
            .fetch_one(&db.pool)
            .await
            .unwrap();
        if current > epoch {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("no writer took over from epoch {epoch}");
}

/// The steps of a process's handover log (SYNC.md 9, "A handover's logs"), each line's fields.
pub(crate) fn steps(process: &Process, step: &str) -> Vec<Value> {
    logged(&process.log(), "handover")
        .into_iter()
        .filter_map(|line| line.get("fields").cloned())
        .filter(|fields| fields["step"] == step)
        .collect()
}

/// When a process logged `step`, each time in seconds since its day began, on the process's clock.
pub(crate) fn step_times(process: &Process, step: &str) -> Vec<f64> {
    logged(&process.log(), "handover")
        .into_iter()
        .filter(|line| line["fields"]["step"] == step)
        .filter_map(|line| line["timestamp"].as_str().map(seconds_of_day))
        .collect()
}

/// Waits until a process has logged `step` (its steps are logged after the effects a test waits for), then its lines.
pub(crate) async fn until_step(process: &Process, step: &str) -> Vec<Value> {
    for _ in 0..1_200 {
        let lines = steps(process, step);
        if !lines.is_empty() {
            return lines;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("{} never logged the step {step}", process.base);
}

/// A process's metrics text.
pub(crate) async fn metrics(process: &Process) -> String {
    let url = process.metrics.as_ref().unwrap();
    reqwest::get(url).await.unwrap().text().await.unwrap()
}

/// `P2`'s takeover path, counted (SYNC.md 9, `olobook_takeovers_total`) before its `started` step is logged.
pub(crate) async fn takeover_path(run: &Run) -> std::collections::BTreeMap<String, u64> {
    until_step(&run.p2, "started").await;
    series(
        &metrics(&run.p2).await,
        "olobook_takeovers_total",
        &["path"],
    )
}

/// A writer with no planned handover before it exports each outcome at 0 (SYNC.md 9,
/// `olobook_planned_handovers_total`).
async fn counts_no_planned_handover(process: &Process) {
    let text = metrics(process).await;
    for outcome in ["ready", "not_ready", "unclaimed"] {
        let zero = format!("olobook_planned_handovers_total{{outcome=\"{outcome}\"}} 0");
        assert!(text.contains(&zero), "{zero} in:\n{text}");
    }
}

/// `P2`'s count of the planned handovers before it (SYNC.md 9, `olobook_planned_handovers_total`), every outcome with
/// its value, 0 included, once it has set all three after its registration, at most 10 s later.
pub(crate) async fn planned_handovers(run: &Run) -> std::collections::BTreeMap<String, u64> {
    for _ in 0..100 {
        let text = metrics(&run.p2).await;
        let counts: std::collections::BTreeMap<String, u64> = ["ready", "not_ready", "unclaimed"]
            .into_iter()
            .filter_map(|outcome| {
                let series = format!("olobook_planned_handovers_total{{outcome=\"{outcome}\"}} ");
                let value = text.lines().find_map(|line| line.strip_prefix(&series))?;
                Some((outcome.to_owned(), value.trim().parse().unwrap()))
            })
            .collect();
        if counts.len() == 3 {
            return counts;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("P2 never counted the planned handovers");
}

/// The blocks `K` applied, in order, and the codes its stream closed with.
pub(crate) fn applied(k: &Client) -> (Vec<u64>, Vec<u16>, usize) {
    let seen = k.seen();
    let blocks = seen
        .iter()
        .filter_map(|s| match s {
            Seen::Block { number, .. } => Some(*number),
            Seen::Loaded { .. }
            | Seen::Rollback { .. }
            | Seen::Mismatch { .. }
            | Seen::Closed(_) => None,
        })
        .collect();
    let closes = seen
        .iter()
        .filter_map(|s| match s {
            Seen::Closed(code) => Some(*code),
            Seen::Loaded { .. }
            | Seen::Block { .. }
            | Seen::Rollback { .. }
            | Seen::Mismatch { .. } => None,
        })
        .collect();
    let loads = seen
        .iter()
        .filter(|s| matches!(s, Seen::Loaded { .. }))
        .count();
    (blocks, closes, loads)
}

/// The end: `P2` stopped, the reference resumed and synced to the head, then stopped; the two databases hold the same
/// state and tables (ACCEPTANCE.md 1).
pub(crate) async fn end_as_the_reference(mut run: Run, what: &str) {
    let head = run.anvil.head().await;
    run.reference.resume();
    wait_for_synced(&run.reference.base, head).await;
    // both confirm the chain's finalized block: the live mode moves fc on its timer (SYNC.md 3.4)
    let finalized = run.anvil.finalized().await;
    for base in [&run.p2.base, &run.reference.base] {
        wait_for_finalized(base, finalized).await;
    }
    assert!(run.p2.terminate().await.success());
    assert!(run.reference.terminate().await.success());
    assert_equal(
        &outcome(&run.db, &run.fixture).await,
        &outcome(&run.reference_db, &run.fixture).await,
        what,
    );
}

/// `P1` read the readiness once, published `a7` last and stopped within 1 s of reading the ready, the time it waits
/// for a publish (ACCEPTANCE.md 7, H1).
fn stopped_at_a_boundary(p1: &Process, a7: u64) {
    assert_eq!(steps(p1, "ready").len(), 1, "P1 read the readiness");
    let stopped: Vec<Option<u64>> = (steps(p1, "stopped").iter())
        .map(|fields| fields["block"].as_u64())
        .collect();
    assert_eq!(stopped, vec![Some(a7)], "P1's last published block");
    // held, P1 publishes nothing more: it waits the whole 1 s for a publish, then stops; 2 s leaves room for a loaded
    // runner
    let waited = seconds_between(step_times(p1, "ready")[0], step_times(p1, "stopping")[0]);
    assert!(
        (0.9..2.0).contains(&waited),
        "P1 stopped {waited} s after it read the ready"
    );
}

/// Spec: ACCEPTANCE 7 (H1: `P2` claims, is ready once its first fetch, A8's, answered, holding A8's input, and takes
/// over in the live mode with no catch-up round, A8 its first commit alone from that input: the published gap one
/// block; `P1` publishes A7 last, stops within 1 s of reading the ready and exits 0; `K` gets one close, 1012 at the
/// announcement, resumes at `P2` with no 4410 and no snapshot load, and applies A8 to A12 once each; at the end the
/// reference's state and tables),
/// SYNC 7.8, 7.2, 7.3, 7.6, 9 (`olobook_takeovers_total`, `olobook_live_blocks_total{reason="prepared"}`,
/// `olobook_planned_handovers_total` at 0 in the first writer and `ready` counted by the next, the handover's logs),
/// 10.1; SCHEMA 2.6; API 2.1 (each process's version, its own release's)
#[tokio::test]
async fn h1_a_planned_handover_takes_over_in_the_live_mode() {
    let Some((mut run, (a7, a8_block))) = claimed(Variant::H1, async |run: &Run| {
        at_a7(run).await;
        let a7 = run.anvil.head().await;
        run.k.until_at(a7).await;
        // P1 reads no new block from now on: A8 lands in the handover's window, read by P2 alone
        run.rpc1.hold_all(true);
        let a8 = run.fixture.params["scenarioA"][7].as_str().unwrap();
        run.anvil.send(run.fixture.step(a8)).await;
        let a8_block = run.anvil.head().await;
        counts_no_planned_handover(&run.p1).await;
        assert_release(&run.p1.base, P1_RELEASE, "writer").await;
        assert_release(&run.p2.base, P2_RELEASE, "follower").await;
        (a7, a8_block)
    })
    .await
    else {
        return;
    };
    let status = run
        .p1
        .exited(Duration::from_secs(60))
        .await
        .expect("P1 stops");
    assert!(status.success(), "P1 exits 0: {status}");
    wait_for_role(&run.p2.base, "writer").await;
    assert_release(&run.p2.base, P2_RELEASE, "writer").await;
    wait_for_synced(&run.p2.base, a8_block).await;
    // taken_at is set beside the takeover's next steps (SYNC.md 7.2 step 2)
    until_row(&run, "taken", |(_, _, taken)| *taken).await;
    let row = row(&run).await;
    assert_eq!(
        row,
        Some((Some(run.p2.base.clone()), true, true)),
        "claimed, ready, taken"
    );
    stopped_at_a_boundary(&run.p1, a7);
    assert_eq!(
        takeover_path(&run).await,
        [("live".to_owned(), 1)].into(),
        "no catch-up round"
    );
    assert_eq!(
        planned_handovers(&run).await,
        [("not_ready", 0), ("ready", 1), ("unclaimed", 0)]
            .map(|(outcome, n)| (outcome.to_owned(), n))
            .into(),
        "P1's handover, counted by P2"
    );
    let published = until_step(&run.p2, "published").await;
    assert_eq!(published.len(), 1, "{published:?}");
    assert_eq!(
        published[0]["block"], a8_block,
        "P2's first commit is A8: the gap is one block"
    );
    let started = until_step(&run.p2, "started").await;
    assert_eq!(
        (started[0]["path"].as_str(), started[0]["inputs"].as_u64()),
        (Some("live"), Some(1))
    );
    let p2_base = run.p2.base.clone();
    send(&run, &[&p2_base], 8..12).await;
    let head = run.anvil.head().await;
    run.k.until_at(head).await;
    assert_eq!(
        live_blocks(&metrics(&run.p2).await).get("prepared"),
        Some(&1),
        "A8 from the input P2 prepared"
    );
    let (blocks, closes, loads) = applied(&run.k);
    let after: Vec<u64> = blocks.iter().copied().filter(|b| *b > a7).collect();
    assert_eq!(
        after,
        (a7 + 1..=head).collect::<Vec<_>>(),
        "each block after A7 once, in order"
    );
    assert_eq!(
        (closes, loads),
        (vec![1012], 1),
        "one close at the announcement, no reload"
    );
    end_as_the_reference(run, "H1").await;
}

/// Spec: ACCEPTANCE 7 (H2: `P2` cannot prepare; `P1` goes on writing, publishes A8 during the wait, and stops when
/// the wait runs out, the row claimed and not ready, `not_ready` logged; `P2`, queued, takes over by SYNC 7.3:
/// `path="catch_up"`; `K` resumes at `P2` with no reload; at the end the reference's state and tables), SYNC 7.8 (the
/// writer's steps 2 to 4; what it covers: a successor not ready in time), 9 (`olobook_planned_handovers_total`:
/// `not_ready` counted by the next writer)
#[tokio::test]
async fn h2_a_successor_not_ready_in_time_takes_over_by_catch_up() {
    let Some((run, ())) = claimed(Variant::H2, at_a7).await else {
        return;
    };
    let p1_base = run.p1.base.clone();
    // the writer goes on writing while it waits
    send(&run, &[&p1_base], 7..8).await;
    let a8_block = run.anvil.head().await;
    let mut run = run;
    let status = run
        .p1
        .exited(Duration::from_secs(60))
        .await
        .expect("P1 stops");
    assert!(status.success(), "{status}");
    assert_eq!(steps(&run.p1, "not_ready").len(), 1);
    // P2's providers let through once it holds the lock: its preparation is over, and never ready
    until_taken_over(&run).await;
    if let Some(rpc2) = &run.rpc2 {
        rpc2.hold_all(false);
    }
    wait_for_role(&run.p2.base, "writer").await;
    wait_for_synced(&run.p2.base, a8_block).await;
    assert_eq!(
        row(&run).await.map(|(s, ready, _)| (s.is_some(), ready)),
        Some((true, false))
    );
    assert_eq!(
        takeover_path(&run).await,
        [("catch_up".to_owned(), 1)].into()
    );
    assert_eq!(
        planned_handovers(&run).await,
        [("not_ready", 1), ("ready", 0), ("unclaimed", 0)]
            .map(|(outcome, n)| (outcome.to_owned(), n))
            .into(),
        "P1's handover, counted by P2"
    );
    let p2_base = run.p2.base.clone();
    send(&run, &[&p2_base], 8..12).await;
    let head = run.anvil.head().await;
    run.k.until_at(head).await;
    let (_, closes, loads) = applied(&run.k);
    assert_eq!(
        (closes, loads),
        (vec![1012], 1),
        "one close at the announcement, no reload"
    );
    end_as_the_reference(run, "H2").await;
}

/// Spec: ACCEPTANCE 7 (H2b: a writer with no follower stops 1 s after its announcement and exits 0, the row
/// unclaimed, `unclaimed` logged), SYNC 7.8 (the writer's step 3), 7.6
#[tokio::test]
async fn h2b_a_writer_alone_stops_once_no_follower_claimed() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let Some(db) = TestDb::new().await else {
        return;
    };
    let dir = scratch("scenario-H2b");
    let config = service::config(
        &fixture,
        (&anvil.url, &database_url(&db)),
        &Options::default(),
    );
    let mut p1 = Process::start(&config, &[], &dir.join("p1.log")).await;
    wait_for_synced(&p1.base, anvil.head().await).await;
    let status = p1.terminate().await;
    assert!(status.success(), "{status}");
    assert_eq!(steps(&p1, "unclaimed").len(), 1);
    let unclaimed: Vec<Option<String>> = sqlx::query_scalar("SELECT successor FROM handovers")
        .fetch_all(&db.pool)
        .await
        .unwrap();
    assert_eq!(unclaimed, vec![None], "announced, never claimed");
}

/// H3 and H3b: `P2` claims while its providers are held and resumes the stream that `P1`'s announcement closed; `P1`
/// publishes A8, which the TCP proxy holds from `P2`; `P2` prepares, fetching A8 itself, and is ready; once `P2` holds
/// the lock, the proxy lets A8 and `P1`'s close through, or cuts the stream.
async fn behind(variant: Variant) -> Option<(Run, u64)> {
    let (run, answered) = claimed(variant, async |run: &Run| {
        at_a7(run).await;
        run.hold.as_ref().unwrap().answered()
    })
    .await?;
    let p1_base = run.p1.base.clone();
    let hold = run.hold.as_ref().unwrap();
    // P2 claims and resumes its stream side by side: held before its handshake's answer, the stream would stay down,
    // and P2 not ready (SYNC.md 7.8, the successor's step 2)
    hold.until_answered_after(answered).await;
    hold.hold();
    send(&run, &[&p1_base], 7..8).await;
    let a8_block = run.anvil.head().await;
    run.rpc2.as_ref().unwrap().hold_all(false);
    until_taken_over(&run).await;
    match variant {
        Variant::H3 => hold.release(),
        Variant::H3b
        | Variant::H1
        | Variant::H2
        | Variant::H4
        | Variant::H7
        | Variant::H8
        | Variant::H9
        | Variant::H12 => hold.cut(),
    }
    // looked at only once the proxy let go, which P2 waits for at most 1 s
    assert_eq!(
        row(&run).await.map(|(_, ready, _)| ready),
        Some(true),
        "P2 was ready before P1 stopped"
    );
    let mut run = run;
    assert!(
        run.p1
            .exited(Duration::from_secs(60))
            .await
            .expect("P1 stops")
            .success()
    );
    wait_for_role(&run.p2.base, "writer").await;
    wait_for_synced(&run.p2.base, a8_block).await;
    Some((run, a8_block))
}

/// Spec: ACCEPTANCE 7 (H3: `P2`, behind `P1`'s stream at the lock, waits for A8, keeps its state at A8 and starts in
/// the live mode, its events window and `K`'s stream going on, `K` seeing no close; `P2` never publishes A8; at the
/// end the reference's state and tables), SYNC 7.8 (the successor's step 4: following on until the state is at the
/// cursor, at most 1 s), 7.3
#[tokio::test]
async fn h3_a_successor_behind_the_writers_stream_catches_up_and_takes_over() {
    let Some((run, a8_block)) = behind(Variant::H3).await else {
        return;
    };
    assert_eq!(until_step(&run.p2, "caught_up").await[0]["caught_up"], true);
    until_step(&run.p2, "started").await;
    assert_eq!(takeover_path(&run).await, [("live".to_owned(), 1)].into());
    let p2_base = run.p2.base.clone();
    send(&run, &[&p2_base], 8..12).await;
    let head = run.anvil.head().await;
    run.k.until_at(head).await;
    assert!(
        until_step(&run.p2, "published").await[0]["block"].as_u64() > Some(a8_block),
        "P2 never publishes A8"
    );
    let (blocks, closes, loads) = applied(&run.k);
    assert_eq!(
        blocks.iter().filter(|b| **b == a8_block).count(),
        1,
        "A8 once, as P1 published it"
    );
    assert_eq!((closes, loads), (Vec::new(), 1), "K sees no close");
    end_as_the_reference(run, "H3").await;
}

/// Spec: ACCEPTANCE 7 (H3b: `P2`'s stream cut with A8 undelivered: after 1 s its state is not at the cursor A8, so it
/// empties its events window and closes every stream with 4410, `K` loading a snapshot at A8 or later;
/// `path="catch_up"`; `P2` never publishes A8; at the end the reference's state and tables), SYNC 7.8, 7.3 ("The
/// events window at a takeover")
#[tokio::test]
async fn h3b_a_successor_whose_stream_is_cut_takes_over_by_7_3() {
    let Some((run, a8_block)) = behind(Variant::H3b).await else {
        return;
    };
    assert_eq!(
        until_step(&run.p2, "caught_up").await[0]["caught_up"],
        false
    );
    until_step(&run.p2, "started").await;
    assert_eq!(
        takeover_path(&run).await,
        [("catch_up".to_owned(), 1)].into()
    );
    let p2_base = run.p2.base.clone();
    send(&run, &[&p2_base], 8..12).await;
    let head = run.anvil.head().await;
    run.k.until_at(head).await;
    let seen = run.k.seen();
    assert!(seen.contains(&Seen::Closed(4410)), "{seen:?}");
    let reloaded = seen.iter().rev().find_map(|s| match s {
        Seen::Loaded { block, .. } => Some(*block),
        Seen::Block { .. } | Seen::Rollback { .. } | Seen::Mismatch { .. } | Seen::Closed(_) => {
            None
        }
    });
    assert!(
        reloaded >= Some(a8_block),
        "a snapshot at A8 or later: {seen:?}"
    );
    end_as_the_reference(run, "H3b").await;
}
