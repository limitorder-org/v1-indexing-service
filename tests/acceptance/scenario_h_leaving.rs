//! Scenario H's runs H12 to H14 (ACCEPTANCE.md 7): processes that are leaving, asked to stop and going on as before
//! for `service.stop_delay_ms` (SYNC.md 7.6). H12, on `scenario_h.rs`'s setup: a rolling deploy that stops the old
//! writer and, 1 s later, an old follower. Both answer every request until their delay has passed, the writer goes on
//! publishing, and it hands over once, to the new follower, which takes over in the live mode. H13: a leaving follower
//! alone with a writer that stops: it claims nothing, takes the lock no one holds all the same, and a second signal
//! during its delay stops it at once. H14: a successor asked to stop once it has claimed: it goes on, takes over in the
//! live mode and writes during its delay, then hands over in its turn.

use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::task::JoinHandle;

use crate::scenario_h::{
    P1_RELEASE, Run, STOP_DELAY_MS, Variant, applied, at_a7, claim_read, claimed_after,
    end_as_the_reference, in_time, row, send, step_times, steps, takeover_path, until_epoch_above,
    until_step,
};
use crate::scenario_h_more::until_live;
use crate::support::anvil::{Anvil, Fixture};
use crate::support::pg::TestDb;
use crate::support::rpc_proxy::RpcProxy;
use crate::support::service::{
    self, Options, Process, database_url, get, logged, scratch, seconds_between, seconds_of_day,
    wait_for_role, wait_for_synced,
};

/// How long after `P1`'s signal `P3`'s comes: well within the delay of both.
const BETWEEN_SIGNALS: Duration = Duration::from_secs(1);

/// The times a process logged `message`, each in seconds since its day began, on its clock.
fn times(process: &Process, message: &str) -> Vec<f64> {
    logged(&process.log(), message)
        .into_iter()
        .filter_map(|line| line["timestamp"].as_str().map(seconds_of_day))
        .collect()
}

/// The seconds since the day began in UTC: the clock the processes' logs are written by.
fn now() -> f64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    since.as_secs_f64().rem_euclid(86_400.0)
}

/// Requests sent to a process one after another, each on a connection of its own: when each was answered, what it asked
/// and its status, 0 for none. Stopped on `Drop`.
struct Requests {
    answered: Arc<Mutex<Vec<(f64, String, u16)>>>,
    task: JoinHandle<()>,
}

impl Requests {
    /// `/v1/live`, then the chain's takes, over and over, from now on.
    fn start(base: &str) -> Requests {
        let answered = Arc::new(Mutex::new(Vec::new()));
        let (base, kept) = (base.to_owned(), Arc::clone(&answered));
        let task = tokio::spawn(async move {
            loop {
                for path in ["/v1/live", "/v1/31337/takes?limit=1"] {
                    let (status, _) = get(&format!("{base}{path}")).await;
                    kept.lock().unwrap().push((now(), path.to_owned(), status));
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            }
        });
        Requests { answered, task }
    }

    /// Every request answered while `process` was leaving, from its `leaving` line to its `shutting down`, was answered
    /// 200, and there were enough of them to tell.
    fn all_answered(&self, process: &Process) {
        let (leaving, stopping) = left(process);
        let answered = self.answered.lock().unwrap();
        let during: Vec<_> = answered
            .iter()
            .filter(|(at, _, _)| seconds_between(leaving, *at) < seconds_between(leaving, stopping))
            .collect();
        assert!(during.len() >= 20, "{} requests", during.len());
        let refused: Vec<_> = during.iter().filter(|(_, _, s)| *s != 200).collect();
        assert!(refused.is_empty(), "{}: {refused:?}", process.base);
    }
}

impl Drop for Requests {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// When a process logged `leaving` and `shutting down`, once each.
fn left(process: &Process) -> (f64, f64) {
    let (leaving, stopping) = (times(process, "leaving"), times(process, "shutting down"));
    assert_eq!((leaving.len(), stopping.len()), (1, 1), "{}", process.log());
    (leaving[0], stopping[0])
}

/// A process went on for its `stop_delay_ms` after its signal, 5 s more leaving room for a loaded runner, and announced
/// no handover before its delay had passed.
fn went_on_for_its_delay(process: &Process, stop_delay_ms: u32) {
    let (leaving, stopping) = left(process);
    let (went_on, delay) = (
        seconds_between(leaving, stopping),
        f64::from(stop_delay_ms) / 1_000.0,
    );
    let expected = delay - 0.01..delay + 5.0;
    assert!(
        expected.contains(&went_on),
        "{} went on for {went_on} s",
        process.base
    );
    for announced in step_times(process, "announced") {
        let after = seconds_between(leaving, announced);
        assert!(after >= went_on, "announced {after} s after its signal");
    }
}

/// Waits until a process's delay has passed: its `shutting down`.
async fn until_stopping(process: &Process) {
    for _ in 0..1_200 {
        if !times(process, "shutting down").is_empty() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("{} never stopped: {}", process.base, process.log());
}

/// H12's old processes stopped: `P3`, and the requests sent to `P1` and to it meanwhile.
struct Stopped {
    a7: u64,
    p3: Process,
    requests: [Requests; 2],
}

/// H12 to `P1`'s announcement: A7 served, `P3` started as a second follower, `SIGTERM` to `P1` and 1 s later to `P3`,
/// then A8 and A9, which `P1` publishes and both followers follow while it has announced nothing. A loaded machine can
/// make them come too late for that, `P1`'s delay passed before every process served A9: the run is then made again
/// (ACCEPTANCE.md 7), `P1` held all the same to what a leaving process does until its delay has passed.
async fn stopped_one_after_the_other(run: &Run) -> Result<Stopped, String> {
    at_a7(run).await;
    let a7 = run.anvil.head().await;
    let options = Options {
        ws: Some(run.anvil.ws_url()),
        stop_delay_ms: STOP_DELAY_MS,
        handover_wait_ms: Some(30_000),
        ..Options::default()
    };
    let urls = (run.anvil.url.as_str(), &*database_url(&run.db));
    let config = service::config(&run.fixture, urls, &options);
    let log = scratch("scenario-H12-old-follower").join("p3.log");
    let p3 = Process::start(&config, &[P1_RELEASE], &log).await;
    wait_for_synced(&p3.base, a7).await;
    let requests = [Requests::start(&run.p1.base), Requests::start(&p3.base)];

    run.p1.signal_term();
    tokio::time::sleep(BETWEEN_SIGNALS).await;
    p3.signal_term();
    let served = [&*run.p1.base, &run.p2.base, &p3.base];
    tokio::select! {
        () = send(run, &served, 7..9) => {}
        () = until_stopping(&run.p1) => {}
    }
    let (_, info) = get(&format!("{}/v1/info", run.p1.base)).await;
    let announced = row(run).await;
    if !times(&run.p1, "shutting down").is_empty() {
        went_on_for_its_delay(&run.p1, STOP_DELAY_MS);
        requests[0].all_answered(&run.p1);
        return Err("P1's delay passed before every process served A9".to_owned());
    }
    assert_eq!(info["service"]["role"], "writer", "{info}");
    assert_eq!(announced, None, "nothing announced while leaving");
    Ok(Stopped { a7, p3, requests })
}

/// Every planned handover's row, by epoch: its successor, and whether it was ready and taken.
async fn handovers(db: &TestDb) -> Vec<(i64, Option<String>, bool, bool)> {
    sqlx::query_as(
        "SELECT epoch, successor, ready_at IS NOT NULL, taken_at IS NOT NULL FROM handovers ORDER BY epoch",
    )
    .fetch_all(&db.pool)
    .await
    .unwrap()
}

/// The instance's epoch: which writer of it writes.
async fn epoch(db: &TestDb) -> i64 {
    sqlx::query_scalar("SELECT epoch FROM instance_writer")
        .fetch_one(&db.pool)
        .await
        .unwrap()
}

/// Spec: ACCEPTANCE 7 (H12: `SIGTERM` to the writer and, 1 s later, to an old follower: while leaving, `P1` publishes
/// A8 and A9 and announces nothing, both answer every request 200; `P2`, the new follower, alone claims `P1`'s handover
/// and takes over in the live mode, the only handover; A8 to A12 reach `K` once each, in order, with one close, 1012,
/// and no reload; at the end the reference's state and tables), SYNC 7.6 ("Leaving"), 7.8 (what it covers: several
/// processes asked to stop one after another), 9 ("A stop's logs"), CONFIG 3.1 (`stop_delay_ms`)
#[tokio::test]
async fn h12_two_old_processes_stopped_one_after_the_other_hand_over_once_to_the_new() {
    let Some((mut run, mut stopped)) =
        claimed_after(Variant::H12, stopped_one_after_the_other).await
    else {
        return;
    };
    let status = run.p1.exited(Duration::from_secs(60)).await;
    assert!(status.expect("P1 stops").success());
    let status = stopped.p3.exited(Duration::from_secs(60)).await;
    assert!(status.expect("P3 stops").success());
    for (process, requests) in [&run.p1, &stopped.p3].into_iter().zip(&stopped.requests) {
        went_on_for_its_delay(process, STOP_DELAY_MS);
        requests.all_answered(process);
    }
    for step in ["claimed", "granted"] {
        assert_eq!(steps(&stopped.p3, step).len(), 0, "P3 never {step}");
    }
    wait_for_role(&run.p2.base, "writer").await;
    assert_eq!(
        takeover_path(&run).await,
        [("live".to_owned(), 1)].into(),
        "no catch-up round"
    );
    let p2_base = run.p2.base.clone();
    send(&run, &[&p2_base], 9..12).await;
    let successor = Some(p2_base);
    assert_eq!(
        (handovers(&run.db).await, epoch(&run.db).await),
        (
            vec![(run.p1_epoch, successor, true, true)],
            run.p1_epoch + 1
        ),
        "one handover, from P1 to P2"
    );
    let head = run.anvil.head().await;
    run.k.until_at(head).await;
    let (blocks, closes, loads) = applied(&run.k);
    let after: Vec<u64> = blocks
        .into_iter()
        .filter(|block| *block > stopped.a7)
        .collect();
    assert_eq!(
        after,
        (stopped.a7 + 1..=head).collect::<Vec<_>>(),
        "each block after A7 once, in order"
    );
    assert_eq!(
        (closes, loads),
        (vec![1012], 1),
        "one close at the announcement, no reload"
    );
    end_as_the_reference(run, "H12").await;
}

/// Spec: ACCEPTANCE 7 (H13: a leaving follower alone with a writer that stops claims nothing, `P1` stopping as
/// unclaimed; it takes the lock no one holds, starts by SYNC 7.3 and serves a block mined after; its second signal,
/// during its delay, stops it within 5 s with no handover announced), SYNC 7.6 ("Leaving"; a second signal during the
/// delay), 7.2, 7.8 (a follower claims never once it was asked to stop; what it covers: no claim), 9 ("A stop's logs")
#[tokio::test]
async fn h13_a_leaving_follower_claims_nothing_and_takes_a_lock_no_one_holds() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let Some(db) = TestDb::new().await else {
        return;
    };
    let dir = scratch("scenario-H13");
    let url = database_url(&db);
    let config = |stop_delay_ms: u32| {
        let options = Options {
            ws: Some(anvil.ws_url()),
            stop_delay_ms,
            ..Options::default()
        };
        service::config(&fixture, (&anvil.url, &url), &options)
    };
    let start = anvil.head().await;
    let mut p1 = Process::start(&config(3_000), &[], &dir.join("p1.log")).await;
    wait_for_synced(&p1.base, start).await;
    until_live(&db, 1).await;
    let p1_epoch = epoch(&db).await;
    let mut p2 = Process::start(&config(60_000), &[], &dir.join("p2.log")).await;
    wait_for_role(&p2.base, "follower").await;
    wait_for_synced(&p2.base, start).await;

    p2.signal_term();
    p1.signal_term();
    let status = p1.exited(Duration::from_secs(60)).await.expect("P1 stops");
    assert!(status.success(), "{status}");
    assert_eq!(steps(&p1, "unclaimed").len(), 1, "{}", p1.log());
    until_epoch_above(&db, p1_epoch).await;
    wait_for_role(&p2.base, "writer").await;
    assert_eq!(until_step(&p2, "started").await[0]["path"], "catch_up");
    anvil.mine(1).await;
    wait_for_synced(&p2.base, start + 1).await;

    assert_eq!(times(&p2, "leaving").len(), 1);
    assert_eq!(times(&p2, "shutting down").len(), 0, "P2 still leaving");
    p2.signal_term();
    // at once: well within the 5 s a loaded runner may take, far from the delay's 60 s
    let status = p2.exited(Duration::from_secs(5)).await;
    let status = status.expect("P2 stops at its second signal");
    assert!(status.success(), "{status}");
    assert_eq!(
        times(&p2, "shutting down").len(),
        0,
        "stopped during its delay"
    );
    assert_eq!(times(&p2, "stopping at once").len(), 1);
    assert_eq!(
        handovers(&db).await,
        vec![(p1_epoch, None, false, false)],
        "P1's handover unclaimed, none announced by P2"
    );
}

/// H14's `service.stop_delay_ms` of the successor asked to stop.
const SUCCESSOR_DELAY_MS: u32 = 15_000;

/// H14's successor `P2`, leaving, up to `done`: true once it holds, false once its delay has passed before. Until then
/// `P2` goes on with the handover it claimed.
async fn before_its_delay_passed(p2: &Process, done: impl AsyncFn() -> bool) -> bool {
    for _ in 0..1_200 {
        let (done, abandoned) = (done().await, steps(p2, "abandoned"));
        // read last: a successor whose delay passed logs it before it abandons
        if !times(p2, "shutting down").is_empty() {
            return false;
        }
        assert!(
            abandoned.is_empty(),
            "a leaving successor goes on: {abandoned:?}"
        );
        if done {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("P2 went on past its delay: {}", p2.log());
}

/// H14's processes, once `P2` has stopped, and `P1`'s epoch.
struct InItsTurn {
    anvil: Anvil,
    db: TestDb,
    p1_epoch: i64,
    p2: Process,
    p3: Process,
    /// The block `P2` wrote during its delay.
    written: u64,
}

/// H14 to `P2`'s end: `P2` asked to stop once it has claimed `P1`'s handover, before it can be ready; it takes over and
/// writes a block during its delay, then stops, `P3` having claimed its handover. What was late when a claim, or that
/// block, came too late.
async fn asked_to_stop_once_it_claimed() -> Option<Result<InItsTurn, String>> {
    let fixture = Fixture::load();
    let anvil = Anvil::start(&fixture).await?;
    let db = TestDb::new().await?;
    let dir = scratch("scenario-H14");
    let url = database_url(&db);
    let rpc2 = RpcProxy::start(&anvil.url).await;
    rpc2.hold_all(true);
    let config = |rpc: &str, stop_delay_ms: u32| {
        let options = Options {
            ws: Some(anvil.ws_url()),
            stop_delay_ms,
            handover_wait_ms: Some(60_000),
            ..Options::default()
        };
        service::config(&fixture, (rpc, &url), &options)
    };
    let start = anvil.head().await;
    let mut p1 = Process::start(&config(&anvil.url, 0), &[], &dir.join("p1.log")).await;
    wait_for_synced(&p1.base, start).await;
    until_live(&db, 1).await;
    let p1_epoch = epoch(&db).await;
    let p2_config = config(&rpc2.url, SUCCESSOR_DELAY_MS);
    let mut p2 = Process::start(&p2_config, &[], &dir.join("p2.log")).await;
    wait_for_role(&p2.base, "follower").await;
    wait_for_synced(&p2.base, start).await;

    p1.signal_term();
    if let Err(late) = claim_read(&db, &p1, p1_epoch).await {
        return Some(Err(late));
    }
    until_step(&p2, "claimed").await;
    // P1 waits for P2, whose providers are held, so P3's start takes nothing of P2's delay
    let p3 = Process::start(&config(&anvil.url, 0), &[], &dir.join("p3.log")).await;
    wait_for_role(&p3.base, "follower").await;
    wait_for_synced(&p3.base, start).await;
    p2.signal_term();
    before_its_delay_passed(&p2, async || !times(&p2, "leaving").is_empty()).await;
    rpc2.hold_all(false);

    let written = start + 1;
    let wrote = before_its_delay_passed(&p2, async || !steps(&p2, "started").is_empty()).await && {
        assert_eq!(steps(&p2, "started")[0]["path"], "live");
        anvil.mine(1).await;
        before_its_delay_passed(&p2, async || {
            let (_, info) = get(&format!("{}/v1/info", p2.base)).await;
            info["chains"][0]["syncedBlock"] == written
        })
        .await
    };
    until_stopping(&p2).await;
    went_on_for_its_delay(&p2, SUCCESSOR_DELAY_MS);
    if !wrote {
        return Some(Err(format!(
            "P2's delay passed before it served block {written}"
        )));
    }
    let status = p1.exited(Duration::from_secs(60)).await.expect("P1 stops");
    assert!(status.success(), "{status}");
    if let Err(late) = claim_read(&db, &p2, p1_epoch + 1).await {
        return Some(Err(late));
    }
    let status = p2.exited(Duration::from_secs(60)).await.expect("P2 stops");
    assert!(status.success(), "{status}");
    Some(Ok(InItsTurn {
        anvil,
        db,
        p1_epoch,
        p2,
        p3,
        written,
    }))
}

/// Spec: ACCEPTANCE 7 (H14: `P2`, asked to stop once it has claimed `P1`'s handover, goes on with it: it takes the lock
/// during its delay, starts in the live mode and serves a block; its delay passed, it hands over to `P3`, which starts
/// in the live mode and serves the block mined after; both handovers claimed, ready and taken), SYNC 7.6 ("Leaving": a
/// handover claimed before the signal goes on), 7.8 (the successor's step 5; what it covers: several processes asked to
/// stop one after another), CONFIG 3.1 (`stop_delay_ms`)
#[tokio::test]
async fn h14_a_successor_asked_to_stop_takes_over_and_hands_over_in_its_turn() {
    let Some(run) = in_time("H14", asked_to_stop_once_it_claimed).await else {
        return;
    };
    wait_for_role(&run.p3.base, "writer").await;
    assert_eq!(until_step(&run.p3, "started").await[0]["path"], "live");
    run.anvil.mine(1).await;
    wait_for_synced(&run.p3.base, run.written + 1).await;
    // `taken_at` is set beside the takeover's next steps (SYNC.md 7.2 step 2)
    let mut rows = handovers(&run.db).await;
    for _ in 0..1_200 {
        if rows.iter().all(|(_, _, _, taken)| *taken) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        rows = handovers(&run.db).await;
    }
    let (first, second) = (Some(run.p2.base.clone()), Some(run.p3.base.clone()));
    assert_eq!(
        (rows, epoch(&run.db).await),
        (
            vec![
                (run.p1_epoch, first, true, true),
                (run.p1_epoch + 1, second, true, true)
            ],
            run.p1_epoch + 2
        ),
        "P1 to P2, then P2 to P3"
    );
}
