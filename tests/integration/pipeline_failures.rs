//! A deployment's pipeline task when its providers or its chain fail (SYNC.md 2.5, 3.6, 4.4, 6.4): `run::run` on the
//! devnet stream against a scripted provider, its time a test clock; the disagreements again in the live mode (10.1),
//! on the stream laid on consecutive numbers. Each pause leaves its row in `chain_cursor`, the published view (whose
//! status the stream's heartbeat sends, API.md 4.3) paused, and the reads answering with meta status `paused` (API.md
//! 1.3); an `rpc_unavailable` pause is lifted by the first round that agrees, and the task syncs on.

use olobook_indexer::config::{Finality, FinalityTag};
use olobook_indexer::fetch::plan::Contracts;
use olobook_indexer::fetch::sizer::RangeSizer;
use olobook_indexer::pipeline::batch::{Context, Deployment};
use olobook_indexer::pipeline::control::{Control, Hooks};
use olobook_indexer::pipeline::live::Live;
use olobook_indexer::pipeline::round::Pipeline;
use olobook_indexer::pipeline::run::{self, Ended, Waits};
use olobook_indexer::rpc::Provider;
use olobook_indexer::rpc::agree::{Pool, Settings};
use olobook_indexer::store::cursor::{CursorStatus, PauseRow};
use olobook_indexer::test_support::ManualClock;
use olobook_indexer::view::Publisher;
use serde_json::json;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use crate::sample_batch::{FIXTURE, first_start};
use crate::support::devnet_api::{api, info_status, read_meta};
use crate::support::fake_chain::{StreamBlock, contiguous, read_stream};
use crate::support::pg::TestDb;
use crate::support::scripted::{Scripted, forked, grown};

/// `max_disagreement_secs` of these tests.
const MAX_DISAGREEMENT_SECS: u64 = 30;

pub(crate) const WAITS: Waits = Waits {
    poll: Duration::from_millis(50),
    max_disagreement_secs: MAX_DISAGREEMENT_SECS,
};

/// A pause's row: status, reason, block, log.
pub(crate) type Row = (i16, Option<String>, Option<i64>, Option<i32>);

pub(crate) async fn row(db: &TestDb, dep: i16) -> (Row, i64) {
    let (status, reason, block, log, cursor): (i16, Option<String>, Option<i64>, Option<i32>, i64) =
        sqlx::query_as(
            "SELECT status, paused_reason, paused_at_block, paused_at_log, block_number FROM chain_cursor
              WHERE dep = $1",
        )
        .bind(dep)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    ((status, reason, block, log), cursor)
}

/// Waits until the cursor's row satisfies `done`, at most 30 s.
pub(crate) async fn until(
    db: &TestDb,
    dep: i16,
    what: &str,
    done: impl Fn(&(Row, i64)) -> bool,
) -> (Row, i64) {
    let start = Instant::now();
    loop {
        let now = row(db, dep).await;
        if done(&now) {
            return now;
        }
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "{what}: still {now:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

pub(crate) fn pool(
    providers: &[Scripted],
    threshold: usize,
    finality: Finality,
    clock: &Arc<ManualClock>,
) -> Pool<Scripted> {
    let settings = Settings {
        threshold,
        quarantine: Duration::from_secs(60),
        max_head_age: u64::MAX,
        max_head_lag: u64::MAX,
        finality,
    };
    let providers = (providers.iter().enumerate())
        .map(|(i, p)| Provider::new(i, p.clone()))
        .collect();
    // labelled by the chain, as the writer's pools are (SYNC.md 9)
    Pool::new(
        providers,
        settings,
        Arc::clone(clock) as Arc<dyn olobook_indexer::clock::Clock>,
    )
    .labeled("31337")
}

pub(crate) fn pipeline<'a>(
    db: &'a TestDb,
    rpc: &'a Pool<Scripted>,
    deployment: &'a Deployment,
    publisher: &'a Publisher,
    cancel: &CancellationToken,
) -> Pipeline<'a, Scripted> {
    Pipeline {
        context: Context {
            pool: &db.pool,
            rpc,
            deployment,
            contracts: publisher.with_served(|served| Contracts::of(served.state())),
            publisher,
            cancel: cancel.clone(),
            held: Box::leak(Box::new(olobook_indexer::store::Held::new(&db.pool))),
            months: Box::leak(Box::default()),
            pending: Box::leak(Box::default()),
        },
        sizer: RangeSizer::new(5_000, 100_000),
        status: CursorStatus::Backfill,
        reconcile_in_backfill: false,
        unavailable: false,
        concurrency: 1,
        configured: None,
    }
}

/// Waits until the published view, whose status the stream's heartbeats carry (API.md 4.3), has `status`, at most 30 s.
pub(crate) async fn until_view(publisher: &Publisher, status: CursorStatus) {
    let start = Instant::now();
    while publisher.view().status != status {
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "the view is still {:?}",
            publisher.view().status
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Asks the task for an export target: a request between rounds, which ends its wait (SYNC.md 7.4).
pub(crate) async fn wake(controls: &mpsc::Sender<Control>) {
    let (reply, _answer) = oneshot::channel();
    controls.send(Control::ExportTarget(reply)).await.unwrap();
}

/// The devnet deployment's `olobook_paused` (SYNC.md 9).
pub(crate) const PAUSED: &str = "olobook_paused{chain=\"31337\"}";

/// Spec: SYNC 9 (`olobook_live_mode` 0 and `olobook_chain_finalized_block` in catch-up mode; `olobook_paused` 1 while
/// paused with `rpc_unavailable`, 0 once lifted), 3.6 (too few answers pause the deployment with `rpc_unavailable`, no
/// position, and it retries; the first round that agrees lifts the pause and the task syncs on), 6.4 step 3; API 1.3
/// (the reads answer while it is paused, meta status `paused`), 4.3 (the heartbeat's status)
#[tokio::test]
async fn a_provider_down_pauses_with_rpc_unavailable_and_its_return_resumes() {
    let metrics = crate::support::metrics::recorder();
    let Some(db) = TestDb::new().await else {
        return;
    };
    let stream = read_stream(&format!("{FIXTURE}/blocks.jsonl"));
    let last = stream.last().unwrap().number;
    let (deployment, state, view) = first_start(&db, &stream).await;
    let dep = deployment.dep;
    let publisher = Arc::new(Publisher::new(view, state.clone(), 3_600));
    let base = api(&db, &deployment, &publisher, &stream).await;
    let clock = Arc::new(ManualClock::new_for_test(stream[0].time));
    let scripted = Scripted::new(&stream);
    let rpc = pool(
        std::slice::from_ref(&scripted),
        1,
        Finality::Tag(FinalityTag::Finalized),
        &clock,
    );
    let cancel = CancellationToken::new();
    let mut pipeline = pipeline(&db, &rpc, &deployment, &publisher, &cancel);
    let (controls, mut received) = mpsc::channel(8);
    let mut hooks = Hooks {
        on_round: &|| {},
        after_commit: &|_, _| {},
        controls: Some(&mut received),
        stopped: None,
    };
    let task = run::run(
        &mut pipeline,
        state,
        &*clock,
        (WAITS, None),
        &cancel,
        &mut hooks,
    );
    let head = i64::try_from(last).unwrap();
    let driver = async {
        until(&db, dep, "live at the head", |(r, block)| {
            r.0 == 1 && *block == head
        })
        .await;
        scripted.set_down(true);
        let (paused, block) = until(&db, dep, "paused", |(r, _)| r.0 == 2).await;
        assert_eq!(paused, (2, Some("rpc_unavailable".to_owned()), None, None));
        assert_eq!(block, head, "nothing moved");
        until_view(&publisher, CursorStatus::Paused).await;
        crate::support::metrics::until_value(PAUSED, 1.0).await;
        let meta = read_meta(&base).await;
        assert_eq!(
            (meta["status"].as_str(), meta["syncedBlock"].as_u64()),
            (Some("paused"), Some(last))
        );

        // the provider is back: the 60 s retry, cut short by a request, lifts the pause
        scripted.set_down(false);
        clock.set_for_test(stream[0].time + 3_600);
        wake(&controls).await;
        let resumed = until(&db, dep, "resumed", |(r, _)| r.0 != 2).await;
        assert_eq!(
            resumed,
            ((1, None, None, None), head),
            "live again, at the same block"
        );
        until_view(&publisher, CursorStatus::Live).await;
        crate::support::metrics::until_value(PAUSED, 0.0).await;
        assert_eq!(read_meta(&base).await["status"].as_str(), Some("live"));

        // and the task syncs on as the chain moves
        scripted.serve(&grown(&stream));
        let synced = until(&db, dep, "synced on", |(_, block)| *block > head).await;
        assert_eq!(synced, ((1, None, None, None), head + 1));
        cancel.cancel();
    };
    let ((_, ended), ()) = tokio::join!(task, driver);
    assert_eq!(ended.unwrap(), Ended::Cancelled);
    // SYNC 9: catch-up rounds alone, the live mode 0; the finalized block each round agrees on
    let rendered = metrics.render();
    let value = |series: &str| crate::support::metrics::value_of(&rendered, series);
    assert_eq!(value("olobook_live_mode{chain=\"31337\"}"), Some(0.0));
    assert_eq!(
        value("olobook_chain_finalized_block{chain=\"31337\"}"),
        Some(f64::from(u32::try_from(last + 1).unwrap()))
    );
}

/// Spec: SYNC 2.5 (a failed round is retried after `min(15 s, 250 ms × 2^n) × uniform[0.5, 1)`, `n` the batch's
/// failures so far), 3.6 (a failure that is no disagreement and no lack of answers pauses nothing)
#[tokio::test]
async fn a_failed_round_is_retried_after_a_growing_backoff() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let stream = read_stream(&format!("{FIXTURE}/blocks.jsonl"));
    let last = stream.last().unwrap().number;
    let first_tx = stream[0].logs[0]["txHash"].as_str().unwrap().to_owned();
    let (deployment, state, view) = first_start(&db, &stream).await;
    let dep = deployment.dep;
    let publisher = Publisher::new(view, state.clone(), 3_600);
    let clock = Arc::new(ManualClock::new_for_test(stream[0].time));
    let scripted = Scripted::new(&stream);
    // the node does not know the book's first transaction for two rounds: the range is inconsistent, not paused
    scripted.miss_sender(&first_tx, 2);
    let rpc = pool(
        std::slice::from_ref(&scripted),
        1,
        Finality::Tag(FinalityTag::Finalized),
        &clock,
    );
    let cancel = CancellationToken::new();
    let mut pipeline = pipeline(&db, &rpc, &deployment, &publisher, &cancel);
    let on_round = || {};
    let mut hooks = Hooks::none(&on_round);
    let task = run::run(
        &mut pipeline,
        state,
        &*clock,
        (WAITS, None),
        &cancel,
        &mut hooks,
    );
    let driver = async {
        let (live, _) = until(&db, dep, "live at the head", |(r, block)| {
            r.0 == 1 && *block == i64::try_from(last).unwrap()
        })
        .await;
        assert_eq!(live, (1, None, None, None), "never paused");
        cancel.cancel();
    };
    let ((_, ended), ()) = tokio::join!(task, driver);
    assert_eq!(ended.unwrap(), Ended::Cancelled);
    let reads = scripted.sender_reads(&first_tx);
    assert!(reads.len() >= 3, "{} reads", reads.len());
    let (first, second) = (reads[1] - reads[0], reads[2] - reads[1]);
    assert!(first >= Duration::from_millis(125), "first wait {first:?}");
    assert!(
        second >= Duration::from_millis(250),
        "second wait {second:?}"
    );
}

/// Runs the task on the devnet deployment against `providers` (threshold `threshold`) until it ends by itself, at most
/// 60 s, while `driver` acts; what a test reads after, and the end.
async fn run_to_end(
    db: &TestDb,
    stream: &[StreamBlock],
    providers: (&[Scripted], usize, Finality),
    clock: &Arc<ManualClock>,
    driver: impl AsyncFnOnce(i16),
) -> (After, Ended) {
    run_with(db, stream, (providers, false), clock, driver).await
}

/// The devnet chain's config for the live mode without a WebSocket: the head polled every 100 ms (SYNC.md 10.3, "No
/// WebSocket"), the finalized block read every 500 ms.
fn live_config() -> olobook_indexer::config::ChainConfig {
    let text = format!(
        "[database]\nurl = \"postgres://h/d\"\n[[chains]]\nchain_id = 31337\nname = \"devnet\"\n\
         rpc_http = [\"http://a\", \"http://b\"]\n[chains.fetch]\npoll_ms = 100\n\
         [chains.live]\nfinalized_poll_ms = 500\n[chains.book]\naddress = \"0x{}\"\nstart_block = 1\n",
        "11".repeat(20)
    );
    olobook_indexer::config::parse(&text, &std::collections::BTreeMap::<String, String>::new())
        .unwrap()
        .chains
        .remove(0)
}

/// `run_to_end`, the task handing over to the live mode at the head when `live` (SYNC.md 10.1).
pub(crate) async fn run_with(
    db: &TestDb,
    stream: &[StreamBlock],
    setup: ((&[Scripted], usize, Finality), bool),
    clock: &Arc<ManualClock>,
    driver: impl AsyncFnOnce(i16),
) -> (After, Ended) {
    run_until(
        db,
        stream,
        setup,
        (clock, &CancellationToken::new()),
        driver,
    )
    .await
}

/// [`run_with`], `cancel` its shutdown, which the driver may fire.
pub(crate) async fn run_until(
    db: &TestDb,
    stream: &[StreamBlock],
    ((providers, threshold, finality), live): ((&[Scripted], usize, Finality), bool),
    (clock, cancel): (&Arc<ManualClock>, &CancellationToken),
    driver: impl AsyncFnOnce(i16),
) -> (After, Ended) {
    let (deployment, state, view) = first_start(db, stream).await;
    let dep = deployment.dep;
    let publisher = Arc::new(Publisher::new(view, state.clone(), 3_600));
    let base = api(db, &deployment, &publisher, stream).await;
    let rpc = Arc::new(pool(providers, threshold, finality, clock));
    let config = live_config();
    if live {
        // the recorder before the task: the gauge it sets as it enters the live mode is recorded
        crate::support::metrics::recorder();
    }
    let live = live.then(|| Live {
        rpc: Arc::clone(&rpc),
        heads: olobook_indexer::live::heads::spawn(Arc::clone(&rpc), &config, cancel),
        settings: config.live_settings(),
    });
    let ended = {
        let mut pipeline = pipeline(db, &rpc, &deployment, &publisher, cancel);
        let on_round = || {};
        let mut hooks = Hooks::none(&on_round);
        let task = run::run(
            &mut pipeline,
            state,
            &**clock,
            (WAITS, live.as_ref()),
            cancel,
            &mut hooks,
        );
        let joined = tokio::time::timeout(Duration::from_secs(60), async {
            tokio::join!(task, driver(dep))
        });
        let ((_, ended), ()) = joined.await.expect("the task ends by itself");
        ended.unwrap()
    };
    // the live mode's parts stop with the task
    cancel.cancel();
    (
        After {
            publisher,
            dep,
            base,
        },
        ended,
    )
}

/// What a test reads after the task ended: its publisher, deployment and API.
pub(crate) struct After {
    pub(crate) publisher: Arc<Publisher>,
    pub(crate) dep: i16,
    pub(crate) base: String,
}

pub(crate) fn pause(reason: &'static str, at: Option<(u64, u32)>) -> Ended {
    Ended::Paused(PauseRow {
        reason,
        at_block: at.map(|(block, _)| block),
        at_log: at.map(|(_, log)| log),
    })
}

/// The pause's row as `chain_cursor` holds it, the published view paused, and `/v1/info` answering `paused`.
pub(crate) async fn assert_paused(db: &TestDb, after: &After, ended: &Ended) {
    let Ended::Paused(expected) = ended else {
        panic!("not paused: {ended:?}");
    };
    let (paused, _) = row(db, after.dep).await;
    let at_block = expected.at_block.map(|b| i64::try_from(b).unwrap());
    let at_log = expected.at_log.map(|l| i32::try_from(l).unwrap());
    assert_eq!(
        paused,
        (2, Some(expected.reason.to_owned()), at_block, at_log)
    );
    assert_eq!(
        after.publisher.view().status,
        CursorStatus::Paused,
        "the heartbeat's status"
    );
    assert_eq!(info_status(&after.base).await.as_deref(), Some("paused"));
}

/// Spec: SYNC 6.4 step 2 (`decode_error` at the log's block and index for a book log that does not decode; the batch
/// is not committed; step 3: the heartbeats say `paused`, API 4.3), EVENTS 1.5
#[tokio::test]
async fn a_book_log_that_does_not_decode_pauses_at_its_position() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let mut stream = read_stream(&format!("{FIXTURE}/blocks.jsonl"));
    let take = stream.iter_mut().find(|b| b.number == 136).unwrap();
    take.logs[0]["data"] = json!("0x00");
    let log = u32::try_from(take.logs[0]["logIndex"].as_u64().unwrap()).unwrap();
    let clock = Arc::new(ManualClock::new_for_test(stream[0].time));
    let providers = [Scripted::new(&stream)];
    let tag = Finality::Tag(FinalityTag::Finalized);
    let (after, ended) = run_to_end(&db, &stream, (&providers, 1, tag), &clock, async |_| {}).await;
    assert_eq!(ended, pause("decode_error", Some((136, log))));
    assert_paused(&db, &after, &ended).await;
    assert_eq!(
        row(&db, after.dep).await.1,
        i64::try_from(stream[0].number - 1).unwrap(),
        "nothing committed"
    );
}

/// Spec: SYNC 6.4 step 2 (`inconsistent_log` at the log's block and index for a book log that breaks a consistency
/// check; step 3: the heartbeats say `paused`, API 4.3), EVENTS 1.5, 4.6 (an order placed at a position that holds a
/// live order)
#[tokio::test]
async fn a_book_log_that_breaks_a_check_pauses_at_its_position() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let mut stream = read_stream(&format!("{FIXTURE}/blocks.jsonl"));
    // block 133's Placed again in block 135, after that block's own log: the position holds a live order
    let placed = stream.iter().find(|b| b.number == 133).unwrap().logs[0].clone();
    let block = stream.iter_mut().find(|b| b.number == 135).unwrap();
    let own = block.logs[0].clone();
    let log = own["logIndex"].as_u64().unwrap() + 1;
    let mut again = placed;
    again["logIndex"] = json!(log);
    again["txHash"] = own["txHash"].clone();
    again["txIndex"] = own["txIndex"].clone();
    block.logs.push(again);
    let clock = Arc::new(ManualClock::new_for_test(stream[0].time));
    let providers = [Scripted::new(&stream)];
    let tag = Finality::Tag(FinalityTag::Finalized);
    let (after, ended) = run_to_end(&db, &stream, (&providers, 1, tag), &clock, async |_| {}).await;
    assert_eq!(
        ended,
        pause("inconsistent_log", Some((135, u32::try_from(log).unwrap())))
    );
    assert_paused(&db, &after, &ended).await;
}

/// Spec: SYNC 4.4 (the cursor's block replaced at or below the finalized block: `deep_reorg`, no rollback), 6.4 (step
/// 3: the heartbeats say `paused`, API 4.3)
#[tokio::test]
async fn a_finalized_block_replaced_pauses_with_deep_reorg() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let stream = read_stream(&format!("{FIXTURE}/blocks.jsonl"));
    let last = i64::try_from(stream.last().unwrap().number).unwrap();
    let clock = Arc::new(ManualClock::new_for_test(stream[0].time));
    let scripted = Scripted::new(&stream);
    let providers = [scripted.clone()];
    let tag = Finality::Tag(FinalityTag::Finalized);
    let driver = async |dep: i16| {
        until(&db, dep, "at the head", |(r, block)| {
            r.0 == 1 && *block == last
        })
        .await;
        scripted.serve(&forked(&stream, 138));
    };
    let (after, ended) = run_to_end(&db, &stream, (&providers, 1, tag), &clock, driver).await;
    assert_eq!(ended, pause("deep_reorg", None));
    assert_paused(&db, &after, &ended).await;
    assert_eq!(row(&db, after.dep).await.1, last, "nothing rolled back");
    let meta = read_meta(&after.base).await;
    assert_eq!(
        (meta["status"].as_str(), meta["syncedBlock"].as_i64()),
        (Some("paused"), Some(last))
    );
}

/// Spec: SYNC 3.4, 3.6 (providers that disagree on the finalized block pause the deployment at once with
/// `rpc_disagreement_finalized`), 6.4 step 3 (the heartbeats say `paused`, API 4.3)
#[tokio::test]
async fn a_disagreement_on_the_finalized_block_pauses_at_once() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let stream = read_stream(&format!("{FIXTURE}/blocks.jsonl"));
    let clock = Arc::new(ManualClock::new_for_test(stream[0].time));
    // finality 2 blocks deep: the finalized block is 137, which the second provider has another hash for
    let providers = [Scripted::new(&stream), Scripted::new(&forked(&stream, 137))];
    let (after, ended) = run_to_end(
        &db,
        &stream,
        (&providers, 2, Finality::Depth(2)),
        &clock,
        async |_| {},
    )
    .await;
    assert_eq!(ended, pause("rpc_disagreement_finalized", None));
    assert_paused(&db, &after, &ended).await;
}

/// Spec: SYNC 3.6 (providers that disagree on the tail are retried with the backoff, and pause the deployment with
/// `rpc_disagreement` once the disagreement has lasted `max_disagreement_secs`, by the wall clock), 6.4 step 3 (the
/// heartbeats say `paused`, API 4.3)
#[tokio::test]
async fn a_disagreement_on_the_tail_pauses_after_max_disagreement_secs() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let stream = read_stream(&format!("{FIXTURE}/blocks.jsonl"));
    let t0 = stream[0].time;
    let clock = Arc::new(ManualClock::new_for_test(t0));
    // the finalized block is 137; the second provider has another block 139
    let providers = [Scripted::new(&stream), Scripted::new(&forked(&stream, 139))];
    let driver = async |dep: i16| {
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        assert_eq!(
            row(&db, dep).await.0,
            (0, None, None, None),
            "rounds retried, not paused"
        );
        clock.set_for_test(t0 + MAX_DISAGREEMENT_SECS - 1);
        tokio::time::sleep(Duration::from_millis(1_000)).await;
        assert_eq!(
            row(&db, dep).await.0.0,
            0,
            "not before max_disagreement_secs"
        );
        clock.set_for_test(t0 + MAX_DISAGREEMENT_SECS);
    };
    let (after, ended) = run_to_end(
        &db,
        &stream,
        (&providers, 2, Finality::Depth(2)),
        &clock,
        driver,
    )
    .await;
    assert_eq!(ended, pause("rpc_disagreement", None));
    assert_paused(&db, &after, &ended).await;
}

/// The devnet chain on consecutive numbers, served up to `top` by two providers, the second with no log in block
/// `without` (its header and hash the same): the two disagree on that block's input alone.
fn disagreeing(top: u64, without: u64) -> (Vec<StreamBlock>, [Scripted; 2]) {
    let chain = contiguous(&read_stream(&format!("{FIXTURE}/blocks.jsonl")));
    let mut other = chain.clone();
    let at = other
        .iter()
        .position(|block| block.number == without)
        .unwrap();
    assert!(!other[at].logs.is_empty(), "block {without} has logs");
    other[at].logs.clear();
    let upto = |stream: &[StreamBlock]| -> Vec<StreamBlock> {
        stream
            .iter()
            .filter(|block| block.number <= top)
            .cloned()
            .collect()
    };
    let providers = [Scripted::new(&upto(&chain)), Scripted::new(&upto(&other))];
    (chain, providers)
}

/// Serves the chain up to `top` from both providers, the second's block `without` with no log.
fn grow_to(chain: &[StreamBlock], providers: &[Scripted; 2], (top, without): (u64, u64)) {
    let upto: Vec<StreamBlock> = chain.iter().filter(|b| b.number <= top).cloned().collect();
    let mut other = upto.clone();
    if let Some(block) = other.iter_mut().find(|block| block.number == without) {
        block.logs.clear();
    }
    providers[0].serve(&upto);
    providers[1].serve(&other);
}

/// Spec: SYNC 3.6 (a read of the live mode that does not agree follows the rules of a round's: one that touches a
/// finalized block pauses the deployment at once with `rpc_disagreement_finalized`, and the pause ends the live mode,
/// 10.1), 10.4, 6.4 step 3 (the heartbeats say `paused`, API 4.3)
#[tokio::test]
async fn a_disagreement_on_a_finalized_block_in_the_live_mode_pauses_at_once() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    // the live mode from 125; then the chain grows to 130, its finalized block 2 below its head: 127, which the providers
    // disagree on, is finalized once Fz reaches 128
    let (chain, providers) = disagreeing(125, 127);
    for provider in &providers {
        provider.set_finality_lag(2);
    }
    let clock = Arc::new(ManualClock::new_for_test(chain[0].time));
    let driver = async |dep: i16| {
        until(&db, dep, "the head", |(_, cursor)| *cursor == 125).await;
        crate::support::metrics::until_live_mode().await;
        grow_to(&chain, &providers, (130, 127));
    };
    let (after, ended) = run_with(
        &db,
        &chain,
        ((&providers, 2, Finality::Tag(FinalityTag::Finalized)), true),
        &clock,
        driver,
    )
    .await;
    assert_eq!(ended, pause("rpc_disagreement_finalized", None));
    assert_eq!(row(&db, after.dep).await.1, 126, "nothing from 127 on");
    assert_paused(&db, &after, &ended).await;
}

/// Spec: SYNC 3.6 (a read of the live mode that does not agree and touches only unfinalized blocks is retried with the
/// backoff, the live mode's own retries, and pauses the deployment with `rpc_disagreement` once the disagreement has
/// lasted `max_disagreement_secs` by the wall clock; the pause ends the live mode, 10.1), 10.4, 6.4 step 3
#[tokio::test]
async fn a_disagreement_on_the_tail_in_the_live_mode_pauses_after_max_disagreement_secs() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    // the live mode from 126; then block 127, the head, which the providers disagree on: Fz is 125
    let (chain, providers) = disagreeing(126, 127);
    let t0 = chain[0].time;
    let clock = Arc::new(ManualClock::new_for_test(t0));
    let driver = async |dep: i16| {
        until(&db, dep, "the head", |(_, cursor)| *cursor == 126).await;
        crate::support::metrics::until_live_mode().await;
        grow_to(&chain, &providers, (127, 127));
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        assert_eq!(
            row(&db, dep).await.0,
            (1, None, None, None),
            "live, its fetches retried, not paused"
        );
        clock.set_for_test(t0 + MAX_DISAGREEMENT_SECS - 1);
        tokio::time::sleep(Duration::from_millis(1_000)).await;
        assert_eq!(
            row(&db, dep).await.0.0,
            1,
            "not before max_disagreement_secs"
        );
        clock.set_for_test(t0 + MAX_DISAGREEMENT_SECS);
    };
    let (after, ended) = run_with(
        &db,
        &chain,
        ((&providers, 2, Finality::Depth(2)), true),
        &clock,
        driver,
    )
    .await;
    assert_eq!(ended, pause("rpc_disagreement", None));
    assert_eq!(row(&db, after.dep).await.1, 126, "127 not applied");
    assert_paused(&db, &after, &ended).await;
}

/// Spec: SYNC 10.5 (a check of the rollback handler whose reads fail goes by 3.6), 3.6 (a read of unfinalized blocks
/// that does not agree is retried, the live mode's own retries, and pauses the deployment with `rpc_disagreement` once
/// the disagreement has lasted `max_disagreement_secs`; nothing rolls back meanwhile), 10.3 (the head poll's hashes
/// compared as notifications: a hint)
#[tokio::test]
async fn a_check_of_the_rollback_handler_that_does_not_agree_pauses_after_max_disagreement_secs() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let chain = contiguous(&read_stream(&format!("{FIXTURE}/blocks.jsonl")));
    let upto: Vec<StreamBlock> = chain.iter().filter(|b| b.number <= 126).cloned().collect();
    let providers = [Scripted::new(&upto), Scripted::new(&upto)];
    let t0 = chain[0].time;
    let clock = Arc::new(ManualClock::new_for_test(t0));
    let driver = async |dep: i16| {
        until(&db, dep, "the head", |(_, cursor)| *cursor == 126).await;
        crate::support::metrics::until_live_mode().await;
        // the second provider's chain from 125 on is another: its head 126 is a hint, its headers disagree
        providers[1].serve(&forked(&upto, 125));
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        assert_eq!(
            row(&db, dep).await,
            ((1, None, None, None), 126),
            "live, the check retried, nothing rolled back"
        );
        clock.set_for_test(t0 + MAX_DISAGREEMENT_SECS);
    };
    let (after, ended) = run_with(
        &db,
        &chain,
        ((&providers, 2, Finality::Depth(2)), true),
        &clock,
        driver,
    )
    .await;
    assert_eq!(ended, pause("rpc_disagreement", None));
    assert_eq!(row(&db, after.dep).await.1, 126, "nothing rolled back");
    assert_paused(&db, &after, &ended).await;
}

/// Spec: SYNC 6.2 (a commit that refuses the batch's data, an error of SQLSTATE class 23 here, is not retried: the
/// deployment pauses with `commit_refused`), 6.4 steps 1 to 3 (at no position; nothing committed; the heartbeats say
/// `paused`, API 4.3)
#[tokio::test]
async fn a_commit_that_refuses_the_batchs_data_pauses() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    // a table the first batch writes that holds none of its rows: the listing's tokens
    sqlx::query("ALTER TABLE tokens ADD CONSTRAINT refuses_every_token CHECK (token_id < 0)")
        .execute(&db.pool)
        .await
        .unwrap();
    let stream = read_stream(&format!("{FIXTURE}/blocks.jsonl"));
    let clock = Arc::new(ManualClock::new_for_test(stream[0].time));
    let providers = [Scripted::new(&stream)];
    let tag = Finality::Tag(FinalityTag::Finalized);
    let (after, ended) = run_to_end(&db, &stream, (&providers, 1, tag), &clock, async |_| {}).await;
    assert_eq!(ended, pause("commit_refused", None));
    assert_paused(&db, &after, &ended).await;
    assert_eq!(
        row(&db, after.dep).await.1,
        i64::try_from(stream[0].number - 1).unwrap(),
        "nothing committed"
    );
}
