//! A shutdown during a catch-up round whose provider takes requests and never answers (SYNC.md 7.6: stop fetching): the
//! round's reads are abandoned and the task ends at once, not after their timeouts and retries (2.5), which add up to
//! minutes, past a process manager's stop timeout (an orchestrator's, commonly at most 120 s). `run::run` on the devnet
//! stream against a scripted provider; once the provider hangs, on tokio's paused clock, which a read that is not
//! abandoned waits out.

use olobook_indexer::config::{Finality, FinalityTag};
use olobook_indexer::pipeline::control::Hooks;
use olobook_indexer::pipeline::run::{self, Ended};
use olobook_indexer::test_support::ManualClock;
use olobook_indexer::view::Publisher;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::pipeline_failures::{WAITS, pipeline, pool, row, until, wake};
use crate::sample_batch::{FIXTURE, first_start};
use crate::support::fake_chain::read_stream;
use crate::support::pg::TestDb;
use crate::support::scripted::{Scripted, forked};

/// How long a stopped task may take to end: far below a request's 30 s timeout and a stop timeout (an orchestrator's,
/// commonly at most 120 s).
const ENDS_WITHIN: Duration = Duration::from_secs(5);

/// Waits until the provider has taken a request since it hung, at most 30 s.
async fn until_hung(scripted: &Scripted) {
    let start = std::time::Instant::now();
    while scripted.hung() == 0 {
        assert!(start.elapsed() < Duration::from_secs(30), "no request hung");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Spec: SYNC 7.6 (a stop stops fetching: a catch-up round whose head read hangs ends at once), 3.3 step 1, 2.5
#[tokio::test]
async fn a_stop_ends_a_round_whose_provider_hangs() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let stream = read_stream(&format!("{FIXTURE}/blocks.jsonl"));
    let head = i64::try_from(stream.last().unwrap().number).unwrap();
    let (deployment, state, view) = first_start(&db, &stream).await;
    let publisher = Publisher::new(view, state.clone(), 3_600);
    let clock = Arc::new(ManualClock::new_for_test(stream[0].time));
    let scripted = Scripted::new(&stream);
    let finality = Finality::Tag(FinalityTag::Finalized);
    let rpc = pool(std::slice::from_ref(&scripted), 1, finality, &clock);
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
    let mut task = std::pin::pin!(task);
    let driver = async {
        until(&db, deployment.dep, "at the head", |(_, block)| {
            *block == head
        })
        .await;
        scripted.hang(true);
        until_hung(&scripted).await;
    };
    tokio::select! {
        _ = &mut task => panic!("the task ended by itself"),
        () = driver => {}
    }
    tokio::time::pause();
    cancel.cancel();
    let (_, ended) = tokio::time::timeout(ENDS_WITHIN, &mut task)
        .await
        .expect("the stopped task ends at once");
    assert_eq!(ended.unwrap(), Ended::Cancelled);
}

/// Spec: SYNC 7.6 (a stop ends a round whose head read hangs), 3.6 (only a round that agrees lifts an
/// `rpc_unavailable` pause: one the stop ended lifts none)
#[tokio::test]
async fn a_stop_lifts_no_pause_of_a_round_it_ends() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let stream = read_stream(&format!("{FIXTURE}/blocks.jsonl"));
    let head = i64::try_from(stream.last().unwrap().number).unwrap();
    let (deployment, state, view) = first_start(&db, &stream).await;
    let dep = deployment.dep;
    let publisher = Publisher::new(view, state.clone(), 3_600);
    let clock = Arc::new(ManualClock::new_for_test(stream[0].time));
    let scripted = Scripted::new(&stream);
    let finality = Finality::Tag(FinalityTag::Finalized);
    let rpc = pool(std::slice::from_ref(&scripted), 1, finality, &clock);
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
    let mut task = std::pin::pin!(task);
    let driver = async {
        until(&db, dep, "at the head", |(_, block)| *block == head).await;
        scripted.set_down(true);
        until(&db, dep, "paused", |(r, _)| r.0 == 2).await;
        // the provider takes requests again, and answers none: the next round hangs on its head read
        scripted.set_down(false);
        scripted.hang(true);
        wake(&controls).await;
        until_hung(&scripted).await;
    };
    tokio::select! {
        _ = &mut task => panic!("the task ended by itself"),
        () = driver => {}
    }
    cancel.cancel();
    let (_, ended) = tokio::time::timeout(ENDS_WITHIN, &mut task)
        .await
        .expect("the stopped task ends at once");
    assert_eq!(ended.unwrap(), Ended::Cancelled);
    let (paused, block) = row(&db, dep).await;
    assert_eq!(paused, (2, Some("rpc_unavailable".to_owned()), None, None));
    assert_eq!(block, head);
}

/// Spec: SYNC 7.6 (a stop stops fetching: a catch-up round that looks for a reorg's fork point, whose header read hangs,
/// ends at once), 4.3 step 1
#[tokio::test]
async fn a_stop_ends_the_search_for_a_fork_point() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let stream = read_stream(&format!("{FIXTURE}/blocks.jsonl"));
    let last = stream.last().unwrap().number;
    let (deployment, state, view) = first_start(&db, &stream).await;
    let publisher = Publisher::new(view, state.clone(), 3_600);
    let clock = Arc::new(ManualClock::new_for_test(stream[0].time));
    let scripted = Scripted::new(&stream);
    // the last two blocks stay in the tail, which a reorg's fork point is looked for in (SYNC.md 4.3 step 1)
    scripted.set_finality_lag(2);
    let finality = Finality::Tag(FinalityTag::Finalized);
    let rpc = pool(std::slice::from_ref(&scripted), 1, finality, &clock);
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
    let mut task = std::pin::pin!(task);
    let driver = async {
        let head = i64::try_from(last).unwrap();
        until(&db, deployment.dep, "at the head", |(_, block)| {
            *block == head
        })
        .await;
        // the cursor block is replaced, and the header below it, the next the search reads, is never answered
        let before = scripted.header_reads(last - 1);
        scripted.delay_header(last - 1, Duration::from_secs(3_600));
        scripted.serve(&forked(&stream, last));
        let start = std::time::Instant::now();
        while scripted.header_reads(last - 1) == before {
            assert!(
                start.elapsed() < Duration::from_secs(30),
                "no fork point looked for"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::select! {
        _ = &mut task => panic!("the task ended by itself"),
        () = driver => {}
    }
    tokio::time::pause();
    cancel.cancel();
    let (_, ended) = tokio::time::timeout(ENDS_WITHIN, &mut task)
        .await
        .expect("the stopped task ends at once");
    assert_eq!(ended.unwrap(), Ended::Cancelled);
}
