//! The consistent read behind every response (API.md 1.3 to 1.5): the meta of the view when the database's generation,
//! block and hash are the view's; `503 syncing` while resyncing or not yet live; `409 not_synced` under `minBlock`;
//! `503 busy` when the view never matches; a read whose served state moved during it started again from the new view,
//! on the request's 20 attempts, also at BSC's block rate.

use alloy_primitives::B256;
use olobook_core::state::DeploymentState;
use olobook_indexer::api::meta::{
    Attempts, HistoryFrom, Needs, Target, at_one_view, at_view, consistent,
};
use olobook_indexer::fetch::sizer::RangeSizer;
use olobook_indexer::pipeline::batch::{Deployment, run_final};
use olobook_indexer::rpc::agree::Pool;
use olobook_indexer::view::Publisher;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use crate::api::{get, server, tls};
use crate::sample_batch::{FIXTURE, first_start, pool_of};
use crate::support::fake_chain::{FakeChain, StreamBlock, empty_after, read_stream};
use crate::support::pg::TestDb;

/// A deployment of the devnet stream backfilled to its last block: the database, its target and its publisher.
async fn backfilled(db: &TestDb) -> (Target, Publisher, Vec<StreamBlock>) {
    let stream = read_stream(&format!("{FIXTURE}/blocks.jsonl"));
    let (deployment, state, view) = first_start(db, &stream).await;
    let publisher = Publisher::new(view, state.clone(), 3_600);
    let last = stream.last().unwrap().number;
    let mut sizer = RangeSizer::new(5_000, 100_000);
    let (_, result) = run_final(
        &db.pool,
        &pool_of(&stream),
        &mut sizer,
        &deployment,
        &publisher,
        state,
        last,
    )
    .await;
    result.unwrap();
    let target = Target {
        dep: deployment.dep,
        chain_id: deployment.config.chain_id,
        book: deployment.config.book,
        book_start: deployment.book_start,
    };
    (target, publisher, stream)
}

/// Spec: API 1.3 (the meta: the view's block, the database's generation, status and history coverage; complete when
/// it starts at the book's start block), 1.4 (`minBlock` above `syncedBlock`: `409 not_synced`), 1.5 (`503 syncing`
/// while not yet live, except for `anomalies`)
#[tokio::test]
async fn reads_are_consistent_with_the_view() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let (target, publisher, stream) = backfilled(&db).await;
    let (first, last) = (&stream[0], stream.last().unwrap());
    let view = || publisher.view();
    let syncing = consistent(
        &db.pool,
        target,
        view,
        Needs::Live,
        None,
        &Attempts::default(),
    )
    .await
    .unwrap_err();
    assert_eq!(
        (syncing.status, syncing.code),
        (503, "syncing"),
        "never live yet"
    );
    let (meta, _) = consistent(
        &db.pool,
        target,
        view,
        Needs::Any,
        None,
        &Attempts::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        (meta.synced_block, format!("{:#x}", meta.synced_hash)),
        (last.number, last.hash.clone())
    );
    assert_eq!((meta.status, meta.protocol_version), ("backfill", 1));
    assert_eq!(
        meta.history_from,
        HistoryFrom {
            block: first.number,
            time: first.time - 1
        }
    );
    assert!(meta.history_complete);

    sqlx::query("UPDATE chain_cursor SET status = 1, live_since_block = block_number")
        .execute(&db.pool)
        .await
        .unwrap();
    let (meta, _) = consistent(
        &db.pool,
        target,
        view,
        Needs::Live,
        None,
        &Attempts::default(),
    )
    .await
    .unwrap();
    assert_eq!(meta.status, "live");
    let early = consistent(
        &db.pool,
        target,
        view,
        Needs::Live,
        Some(last.number + 1),
        &Attempts::default(),
    )
    .await
    .unwrap_err();
    assert_eq!((early.status, early.code), (409, "not_synced"));
    assert_eq!(early.meta.map(|m| m.synced_block), Some(last.number));
}

/// Spec: API 1.5 (`503 syncing` for a chain the process configures and does not hold yet, its `progress` in `details`;
/// `404 not_found` for one it does not configure), 2.1 (`progress`: `starting`); SYNC 7.5 (a follower whose writer has
/// no snapshot of the deployment)
#[tokio::test]
async fn a_configured_chain_not_held_yet_is_syncing_and_an_unknown_one_not_found() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let (base, api, cancel) = server(&db, None).await;
    api.registry.remove("31337");
    for path in ["snapshot", "takes", "accounts/0x01/orders"] {
        let mut answers = Vec::new();
        for chain in ["31337", "31338"] {
            let (status, body) = get(&format!("{base}/v1/{chain}/{path}")).await;
            answers.push((
                status,
                body["error"]["code"].clone(),
                body["error"]["details"].clone(),
            ));
        }
        let starting = serde_json::json!({ "phase": "starting" });
        assert_eq!(
            answers,
            [
                (503, "syncing".into(), starting),
                (404, "not_found".into(), serde_json::Value::Null)
            ],
            "{path}"
        );
    }
    let (_, info) = get(&format!("{base}/v1/info")).await;
    assert_eq!(info["chains"][0]["progress"]["phase"], "starting");
    cancel.cancel();
}

/// Spec: API 1.3 (a view the database never matches: 20 attempts, then `503 busy`), 1.5 (`503 syncing` while
/// resyncing, for every endpoint)
#[tokio::test]
async fn a_view_that_never_matches_is_busy_and_a_resync_is_syncing() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let (target, publisher, _) = backfilled(&db).await;
    let stale = || {
        let mut moved = (*publisher.view()).clone();
        moved.hash = B256::repeat_byte(0x77);
        Arc::new(moved)
    };
    assert_eq!(
        consistent(
            &db.pool,
            target,
            stale,
            Needs::Any,
            None,
            &Attempts::default()
        )
        .await
        .unwrap_err()
        .code,
        "busy"
    );
    sqlx::query("UPDATE chain_cursor SET status = 3")
        .execute(&db.pool)
        .await
        .unwrap();
    let view = || publisher.view();
    assert_eq!(
        consistent(
            &db.pool,
            target,
            view,
            Needs::Any,
            None,
            &Attempts::default()
        )
        .await
        .unwrap_err()
        .code,
        "syncing"
    );
}

/// The devnet stream backfilled to its last block, with blocks without logs after it that [`Moving::publish_next`]
/// commits and publishes one at a time, as the live mode does (SYNC.md 10.6).
struct Moving {
    target: Target,
    publisher: Publisher,
    deployment: Deployment,
    rpc: Pool<FakeChain>,
    working: tokio::sync::Mutex<(Option<DeploymentState>, RangeSizer)>,
}

impl Moving {
    async fn new(db: &TestDb, extra: u64) -> Self {
        let mut stream = read_stream(&format!("{FIXTURE}/blocks.jsonl"));
        let last = stream.last().unwrap().clone();
        stream.extend(empty_after(&last, extra));
        let (deployment, state, view) = first_start(db, &stream).await;
        let publisher = Publisher::new(view, state.clone(), 3_600);
        let rpc = pool_of(&stream);
        let mut sizer = RangeSizer::new(5_000, 100_000);
        let (state, result) = run_final(
            &db.pool,
            &rpc,
            &mut sizer,
            &deployment,
            &publisher,
            state,
            last.number,
        )
        .await;
        result.unwrap();
        let target = Target {
            dep: deployment.dep,
            chain_id: deployment.config.chain_id,
            book: deployment.config.book,
            book_start: deployment.book_start,
        };
        Moving {
            target,
            publisher,
            deployment,
            rpc,
            working: tokio::sync::Mutex::new((Some(state), sizer)),
        }
    }

    /// Commits the next block and publishes it (SYNC.md 6.2, 6.3).
    async fn publish_next(&self, db: &TestDb) {
        let mut working = self.working.lock().await;
        let (state, sizer) = &mut *working;
        let state_before = state.take().unwrap();
        let next = state_before.book().cursor().block + 1;
        let (after, result) = run_final(
            &db.pool,
            &self.rpc,
            sizer,
            &self.deployment,
            &self.publisher,
            state_before,
            next,
        )
        .await;
        result.unwrap();
        *state = Some(after);
    }

    /// The published view's block.
    fn block(&self) -> u64 {
        self.publisher.view().block
    }
}

/// Spec: API 1.3 (every value of a response comes from one view: a read of the served state that finds a block
/// published since the view drops what the response read and starts again at once from the published view)
#[tokio::test]
async fn a_read_whose_state_moved_starts_again_at_the_new_view() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let chain = Moving::new(&db, 1).await;
    let before = chain.block();
    let runs = AtomicUsize::new(0);
    let (chain, runs, db) = (&chain, &runs, &db);
    let (meta, served_block) = at_one_view(move |attempts| async move {
        let first = runs.fetch_add(1, Ordering::SeqCst) == 0;
        let view = || chain.publisher.view();
        let (meta, tx) =
            consistent(&db.pool, chain.target, view, Needs::Any, None, &attempts).await?;
        if first {
            // a block committed and published after the read's database snapshot, before its read of the served state
            chain.publish_next(db).await;
        }
        let served_block = at_view(&chain.publisher, &meta, |s| s.book().cursor().block)?;
        drop(tx);
        Ok((meta, served_block))
    })
    .await
    .unwrap();
    assert_eq!(runs.load(Ordering::SeqCst), 2, "started again once");
    assert_eq!(
        (meta.synced_block, served_block),
        (before + 1, before + 1),
        "the meta and the served state's values from the new view"
    );
}

/// Spec: API 1.3 (the database found apart from the view and the served state found moved spend the same 20 attempts;
/// after the 20th, `503 busy`), 1.5
#[tokio::test]
async fn a_state_that_moves_during_every_attempt_is_busy() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let chain = Moving::new(&db, 20).await;
    let (checks, publishes) = (AtomicUsize::new(0), AtomicUsize::new(0));
    let (chain, checks, publishes, db) = (&chain, &checks, &publishes, &db);
    let busy = at_one_view(move |attempts| async move {
        // every third check finds the database apart from the view
        let view = || {
            let mut view = (*chain.publisher.view()).clone();
            if checks.fetch_add(1, Ordering::SeqCst) % 3 == 2 {
                view.hash = B256::repeat_byte(0x77);
            }
            Arc::new(view)
        };
        let (meta, tx) =
            consistent(&db.pool, chain.target, view, Needs::Any, None, &attempts).await?;
        chain.publish_next(db).await;
        publishes.fetch_add(1, Ordering::SeqCst);
        at_view(&chain.publisher, &meta, |_| ())?;
        drop(tx);
        Ok(())
    });
    // a read that never ran out of attempts would go on for ever: bounded
    let busy = tokio::time::timeout(Duration::from_secs(60), busy)
        .await
        .expect("the attempts ran out")
        .unwrap_err();
    assert_eq!((busy.status, busy.code), (503, "busy"));
    assert_eq!(
        (
            checks.load(Ordering::SeqCst),
            publishes.load(Ordering::SeqCst)
        ),
        (20, 14),
        "20 checks, 6 of them apart, 14 matched and then moved"
    );
}

/// BSC's block interval in the live mode (SYNC.md 10.6: each block committed and published on its own).
const BSC_BLOCK: Duration = Duration::from_millis(450);
/// What a read spends between its consistent read and its read of the served state: a handler's queries.
const QUERIES: Duration = Duration::from_millis(30);
/// The reads, and how many run at once.
const READS: usize = 400;
const READERS: usize = 4;
/// The blocks published at most while they run.
const BLOCKS: u64 = 40;

/// Spec: API 1.3 (a read whose served state moved during it starts again from the new view: with a block published
/// every 0.45 s, as BSC's live mode does, about 30/450 of the reads see one published during them, and none answers
/// `503 busy`), 1.5; SYNC 10.6
#[tokio::test]
async fn reads_at_bscs_block_rate_are_never_busy() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let chain = Moving::new(&db, BLOCKS).await;
    let (done, runs, busy) = (
        AtomicBool::new(false),
        AtomicUsize::new(0),
        AtomicUsize::new(0),
    );
    let (chain, runs, db) = (&chain, &runs, &db);
    let publishing = async {
        for _ in 0..BLOCKS {
            tokio::time::sleep(BSC_BLOCK).await;
            if done.load(Ordering::SeqCst) {
                break;
            }
            chain.publish_next(db).await;
        }
    };
    let read = || {
        at_one_view(move |attempts| async move {
            runs.fetch_add(1, Ordering::SeqCst);
            let view = || chain.publisher.view();
            let (meta, tx) =
                consistent(&db.pool, chain.target, view, Needs::Any, None, &attempts).await?;
            tokio::time::sleep(QUERIES).await;
            let served_block = at_view(&chain.publisher, &meta, |s| s.book().cursor().block)?;
            drop(tx);
            Ok((meta.synced_block, served_block))
        })
    };
    let reader = || async {
        for _ in 0..READS / READERS {
            match read().await {
                Ok((synced, served)) => assert_eq!(synced, served, "one view"),
                Err(error) if error.code == "busy" => {
                    busy.fetch_add(1, Ordering::SeqCst);
                }
                Err(error) => panic!("{error}"),
            }
        }
    };
    let reading = async {
        futures_util::future::join_all((0..READERS).map(|_| reader())).await;
        done.store(true, Ordering::SeqCst);
    };
    tokio::time::timeout(Duration::from_secs(120), async {
        tokio::join!(publishing, reading)
    })
    .await
    .expect("the reads and the publishes ended");
    let (busy, moves) = (
        busy.load(Ordering::SeqCst),
        runs.load(Ordering::SeqCst) - READS,
    );
    assert_eq!(
        busy, 0,
        "{busy} of {READS} reads answered 503 busy; {moves} attempts found the state moved"
    );
    assert!(moves > 0, "no block was published during a read");
}
