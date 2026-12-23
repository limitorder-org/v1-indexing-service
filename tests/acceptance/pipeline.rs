//! The pipeline's rounds on the acceptance chain (SYNC.md 2.1, 4, 5.1, 6): scenario B's chain (ACCEPTANCE.md 3) is
//! first-started, backfilled to the head and `live`, its newest blocks committed as tail blocks; `anvil_reorg` then
//! replaces block X with X', which the next round finds, rolls back to X's parent and replays. The state at X, and at
//! X' after the reorg, agrees with the book's own words at that block (STATE.md 9.2), and the block message of each
//! carries that state's book hash.

use alloy_primitives::B256;
use olobook_core::state::DeploymentState;
use olobook_indexer::fetch::sizer::RangeSizer;
use olobook_indexer::pipeline::batch::{Context, Deployment};
use olobook_indexer::pipeline::first_start::{FIRST_EPOCH, Started, from_start};
use olobook_indexer::pipeline::round::{Pipeline, Step};
use olobook_indexer::rpc::RpcTransport;
use olobook_indexer::store::cursor::CursorStatus;
use olobook_indexer::store::deployments::StartBlocks;
use olobook_indexer::verify;
use olobook_indexer::view::{PublishedView, Publisher};
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use crate::reads::{config, http, pool};
use crate::support::anvil::{Anvil, Fixture};
use crate::support::pg::TestDb;
use crate::support::recording::Shared;
use crate::support::service::Stepwise;

/// The state's book hash as a block message writes it (API.md 4.3).
fn book_hash(state: &DeploymentState) -> String {
    B256::from(state.hashes().book.to_be_bytes::<32>()).to_string()
}

/// Asserts the state agrees with the book at its cursor block (STATE.md 9.2).
async fn assert_the_chains<T: RpcTransport>(
    rpc: &olobook_indexer::rpc::agree::Pool<T>,
    fixture: &Fixture,
    state: &DeploymentState,
) {
    let at = state.book().cursor();
    let differences = verify::compare(rpc, config(fixture).book, state, at.hash)
        .await
        .unwrap();
    assert!(
        differences.is_empty(),
        "block {}: {differences:?}",
        at.block
    );
}

/// The deployment's start blocks (tests/acceptance/fixtures/deployment.json).
pub(crate) fn start_blocks(starts: &Value) -> StartBlocks {
    let at = |name: &str| starts[name].as_u64();
    StartBlocks {
        book: at("book").unwrap(),
        router: at("router"),
        broker_factory: at("brokerFactory"),
        flip_factory: at("flipFactory"),
    }
}

/// Scenario B up to block X (ACCEPTANCE.md 3): A1 to A7, `finalLag` empty blocks, then X with BX.place and BX.take.
pub(crate) async fn chain_up_to_x(fixture: &Fixture, chain: &Stepwise<'_>) -> u64 {
    let after = fixture.params["scenarioB"]["after"].as_str().unwrap();
    for label in fixture.params["scenarioA"].as_array().unwrap() {
        chain.send(fixture.step(label.as_str().unwrap())).await;
        if label == after {
            break;
        }
    }
    chain
        .mine(fixture.params["anvil"]["finalLag"].as_u64().unwrap())
        .await;
    // X's transactions are mined together, once the live processes serve the head
    chain.caught_up().await;
    let anvil = chain.anvil;
    anvil.automine(false).await;
    for label in ["BX.place", "BX.take"] {
        anvil.submit(fixture.step(label)).await;
    }
    anvil.mine(1).await;
    anvil.automine(true).await;
    anvil.head().await
}

/// Runs rounds until one is idle; every round's step.
pub(crate) async fn until_idle<T: RpcTransport>(
    pipeline: &mut Pipeline<'_, T>,
    state: DeploymentState,
) -> (DeploymentState, Vec<Step>) {
    let (state, steps, errors) = until_idle_tolerating(pipeline, state).await;
    assert!(errors.is_empty(), "rounds failed: {errors:?}");
    (state, steps)
}

/// Runs rounds until one is idle, a failed round retried; every round's step and every failure.
pub(crate) async fn until_idle_tolerating<T: RpcTransport>(
    pipeline: &mut Pipeline<'_, T>,
    mut state: DeploymentState,
) -> (DeploymentState, Vec<Step>, Vec<String>) {
    let (mut steps, mut errors) = (Vec::new(), Vec::new());
    for _ in 0..100 {
        let (next, step) = pipeline.step(state).await;
        state = next;
        match step {
            Ok(Step::Idle) => return (state, steps, errors),
            Ok(step) => steps.push(step),
            Err(error) => errors.push(error.to_string()),
        }
    }
    panic!("no idle round after 100: {steps:?} {errors:?}");
}

/// The block messages and rollbacks received, as (type, block, bookHash).
fn received(
    subscriber: &mut tokio::sync::broadcast::Receiver<std::sync::Arc<str>>,
) -> Vec<(String, u64, String)> {
    let mut out = Vec::new();
    while let Ok(text) = subscriber.try_recv() {
        let m: Value = serde_json::from_str(&text).unwrap();
        let kind = m["type"].as_str().unwrap().to_owned();
        let block = (m["number"].as_u64())
            .or(m["block"].as_u64())
            .or(m["toBlock"].as_u64())
            .unwrap();
        out.push((
            kind,
            block,
            m["bookHash"].as_str().unwrap_or_default().to_owned(),
        ));
    }
    out
}

/// Spec: SYNC 2.1 (ranges up to the head; idle at it; in backfill the next range read while one commits, its filters
/// with the earlier ranges' creations), 4.1 (tail blocks keep their rows and undo records), 4.2 (each
/// round checks the cursor block's hash), 4.3 (the fork point is the newest tail row the chain still has; the
/// rollback, then the `rollback` message, then the replay), 5.1 (`live` from the batch that ends at the head), 6.3;
/// SCHEMA 2.3, 6 step 6 (one tail row per block above the finalized block, none at or below it); ACCEPTANCE 1, 3;
/// STATE 9.2 (the state at X, then at X', is the book's at that block)
#[tokio::test]
async fn rounds_reach_live_and_roll_a_replaced_tail_block_back() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let Some(db) = TestDb::new().await else {
        return;
    };
    let x = chain_up_to_x(&fixture, &Stepwise::alone(&anvil)).await;
    let recording = Shared::new(http(&anvil.url));
    let rpc = pool(vec![recording.clone()], 1);
    let starts = start_blocks(&fixture.deployment["startBlocks"]);
    let started = from_start(&db.pool, &rpc, config(&fixture), &starts)
        .await
        .unwrap();
    let (deployment, publisher) = writer_of(&started, &starts);
    let mut subscriber = publisher.subscribe();
    let mut pipeline = Pipeline {
        context: Context {
            pool: &db.pool,
            rpc: &rpc,
            deployment: &deployment,
            publisher: &publisher,
            cancel: CancellationToken::new(),
            held: Box::leak(Box::new(olobook_indexer::store::Held::new(&db.pool))),
            months: Box::leak(Box::default()),
            pending: Box::leak(Box::default()),
        },
        // ranges of 4 blocks: the final blocks take several rounds, each read ahead of the batch before it, and A2's
        // clone is created in one range and logs in later ones (the discovery watermark, SYNC.md 2.1)
        sizer: RangeSizer::new(4, 4),
        status: CursorStatus::Backfill,
        reconcile_in_backfill: false,
        unavailable: false,
        concurrency: 4,
    };

    let (state, _) = until_idle(&mut pipeline, started.state).await;
    assert_eq!(
        (state.book().cursor().block, pipeline.status),
        (x, CursorStatus::Live)
    );
    // nothing is read ahead into the tail: the logs read by number end at the finalized block, the tail's are read by
    // hash (SYNC.md 2.1, 2.3)
    let finalized = rpc.finalized(x).await.unwrap().0;
    let by_number = recording.0.recorded();
    assert!(
        by_number.iter().all(|r| r.to <= finalized),
        "{by_number:?} past {finalized}"
    );
    // X, on the chain it is replaced from: the state is the book's, and X's message carries its book hash
    assert_the_chains(&rpc, &fixture, &state).await;
    let orphan = book_hash(&state);
    let published = received(&mut subscriber);
    let blocks: Vec<u64> = published
        .iter()
        .filter(|m| m.0 == "block")
        .map(|m| m.1)
        .collect();
    assert!(blocks.windows(2).all(|w| w[0] < w[1]), "{blocks:?}");
    assert_eq!(
        published.last().map(|m| (m.0.as_str(), m.1, m.2.as_str())),
        Some(("block", x, orphan.as_str()))
    );
    assert_live_with_tail_rows(&db, x).await;

    anvil.reorg(1, &[fixture.step("BX2.place")]).await;
    let (state, steps) = until_idle(&mut pipeline, state).await;
    assert_eq!(steps.first(), Some(&Step::RolledBack { to: x - 1 }));
    let after_reorg = received(&mut subscriber);
    assert_eq!(
        after_reorg.first().map(|m| (m.0.as_str(), m.1)),
        Some(("rollback", x - 1))
    );
    let replayed: Vec<(u64, &str)> = after_reorg
        .iter()
        .filter(|m| m.0 == "block")
        .map(|m| (m.1, m.2.as_str()))
        .collect();
    assert_the_chains(&rpc, &fixture, &state).await;
    let canonical = book_hash(&state);
    assert_eq!(replayed, vec![(x, canonical.as_str())], "X' alone");
    assert_ne!(orphan, canonical, "X' is not X");
    assert_replayed(&db, &deployment, &state, x).await;
}

/// The reference's state at `block` (ACCEPTANCE.md 1, "The reference"): the chain from the book's start applied up to
/// `block` by an in-process writer with no fault, in one final range, on a database of its own.
pub(crate) async fn reference_state_at(
    fixture: &Fixture,
    anvil: &Anvil,
    block: u64,
) -> DeploymentState {
    let db = TestDb::new().await.unwrap();
    let rpc = pool(vec![http(&anvil.url)], 1);
    let starts = start_blocks(&fixture.deployment["startBlocks"]);
    let started = from_start(&db.pool, &rpc, config(fixture), &starts)
        .await
        .unwrap();
    let (deployment, publisher) = writer_of(&started, &starts);
    let mut sizer = RangeSizer::new(100_000, 100_000);
    let (state, result) = olobook_indexer::pipeline::batch::run_final(
        &db.pool,
        &rpc,
        &mut sizer,
        &deployment,
        &publisher,
        started.state,
        block,
    )
    .await;
    result.unwrap();
    assert_eq!(
        state.book().cursor().block,
        block,
        "the reference at {block}"
    );
    state
}

/// The writer's deployment and publisher for a first-started deployment.
pub(crate) fn writer_of(started: &Started, starts: &StartBlocks) -> (Deployment, Publisher) {
    let cursor = *started.state.book().cursor();
    let view = PublishedView {
        generation: started.row.generation,
        block: cursor.block,
        hash: cursor.hash,
        time: cursor.time,
        finalized_block: cursor.finalized_block,
        status: CursorStatus::Backfill,
        chain_head: cursor.block,
    };
    let deployment = Deployment {
        dep: started.row.dep,
        generation: started.row.generation,
        epoch: FIRST_EPOCH,
        config: *started.state.config(),
        book_start: starts.book,
    };
    (
        deployment,
        Publisher::new(view, started.state.clone(), 3_600),
    )
}

/// The cursor is `live` since block `x`, and the tail rows are one per block above the finalized block up to `x`,
/// none at or below it (SYNC.md 4.1, 5.1; SCHEMA.md 2.3, 6 step 6).
async fn assert_live_with_tail_rows(db: &TestDb, x: u64) {
    let (status, live_since, finalized, rows, lowest, highest): (i16, Option<i64>, i64, i64, Option<i64>, Option<i64>) =
        sqlx::query_as(
            "SELECT c.status, c.live_since_block, c.finalized_number, count(t.block_number), min(t.block_number),
                    max(t.block_number)
               FROM chain_cursor c LEFT JOIN tail_blocks t ON t.dep = c.dep
              GROUP BY c.status, c.live_since_block, c.finalized_number",
        )
        .fetch_one(&db.pool)
        .await
        .unwrap();
    let x = i64::try_from(x).unwrap();
    assert_eq!((status, live_since), (1, Some(x)), "live since X");
    assert!(finalized < x, "X is a tail block");
    assert_eq!(
        (rows, lowest, highest),
        (x - finalized, Some(finalized + 1), Some(x)),
        "one tail row per block above the finalized block {finalized}"
    );
}

/// X's history went with X, X' read balances, and the database loads back to the replayed state (SYNC.md 4.3, 5.1;
/// STATE.md 7).
async fn assert_replayed(db: &TestDb, deployment: &Deployment, state: &DeploymentState, x: u64) {
    let takes_at_x: i64 = sqlx::query_scalar("SELECT count(*) FROM takes WHERE block_number = $1")
        .bind(i64::try_from(x).unwrap())
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(takes_at_x, 0, "X's take went with X; X' places only");
    // X' is a live batch: it read its pairs' balances at its last block (SYNC.md 5.1)
    let read_at_x: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM book_accounts WHERE read_block = $1 AND balance IS NOT NULL",
    )
    .bind(i64::try_from(x).unwrap())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(read_at_x > 0, "balances read at X'");
    let mut conn = db.pool.acquire().await.unwrap();
    let loaded = olobook_indexer::store::load::state(&mut conn, deployment.dep, deployment.config)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(loaded.hashes(), state.hashes());
    assert_eq!(loaded.row_images(), state.row_images());
}
