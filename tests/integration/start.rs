//! A writer's start of a deployment (SYNC.md 7.2 step 1, 7.3, 7.7): first start without a row; otherwise the epoch's
//! raise, the reducer version's check, the state loaded; `resyncing` not loaded; changed sources paused with
//! `config_changed`, and that pause lifted when the sources are set back.

use alloy_primitives::B256;
use olobook_core::state::DeploymentState;
use olobook_indexer::config::{self, ChainConfig};
use olobook_indexer::start::{At, Start, StartError, start, start_catching_up};
use olobook_indexer::store::cursor::CursorStatus;
use std::collections::BTreeMap;
use std::sync::Mutex;

use crate::sample_batch::{FIXTURE, pool_of};
use crate::support::fake_chain::read_stream;
use crate::support::pg::TestDb;

/// The devnet's chain in the config (tests/fixtures/devnet-head/meta.json), every source from block 2, the book's
/// deployment block; `router_start` the router's start block.
fn devnet_chain(router_start: u64) -> ChainConfig {
    let text = format!(
        r#"
[service]
[database]
url = "postgres://localhost/unused"
[[chains]]
chain_id = 31337
name = "devnet"
rpc_http = ["http://127.0.0.1:1"]
  [chains.book]
  address = "0xe7f1725e7734ce288f8367e1bb143e90bb3f0512"
  start_block = 2
  [chains.router]
  address = "0x610178da211fef7d417bc0e6fed39f05609ad788"
  start_block = {router_start}
  [chains.broker_factory]
  address = "0xa513e6e4b8f2a923d98304ec87f64353c4d5c853"
  start_block = 2
  [chains.flip_strategy_factory]
  address = "0x2279b7a0a67db372996a5fab50d91eaa73d2ebe6"
  start_block = 2
"#
    );
    let mut config = config::parse(&text, &BTreeMap::<String, String>::new()).unwrap();
    config.chains.remove(0)
}

/// No former follower's state (SYNC.md 7.3: any other process loads everything).
fn not_held(_: (u64, B256)) -> Option<(DeploymentState, i64)> {
    None
}

fn expect_running(start: Start) -> (i64, CursorStatus) {
    match start {
        Start::Running {
            deployment,
            status,
            unavailable: false,
            ..
        } => (deployment.epoch, status),
        other => panic!("not running: {other:?}"),
    }
}

/// Spec: SYNC 7.1 (no row: a first start, epoch 1), 7.2 step 1 (a start raises the epoch), 7.3 (the state loaded;
/// changed sources pause with `config_changed`; set back, the pause is lifted; `resyncing` is not loaded), 7.7 (another
/// reducer version: `reducer_mismatch`); SCHEMA 2.1
#[tokio::test]
async fn a_writer_starts_a_deployment_as_its_row_and_config_say() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let stream = read_stream(&format!("{FIXTURE}/blocks.jsonl"));
    let rpc = pool_of(&stream);
    let chain = devnet_chain(2);
    assert_eq!(
        expect_running(start(&db.pool, &rpc, &chain, &not_held).await.unwrap()),
        (1, CursorStatus::Backfill)
    );
    assert_eq!(
        expect_running(start(&db.pool, &rpc, &chain, &not_held).await.unwrap()),
        (2, CursorStatus::Backfill)
    );

    let changed = devnet_chain(3);
    match start(&db.pool, &rpc, &changed, &not_held).await.unwrap() {
        Start::Paused {
            reason, deployment, ..
        } => assert_eq!((reason.as_str(), deployment.epoch), ("config_changed", 3)),
        other => panic!("not paused: {other:?}"),
    }
    let status: i16 = sqlx::query_scalar("SELECT status FROM chain_cursor")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(status, 2);
    assert_eq!(
        expect_running(start(&db.pool, &rpc, &chain, &not_held).await.unwrap()),
        (4, CursorStatus::Backfill),
        "set back"
    );

    sqlx::query("UPDATE chain_cursor SET status = 3")
        .execute(&db.pool)
        .await
        .unwrap();
    assert!(matches!(
        start(&db.pool, &rpc, &chain, &not_held).await.unwrap(),
        Start::Resyncing { .. }
    ));
    sqlx::query("UPDATE chain_cursor SET status = 0, reducer_version = reducer_version + 1")
        .execute(&db.pool)
        .await
        .unwrap();
    assert!(matches!(
        start(&db.pool, &rpc, &chain, &not_held).await,
        Err(StartError::ReducerMismatch { .. })
    ));
}

/// Spec: SYNC 7.3 (a former follower whose book state is at exactly the cursor's block and hash, and of the deployment's
/// generation, keeps it, the rest loaded from the database; any other state is not kept: everything is loaded)
#[tokio::test]
async fn a_followers_state_at_the_cursor_is_kept_at_a_takeover() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let stream = read_stream(&format!("{FIXTURE}/blocks.jsonl"));
    let rpc = pool_of(&stream);
    let chain = devnet_chain(2);
    let Start::Running {
        state, deployment, ..
    } = start(&db.pool, &rpc, &chain, &not_held).await.unwrap()
    else {
        panic!("not running");
    };
    let cursor = *state.book().cursor();
    let generation = deployment.generation;
    let at_cursor = |held: (u64, B256)| {
        (held == (cursor.block, cursor.hash)).then(|| (state.clone(), generation))
    };
    match start(&db.pool, &rpc, &chain, &at_cursor).await.unwrap() {
        Start::Running {
            kept,
            state: adopted,
            ..
        } => {
            assert!(kept, "kept at the cursor");
            assert_eq!(adopted.hashes(), state.hashes());
        }
        other => panic!("not running: {other:?}"),
    }
    let elsewhere = |_: (u64, B256)| None::<(DeploymentState, i64)>;
    let Start::Running { kept, .. } = start(&db.pool, &rpc, &chain, &elsewhere).await.unwrap()
    else {
        panic!("not running");
    };
    assert!(!kept, "loaded from the database");
}

/// Spec: SYNC 7.3 (a former follower's book state of another generation is not kept, though it is at the cursor's block
/// and hash), 7.4 (a resync gives the deployment a new generation)
#[tokio::test]
async fn a_followers_state_of_another_generation_is_not_kept() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let stream = read_stream(&format!("{FIXTURE}/blocks.jsonl"));
    let rpc = pool_of(&stream);
    let chain = devnet_chain(2);
    let Start::Running {
        state, deployment, ..
    } = start(&db.pool, &rpc, &chain, &not_held).await.unwrap()
    else {
        panic!("not running");
    };
    let cursor = *state.book().cursor();
    let older = deployment.generation - 1;
    let of_another_generation =
        |held: (u64, B256)| (held == (cursor.block, cursor.hash)).then(|| (state.clone(), older));
    let Start::Running { kept, .. } = start(&db.pool, &rpc, &chain, &of_another_generation)
        .await
        .unwrap()
    else {
        panic!("not running");
    };
    assert!(!kept, "loaded from the database");
}

/// Spec: SYNC 7.8 (the successor's step 4: a deployment is followed until the state it follows is at the cursor its
/// epoch's raise returned; one with no row has none to reach: it is followed no longer before its first start, so one
/// that fails leaves nothing following it), 7.1
#[tokio::test]
async fn a_first_start_has_no_cursor_to_catch_up_to() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let stream = read_stream(&format!("{FIXTURE}/blocks.jsonl"));
    let chain = devnet_chain(2);
    let told: Mutex<Vec<At>> = Mutex::default();
    let catch_up = |at: At| -> futures_util::future::BoxFuture<'_, ()> {
        told.lock().unwrap().push(at);
        Box::pin(async {})
    };
    let begin = async |rpc: &_| {
        start_catching_up(&db.pool, rpc, (&chain, Some(1)), (&not_held, &catch_up)).await
    };
    // its provider has none of the blocks a first start reads
    assert!(matches!(
        begin(&pool_of(&[])).await,
        Err(StartError::FirstStart(_))
    ));
    assert_eq!(*told.lock().unwrap(), [None]);
    let rpc = pool_of(&stream);
    let Start::Running {
        state, deployment, ..
    } = begin(&rpc).await.unwrap()
    else {
        panic!("not running");
    };
    let cursor = *state.book().cursor();
    begin(&rpc).await.unwrap();
    assert_eq!(
        *told.lock().unwrap(),
        [
            None,
            None,
            Some(((cursor.block, cursor.hash), deployment.generation))
        ]
    );
}
