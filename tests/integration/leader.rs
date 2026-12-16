//! Becoming the writer (SYNC.md 7.2): the advisory lock elects one process per instance and is released with its
//! connection; the epoch raise fences an old writer's commits; the `instance_writer` row's epoch rises with each new
//! writer and fences its heartbeat.

use olobook_indexer::leader::Lock;
use olobook_indexer::store::StoreError;
use olobook_indexer::store::cursor::{self, CursorStatus, Expected, NewCursor};
use olobook_indexer::store::writer;
use tokio_util::sync::CancellationToken;

use crate::sample_batch::{FIXTURE, first_start};
use crate::support::fake_chain::read_stream;
use crate::support::pg::TestDb;

/// Spec: SYNC 7.2 (one process holds `pg_try_advisory_lock(k)` of an instance; the lock lives on its own connection
/// and is released when that connection closes; another instance's lock is another key)
#[tokio::test]
async fn one_process_holds_an_instances_lock_until_its_connection_closes() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let options = db.pool.connect_options();
    let first = Lock::try_acquire(&options, "prod").await.unwrap().unwrap();
    assert!(
        Lock::try_acquire(&options, "prod").await.unwrap().is_none(),
        "held by the first"
    );
    let other = Lock::try_acquire(&options, "other").await.unwrap();
    assert!(other.is_some(), "another instance's key");
    first.release().await.unwrap();
    let cancel = CancellationToken::new();
    let second = Lock::acquire(&options, "prod", &cancel).await.unwrap();
    assert!(second.is_some(), "granted once the first closed");
    let cancel = CancellationToken::new();
    cancel.cancel();
    assert!(
        Lock::acquire(&options, "prod", &cancel)
            .await
            .unwrap()
            .is_none(),
        "a cancelled wait ends"
    );
}

/// Spec: SYNC 7.2 step 1 (a new writer raises the epoch; no batch commits under an old epoch after the raise), 6.2
/// step 1; SCHEMA 6 step 1
#[tokio::test]
async fn a_raised_epoch_fences_the_old_writers_commit() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let stream = read_stream(&format!("{FIXTURE}/blocks.jsonl"));
    let (deployment, state, _) = first_start(&db, &stream).await;
    let at = *state.book().cursor();
    let mut conn = db.pool.acquire().await.unwrap();
    let raised = cursor::raise_epoch(&mut conn, deployment.dep)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (raised.block, raised.hash, raised.epoch),
        (at.block, at.hash, deployment.epoch + 1)
    );
    assert!(
        cursor::raise_epoch(&mut conn, deployment.dep + 1)
            .await
            .unwrap()
            .is_none(),
        "no such deployment"
    );

    let new = NewCursor {
        block: at.block,
        hash: at.hash,
        time: at.time,
        finalized_block: at.finalized_block,
        finalized_hash: at.finalized_hash,
        status: CursorStatus::Backfill,
        live_since_block: None,
    };
    let expected = |epoch: i64| Expected {
        dep: deployment.dep,
        epoch,
        block: at.block,
        hash: at.hash,
    };
    let mut tx = db.pool.begin().await.unwrap();
    let old = cursor::compare_and_set(&mut tx, &expected(deployment.epoch), &new).await;
    assert!(matches!(old, Err(StoreError::Fenced { .. })), "{old:?}");
    drop(tx);
    let mut tx = db.pool.begin().await.unwrap();
    cursor::compare_and_set(&mut tx, &expected(raised.epoch), &new)
        .await
        .unwrap();
    tx.rollback().await.unwrap();
}

/// Spec: SCHEMA 2.4 (upserted with epoch one more than the row's, 1 for a new row; the heartbeat set by the writer);
/// SYNC 7.2 step 2
#[tokio::test]
async fn each_new_writer_raises_the_instances_epoch() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let mut conn = db.pool.acquire().await.unwrap();
    let first = writer::register(&mut conn, "prod", "http://10.0.0.1:8080")
        .await
        .unwrap();
    assert_eq!(first, 1);
    assert!(writer::heartbeat(&mut conn, "prod", first).await.unwrap());
    let second = writer::register(&mut conn, "prod", "http://10.0.0.2:8080")
        .await
        .unwrap();
    assert_eq!(second, 2);
    assert!(
        !writer::heartbeat(&mut conn, "prod", first).await.unwrap(),
        "the old writer's beat is fenced"
    );
    assert!(writer::heartbeat(&mut conn, "prod", second).await.unwrap());
    let endpoint: String =
        sqlx::query_scalar("SELECT endpoint FROM instance_writer WHERE instance = 'prod'")
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(endpoint, "http://10.0.0.2:8080");
}
