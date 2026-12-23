//! Pausing a deployment in the database (SYNC.md 6.4 step 2): a statement of its own, fenced by the writer's epoch,
//! never over a `resyncing` cursor; an `rpc_unavailable` pause lifted by the first round that agrees (SYNC.md 3.6).

use olobook_indexer::pipeline::pause::PauseReason;
use olobook_indexer::store::StoreError;
use olobook_indexer::store::cursor::{self, PauseRow};

use crate::sample_batch::{FIXTURE, first_start};
use crate::support::fake_chain::read_stream;
use crate::support::pg::TestDb;

type Status = (i16, Option<String>, Option<i64>, Option<i32>);

async fn status(db: &TestDb, dep: i16) -> Status {
    sqlx::query_as("SELECT status, paused_reason, paused_at_block, paused_at_log FROM chain_cursor WHERE dep = $1")
        .bind(dep)
        .fetch_one(&db.pool)
        .await
        .unwrap()
}

/// Spec: SYNC 6.4 step 2 (status 2 with the reason and the position, fenced, only `WHERE status <> 3`), 3.6 (an
/// `rpc_unavailable` pause resumes by itself, fenced; every other pause needs an operator; a lift that finds no pause,
/// an operator's `unpause` having lifted it, is no fence), 7.4
#[tokio::test]
async fn a_pause_is_fenced_spares_a_resync_and_only_rpc_unavailable_lifts_itself() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let stream = read_stream(&format!("{FIXTURE}/blocks.jsonl"));
    let (deployment, _, _) = first_start(&db, &stream).await;
    let (dep, epoch) = (deployment.dep, deployment.epoch);
    let mut conn = db.pool.acquire().await.unwrap();
    let decode = PauseRow {
        reason: "decode_error",
        at_block: Some(40),
        at_log: Some(3),
    };

    let fenced = cursor::pause(&mut conn, dep, epoch + 1, &decode).await;
    assert!(
        matches!(fenced, Err(StoreError::Fenced { .. })),
        "{fenced:?}"
    );
    assert!(cursor::pause(&mut conn, dep, epoch, &decode).await.unwrap());
    assert_eq!(
        status(&db, dep).await,
        (2, Some("decode_error".to_owned()), Some(40), Some(3))
    );
    assert!(
        !cursor::resume_rpc_unavailable(&mut conn, dep, epoch)
            .await
            .unwrap(),
        "an operator's pause stays"
    );

    assert!(
        cursor::pause(&mut conn, dep, epoch, &PauseReason::RpcUnavailable.row())
            .await
            .unwrap()
    );
    let fenced = cursor::resume_rpc_unavailable(&mut conn, dep, epoch + 1).await;
    assert!(
        matches!(fenced, Err(StoreError::Fenced { .. })),
        "{fenced:?}"
    );
    assert!(
        cursor::resume_rpc_unavailable(&mut conn, dep, epoch)
            .await
            .unwrap()
    );
    assert_eq!(
        status(&db, dep).await,
        (0, None, None, None),
        "back to backfill: never live"
    );
    assert!(
        !cursor::resume_rpc_unavailable(&mut conn, dep, epoch)
            .await
            .unwrap(),
        "no pause left to lift, as after an operator's unpause: not fenced"
    );

    sqlx::query("UPDATE chain_cursor SET status = 3 WHERE dep = $1")
        .bind(dep)
        .execute(&db.pool)
        .await
        .unwrap();
    assert!(
        !cursor::pause(&mut conn, dep, epoch, &PauseReason::DeepReorg.row())
            .await
            .unwrap()
    );
    assert_eq!(
        status(&db, dep).await,
        (3, None, None, None),
        "a resync is never paused over"
    );
}

/// The error PostgreSQL gives `sql`.
async fn refused(db: &TestDb, sql: &'static str) -> StoreError {
    StoreError::from(sqlx::query(sql).execute(&db.pool).await.unwrap_err())
}

/// Spec: SYNC 6.2 (an error of SQLSTATE class 22, 23 or 54, or a value that does not fit its column before it is sent,
/// refuses the batch's data; any other error is retried)
#[tokio::test]
async fn a_data_exception_a_constraint_and_a_limit_refuse_the_data() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    use olobook_indexer::pipeline::pause::refuses_data;
    // 22021: the text PostgreSQL cannot hold
    let zero = sqlx::query("SELECT $1::text")
        .bind("A\0B")
        .execute(&db.pool)
        .await
        .unwrap_err();
    assert!(refuses_data(&StoreError::from(zero)));
    assert!(refuses_data(&refused(&db, "SELECT 1 / 0").await));
    sqlx::query("CREATE TABLE refusing (n integer CHECK (n > 0))")
        .execute(&db.pool)
        .await
        .unwrap();
    assert!(refuses_data(
        &refused(&db, "INSERT INTO refusing VALUES (0)").await
    ));
    assert!(refuses_data(
        &refused(&db, "SELECT repeat('x', 1073741824)").await
    ));
    assert!(refuses_data(&StoreError::Column(
        "incarnation",
        "does not fit".to_owned()
    )));
    // a statement that does not parse (42601), a lost connection, a fenced writer: not the batch's data
    assert!(!refuses_data(&refused(&db, "SELEC 1").await));
    assert!(!refuses_data(&StoreError::Database(
        sqlx::Error::PoolTimedOut
    )));
    assert!(!refuses_data(&StoreError::Fenced { dep: 1, epoch: 1 }));
    assert_eq!(PauseReason::CommitRefused.as_str(), "commit_refused");
    assert_eq!(PauseReason::BlockTooBig.as_str(), "block_too_big");
}
