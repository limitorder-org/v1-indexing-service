//! The database changes of the live mode (SCHEMA.md 5, 6; SYNC.md 6.2, 10.6): the month cache, remembered only once its
//! partitions committed; the `tail_blocks` delete, run only by a commit that moves `fc` or the writer's first; the
//! commits on the task's own connection.

use alloy_primitives::B256;
use olobook_indexer::fetch::plan::Contracts;
use olobook_indexer::fetch::sizer::RangeSizer;
use olobook_indexer::pipeline::batch::{self, Context, Mode, Plan};
use olobook_indexer::pipeline::pending::Pending;
use olobook_indexer::store::Held;
use olobook_indexer::store::partitions::{Month, Months, ensure_cached};
use olobook_indexer::view::Publisher;
use std::collections::BTreeSet;
use tokio_util::sync::CancellationToken;

use crate::sample_batch::{FIXTURE, first_start, pool_of};
use crate::support::fake_chain::{contiguous, read_stream};
use crate::support::pg::TestDb;

async fn exists(db: &TestDb, relation: &str) -> bool {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_class WHERE relname = $1)")
        .bind(relation)
        .fetch_one(&db.pool)
        .await
        .unwrap()
}

/// Spec: SCHEMA 5 ("The month cache": a month is remembered only once its transaction has committed; a month not
/// remembered is ensured again)
#[tokio::test]
async fn a_month_is_remembered_only_once_its_partitions_committed() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let january = Month {
        year: 2030,
        month: 1,
    };
    // a partition of another name over January's range: creating January's fails until it is gone
    sqlx::query(
        "CREATE TABLE takes_in_the_way PARTITION OF takes FOR VALUES FROM ('2030-01-01 00:00:00+00') TO ('2030-01-02 00:00:00+00')",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    let (held, months) = (Held::new(&db.pool), Months::default());
    let wanted = BTreeSet::from([january]);
    assert!(ensure_cached(&held, &months, &wanted).await.is_err());
    assert_eq!(months.missing(&wanted), wanted, "not remembered");
    sqlx::query("DROP TABLE takes_in_the_way")
        .execute(&db.pool)
        .await
        .unwrap();
    ensure_cached(&held, &months, &wanted).await.unwrap();
    assert!(exists(&db, "takes_y2030m01").await);
    assert!(months.missing(&wanted).is_empty(), "remembered");
}

/// Counts the statements that delete from `tail_blocks`, however many rows each deletes.
async fn count_tail_deletes(db: &TestDb) {
    for statement in [
        "CREATE TABLE tail_deletes (n integer NOT NULL)",
        "CREATE FUNCTION count_tail_delete() RETURNS trigger LANGUAGE plpgsql AS \
         $$ BEGIN INSERT INTO tail_deletes VALUES (1); RETURN NULL; END $$",
        "CREATE TRIGGER count_tail_delete AFTER DELETE ON tail_blocks FOR EACH STATEMENT \
         EXECUTE FUNCTION count_tail_delete()",
    ] {
        sqlx::query(statement).execute(&db.pool).await.unwrap();
    }
}

async fn tail_deletes(db: &TestDb) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM tail_deletes")
        .fetch_one(&db.pool)
        .await
        .unwrap()
}

/// Spec: SCHEMA 6 step 6 (the `tail_blocks` delete runs only in a commit that moves the finalized block, and in the
/// writer's first commit of a deployment, which does not know whether its predecessor's last commit moved it: a row
/// its predecessor left at or below `fc` goes with that first commit, though it leaves `fc` where it is), SYNC 10.6
#[tokio::test]
async fn tail_rows_are_deleted_only_when_fc_moves() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let stream = contiguous(&read_stream(&format!("{FIXTURE}/blocks.jsonl")));
    let (deployment, state, view) = first_start(&db, &stream).await;
    count_tail_deletes(&db).await;
    let rpc = pool_of(&stream);
    let publisher = Publisher::new(view, state.clone(), 3_600);
    let (held, months) = (Held::new(&db.pool), Months::default());
    let context = Context {
        pool: &db.pool,
        rpc: &rpc,
        deployment: &deployment,
        contracts: Contracts::of(&state),
        publisher: &publisher,
        cancel: CancellationToken::new(),
        held: &held,
        months: &months,
        pending: &Pending::default(),
    };
    let hash = |number: u64| -> B256 {
        let block = stream.iter().find(|block| block.number == number).unwrap();
        block.hash.parse().unwrap()
    };
    let mut sizer = RangeSizer::new(5_000, 100_000);
    let mut state = state;
    let mut deletes = Vec::new();
    // the first commit, fc 10; fc stays at 10; fc moves to 25
    for (to, finalized) in [(20, 10), (30, 10), (40, 25)] {
        let plan = Plan {
            to,
            finalized: (finalized, hash(finalized)),
            at_head: false,
            head: to,
        };
        let (next, result) = batch::run(&context, &mut sizer, state, plan, Mode::BACKFILL).await;
        state = next;
        result.unwrap();
        deletes.push(tail_deletes(&db).await);
    }
    assert_eq!(deletes, vec![1, 1, 2]);
    assert_eq!(tail_rows(&db).await, (26..=40).collect::<Vec<i64>>());

    // a row at or below fc that a predecessor left: block 26's row as block 24's
    sqlx::query(
        "INSERT INTO tail_blocks (dep, block_number, block_hash, parent_hash, block_time, undo) SELECT dep, 24, \
         block_hash, parent_hash, block_time, undo FROM tail_blocks WHERE block_number = 26",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    assert_eq!(tail_rows(&db).await.first(), Some(&24));
    // the next writer's first commit, fc still 25
    let next_writer = Held::new(&db.pool);
    let context = Context {
        held: &next_writer,
        ..context
    };
    let plan = Plan {
        to: 50,
        finalized: (25, hash(25)),
        at_head: false,
        head: 50,
    };
    let (_, result) = batch::run(&context, &mut sizer, state, plan, Mode::BACKFILL).await;
    result.unwrap();
    assert_eq!(tail_deletes(&db).await, 3, "the first commit deletes");
    assert_eq!(tail_rows(&db).await, (26..=50).collect::<Vec<i64>>());
}

async fn tail_rows(db: &TestDb) -> Vec<i64> {
    sqlx::query_scalar("SELECT block_number FROM tail_blocks ORDER BY 1")
        .fetch_all(&db.pool)
        .await
        .unwrap()
}
