//! A rollback of the tail in the database (SYNC.md 4.3; SCHEMA.md 6): a committed batch rolled back with its undo
//! records leaves the database as it was before the batch. And the tail's rows end with their finality (SCHEMA.md
//! 2.3, 6 step 6).

use alloy_primitives::{Address, B256};
use olobook_core::state::DeploymentState;
use olobook_core::state::rows::HistoryRows;
use olobook_core::state::types::Cursor;
use olobook_core::state::undo::UndoRecord;
use olobook_indexer::apply::{AppliedBlock, apply_blocks};
use olobook_indexer::fetch::Reader;
use olobook_indexer::fetch::sizer::RangeSizer;
use olobook_indexer::pipeline::batch::{Context, Deployment, run_final};
use olobook_indexer::pipeline::pending::Pending;
use olobook_indexer::pipeline::reorg;
use olobook_indexer::rpc::agree::Pool;
use olobook_indexer::store::cursor::{CursorStatus, Expected, NewCursor};
use olobook_indexer::store::rollback::{RollbackInput, rollback};
use olobook_indexer::store::write::{CommitInput, CommitOutcome, TailBlock, commit};
use olobook_indexer::store::{Held, undo};
use olobook_indexer::view::{PublishedView, Publisher};

use crate::sample_batch::{FIXTURE, assert_loads_back, first_start, pool_of};
use crate::support::fake_chain::{FakeChain, StreamBlock, read_stream};
use crate::support::pg::TestDb;

fn watched(state: &DeploymentState) -> Vec<Address> {
    let book = state.book();
    book.brokers()
        .map(|(clone, _)| *clone)
        .chain(book.strategies().map(|(strategy, _)| *strategy))
        .collect()
}

/// A deployment whose stream's first half is committed and final, and second half committed as tail blocks.
pub(crate) struct Tail {
    pub(crate) db: TestDb,
    pub(crate) deployment: Deployment,
    /// The state at the middle block, before the tail.
    pub(crate) before: DeploymentState,
    /// The state after the tail, its journal holding the tail's records.
    pub(crate) state: DeploymentState,
    pub(crate) applied: Vec<AppliedBlock>,
    /// The middle block's cursor.
    pub(crate) middle: Cursor,
}

impl Tail {
    /// The cursor `block` of `hash` and `time`, the finalized block the middle one.
    pub(crate) fn cursor(&self, block: u64, hash: B256, time: u64) -> NewCursor {
        NewCursor {
            block,
            hash,
            time,
            finalized_block: self.middle.finalized_block,
            finalized_hash: self.middle.finalized_hash,
            status: CursorStatus::Backfill,
            live_since_block: None,
        }
    }
}

/// The fixture's block 137: a `Take`, with the takes of 138 and the claim of 139 above it (tests/fixtures/devnet-head).
const TAKE_BLOCK: u64 = 137;

/// The stream's middle block committed and final, the blocks above it the tail.
async fn committed_tail() -> Option<Tail> {
    let stream = read_stream(&format!("{FIXTURE}/blocks.jsonl"));
    committed_tail_at(stream[stream.len() / 2].number).await
}

/// The stream up to `middle` committed and final, the blocks above it the tail.
async fn committed_tail_at(middle: u64) -> Option<Tail> {
    committed_tail_of(&read_stream(&format!("{FIXTURE}/blocks.jsonl")), middle).await
}

/// `stream` up to `middle` committed and final, the blocks above it the tail.
async fn committed_tail_of(stream: &[StreamBlock], middle: u64) -> Option<Tail> {
    let db = TestDb::new().await?;
    let last = stream.last().unwrap().number;
    let (mut tail, rpc, mut sizer) = final_up_to(db, stream, middle).await;
    tail.applied = apply_range(
        &rpc,
        &mut sizer,
        &tail.deployment,
        &mut tail.state,
        middle + 1,
        last,
    )
    .await;
    let head = tail.applied.last().unwrap();
    let expected = expected_at(&tail.deployment, middle, tail.middle.hash);
    let new = tail.cursor(head.number, head.hash, head.time);
    let held = Held::new(&tail.db.pool);
    let wrote_history = commit_applied(&held, &tail.state, &tail.applied, expected, new).await;
    assert!(wrote_history, "the second half wrote history");
    Some(tail)
}

/// `stream` up to `middle` committed and final in `db`, with no tail yet; the chain and the sizer to read on with.
pub(crate) async fn final_up_to(
    db: TestDb,
    stream: &[StreamBlock],
    middle: u64,
) -> (Tail, Pool<FakeChain>, RangeSizer) {
    let (deployment, state, view) = first_start(&db, stream).await;
    let publisher = Publisher::new(view, state.clone(), 3_600);
    let rpc = pool_of(stream);
    let mut sizer = RangeSizer::new(5_000, 100_000);
    let (state, result) = run_final(
        &db.pool,
        &rpc,
        &mut sizer,
        &deployment,
        &publisher,
        state,
        middle,
    )
    .await;
    result.unwrap();
    let tail = Tail {
        db,
        deployment,
        before: state.clone(),
        middle: *state.book().cursor(),
        state,
        applied: Vec::new(),
    };
    (tail, rpc, sizer)
}

/// Spec: SCHEMA 6 (a rollback: the fencing update moving the cursor back; the undo records' rows newest block first,
/// each an upsert of its previous row or a delete by its full key; the history and tail rows above the target
/// deleted), STATE 6.2, 7
#[tokio::test]
async fn a_rolled_back_batch_leaves_the_database_as_before() {
    let Some(mut tail) = committed_tail().await else {
        return;
    };
    let to = tail.middle;
    roll_back(&tail).await;
    assert_loads_back(&tail.db, &tail.deployment, &tail.before).await;
    assert_eq!(
        history_above(&tail.db, to.block).await,
        0,
        "no history or tail row above the target"
    );

    // the journal's own rollback reaches the same state
    tail.state.rollback_to(to.block).unwrap();
    assert_eq!(tail.state.hashes(), tail.before.hashes());
}

/// Spec: SCHEMA 6 (a rollback deletes the history rows above its target: the target's own rows, and those below it,
/// stay), SYNC 4.3
#[tokio::test]
async fn a_rollback_keeps_the_history_of_its_target_block() {
    let Some(tail) = committed_tail_at(TAKE_BLOCK).await else {
        return;
    };
    assert_eq!(tail.middle.block, TAKE_BLOCK);
    let kept = history_at_or_below(&tail.db, TAKE_BLOCK).await;
    assert!(kept.1 > 0, "the target block has a take");
    roll_back(&tail).await;
    assert_eq!(history_at_or_below(&tail.db, TAKE_BLOCK).await, kept);
    assert_eq!(history_above(&tail.db, TAKE_BLOCK).await, 0);
    assert_loads_back(&tail.db, &tail.deployment, &tail.before).await;
}

/// Spec: SCHEMA 2.3, 6 step 6 (the batch that finalizes tail blocks deletes their rows, the new finalized block's own
/// included; one row per applied block above it stays), SYNC 4.1
#[tokio::test]
async fn a_commit_that_finalizes_tail_blocks_deletes_their_rows() {
    let Some(tail) = committed_tail().await else {
        return;
    };
    let head = tail.applied.last().unwrap();
    let finalized = &tail.applied[tail.applied.len() / 2];
    let cursor = NewCursor {
        finalized_block: finalized.number,
        finalized_hash: finalized.hash,
        ..tail.cursor(head.number, head.hash, head.time)
    };
    let input = CommitInput {
        expected: expected_at(&tail.deployment, head.number, head.hash),
        cursor,
        history: &HistoryRows::default(),
        mismatches: &[],
        state: &[],
        tail: &[],
        delete_tail: true,
    };
    assert_eq!(
        commit(&Held::new(&tail.db.pool), &input).await.unwrap(),
        CommitOutcome::Committed
    );
    let rows: Vec<i64> =
        sqlx::query_scalar("SELECT block_number FROM tail_blocks ORDER BY block_number")
            .fetch_all(&tail.db.pool)
            .await
            .unwrap();
    let above: Vec<i64> = (tail.applied.iter())
        .filter(|block| block.number > finalized.number)
        .map(|block| i64::try_from(block.number).unwrap())
        .collect();
    assert!(!above.is_empty());
    assert_eq!(
        rows, above,
        "the tail rows above block {}",
        finalized.number
    );
}

/// Rolls the committed tail back to its middle block with the tail's undo records, newest first.
pub(crate) async fn roll_back(tail: &Tail) {
    let (head, to) = (tail.applied.last().unwrap(), tail.middle);
    let undo: Vec<(u64, UndoRecord)> = (tail.applied.iter())
        .map(|block| (block.number, tail.state.undo_record(block.number).unwrap()))
        .collect();
    let back = RollbackInput {
        expected: expected_at(&tail.deployment, head.number, head.hash),
        cursor: tail.cursor(to.block, to.hash, to.time),
        undo: &undo,
        earliest: (tail.applied.iter()).map(|block| block.time).min().unwrap(),
    };
    assert_eq!(
        rollback(&Held::new(&tail.db.pool), &back).await.unwrap(),
        CommitOutcome::Committed
    );
}

/// Each history table's rows at or below `block` (takes, fills, order events, batch updates), and the takes at
/// `block` itself.
async fn history_at_or_below(db: &TestDb, block: u64) -> (Vec<i64>, i64) {
    sqlx::query_as(
        "SELECT ARRAY[(SELECT count(*) FROM takes WHERE block_number <= $1), (SELECT count(*) FROM fills WHERE \
         block_number <= $1), (SELECT count(*) FROM order_events WHERE block_number <= $1), (SELECT count(*) FROM \
         batch_updates WHERE block_number <= $1)], (SELECT count(*) FROM takes WHERE block_number = $1)",
    )
    .bind(i64::try_from(block).unwrap())
    .fetch_one(&db.pool)
    .await
    .unwrap()
}

/// Spec: STATE 7 step 6 (the journal from `tail_blocks`, each row's undo oldest first), 6.2 (the record compressed
/// with zstd), 6.3 (a loaded journal rolls back as the one that recorded it); SCHEMA 2.3
#[tokio::test]
async fn a_committed_tail_loads_back_with_its_journal() {
    let Some(tail) = committed_tail().await else {
        return;
    };
    assert_loads_back(&tail.db, &tail.deployment, &tail.state).await;
    let mut conn = tail.db.pool.acquire().await.unwrap();
    let mut loaded =
        olobook_indexer::store::load::state(&mut conn, tail.deployment.dep, tail.deployment.config)
            .await
            .unwrap()
            .unwrap();
    for block in &tail.applied {
        assert_eq!(
            loaded.undo_record(block.number),
            tail.state.undo_record(block.number),
            "block {}",
            block.number
        );
    }
    loaded.rollback_to(tail.middle.block).unwrap();
    assert_eq!(loaded.hashes(), tail.before.hashes());
    assert_eq!(loaded.row_images(), tail.before.row_images());
}

/// The tail rows of `applied` (SCHEMA.md 2.3): each block's undo record from the journal, compressed.
fn tail_of(state: &DeploymentState, applied: &[AppliedBlock]) -> Vec<TailBlock> {
    applied
        .iter()
        .map(|block| {
            let record = state.undo_record(block.number).unwrap();
            TailBlock {
                number: block.number,
                hash: block.hash,
                parent_hash: block.parent_hash.unwrap_or(record.cursor.1),
                time: block.time,
                undo: undo::compress(&record).unwrap(),
            }
        })
        .collect()
}

/// Commits `applied` from `expected` to `cursor` as tail blocks on `held`, its state rows the core's, its history rows
/// the blocks' and its tail rows their undo records, without finalizing it; whether it wrote any history row.
pub(crate) async fn commit_applied(
    held: &Held,
    state: &DeploymentState,
    applied: &[AppliedBlock],
    expected: Expected,
    cursor: NewCursor,
) -> bool {
    let mut history = HistoryRows::default();
    for block in applied {
        history.extend(block.output.rows.clone());
    }
    let writes = state.row_writes(expected.block).unwrap();
    let tail = tail_of(state, applied);
    let input = CommitInput {
        expected,
        cursor,
        history: &history,
        mismatches: &[],
        state: &writes,
        tail: &tail,
        delete_tail: true,
    };
    assert_eq!(
        commit(held, &input).await.unwrap(),
        CommitOutcome::Committed
    );
    !history.order_events.is_empty() || !history.takes.is_empty()
}

/// The number of history and tail rows above `block`.
async fn history_above(db: &TestDb, block: u64) -> i64 {
    sqlx::query_scalar(
        "SELECT (SELECT count(*) FROM takes WHERE block_number > $1) + (SELECT count(*) FROM fills WHERE block_number > \
         $1) + (SELECT count(*) FROM order_events WHERE block_number > $1) + (SELECT count(*) FROM batch_updates WHERE \
         block_number > $1) + (SELECT count(*) FROM tail_blocks WHERE block_number > $1)",
    )
    .bind(i64::try_from(block).unwrap())
    .fetch_one(&db.pool)
    .await
    .unwrap()
}

/// The durable cursor at `block` of hash `hash`, this writer's.
pub(crate) fn expected_at(deployment: &Deployment, block: u64, hash: B256) -> Expected {
    Expected {
        dep: deployment.dep,
        epoch: deployment.epoch,
        block,
        hash,
    }
}

/// Reads the final part `from..=to` and applies its blocks to `state`.
pub(crate) async fn apply_range(
    rpc: &Pool<FakeChain>,
    sizer: &mut RangeSizer,
    deployment: &Deployment,
    state: &mut DeploymentState,
    from: u64,
    to: u64,
) -> Vec<AppliedBlock> {
    let reader = Reader {
        pool: rpc,
        config: &deployment.config,
        book_start: deployment.book_start,
    };
    let part = reader
        .final_part(sizer, &watched(state), from, to)
        .await
        .unwrap();
    apply_blocks(state, &part.blocks).unwrap()
}

/// Spec: SCHEMA 6 ("The time bound": the partitioned tables' rows above the target are deleted at or after the earliest
/// time of the blocks rolled back, which the rollback takes from the journal, never the target's time: a block older
/// than its parent leaves no row behind, the cursor's own block too, whose time no undo record holds), SYNC 4.3 step 2
#[tokio::test]
async fn a_rollback_deletes_the_rows_of_a_block_older_than_its_target() {
    let mut stream = read_stream(&format!("{FIXTURE}/blocks.jsonl"));
    let at = stream
        .iter()
        .position(|block| block.number == TAKE_BLOCK)
        .unwrap();
    let middle = stream[at - 1].clone();
    // the take's block, the last rolled back, 10 s older than the block it rests on: nothing on the HTTP path checks
    // block times; as the cursor's block, its time is the state's, the cursor of no undo record
    stream.truncate(at + 1);
    stream[at].time = middle.time - 10;
    let Some(mut tail) = committed_tail_of(&stream, middle.number).await else {
        return;
    };
    let cursor = *tail.state.book().cursor();
    let view = PublishedView {
        generation: tail.deployment.generation,
        block: cursor.block,
        hash: cursor.hash,
        time: cursor.time,
        finalized_block: cursor.finalized_block,
        status: CursorStatus::Backfill,
        chain_head: cursor.block,
    };
    let publisher = Publisher::new(view, tail.state.clone(), 3_600);
    let rpc = pool_of(&stream);
    let (held, months) = (
        Held::new(&tail.db.pool),
        olobook_indexer::store::partitions::Months::default(),
    );
    let context = Context {
        pool: &tail.db.pool,
        rpc: &rpc,
        deployment: &tail.deployment,
        publisher: &publisher,
        cancel: tokio_util::sync::CancellationToken::new(),
        held: &held,
        months: &months,
        pending: &Pending::default(),
    };
    let undone: Vec<u64> = tail.applied.iter().map(|block| block.number).collect();
    assert_eq!(undone, vec![TAKE_BLOCK]);
    assert!(
        history_above(&tail.db, middle.number).await > 0,
        "the take's rows before the rollback"
    );
    reorg::roll_back(
        &context,
        &mut tail.state,
        (middle.number, undone.as_slice()),
        CursorStatus::Backfill,
    )
    .await
    .unwrap();
    assert_eq!(history_above(&tail.db, middle.number).await, 0);
}
