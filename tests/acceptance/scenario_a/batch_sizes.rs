//! Scenario A's batch-size invariance (ACCEPTANCE.md 2, "Invariances"): the chain applied in batches of every size
//! from 1 block to all blocks equals the reference run. The sizes are split over three tests, each a range of them
//! and each against a reference run of its own, so that no test runs long; together they hold every size, the last
//! ending at all blocks. A test runs four sizes at a time, the same fours as one test over every size would.

use alloy_primitives::B256;
use futures_util::future::join_all;
use olobook_indexer::fetch::sizer::RangeSizer;
use olobook_indexer::pipeline::batch::Context;
use olobook_indexer::pipeline::first_start::from_start;
use olobook_indexer::pipeline::round::Pipeline;
use olobook_indexer::store::cursor::CursorStatus;
use tokio_util::sync::CancellationToken;

use super::{Outcome, assert_equal, outcome, reference, replay_a};
use crate::pipeline::{start_blocks, until_idle, writer_of};
use crate::reads::{config, http, pool};
use crate::support::anvil::{Anvil, Fixture};
use crate::support::pg::TestDb;
use crate::support::service::Stepwise;

/// One in-process writer run of the chain with ranges of `size` blocks, to the head: its database and outcome.
async fn run_in_batches(fixture: &Fixture, url: &str, size: u32) -> (TestDb, Outcome) {
    let db = TestDb::new().await.unwrap();
    let rpc = pool(vec![http(url)], 1);
    let starts = start_blocks(&fixture.deployment["startBlocks"]);
    let started = from_start(&db.pool, &rpc, config(fixture), &starts)
        .await
        .unwrap();
    let (deployment, publisher) = writer_of(&started, &starts);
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
        sizer: RangeSizer::new(u64::from(size), u64::from(size)),
        status: CursorStatus::Backfill,
        reconcile_in_backfill: false,
        unavailable: false,
        concurrency: 4,
    };
    let (state, _) = until_idle(&mut pipeline, started.state).await;
    let ours = outcome(&db, fixture).await;
    // the state in memory is the state the database loads (STATE.md 7)
    assert_eq!(
        B256::from(state.hashes().full.to_be_bytes::<32>()),
        ours.full,
        "size {size}: memory and database"
    );
    (db, ours)
}

/// The chain applied in batches of every size from `first` to `last` blocks, or to all blocks with no `last`, four
/// sizes at a time, each run against the reference run. `first` is one more than a multiple of 4.
async fn sizes(first: u32, last: Option<u32>) {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    if TestDb::new().await.is_none() {
        return;
    }
    let head = replay_a(&fixture, &Stepwise::alone(&anvil)).await;
    let (_db, reference) = reference(&fixture, &anvil, head).await;
    let blocks = head - fixture.deployment["startBlocks"]["book"].as_u64().unwrap() + 1;
    let blocks = u32::try_from(blocks).unwrap();
    // only the last test reaches all blocks: a range below it ends below all blocks
    let last = last.map_or(blocks, |last| {
        assert!(
            last < blocks,
            "sizes to {last} of {blocks} blocks: the last test ends at all blocks"
        );
        last
    });
    let sizes: Vec<u32> = (first..=last).collect();
    for chunk in sizes.chunks(4) {
        // the runs' databases are dropped once all of them are done: a drop blocks the thread the other runs' commits
        // (their COPYs) are on (support/pg.rs)
        let runs = join_all(
            chunk
                .iter()
                .map(|size| run_in_batches(&fixture, &anvil.url, *size)),
        )
        .await;
        for (size, (_db, ours)) in chunk.iter().zip(&runs) {
            assert_equal(ours, &reference, &format!("batches of {size}"));
        }
    }
}

/// Spec: ACCEPTANCE 2 (Invariances: the chain applied in batches of every size from 1 block to all blocks equals the
/// reference run; here the sizes 1 to 24), 1; SYNC 2.2, 6.1
#[tokio::test]
async fn sizes_1_to_24_give_the_reference_state_and_tables() {
    sizes(1, Some(24)).await;
}

/// Spec: ACCEPTANCE 2 (Invariances: the chain applied in batches of every size from 1 block to all blocks equals the
/// reference run; here the sizes 25 to 48), 1; SYNC 2.2, 6.1
#[tokio::test]
async fn sizes_25_to_48_give_the_reference_state_and_tables() {
    sizes(25, Some(48)).await;
}

/// Spec: ACCEPTANCE 2 (Invariances: the chain applied in batches of every size from 1 block to all blocks equals the
/// reference run; here the sizes from 49 to all blocks), 1; SYNC 2.2, 6.1
#[tokio::test]
async fn sizes_49_to_all_blocks_give_the_reference_state_and_tables() {
    sizes(49, None).await;
}
