//! A deployment's pipeline task when a block is too big for its providers (SYNC.md 2.3, "A block refused as too big";
//! 3.6): the block's logs and its receipts refused, the deployment pauses at the block with `block_too_big` (6.4), from
//! a catch-up round and from the live mode. A receipt is asked for eight times before that (2.5), so each test waits
//! out the backoff.

use olobook_indexer::config::{Finality, FinalityTag};
use olobook_indexer::pipeline::run::Ended;
use olobook_indexer::store::cursor::PauseRow;
use olobook_indexer::test_support::ManualClock;
use std::sync::Arc;

use crate::pipeline_failures::{assert_paused, row, run_with, until};
use crate::sample_batch::FIXTURE;
use crate::support::fake_chain::{StreamBlock, contiguous, read_stream};
use crate::support::pg::TestDb;
use crate::support::scripted::Scripted;

fn too_big_at(block: u64) -> Ended {
    Ended::Paused(PauseRow {
        reason: "block_too_big",
        at_block: Some(block),
        at_log: None,
    })
}

/// Spec: SYNC 3.6 (a block refused in every way by so many providers that fewer than `T` are left pauses the
/// deployment at once), 6.4 steps 1 to 3 (`block_too_big` at its block; the batch is not committed; the heartbeats say
/// `paused`, API 4.3)
#[tokio::test]
async fn a_final_block_too_big_for_its_providers_pauses_a_catch_up() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let stream = read_stream(&format!("{FIXTURE}/blocks.jsonl"));
    let clock = Arc::new(ManualClock::new_for_test(stream[0].time));
    let providers = [Scripted::new(&stream)];
    providers[0].refuse_block(136);
    let tag = Finality::Tag(FinalityTag::Finalized);
    let setup = ((providers.as_slice(), 1, tag), false);
    let (after, ended) = run_with(&db, &stream, setup, &clock, async |_| {}).await;
    assert_eq!(ended, too_big_at(136));
    assert_paused(&db, &after, &ended).await;
    assert_eq!(
        row(&db, after.dep).await.1,
        i64::try_from(stream[0].number - 1).unwrap(),
        "nothing committed"
    );
}

/// Spec: SYNC 3.6 (a read of the live mode follows the same rules, and its pause ends the live mode, 10.1), 6.4
/// (`block_too_big` at its block), 10.4
#[tokio::test]
async fn a_new_block_too_big_for_its_providers_pauses_the_live_mode() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let chain = contiguous(&read_stream(&format!("{FIXTURE}/blocks.jsonl")));
    // the live mode from 132; then block 133, the head, a book log in it
    let upto = |last: u64| -> Vec<StreamBlock> {
        (chain.iter().filter(|block| block.number <= last))
            .cloned()
            .collect()
    };
    let clock = Arc::new(ManualClock::new_for_test(chain[0].time));
    let providers = [Scripted::new(&upto(132))];
    let driver = async |dep: i16| {
        until(&db, dep, "the head", |(_, cursor)| *cursor == 132).await;
        crate::support::metrics::until_live_mode().await;
        providers[0].refuse_block(133);
        providers[0].serve(&upto(133));
    };
    let setup = ((providers.as_slice(), 1, Finality::Depth(2)), true);
    let (after, ended) = run_with(&db, &chain, setup, &clock, driver).await;
    assert_eq!(ended, too_big_at(133));
    assert_paused(&db, &after, &ended).await;
    assert_eq!(row(&db, after.dep).await.1, 132, "133 not applied");
}
