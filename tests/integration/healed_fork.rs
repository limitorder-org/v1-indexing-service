//! A reorg the chain undoes before the writer looks for its fork point (SYNC.md 4.2, 4.3 step 1): `run::run` on the
//! devnet stream against a scripted provider that names another branch's cursor block once, then the chain's again.

use olobook_indexer::config::{Finality, FinalityTag};
use olobook_indexer::pipeline::run::Ended;
use olobook_indexer::test_support::ManualClock;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

use crate::pipeline_failures::{run_until, until};
use crate::sample_batch::FIXTURE;
use crate::support::fake_chain::{FakeChain, read_stream};
use crate::support::pg::TestDb;
use crate::support::scripted::{Scripted, forked, grown};

/// Spec: SYNC 4.3 step 1 (a round that found the cursor block replaced, whose walk then finds the chain holding it
/// again, with the hash the writer holds, rolls nothing back and writes nothing: the next round starts over and the
/// deployment syncs on), 4.2 (the cursor's check at the start of every round)
#[tokio::test]
async fn a_reorg_undone_before_its_fork_point_is_found_rolls_nothing_back() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let stream = read_stream(&format!("{FIXTURE}/blocks.jsonl"));
    let last = stream.last().unwrap().number;
    let clock = Arc::new(ManualClock::new_for_test(stream[0].time));
    let scripted = Scripted::new(&stream);
    // the cursor stays in the tail, above the finalized block
    scripted.set_finality_lag(3);
    let providers = [scripted.clone()];
    let cancel = CancellationToken::new();
    let driver = async |dep: i16| {
        let head = i64::try_from(last).unwrap();
        until(&db, dep, "live at the head", |(r, block)| {
            r.0 == 1 && *block == head
        })
        .await;
        let other = FakeChain::new(forked(&stream, last)).header(&json!(format!("{last:#x}")));
        scripted.answer_header_once(last, other);
        while scripted.header_once_pending() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        scripted.serve(&grown(&stream));
        until(&db, dep, "synced on", |(r, block)| {
            r.0 == 1 && *block == head + 1
        })
        .await;
        cancel.cancel();
    };
    let tag = Finality::Tag(FinalityTag::Finalized);
    let (after, ended) = run_until(
        &db,
        &stream,
        ((&providers, 1, tag), false),
        (&clock, &cancel),
        driver,
    )
    .await;
    assert_eq!(ended, Ended::Cancelled);
    assert_eq!(after.publisher.rollbacks(), 0, "no rollback published");
}
