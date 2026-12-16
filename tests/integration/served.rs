//! The served state (SYNC.md 6.3, "Two states"; 7.5 step 3): the published messages, applied to the state they start
//! from, reach the writer's state; a message whose hashes are not the state's after it is refused and leaves the state
//! as it was.

use alloy_primitives::B256;
use olobook_indexer::fetch::sizer::RangeSizer;
use olobook_indexer::pipeline::batch::run_final;
use olobook_indexer::view::{Publisher, Served, ServedError};

use crate::sample_batch::{FIXTURE, first_start, pool_of};
use crate::support::fake_chain::read_stream;
use crate::support::pg::TestDb;

/// Spec: SYNC 7.5 step 3 (each block message applied from its logs, senders and token metadata; its state hash
/// checked), 6.3; API 4.3; STATE 9.1
#[tokio::test]
async fn messages_rebuild_the_writers_state_and_a_wrong_hash_is_refused() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let stream = read_stream(&format!("{FIXTURE}/blocks.jsonl"));
    let (deployment, start, view) = first_start(&db, &stream).await;
    let publisher = Publisher::new(view, start.clone(), 3_600);
    let rpc = pool_of(&stream);
    let mut sizer = RangeSizer::new(5_000, 100_000);
    let last = stream.last().unwrap().number;
    let (state, result) = run_final(
        &db.pool,
        &rpc,
        &mut sizer,
        &deployment,
        &publisher,
        start.clone(),
        last,
    )
    .await;
    let messages = result.unwrap().messages;

    let mut served = Served::new(start);
    let (head, tampered) = messages.split_at(messages.len() - 1);
    for message in head {
        served.apply(message).unwrap();
    }
    let before = served.state().hashes();
    let mut wrong = tampered[0].clone();
    wrong.full_hash = B256::repeat_byte(0xee);
    assert!(matches!(
        served.apply(&wrong),
        Err(ServedError::HashMismatch(_))
    ));
    assert_eq!(
        served.state().hashes(),
        before,
        "a refused message leaves the state as it was"
    );
    served.apply(&tampered[0]).unwrap();
    assert_eq!(served.state().hashes(), state.hashes());
    assert_eq!(publisher.served_hashes(), state.hashes());
}
