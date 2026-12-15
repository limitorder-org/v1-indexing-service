//! `Fz`'s hash in the live mode (SYNC.md 3.4): each time the timer's `Fz` moves to a block at or below the cursor, its
//! hash is compared with the deployment's at that number, and another hash, a fork nothing else saw, goes to the
//! rollback handler (10.5). On the devnet chain laid on consecutive numbers, driven by a scripted head source.

use alloy_primitives::B256;
use olobook_indexer::pipeline::run::Ended;
use std::time::{Duration, Instant};

use crate::live::{devnet_chain, harness, until_cursor};
use crate::support::fake_chain::StreamBlock;
use crate::support::pg::TestDb;
use crate::support::scripted::forked;

fn at(chain: &[StreamBlock], number: u64) -> usize {
    chain
        .iter()
        .position(|block| block.number == number)
        .unwrap()
}

fn hash_of(block: &StreamBlock) -> B256 {
    block.hash.parse().unwrap()
}

/// The durable cursor's hash.
async fn cursor_hash(db: &TestDb, dep: i16) -> B256 {
    let hash: Vec<u8> = sqlx::query_scalar("SELECT block_hash FROM chain_cursor WHERE dep = $1")
        .bind(dep)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    B256::from_slice(&hash)
}

/// Waits until the durable cursor's hash is `hash`, at most 20 s.
async fn while_not_at(db: &TestDb, dep: i16, hash: B256) {
    let start = Instant::now();
    while cursor_hash(db, dep).await != hash && start.elapsed() < Duration::from_secs(20) {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Spec: SYNC 3.4 (an `Fz` at or below the cursor on another hash than the journal's is a fork nothing else saw: the
/// rollback handler takes it, 10.5, and the deployment goes on along the chain's branch, here with no head pushed)
#[tokio::test]
async fn an_fz_on_another_hash_goes_to_the_rollback_handler() {
    let chain = devnet_chain();
    let caught = at(&chain, 20);
    let Some(mut h) = harness(&chain, caught, "").await else {
        return;
    };
    let state = h.take_state();
    let last = at(&chain, 30);
    let fork = forked(&chain[..=last], 24);
    let (h, chain, fork) = (&h, &chain, &fork);
    let ended = h
        .run((state, None), |cancel| async move {
            until_cursor(&h.db, h.deployment.dep, chain[caught].number).await;
            h.subscribed().await;
            // fc stays below the cursor while the chain grows to 30
            h.scripted.set_finality_lag(15);
            for index in caught + 1..=last {
                h.grow(chain, index);
                until_cursor(&h.db, h.deployment.dep, chain[index].number).await;
            }
            // the provider's chain is another from 24 on and no head says so: its finalized block 25 is on it
            h.scripted.serve(fork);
            h.scripted.set_finality_lag(5);
            while_not_at(&h.db, h.deployment.dep, hash_of(&fork[last])).await;
            cancel.cancel();
        })
        .await;
    assert_eq!(ended.unwrap(), Ended::Cancelled);
    assert_eq!(
        cursor_hash(&h.db, h.deployment.dep).await,
        hash_of(&fork[last])
    );
}
