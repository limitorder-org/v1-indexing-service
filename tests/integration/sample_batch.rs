//! The end-to-end sample of one batch (SYNC.md 6): a final range read from a provider, applied by olobook-core,
//! committed in one transaction, published to subscribers.

use alloy_primitives::{B256, U256, address};
use olobook_core::protocol::topics;
use olobook_core::state::{DeploymentConfig, DeploymentState};
use olobook_indexer::clock::SystemClock;
use olobook_indexer::config::{Finality, FinalityTag};
use olobook_indexer::fetch::sizer::RangeSizer;
use olobook_indexer::pipeline::batch::{Deployment, run_final};
use olobook_indexer::pipeline::first_start::{FIRST_EPOCH, from_start};
use olobook_indexer::rpc::Provider;
use olobook_indexer::rpc::agree::{Pool, Settings};
use olobook_indexer::store::cursor::CursorStatus;
use olobook_indexer::store::deployments::StartBlocks;
use olobook_indexer::view::{PublishedView, Publisher};
use serde_json::Value;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use crate::support::fake_chain::{FakeChain, StreamBlock, read_stream};
use crate::support::pg::TestDb;

pub(crate) const FIXTURE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/devnet-head");

/// The devnet's sources (tests/fixtures/devnet-head/meta.json).
pub(crate) fn devnet() -> DeploymentConfig {
    DeploymentConfig {
        chain_id: 31_337,
        book: address!("0xe7f1725e7734ce288f8367e1bb143e90bb3f0512"),
        router: Some(address!("0x610178da211fef7d417bc0e6fed39f05609ad788")),
        broker_factory: Some(address!("0xa513e6e4b8f2a923d98304ec87f64353c4d5c853")),
        flip_factory: Some(address!("0x2279b7a0a67db372996a5fab50d91eaa73d2ebe6")),
    }
}

fn logs_with(stream: &[StreamBlock], topic: B256) -> Vec<&Value> {
    let topic = format!("{topic:#x}");
    stream
        .iter()
        .flat_map(|block| block.logs.iter())
        .filter(|log| log["topics"][0].as_str() == Some(topic.as_str()))
        .collect()
}

/// A log's data word `i`.
fn data_word(log: &Value, i: usize) -> U256 {
    let data = alloy_primitives::hex::decode(log["data"].as_str().unwrap()).unwrap();
    U256::from_be_slice(&data[i * 32..(i + 1) * 32])
}

/// Spec: SYNC 2.3 (final part), 6.1 to 6.3 (apply, commit, publish), 7.1 (the constructor's settings row before the
/// first log); SCHEMA 6; EVENTS 4.1 (a market row per MarketListed, a token row per new address), 4.6 (a pool order row
/// per Placed), 4.7 (a claim row per Claimed), 4.11 (a take row per Take, a fill row per record); STATE 9.1 (each
/// published book hash equals the oracle's for the same block); API 4.3 (a block message per applied block)
#[tokio::test]
async fn a_final_range_is_read_applied_committed_and_published() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let stream = read_stream(&format!("{FIXTURE}/blocks.jsonl"));
    let last = stream.last().unwrap();
    let (deployment, state_before, view) = first_start(&db, &stream).await;
    let publisher = Publisher::new(view, state_before.clone(), 3_600);
    let mut subscriber = publisher.subscribe();
    let rpc = pool_of(&stream);
    let mut sizer = RangeSizer::new(5_000, 100_000);
    let (state_after, result) = run_final(
        &db.pool,
        &rpc,
        &mut sizer,
        &deployment,
        &publisher,
        state_before,
        last.number,
    )
    .await;
    let committed = result.unwrap();

    // One message per applied block: every block with a log, the last included; each book hash the oracle's.
    let oracle: Vec<Value> = std::fs::read_to_string(format!("{FIXTURE}/ts-book-hashes.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(committed.messages.len(), stream.len());
    for (message, expected) in committed.messages.iter().zip(&oracle) {
        assert_eq!(message.number, expected["block"].as_u64().unwrap());
        assert_eq!(
            format!("{:#x}", message.hash),
            expected["hash"].as_str().unwrap()
        );
        let book_hash = format!("{:#x}", message.book_hash);
        assert_eq!(
            book_hash,
            expected["bookHash"].as_str().unwrap(),
            "block {}",
            message.number
        );
    }
    for expected in &oracle {
        let received: Value = serde_json::from_str(&subscriber.recv().await.unwrap()).unwrap();
        assert_eq!(received["type"], "block");
        assert_eq!(received["bookHash"], expected["bookHash"]);
    }
    let finalized: Value = serde_json::from_str(&subscriber.recv().await.unwrap()).unwrap();
    assert_eq!(finalized["type"], "finalized");
    assert_eq!(finalized["block"].as_u64(), Some(last.number));
    assert_eq!(publisher.view().block, last.number);
    assert_eq!(state_after.book().cursor().block, last.number);

    assert_rows(&db, deployment.dep, &stream).await;
    assert_loads_back(&db, &deployment, &state_after).await;
}

/// The committed state, loaded back from the database (STATE.md 7, steps 1 to 5), is the state in memory: its
/// cursor, its hashes, every row image and its rows.
///
/// Spec: STATE 7, 9.1; SCHEMA 3, 6
pub(crate) async fn assert_loads_back(
    db: &TestDb,
    deployment: &Deployment,
    expected: &DeploymentState,
) {
    let mut conn = db.pool.acquire().await.unwrap();
    let loaded = olobook_indexer::store::load::state(&mut conn, deployment.dep, deployment.config)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(loaded.book().cursor(), expected.book().cursor());
    assert_eq!(loaded.hashes(), expected.hashes(), "full and book hashes");
    assert_eq!(loaded.row_images(), expected.row_images());
    assert_eq!(loaded.to_rows(), expected.to_rows());
}

/// The stream's deployment first-started (SYNC.md 7.1) from the book's deployment block, the stream's first, and the
/// view of its cursor.
pub(crate) async fn first_start(
    db: &TestDb,
    stream: &[StreamBlock],
) -> (Deployment, DeploymentState, PublishedView) {
    let config = devnet();
    let starts = devnet_starts(stream);
    let rpc = pool_of(stream);
    let started = from_start(&db.pool, &rpc, config, &starts).await.unwrap();
    let cursor = *started.state.book().cursor();
    let view = PublishedView {
        generation: started.row.generation,
        block: cursor.block,
        hash: cursor.hash,
        time: cursor.time,
        finalized_block: cursor.finalized_block,
        status: CursorStatus::Backfill,
        chain_head: cursor.block,
    };
    let deployment = Deployment {
        dep: started.row.dep,
        generation: started.row.generation,
        epoch: FIRST_EPOCH,
        config,
        book_start: starts.book,
    };
    (deployment, started.state, view)
}

/// The devnet's start blocks: every source from the stream's first block, which holds the book's first log.
pub(crate) fn devnet_starts(stream: &[StreamBlock]) -> StartBlocks {
    let first = stream[0].number;
    StartBlocks {
        book: first,
        router: Some(first),
        broker_factory: Some(first),
        flip_factory: Some(first),
    }
}

/// One agreeing provider serving `stream`.
pub(crate) fn pool_of(stream: &[StreamBlock]) -> Pool<FakeChain> {
    let settings = Settings {
        threshold: 1,
        quarantine: Duration::from_secs(60),
        max_head_age: u64::MAX,
        max_head_lag: u64::MAX,
        finality: Finality::Tag(FinalityTag::Finalized),
    };
    Pool::new(
        vec![Provider::new(0, FakeChain::new(stream.to_vec()))],
        settings,
        Arc::new(SystemClock),
    )
}

/// The rows of SCHEMA.md 3 and 4 the stream's logs write (EVENTS.md 4.1, 4.6, 4.7, 4.11).
async fn assert_rows(db: &TestDb, dep: i16, stream: &[StreamBlock]) {
    let last = stream.last().unwrap();
    let count = |sql: &'static str| {
        let pool = db.pool.clone();
        async move {
            sqlx::query_scalar::<_, i64>(sql)
                .bind(dep)
                .fetch_one(&pool)
                .await
                .unwrap()
        }
    };
    let cursor: (i64, Vec<u8>) =
        sqlx::query_as("SELECT block_number, block_hash FROM chain_cursor WHERE dep = $1")
            .bind(dep)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(cursor.0, i64::try_from(last.number).unwrap());
    assert_eq!(
        format!("0x{}", alloy_primitives::hex::encode(&cursor.1)),
        last.hash
    );

    let takes = logs_with(stream, topics::TAKE);
    let records: u64 = takes
        .iter()
        .map(|log| (data_word(log, 0) >> 8_usize).to::<u64>())
        .sum();
    assert_eq!(
        count("SELECT count(*) FROM takes WHERE dep = $1").await,
        i64::try_from(takes.len()).unwrap()
    );
    assert_eq!(
        count("SELECT count(*) FROM fills WHERE dep = $1").await,
        i64::try_from(records).unwrap()
    );
    let listings = logs_with(stream, topics::MARKET_LISTED);
    let tokens: BTreeSet<U256> = listings
        .iter()
        .flat_map(|log| [data_word(log, 0), data_word(log, 1)])
        .collect();
    assert_eq!(
        count("SELECT count(*) FROM markets WHERE dep = $1").await,
        i64::try_from(listings.len()).unwrap()
    );
    assert_eq!(
        count("SELECT count(*) FROM tokens WHERE dep = $1").await,
        i64::try_from(tokens.len()).unwrap()
    );
    let placed = logs_with(stream, topics::PLACED).len();
    assert_eq!(
        count("SELECT count(*) FROM pool_orders WHERE dep = $1").await,
        i64::try_from(placed).unwrap()
    );
    let claims = logs_with(stream, topics::CLAIMED).len();
    assert_eq!(
        count("SELECT count(*) FROM order_events WHERE dep = $1 AND kind = 0").await,
        i64::try_from(claims).unwrap()
    );
    assert_eq!(
        count("SELECT count(*) FROM book_settings WHERE dep = $1").await,
        1
    );
    assert_eq!(
        count("SELECT count(*) FROM tail_blocks WHERE dep = $1").await,
        0
    );
}
