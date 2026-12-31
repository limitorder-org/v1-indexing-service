//! A deployment's first start (SYNC.md 7.1): what it writes from the book's deployment block, and that a start block
//! that is not the deployment block writes nothing.

use alloy_primitives::{Address, B256};
use olobook_core::protocol::topics;
use olobook_indexer::fetch::once::OnceError;
use olobook_indexer::pipeline::first_start::{FirstStartError, from_start};
use serde_json::Value;

use crate::sample_batch::{FIXTURE, devnet, devnet_sources, pool_of};
use crate::support::fake_chain::{StreamBlock, read_stream};
use crate::support::pg::TestDb;

/// Every current-state table but `book_settings` (SCHEMA.md 3).
const OTHER_STATE_TABLES: [&str; 15] = [
    "pair_defaults",
    "tokens",
    "markets",
    "market_versions",
    "warm_ranges",
    "pool_orders",
    "batch_slots",
    "batch_orders",
    "book_accounts",
    "fee_pots",
    "brokers",
    "broker_delegates",
    "hosting_totals",
    "flip_strategies",
    "wallet_hourly",
];

async fn count(db: &TestDb, table: &str) -> i64 {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT count(*) FROM {table}")))
        .fetch_one(&db.pool)
        .await
        .unwrap()
}

/// Spec: SYNC 7.1 (phase 2: the deployments row, chain_cursor at the block before the book's deployment block with
/// that block's hash and time, status backfill, epoch 1; the constructor's settings row, the deployer as owner),
/// 2.4 (the deployer: the sender of the book's first log's transaction); SCHEMA 2.1 (the history coverage of a replay
/// from the book's start: book_start_block and its parent's time); EVENTS 4.16
#[tokio::test]
async fn a_first_start_writes_the_deployment_its_cursor_and_the_settings_row() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let stream = read_stream(&format!("{FIXTURE}/blocks.jsonl"));
    let meta: Value =
        serde_json::from_str(&std::fs::read_to_string(format!("{FIXTURE}/meta.json")).unwrap())
            .unwrap();
    let deployer: Address = meta["deployer"].as_str().unwrap().parse().unwrap();
    let first = &stream[0];
    // the fake chain's header of the block before the stream's first: one second before it
    let parent_time = first.time - 1;
    let started = from_start(
        &db.pool,
        &pool_of(&stream),
        (devnet(), devnet_sources()),
        first.number,
    )
    .await
    .unwrap();

    let deployment: (i16, i64, i64, i64) = sqlx::query_as(
        "SELECT dep, book_start_block, history_from_block, extract(epoch FROM history_from_time)::bigint
           FROM deployments",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let start = i64::try_from(first.number).unwrap();
    assert_eq!(
        deployment,
        (
            started.row.dep,
            start,
            start,
            i64::try_from(parent_time).unwrap()
        )
    );
    let cursor: (i64, Vec<u8>, i64, i64, Vec<u8>, i64, i16) = sqlx::query_as(
        "SELECT block_number, block_hash, extract(epoch FROM block_time)::bigint, finalized_number, finalized_hash,
                epoch, status
           FROM chain_cursor WHERE dep = $1",
    )
    .bind(started.row.dep)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let parent: B256 = first.parent_hash.parse().unwrap();
    let parent_bytes = parent.to_vec();
    assert_eq!(
        cursor,
        (
            start - 1,
            parent_bytes.clone(),
            i64::try_from(parent_time).unwrap(),
            start - 1,
            parent_bytes,
            1,
            0
        )
    );

    let settings: (Vec<u8>, Option<Vec<u8>>) =
        sqlx::query_as("SELECT owner, pending_owner FROM book_settings WHERE dep = $1")
            .bind(started.row.dep)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(settings, (deployer.to_vec(), None));
    for table in OTHER_STATE_TABLES {
        assert_eq!(count(&db, table).await, 0, "{table} is empty");
    }
}

/// A block of the stream whose parent is in the stream (so its header can be read) and whose first book log is not
/// the constructor's.
fn not_a_deployment_block(stream: &[StreamBlock]) -> u64 {
    let book = format!("{:#x}", devnet().book);
    let fee_recipient = format!("{:#x}", topics::FEE_RECIPIENT_SET);
    stream
        .windows(2)
        .find(|pair| {
            let first_book_log = pair[1]
                .logs
                .iter()
                .find(|log| log["address"].as_str() == Some(book.as_str()));
            pair[1].number == pair[0].number + 1
                && first_book_log
                    .is_some_and(|log| log["topics"][0].as_str() != Some(&fee_recipient))
        })
        .map(|pair| pair[1].number)
        .unwrap()
}

/// Spec: SYNC 7.1 (a book_start_block whose first book log is not a FeeRecipientSet is not the book's deployment
/// block: the start fails, and a stop before the commit leaves no row); CONFIG 3.4
#[tokio::test]
async fn a_start_block_that_is_not_the_deployment_block_writes_nothing() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let stream = read_stream(&format!("{FIXTURE}/blocks.jsonl"));
    let block = not_a_deployment_block(&stream);
    let deployment = (devnet(), devnet_sources());
    let error = from_start(&db.pool, &pool_of(&stream), deployment, block)
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            FirstStartError::Read(OnceError::NotDeploymentBlock { block: b, .. }) if b == block
        ),
        "{error}"
    );
    for table in ["deployments", "chain_cursor", "book_settings"] {
        assert_eq!(count(&db, table).await, 0, "{table} is empty");
    }
}

/// Spec: SYNC 7.1 (the start fails when the current router, BrokerFactory or FlipStrategyFactory of the configuration
/// does not answer as 7.9's table asks of one that is to become current; it writes nothing), 7.9 (a
/// FlipStrategyFactory's `brokerFactory()`, the one it is listed with)
#[tokio::test]
async fn a_current_factory_that_serves_another_writes_nothing() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let stream = read_stream(&format!("{FIXTURE}/blocks.jsonl"));
    let mut sources = devnet_sources();
    let another = Address::repeat_byte(0xbf);
    sources.broker_factories.push(another);
    sources.flip_factories[0].broker_factory = another;
    let (serves, factory) = (
        sources.broker_factories[0],
        sources.flip_factories[0].address,
    );
    let deployment = (devnet(), sources);
    let error = from_start(&db.pool, &pool_of(&stream), deployment, stream[0].number)
        .await
        .unwrap_err();
    let said = format!("brokerFactory() {serves}");
    assert!(
        matches!(&error, FirstStartError::Sources { contract, answered }
            if (*contract, answered) == (factory, &said)),
        "{error}"
    );
    for table in ["deployments", "chain_cursor", "book_settings"] {
        assert_eq!(count(&db, table).await, 0, "{table} is empty");
    }
}
