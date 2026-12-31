//! Every current-state table through the database (SCHEMA.md 3; STATE.md 7): scenario A of the acceptance chain
//! (`tests/acceptance/expected/oracle/a/`, the stream the SDK's `fetch-stream.mjs` fetched from it) first-started,
//! applied, committed and loaded back, the loaded state the state in memory; and the tables scenario A leaves empty
//! written, read back and deleted.

use alloy_primitives::{Address, B256};
use olobook_core::protocol::ids::{MarketId, Pos, Tick, VersionNo};
use olobook_core::state::encoding::{Encode, encode};
use olobook_core::state::tables::rows::{PairDefaultRow, WarmRangeRow};
use olobook_core::state::tables::{RowWrite, StateRows, Table};
use olobook_core::state::types::{Broker, FlipPair, FlipStrategy};
use olobook_core::state::{DeploymentConfig, DeploymentState, Sources};
use olobook_indexer::fetch::sizer::RangeSizer;
use olobook_indexer::pipeline::batch::{Deployment, run_final};
use olobook_indexer::pipeline::first_start::{FIRST_EPOCH, from_start};
use olobook_indexer::rpc::agree::Pool;
use olobook_indexer::store::cursor::CursorStatus;
use olobook_indexer::store::load;
use olobook_indexer::store::rows::{read, state};
use olobook_indexer::view::{PublishedView, Publisher};
use serde_json::Value;

use crate::sample_batch::{assert_loads_back, pool_of};
use crate::support::contracts;
use crate::support::fake_chain::{FakeChain, empty_after, read_stream};
use crate::support::pg::TestDb;

const ACCEPTANCE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/acceptance");

/// The current-state tables (SCHEMA.md 3).
const STATE_TABLES: [&str; 19] = [
    "book_settings",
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
    "flip_pairs",
    "flip_leg_bindings",
    "sources",
    "wallet_hourly",
];

fn read_json(path: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(format!("{ACCEPTANCE}/{path}")).unwrap()).unwrap()
}

/// The acceptance deployment, its router and factories, and its book's deployment block
/// (tests/acceptance/fixtures/deployment.json).
fn acceptance() -> ((DeploymentConfig, Sources), u64) {
    let deployment = read_json("fixtures/deployment.json");
    let address = |name: &str| -> Address { deployment[name].as_str().unwrap().parse().unwrap() };
    let config = DeploymentConfig {
        chain_id: deployment["chainId"].as_u64().unwrap(),
        book: address("book"),
    };
    let sources = contracts::sources(&deployment);
    let book_start = deployment["startBlocks"]["book"].as_u64().unwrap();
    ((config, sources), book_start)
}

/// Scenario A first-started, applied and committed in one batch: the deployment, its state, and each published
/// block's book hash.
pub(crate) async fn scenario_a(db: &TestDb) -> (Deployment, DeploymentState, Vec<(u64, B256)>) {
    let (deployment, state, hashes, _) = scenario_a_then(db, (0, 0)).await;
    (deployment, state, hashes)
}

/// The blocks a batch of [`scenario_a_then`] leaves to its caller: the last `held` of scenario A's own, then `extra`
/// blocks without logs after them, in order.
pub(crate) struct Left {
    /// Their numbers.
    pub(crate) blocks: Vec<u64>,
    /// The provider pool that serves them.
    pub(crate) rpc: Pool<FakeChain>,
}

/// Scenario A as [`scenario_a`], up to all but its last `held` blocks and with `extra` blocks without logs after its
/// stream: what the batch leaves, the caller runs.
pub(crate) async fn scenario_a_then(
    db: &TestDb,
    (held, extra): (usize, u64),
) -> (Deployment, DeploymentState, Vec<(u64, B256)>, Left) {
    let mut stream = read_stream(&format!("{ACCEPTANCE}/expected/oracle/a/blocks.jsonl"));
    let end = stream.last().unwrap().clone();
    stream.extend(empty_after(&end, extra));
    let ran = stream.len() - held - usize::try_from(extra).unwrap();
    let last = stream[ran - 1].clone();
    let left: Vec<u64> = stream[ran..].iter().map(|b| b.number).collect();
    let ((config, sources), book_start) = acceptance();
    let rpc = pool_of(&stream);
    let started = from_start(&db.pool, &rpc, (config, sources), book_start)
        .await
        .unwrap();
    let cursor = *started.state.book().cursor();
    let publisher = Publisher::new(
        PublishedView {
            generation: started.row.generation,
            block: cursor.block,
            hash: cursor.hash,
            time: cursor.time,
            finalized_block: cursor.finalized_block,
            status: CursorStatus::Backfill,
            chain_head: cursor.block,
        },
        started.state.clone(),
        3_600,
    );
    let deployment = Deployment {
        dep: started.row.dep,
        generation: started.row.generation,
        epoch: FIRST_EPOCH,
        config,
        book_start,
    };
    let mut sizer = RangeSizer::new(5_000, 100_000);
    let (state, result) = run_final(
        &db.pool,
        &rpc,
        &mut sizer,
        &deployment,
        &publisher,
        started.state,
        last.number,
    )
    .await;
    let hashes = result
        .unwrap()
        .messages
        .iter()
        .map(|m| (m.number, m.book_hash))
        .collect();
    (deployment, state, hashes, Left { blocks: left, rpc })
}

/// Spec: SCHEMA 3 (every current-state table), 6; STATE 7 (the state loaded from the rows is the state the commits
/// wrote: cursor, hashes, row images, rows), 9.1 (a block message per block with logs, the last one's book hash the
/// state's; the book's state is the chain's at every step, tests/acceptance/verify.rs); SYNC 7.1
#[tokio::test]
async fn scenario_a_round_trips_through_the_database() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let (deployment, state, hashes) = scenario_a(&db).await;
    let stream = read_stream(&format!("{ACCEPTANCE}/expected/oracle/a/blocks.jsonl"));
    let published: Vec<u64> = hashes.iter().map(|(block, _)| *block).collect();
    let with_logs: Vec<u64> = (stream.iter())
        .filter(|block| !block.logs.is_empty())
        .map(|block| block.number)
        .collect();
    assert_eq!(published, with_logs);
    assert_eq!(
        hashes.last().map(|(_, hash)| *hash),
        Some(B256::from(state.hashes().book.to_be_bytes::<32>()))
    );
    let mut empty = Vec::new();
    for table in STATE_TABLES {
        let rows: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT count(*) FROM {table} WHERE dep = $1"
        )))
        .bind(deployment.dep)
        .fetch_one(&db.pool)
        .await
        .unwrap();
        if rows == 0 {
            empty.push(table);
        }
    }
    // scenario A sets no pair default and warms no pool, cancels its one pair (A23), and spans no whole hour
    // (tests/integration/hourly.rs)
    assert_eq!(
        empty,
        [
            "pair_defaults",
            "warm_ranges",
            "flip_pairs",
            "wallet_hourly"
        ],
        "tables without rows"
    );
    assert_loads_back(&db, &deployment, &state).await;
}

/// Writes `writes` of one table in a transaction of its own.
async fn write(db: &TestDb, dep: i16, writes: &[RowWrite]) {
    let mut tx = db.pool.begin().await.unwrap();
    state::write(&mut tx, dep, writes).await.unwrap();
    tx.commit().await.unwrap();
}

/// The current-state rows of `dep` as the loader reads them.
async fn rows_of(db: &TestDb, dep: i16) -> StateRows {
    let mut conn = db.pool.acquire().await.unwrap();
    read::state_rows(&mut conn, dep).await.unwrap()
}

/// Two pair defaults: a floor alone at its widest, a maker share alone at its widest.
fn sample_pairs() -> Vec<PairDefaultRow> {
    let deployment = read_json("fixtures/deployment.json");
    let token = |name: &str| {
        deployment[name]
            .as_str()
            .unwrap()
            .parse::<Address>()
            .unwrap()
    };
    let (base, quote, weth) = (token("base"), token("quote"), token("weth"));
    let mut pairs = vec![
        PairDefaultRow {
            token0: base.min(quote),
            token1: base.max(quote),
            floor_ppm: 999_999,
            floor_set: true,
            maker_bps: 0,
            share_set: false,
        },
        PairDefaultRow {
            token0: base.min(weth),
            token1: base.max(weth),
            floor_ppm: 0,
            floor_set: false,
            maker_bps: 10_000,
            share_set: true,
        },
    ];
    pairs.sort_by_key(|p| (p.token0, p.token1));
    pairs
}

/// Two warm ranges of the scenario's market's first version, in their list's order (block, log index), the later
/// one at a lower position.
fn sample_warm() -> Vec<WarmRangeRow> {
    let deployment = read_json("fixtures/deployment.json");
    let market = MarketId(u32::try_from(deployment["marketId"].as_u64().unwrap()).unwrap());
    let range = |from_pos: u32, n: u64, log_index: u32| WarmRangeRow {
        market_id: market,
        version: VersionNo(1),
        from_pos,
        n,
        block_number: 30,
        log_index,
    };
    // the second covers every position: from_pos + n at its bound, 2^32 (SCHEMA 3.6)
    vec![range(7, 3, 0), range(0, 1 << 32, 2)]
}

/// The writes of `rows` into `table` by `key`: upserts, or deletes by key when `delete`.
fn writes_of<R: Encode>(
    table: Table,
    rows: &[R],
    key: impl Fn(&R) -> Vec<u8>,
    delete: bool,
) -> Vec<RowWrite> {
    rows.iter()
        .map(|r| RowWrite {
            table,
            key: key(r),
            row: (!delete).then(|| encode(r)),
        })
        .collect()
}

/// Spec: SCHEMA 3.2 (pair_defaults by (token0, token1)), 3.6 (warm_ranges by market, version, from_pos, block and log
/// index, each version's in its list's order), 6 (an upsert of each written row, a delete by its full key); STATE 6.2,
/// 7 step 1
#[tokio::test]
async fn pair_defaults_and_warm_ranges_round_trip_through_the_database() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let (deployment, _, _) = scenario_a(&db).await;
    let (pairs, warm) = (sample_pairs(), sample_warm());
    let pair_key = |p: &PairDefaultRow| encode(&(p.token0, p.token1));
    let warm_key = |w: &WarmRangeRow| {
        encode(&(
            w.market_id,
            w.version,
            w.from_pos,
            w.block_number,
            w.log_index,
        ))
    };
    write(
        &db,
        deployment.dep,
        &writes_of(Table::PairDefaults, &pairs, pair_key, false),
    )
    .await;
    write(
        &db,
        deployment.dep,
        &writes_of(Table::WarmRanges, &warm, warm_key, false),
    )
    .await;
    let rows = rows_of(&db, deployment.dep).await;
    assert_eq!(rows.pair_defaults, pairs);
    assert_eq!(rows.warm_ranges, warm);

    write(
        &db,
        deployment.dep,
        &writes_of(Table::PairDefaults, &pairs, pair_key, true),
    )
    .await;
    write(
        &db,
        deployment.dep,
        &writes_of(Table::WarmRanges, &warm, warm_key, true),
    )
    .await;
    let rows = rows_of(&db, deployment.dep).await;
    assert!(rows.pair_defaults.is_empty());
    assert!(rows.warm_ranges.is_empty());
}

/// Two pairs of scenario A's strategy (which A23 leaves with none): one in the market's first version with counts on
/// one side, one in its second with a round trip, their positions and ticks at their columns' widest.
fn sample_flip_pairs() -> Vec<FlipPair> {
    let deployment = read_json("fixtures/deployment.json");
    let strategy = deployment["strategy"]
        .as_str()
        .unwrap()
        .parse::<Address>()
        .unwrap();
    let market = MarketId(u32::try_from(deployment["marketId"].as_u64().unwrap()).unwrap());
    let pair = |pair_id: u32, version: u16, (bid_flips, ask_flips): (u64, u64)| FlipPair {
        strategy,
        pair_id,
        market_id: market,
        version: VersionNo(version),
        bid_pos: Pos(0),
        ask_pos: Pos(u32::MAX),
        bid_tick: Tick(1),
        ask_tick: Tick(u32::try_from(i32::MAX).unwrap()),
        bid_flips,
        ask_flips,
    };
    vec![pair(0, 1, (0, 7)), pair(u32::MAX, 2, (3, 2))]
}

/// Spec: SCHEMA 3.9 (flip_pairs by strategy and pair id, each pair's version, legs and flip counts), 6 (an upsert of
/// each written row, a delete by its full key); STATE 6.2, 7 step 1
#[tokio::test]
async fn flip_pairs_round_trip_through_the_database() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let (deployment, _, _) = scenario_a(&db).await;
    let pairs = sample_flip_pairs();
    let key = |p: &FlipPair| encode(&(p.strategy, p.pair_id));
    write(
        &db,
        deployment.dep,
        &writes_of(Table::FlipPairs, &pairs, key, false),
    )
    .await;
    assert_eq!(rows_of(&db, deployment.dep).await.flip_pairs, pairs);
    write(
        &db,
        deployment.dep,
        &writes_of(Table::FlipPairs, &pairs, key, true),
    )
    .await;
    assert!(rows_of(&db, deployment.dep).await.flip_pairs.is_empty());
}

/// Spec: SCHEMA 3.9 (a clone may have several strategies, each its own row; `factory`, the emitter of the log that
/// registered a clone or a strategy), 6 (upserts parents first, deletes children first); STATE 2 (`Broker.factory`,
/// `FlipStrategy.factory`), 3 (a clone's strategies, by address), 6.2, 7 steps 1 and 5
#[tokio::test]
async fn two_strategies_of_a_clone_round_trip_through_the_database() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let (deployment, state, _) = scenario_a(&db).await;
    let (clone, broker) = state.book().brokers().next().unwrap();
    let first = state.strategies_of(*clone).next().unwrap();
    // a second set: a clone of another BrokerFactory with a strategy, and a second strategy of the first clone
    let [factory, flips, other_flips, other_clone] =
        [0xb2, 0xf2, 0xf3, 0x02].map(Address::repeat_byte);
    let clones = [Broker {
        clone: other_clone,
        factory,
        ..broker.clone()
    }];
    let strategy = |strategy: u8, broker: Address, factory: Address| FlipStrategy {
        strategy: Address::repeat_byte(strategy),
        broker,
        factory,
        ..first.clone()
    };
    let strategies = [
        strategy(0x01, *clone, flips),
        strategy(0xff, other_clone, other_flips),
    ];
    let clones_of = |delete| writes_of(Table::Brokers, &clones, |b| encode(&b.clone), delete);
    let strategies_of = |delete| {
        writes_of(
            Table::FlipStrategies,
            &strategies,
            |s| encode(&s.strategy),
            delete,
        )
    };
    write(
        &db,
        deployment.dep,
        &[clones_of(false), strategies_of(false)].concat(),
    )
    .await;

    let mut conn = db.pool.acquire().await.unwrap();
    let loaded = load::state(&mut conn, deployment.dep, deployment.config)
        .await
        .unwrap()
        .unwrap();
    let of = |clone: Address| loaded.strategies_of(clone).cloned().collect::<Vec<_>>();
    assert_eq!(of(*clone), [strategies[0].clone(), first.clone()]);
    assert_eq!(of(other_clone), [strategies[1].clone()]);
    assert_eq!(loaded.book().broker(other_clone), Some(&clones[0]));
    assert_eq!(loaded.book().broker(*clone), Some(broker));

    write(
        &db,
        deployment.dep,
        &[clones_of(true), strategies_of(true)].concat(),
    )
    .await;
    assert_loads_back(&db, &deployment, &state).await;
}
