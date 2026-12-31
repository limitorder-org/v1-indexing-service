//! The pair an order was placed for, as its row holds it (EVENTS.md 5.6, "An order's pair"; SCHEMA.md 3.5): read by the
//! order's key alone, and with a closed order's record.

use alloy_primitives::Address;
use olobook_core::state::encoding::encode;
use olobook_core::state::tables::{RowWrite, Table};
use olobook_indexer::store::rows::read_closed::{self, Closed, ClosedQuery};
use olobook_indexer::store::rows::read_pairs::{self, RecordKey};
use olobook_indexer::store::rows::{read, state};
use std::collections::BTreeMap;

use crate::orders::expected;
use crate::round_trip::scenario_a;
use crate::support::pg::TestDb;

/// Below every closed order's key.
const NEWEST: read_closed::ClosedKey = (i64::MAX, i32::MAX, i64::MAX, i32::MAX, i32::MAX);

/// The pairs that scenario A's records are of after its last step (A.json `api.orderPairs`).
fn expected_pairs() -> BTreeMap<RecordKey, (Address, u32)> {
    let (a, d) = expected();
    let strategy: Address = d["strategy"].as_str().unwrap().parse().unwrap();
    (a["api"]["orderPairs"]["records"].as_array().unwrap().iter())
        .map(|r| {
            let number = |name: &str| r[name].as_i64().unwrap();
            assert_eq!(r["pair"]["strategy"], "S");
            let key = (
                number("marketId"),
                i32::try_from(number("version")).unwrap(),
                number("pos"),
                i32::try_from(number("incarnation")).unwrap(),
            );
            let pair_id = u32::try_from(r["pair"]["pairId"].as_u64().unwrap()).unwrap();
            (key, (strategy, pair_id))
        })
        .collect()
}

/// Spec: EVENTS 5.6 ("An order's pair": written on the record in the transaction that created it, never changed); STATE
/// 2 (`PoolOrder.pair`); SCHEMA 3.5 (`pair_strategy`, `pair_id`, found by the primary key); API 6.2 (a closed order)
#[tokio::test]
async fn every_order_of_scenario_a_has_its_pair_live_or_closed() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let (deployment, _, _) = scenario_a(&db).await;
    let dep = deployment.dep;
    let mut conn = db.pool.acquire().await.unwrap();
    let every: Vec<RecordKey> =
        sqlx::query_as("SELECT market_id, version, pos, incarnation FROM pool_orders")
            .fetch_all(&mut *conn)
            .await
            .unwrap();
    let pairs = expected_pairs();
    assert!(!pairs.is_empty() && pairs.len() < every.len());
    let found = read_pairs::order_pairs(&mut conn, dep, &every)
        .await
        .unwrap();
    assert_eq!(found, pairs);

    // the closed ones among them, by their owner and by their keys: each record has the pair its row names
    let owners: Vec<Vec<u8>> =
        sqlx::query_scalar("SELECT DISTINCT owner FROM pool_orders WHERE status IN (3, 4)")
            .fetch_all(&mut *conn)
            .await
            .unwrap();
    let mut closed = Vec::new();
    for owner in owners {
        let query = ClosedQuery {
            dep,
            owner: Address::from_slice(&owner),
            markets: None,
            below: NEWEST,
            limit: 1_000,
        };
        closed.extend(read_closed::closed_orders(&mut conn, &query).await.unwrap());
    }
    let by_key = read_closed::pool_records_at(&mut conn, dep, &every)
        .await
        .unwrap();
    assert_eq!(by_key.len(), every.len());
    let mut of_pairs = 0;
    for record in closed.iter().chain(&by_key) {
        let Closed::Pool((market, version, pos), record) = record else {
            continue;
        };
        let key = (
            i64::from(market.0),
            i32::from(version.0),
            i64::from(pos.0),
            i32::try_from(record.incarnation).unwrap(),
        );
        assert_eq!(record.pair, pairs.get(&key).copied(), "{key:?}");
        of_pairs += usize::from(record.pair.is_some() && record.closed.is_some());
    }
    assert!(of_pairs > 0, "a closed order of a pair");
}

/// Spec: EVENTS 5.6 (the pair is the record's, its incarnation included, not the position's; each strategy counts its
/// pairs from 0); SCHEMA 3.5
#[tokio::test]
async fn each_incarnation_of_a_position_has_its_own_pair() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let (deployment, _, _) = scenario_a(&db).await;
    let mut conn = db.pool.acquire().await.unwrap();
    let rows = read::state_rows(&mut conn, deployment.dep).await.unwrap();
    let last = (rows.pool_orders.iter())
        .find(|row| row.pair_id.is_some())
        .unwrap();
    let mut writes = Vec::new();
    let other = Address::repeat_byte(0x5b);
    for (above, pair) in [
        (1, None),
        (2, Some((other, 0))),
        (3, Some((other, u32::MAX))),
    ] {
        let mut row = last.clone();
        row.incarnation += above;
        (row.pair_strategy, row.pair_id) = pair.unzip();
        writes.push(RowWrite {
            table: Table::PoolOrders,
            key: encode(&(row.market_id, row.version, row.pos, row.incarnation)),
            row: Some(encode(&row)),
        });
    }
    state::write(&mut conn, deployment.dep, &writes)
        .await
        .unwrap();
    let key = |above: u32| {
        (
            i64::from(last.market_id.0),
            i32::from(last.version.0),
            i64::from(last.pos.0),
            i32::try_from(last.incarnation + above).unwrap(),
        )
    };
    let of = (last.pair_strategy.unwrap(), last.pair_id.unwrap());
    let found = read_pairs::order_pairs(&mut conn, deployment.dep, &[0, 1, 2, 3].map(key))
        .await
        .unwrap();
    let pairs = [
        (key(0), of),
        (key(2), (other, 0)),
        (key(3), (other, u32::MAX)),
    ];
    assert_eq!(found, pairs.into());
    let one = read_pairs::order_pairs(&mut conn, deployment.dep, &[key(2)])
        .await
        .unwrap();
    assert_eq!(one, [(key(2), (other, 0))].into());
}
