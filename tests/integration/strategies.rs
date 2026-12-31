//! A clone with two FlipStrategies in every answer that names one (API.md 3.1, 5.2, 6.2, 6.3, 6.5 to 6.7): scenario A's
//! committed state with a second strategy of its clone, of a second FlipStrategyFactory, added to its tables. The second
//! strategy's address is below the first's, so that an order by strategy differs from one by pair id.

use alloy_primitives::{Address, B256, U256};
use olobook_core::protocol::ids::{MarketId, Pos, Tick, VersionNo};
use olobook_core::state::rows::{FlipPairEventRow, FlipRow, HistoryRows, PairEventKind};
use olobook_indexer::store::load;
use olobook_indexer::store::rows::history;
use serde_json::{Value, json};
use sqlx::PgConnection;
use std::collections::BTreeMap;

use crate::account_history::names;
use crate::api::{acceptance_chain, get, serving, tls};
use crate::orders::expected;
use crate::round_trip::scenario_a;
use crate::support::pg::TestDb;

/// The second strategy and the FlipStrategyFactory that made it.
const SECOND: Address = Address::repeat_byte(0x01);
const FACTORY: Address = Address::repeat_byte(0xf2);

/// The market of scenario A's clone, its current version and the ticks of its pair's legs (A.json).
const MARKET: u32 = 3;
const VERSION: u16 = 2;
const BID_TICK: u32 = 26_150_300;
const ASK_TICK: u32 = 26_151_300;

/// A committed flip or pair event of the second strategy stands after every block of the scenario.
const AT: u64 = 1_800_000_900;

struct Served {
    base: String,
    block: u64,
    owner: String,
    names: BTreeMap<String, String>,
    a: Value,
    d: Value,
}

impl Served {
    fn address(&self, name: &str) -> &str {
        &self.names[name]
    }

    /// A pair of the clone as an answer names it.
    fn pair(&self, strategy: Address, pair_id: u32) -> Value {
        json!({
            "strategy": lower(strategy), "clone": self.address("C"), "pairId": pair_id,
        })
    }

    async fn get(&self, path: &str) -> Value {
        let (status, body) = get(&format!("{}/v1/31337/{path}", self.base)).await;
        assert_eq!(status, 200, "{path}: {body}");
        body
    }
}

fn lower(address: Address) -> String {
    format!("{address:#x}")
}

/// The addresses of scenario A that the rows are written for.
#[derive(Clone, Copy)]
struct Scenario {
    dep: i16,
    first: Address,
    clone: Address,
    owner: Address,
}

/// The second strategy's own row, a copy of the first's but for its policy, retired counts and factory.
async fn add_strategy(conn: &mut PgConnection, s: Scenario) {
    sqlx::query(
        "INSERT INTO flip_strategies (dep, strategy, broker, owner, enabled, min_eligible_filled, retired_flips,
                                      retired_round_trips, created_block, factory)
         SELECT dep, $2, broker, owner, false, 123, 5, 2, created_block, $4
           FROM flip_strategies WHERE dep = $1 AND strategy = $3",
    )
    .bind(s.dep)
    .bind(SECOND.to_vec())
    .bind(s.first.to_vec())
    .bind(FACTORY.to_vec())
    .execute(conn)
    .await
    .unwrap();
}

/// Pair 1 of the first strategy and pairs 0 and 5 of the second, and the positions their legs rested in: pair 1 and
/// pair 0 name the same bid position.
async fn add_pairs(conn: &mut PgConnection, s: Scenario) {
    // (strategy, pair, bid pos, ask pos, bid flips, ask flips)
    for (strategy, pair_id, bid_pos, ask_pos, bid_flips, ask_flips) in [
        (s.first, 1_i64, 9_i64, 11_i64, 2_i64, 1_i64),
        (SECOND, 0, 9, 10, 0, 4),
        (SECOND, 5, 20, 21, 3, 3),
    ] {
        sqlx::query(
            "INSERT INTO flip_pairs (dep, strategy, pair_id, market_id, version, bid_pos, ask_pos, bid_tick, ask_tick,
                                     bid_flips, ask_flips)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
        )
        .bind(s.dep)
        .bind(strategy.to_vec())
        .bind(pair_id)
        .bind(i64::from(MARKET))
        .bind(i32::from(VERSION))
        .bind(bid_pos)
        .bind(ask_pos)
        .bind(i32::try_from(BID_TICK).unwrap())
        .bind(i32::try_from(ASK_TICK).unwrap())
        .bind(bid_flips)
        .bind(ask_flips)
        .execute(&mut *conn)
        .await
        .unwrap();
    }
    for (strategy, pos, pair_id) in [(s.first, 9_i64, 1_i64), (SECOND, 9, 0), (SECOND, 10, 0)] {
        sqlx::query(
            "INSERT INTO flip_leg_bindings (dep, strategy, market_id, version, pos, pair_id)
             VALUES ($1, $2, $3, $4, $5, $6)
             ON CONFLICT (dep, strategy, market_id, version, pos) DO UPDATE SET pair_id = $6",
        )
        .bind(s.dep)
        .bind(strategy.to_vec())
        .bind(i64::from(MARKET))
        .bind(i32::from(VERSION))
        .bind(pos)
        .bind(pair_id)
        .execute(&mut *conn)
        .await
        .unwrap();
    }
}

/// The clone's cancelled orders at (3, 2, 9) and (3, 2, 10) rest again, placed for the second's pair 0; its closed
/// order (3, 1, 9, 1) was placed for the second's pair 7, which is gone.
async fn place_for_the_second(conn: &mut PgConnection, s: Scenario) {
    let revived = sqlx::query(
        "UPDATE pool_orders SET status = 0, open = placed_amount, closed_block = NULL, closed_log_index = NULL,
                closed_time = NULL, pair_strategy = $2, pair_id = 0
          WHERE dep = $1 AND market_id = 3 AND version = 2 AND pos IN (9, 10) AND maker = $3 AND filled_total = 0",
    )
    .bind(s.dep)
    .bind(SECOND.to_vec())
    .bind(s.clone.to_vec())
    .execute(&mut *conn)
    .await
    .unwrap();
    assert_eq!(revived.rows_affected(), 2);
    let moved = sqlx::query(
        "UPDATE pool_orders SET pair_strategy = $2, pair_id = 7
          WHERE dep = $1 AND market_id = 3 AND version = 1 AND pos = 9 AND incarnation = 1",
    )
    .bind(s.dep)
    .bind(SECOND.to_vec())
    .execute(conn)
    .await
    .unwrap();
    assert_eq!(moved.rows_affected(), 1);
}

/// A flip of the second's pair 5 and the hosting of its pair 0, at `block`.
async fn add_history(conn: &mut PgConnection, s: Scenario, block: u64) {
    let tx_hash = B256::repeat_byte(0x2f);
    let flip = FlipRow {
        block_number: block,
        log_index: 900,
        block_time: AT,
        tx_hash,
        strategy: SECOND,
        caller: s.owner,
        pair_id: 5,
        market_id: MarketId(MARKET),
        version: VersionNo(VERSION),
        from_version: VersionNo(VERSION),
        leg_pos: Pos(20),
        leg_incarnation: 1,
        leg_is_bid: true,
        leg_tick: Tick(BID_TICK),
        grown_by: U256::from(1),
        leg_amount: U256::from(1),
        round_trip: true,
    };
    let hosted = FlipPairEventRow {
        block_number: block,
        log_index: 901,
        block_time: AT,
        tx_hash,
        strategy: SECOND,
        clone: s.clone,
        owner: s.owner,
        pair_id: 0,
        kind: PairEventKind::Hosted,
        market_id: MarketId(MARKET),
        version: VersionNo(VERSION),
        bid_pos: Pos(9),
        ask_pos: Pos(10),
        bid_tick: Tick(BID_TICK),
        ask_tick: Tick(ASK_TICK),
        bid_amount: U256::from(7),
        ask_amount: U256::from(8),
    };
    let rows = HistoryRows {
        flips: vec![flip],
        flip_pair_events: vec![hosted],
        ..HistoryRows::default()
    };
    history::write(conn, s.dep, &rows).await.unwrap();
}

/// Scenario A with a second strategy of its clone, its pairs, its orders and its history rows, served from the state
/// that loads from those tables.
async fn served(db: &TestDb) -> Served {
    tls();
    let (deployment, state, _) = scenario_a(db).await;
    let (a, d) = expected();
    let address = |v: &Value| v.as_str().unwrap().parse::<Address>().unwrap();
    let scenario = Scenario {
        dep: deployment.dep,
        first: address(&d["strategy"]),
        clone: address(&d["clone"]),
        owner: address(&d["actors"]["O"]),
    };
    let block = state.book().cursor().block;
    let mut conn = db.pool.acquire().await.unwrap();
    add_strategy(&mut conn, scenario).await;
    add_pairs(&mut conn, scenario).await;
    place_for_the_second(&mut conn, scenario).await;
    add_history(&mut conn, scenario, block).await;
    let state = load::state(&mut conn, deployment.dep, acceptance_chain().core_config())
        .await
        .unwrap()
        .unwrap();
    drop(conn);
    let (base, _, _) = serving(db, (&deployment, state), None, 0).await;
    Served {
        base,
        block,
        owner: lower(scenario.owner),
        names: names(&d),
        a,
        d,
    }
}

/// Spec: API 6.5 (a clone's `factory` and its strategies `[{ address, factory, policy }]`, by address), 6.6 (a
/// Hosting's strategies with each one's flips and round trips, its own the sums); ALGORITHMS 11.4 (a strategy's `flips`
/// = retired + Σ over its live pairs of both counts, `roundTrips` = retired + Σ of the smaller; a Hosting's the sums)
#[tokio::test]
async fn brokers_and_the_hosting_list_every_strategy() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let s = served(&db).await;
    let policies = &s.a["state"]["flip_strategies"][0]["policy"];
    let second = json!({
        "address": lower(SECOND), "factory": lower(FACTORY),
        "policy": { "enabled": false, "minEligibleFilled": "123" },
    });
    let first = json!({
        "address": s.address("S"), "factory": s.d["flipFactory"].as_str().unwrap().to_lowercase(),
        "policy": {
            "enabled": policies["enabled"], "minEligibleFilled": policies["minEligibleFilled"].to_string(),
        },
    });

    let brokers = s.get(&format!("accounts/{}/brokers", s.owner)).await;
    let broker = &brokers["brokers"][0];
    let factory = s.d["brokerFactory"].as_str().unwrap().to_lowercase();
    assert_eq!(broker["factory"], factory);
    assert_eq!(broker["strategies"], json!([second, first]));
    assert!(broker.get("strategy").is_none(), "{broker}");

    let answer = s.get(&format!("hostings/{}", s.address("C"))).await;
    let hosting = &answer["hosting"];
    let counted = |strategy: &Value, flips: u64, round_trips: u64| {
        let mut with = strategy.clone();
        with["flips"] = json!(flips);
        with["roundTrips"] = json!(round_trips);
        with
    };
    // the second: 5 retired + (0 + 4) + (3 + 3) flips, 2 + min(0, 4) + min(3, 3) round trips
    // the first: 3 retired + (2 + 1) flips, 1 + min(2, 1) round trips
    assert_eq!(
        hosting["strategies"],
        json!([counted(&second, 15, 5), counted(&first, 6, 2)])
    );
    assert_eq!(
        (&hosting["flips"], &hosting["roundTrips"]),
        (&json!(21), &json!(7))
    );
    assert!(
        hosting.get("strategy").is_none() && hosting.get("policy").is_none(),
        "{hosting}"
    );
}

/// Spec: API 6.7 (by clone, then strategy address, then pair id; each leg an Order with its own `pair`, and an order two
/// pairs take for a leg listed under both), 3.1 (`pair`); ALGORITHMS 7.3 ("Several strategies"); EVENTS 5.6
#[tokio::test]
async fn pairs_go_by_strategy_and_a_shared_leg_stands_under_both() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let s = served(&db).await;
    let answer = s.get(&format!("accounts/{}/pairs", s.owner)).await;
    let pairs = answer["pairs"].as_array().unwrap();
    let names: Vec<(&Value, u64)> = (pairs.iter())
        .map(|p| (&p["strategy"], p["pairId"].as_u64().unwrap()))
        .collect();
    let (second, first) = (json!(lower(SECOND)), json!(s.address("S")));
    assert_eq!(names, [(&second, 0), (&second, 5), (&first, 1)]);
    let at = |order: &Value| (order["pos"].as_u64(), order["pair"].clone());
    let placed_for = s.pair(SECOND, 0);
    assert_eq!(at(&pairs[0]["bid"]), (Some(9), placed_for.clone()));
    assert_eq!(at(&pairs[0]["ask"]), (Some(10), placed_for.clone()));
    assert!(pairs[1]["bid"].is_null() && pairs[1]["ask"].is_null());
    // the first strategy's pair 1 takes the same bid, which keeps the pair it was placed for
    assert_eq!(at(&pairs[2]["bid"]), (Some(9), placed_for));
    assert!(pairs[2]["ask"].is_null());
    // the second's hosting is its own, by strategy and pair id
    assert_eq!(pairs[0]["hosted"]["bidAmount"], "7");
    assert!(pairs[2]["hosted"].is_null());
}

/// Spec: API 3.1 (`pair`: the pair the order was placed for, open or closed, whether it lives or not), 6.2
#[tokio::test]
async fn orders_name_the_pair_their_record_has() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let s = served(&db).await;
    let open = s.get(&format!("accounts/{}/orders", s.owner)).await;
    let legs: Vec<(u64, &Value)> = (open["orders"].as_array().unwrap().iter())
        .filter(|o| o["kind"] == "pool" && o["maker"] == s.address("C"))
        .map(|o| (o["pos"].as_u64().unwrap(), &o["pair"]))
        .collect();
    let placed_for = s.pair(SECOND, 0);
    assert_eq!(legs.len(), 2);
    assert!(
        legs.iter().all(|(_, pair)| **pair == placed_for),
        "{legs:?}"
    );

    let closed = s
        .get(&format!(
            "accounts/{}/orders?status=closed&limit=1000",
            s.owner
        ))
        .await;
    let of_clone: Vec<&Value> = (closed["orders"].as_array().unwrap().iter())
        .filter(|o| o["kind"] == "pool" && o["maker"] == s.address("C"))
        .collect();
    assert_eq!(of_clone.len(), 3, "{of_clone:?}");
    for order in of_clone {
        let key = (
            order["version"].as_u64(),
            order["pos"].as_u64(),
            order["incarnation"].as_u64(),
        );
        let want = if key == (Some(1), Some(9), Some(1)) {
            s.pair(SECOND, 7)
        } else {
            // the rest keep the first strategy's (A.json `api.orderPairs`)
            let records = s.a["api"]["orderPairs"]["records"].as_array().unwrap();
            let record = (records.iter())
                .find(|r| {
                    (
                        r["version"].as_u64(),
                        r["pos"].as_u64(),
                        r["incarnation"].as_u64(),
                    ) == key
                })
                .unwrap();
            let first: Address = s.d["strategy"].as_str().unwrap().parse().unwrap();
            s.pair(
                first,
                u32::try_from(record["pair"]["pairId"].as_u64().unwrap()).unwrap(),
            )
        };
        assert_eq!(order["pair"], want, "{key:?}");
    }
}

/// Spec: API 5.2 (a fill's `pair` is its order's), 6.3 (a fill's and a claim's `pair` their order's, a flip's and a pair
/// row's their own, each `{ strategy, clone, pairId }`); ALGORITHMS 10
#[tokio::test]
async fn fills_and_history_name_the_pair_of_either_strategy() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let s = served(&db).await;
    let fills = s.get("fills?limit=1000").await;
    let of_moved: Vec<&Value> = (fills["fills"].as_array().unwrap().iter())
        .filter(|f| {
            f["marketId"] == MARKET && f["version"] == 1 && f["pos"] == 9 && f["incarnation"] == 1
        })
        .collect();
    assert!(!of_moved.is_empty());
    for fill in of_moved {
        assert_eq!(fill["pair"], s.pair(SECOND, 7), "{fill}");
    }

    let history = s
        .get(&format!("accounts/{}/history?limit=1000", s.owner))
        .await;
    let rows = history["rows"].as_array().unwrap();
    let moved: Vec<&Value> = (rows.iter())
        .filter(|r| {
            matches!(r["kind"].as_str(), Some("fill" | "claim" | "cancel"))
                && r["marketId"] == MARKET
                && r["version"] == 1
                && r["order"]["pos"] == 9
                && r["order"]["incarnation"] == 1
        })
        .collect();
    assert!(moved.iter().any(|r| r["kind"] == "fill"), "{moved:?}");
    for row in moved {
        assert_eq!(row["pair"], s.pair(SECOND, 7), "{row}");
    }
    let at = |kind: &str| {
        let row = (rows.iter())
            .find(|r| {
                r["kind"] == kind && r["block"] == s.block && r["logIndex"].as_u64() >= Some(900)
            })
            .unwrap_or_else(|| panic!("no {kind} row of the second strategy"));
        row["pair"].clone()
    };
    assert_eq!(at("flip"), s.pair(SECOND, 5));
    assert_eq!(at("pair_hosted"), s.pair(SECOND, 0));
}
