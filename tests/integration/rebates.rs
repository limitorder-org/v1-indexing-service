//! An owner's rebates over HTTP (API.md 6.4; ALGORITHMS.md 6) on scenario A's committed state, against what the
//! independent computation expects (tests/acceptance/expected/A.json `state`, `history` and `api.history`); and the
//! APR's divisor (ALGORITHMS.md 9.1) over a pair of two markets and fills written for it.

use alloy_primitives::B256;
use olobook_core::protocol::events::RawLog;
use olobook_core::state::{BlockInput, DeploymentState};
use serde_json::Value;
use std::collections::BTreeMap;

use crate::api::{ACCEPTANCE, get, server, serving, tls};
use crate::one_view::commit;
use crate::orders::expected;
use crate::round_trip::scenario_a;
use crate::support::fake_chain::read_stream;
use crate::support::pg::TestDb;

fn amount(value: &Value) -> u128 {
    value.as_str().unwrap().parse().unwrap()
}

/// The settled group A.json implies for `owner` (API 6.4): its claims that paid fills (kinds 0 to 2), and its batch
/// calls that did (kinds 10 to 14), one per `BatchUpdated` with the call's `makerPart`; newest first by list 8's key.
fn settled(a: &Value, owner: &str) -> Vec<(String, [u64; 4], u128, u64, u128)> {
    let mut rows = Vec::new();
    let mut batches: std::collections::BTreeMap<(u64, u64), (u128, u64)> = Default::default();
    for e in a["history"]["order_events"].as_array().unwrap() {
        if e["owner"] != owner || amount(&e["filledPaid"]) == 0 {
            continue;
        }
        let at = |k: &str| e[k].as_u64().unwrap();
        match e["kind"].as_u64().unwrap() {
            0..=2 => rows.push((
                "claim".to_owned(),
                [at("block"), at("logIndex"), at("subIndex"), at("seq")],
                amount(&e["filledPaid"]),
                1,
                amount(&e["makerPart"]),
            )),
            _ => {
                let entry = batches.entry((at("block"), at("logIndex"))).or_default();
                entry.0 += amount(&e["filledPaid"]);
                entry.1 += 1;
            }
        }
    }
    for ((block, log), (filled, orders)) in batches {
        let update = a["history"]["batch_updates"]
            .as_array()
            .unwrap()
            .iter()
            .find(|b| b["block"] == block && b["logIndex"] == log)
            .unwrap();
        rows.push((
            "batch_settle".to_owned(),
            [block, log, 0, 0],
            filled,
            orders,
            amount(&update["makerPart"]),
        ));
    }
    rows.sort_by_key(|r| std::cmp::Reverse(r.1));
    rows
}

/// Spec: API 6.4 (the settled group: claims paying fills and one row per batch call, newest first by list 8, paged;
/// the unclaimed group whole on the first page, newest last fill first, null after; `rebate24h` the sum of the
/// owner's fills' rebates in the window and the cells' sums; `covered24h` with a complete history; `lifetime` on every
/// page as A.json's `api.lifetime` computes it; exactly one of the pair and `market`; `404` for an unknown market),
/// ALGORITHMS 6 (per fill, claimed per settle, a call's whole part, lifetime paid and unclaimed), 1.5
#[tokio::test]
async fn an_owners_rebates_list_their_groups_and_sum_the_window() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let (base, _, cancel) = server(&db, None).await;
    let (a, d) = expected();
    for owner in ["O", "W1"] {
        let address = d["actors"][owner].as_str().unwrap().to_lowercase();
        let url = format!("{base}/v1/31337/accounts/{address}/rebates?market=3");
        let (status, first) = get(&format!("{url}&limit=1")).await;
        assert_eq!(status, 200, "{first}");
        assert_eq!(
            first["covered24h"], true,
            "scenario A's history is complete"
        );
        assert!(first["uncoveredReason"].is_null());
        assert_eq!(
            first["lifetime"], a["api"]["lifetime"][owner],
            "{owner}'s lifetime"
        );
        // the settled group, one row a page
        let mut rows: Vec<Value> = first["rows"].as_array().unwrap().clone();
        let mut next = first["next"].as_str().map(str::to_owned);
        while let Some(cursor) = next {
            let (status, page) = get(&format!("{url}&limit=1&before={cursor}")).await;
            assert_eq!(status, 200, "{page}");
            assert!(page["unclaimed"].is_null() && page["unclaimedComplete"].is_null());
            assert_eq!(
                page["lifetime"], first["lifetime"],
                "a scope's, on every page"
            );
            rows.extend(page["rows"].as_array().unwrap().iter().cloned());
            next = page["next"].as_str().map(str::to_owned);
        }
        let got: Vec<(String, [u64; 4], u128, u64, u128)> = rows
            .iter()
            .map(|r| {
                let at = |k: &str| r[k].as_u64().unwrap();
                (
                    r["kind"].as_str().unwrap().to_owned(),
                    [at("block"), at("logIndex"), at("subIndex"), 0],
                    amount(&r["filled"]),
                    at("orders"),
                    amount(&r["rebate"]),
                )
            })
            .collect();
        let want: Vec<_> = settled(&a, owner)
            .into_iter()
            .map(|(k, key, f, o, r)| (k, [key[0], key[1], key[2], 0], f, o, r))
            .collect();
        assert_eq!(got, want, "{owner}'s settled rows");
        check_unclaimed_and_window(&a, owner, &first);
        check_summary(&first, owner);
        let (_, whole) = get(&url).await;
        check_summary(&whole, owner);
    }
    let operator = d["actors"]["O"].as_str().unwrap().to_lowercase();
    let url = format!("{base}/v1/31337/accounts/{operator}/rebates");
    let (status, _) = get(&url).await;
    assert_eq!(status, 400, "a scope is needed");
    let (status, _) = get(&format!(
        "{url}?market=3&base={}&quote={}",
        d["base"].as_str().unwrap(),
        d["quote"].as_str().unwrap()
    ))
    .await;
    assert_eq!(status, 400, "exactly one of market and the pair");
    let (status, _) = get(&format!("{url}?market=99")).await;
    assert_eq!(status, 404);
    let (_, by_market) = get(&format!("{url}?market=3")).await;
    let (_, by_pair) = get(&format!(
        "{url}?base={}&quote={}",
        d["base"].as_str().unwrap(),
        d["quote"].as_str().unwrap()
    ))
    .await;
    assert_eq!(by_pair["rebate24h"], by_market["rebate24h"]);
    assert_eq!(by_pair["lifetime"], by_market["lifetime"]);
    assert_eq!(by_pair["unclaimed"], by_market["unclaimed"]);
    cancel.cancel();
}

/// An answer's `summary.rebate` and `summary.orders` (API 6.4): the sums over its own `unclaimed` and `rows`, whose
/// rebates the test holds to A.json; a page with rows of rebates sums every one of them.
fn check_summary(page: &Value, owner: &str) {
    let rows: Vec<&Value> = page["unclaimed"]
        .as_array()
        .into_iter()
        .flatten()
        .chain(page["rows"].as_array().unwrap())
        .collect();
    let rebate: u128 = rows
        .iter()
        .map(|r| {
            r["rebate"]
                .as_str()
                .map_or(0, |v| v.parse::<u128>().unwrap())
        })
        .sum();
    let orders: u64 = rows.iter().map(|r| r["orders"].as_u64().unwrap()).sum();
    assert!(rows.len() > 1 && rebate > 0, "{owner}: a page to sum");
    assert_eq!(
        (
            amount(&page["summary"]["rebate"]),
            page["summary"]["orders"].as_u64().unwrap()
        ),
        (rebate, orders),
        "{owner}'s summary"
    );
}

/// The first page's unclaimed group and window against A.json (API 6.4; ALGORITHMS 6): the records with fills unpaid,
/// newest last fill first; `rebate24h` the sum of the owner's fills' rebates (every fill of scenario A lies in its last
/// 24 hours) and the cells' sums.
fn check_unclaimed_and_window(a: &Value, owner: &str, first: &Value) {
    // the unclaimed group: the records with fills unpaid, newest last fill first
    let mut unclaimed: Vec<&Value> = ["pool_orders", "batch_orders"]
        .iter()
        .flat_map(|t| a["state"][*t].as_array().unwrap())
        .filter(|r| r["owner"] == owner && r["unclaimed"] != "0")
        .collect();
    unclaimed.sort_by_key(|r| {
        let f = &r["lastFill"];
        std::cmp::Reverse((
            f["block"].as_u64(),
            f["logIndex"].as_u64(),
            f["subIndex"].as_u64(),
        ))
    });
    let group = first["unclaimed"].as_array().unwrap();
    assert_eq!(first["unclaimedComplete"], true);
    assert_eq!(group.len(), unclaimed.len(), "{owner}'s unclaimed group");
    for (row, record) in group.iter().zip(unclaimed) {
        assert_eq!(row["kind"], "unclaimed");
        assert_eq!(row["filled"], record["unclaimed"]);
        assert_eq!(row["block"], record["lastFill"]["block"]);
        assert_eq!(row["logIndex"], record["lastFill"]["logIndex"]);
        assert!(row["cursor"].is_null());
    }
    // the window: every fill of scenario A lies in its last 24 hours
    let fills: Vec<&Value> = a["api"]["history"][owner]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| &r["row"])
        .filter(|r| r["kind"] == "fill")
        .collect();
    let rebate: u128 = fills.iter().map(|r| amount(&r["rebate"])).sum();
    assert_eq!(amount(&first["rebate24h"]), rebate, "{owner}'s 24h rebate");
    let cells = first["cells"].as_array().unwrap();
    assert_eq!(cells.len(), 96);
    let cell_rebate: u128 = cells.iter().map(|c| amount(&c["rebate"])).sum();
    let cell_fills: u64 = cells.iter().map(|c| c["fills"].as_u64().unwrap()).sum();
    assert_eq!((cell_rebate, cell_fills), (rebate, fills.len() as u64));
    assert_eq!(first["markets"][0]["marketId"], 3);
    assert_eq!(first["markets"][0]["rebate24h"], first["rebate24h"]);
}

/// Spec: ALGORITHMS 6 (the lifetime sums held at 2^256 − 1 past it: `Σ maker_part_total` over the owner's closed
/// records, which SQL sums past 256 bits, and its live ones), API 6.4 (`lifetime.paid`), EVENTS 1.5
#[tokio::test]
async fn a_lifetime_sum_past_256_bits_is_held() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let (base, _, cancel) = server(&db, None).await;
    let (_, d) = expected();
    let address = d["actors"]["O"].as_str().unwrap().to_lowercase();
    let owner = alloy_primitives::hex::decode(address.trim_start_matches("0x")).unwrap();
    let max = alloy_primitives::U256::MAX.to_string();
    let mut closed = 0;
    for set in [
        "UPDATE pool_orders SET maker_part_total = $1::numeric WHERE owner = $2 AND status IN (3, 4) AND market_id = 3",
        "UPDATE batch_orders SET maker_part_total = $1::numeric WHERE owner = $2 AND status IN (3, 4) AND market_id = 3",
    ] {
        closed += sqlx::query(set)
            .bind(&max)
            .bind(&owner)
            .execute(&db.pool)
            .await
            .unwrap()
            .rows_affected();
    }
    assert!(closed >= 2, "the sum passes 256 bits");
    let (status, body) = get(&format!(
        "{base}/v1/31337/accounts/{address}/rebates?market=3&limit=1"
    ))
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["lifetime"]["paid"], max);
    cancel.cancel();
}

/// Applies and commits one more block, which lists market 4: market 3's listing log with that id and another spacing,
/// so that market 3's pair has two markets.
async fn list_market_4(db: &TestDb, state: &mut DeploymentState) {
    let listed = read_stream(&format!("{ACCEPTANCE}/expected/oracle/a/blocks.jsonl"))
        .into_iter()
        .flat_map(|block| block.logs)
        .find(|log| {
            log["topics"][1].as_str().is_some_and(|t| t.ends_with("03"))
                && log["topics"][0]
                    .as_str()
                    .is_some_and(|t| t.starts_with("0x22791d77"))
        })
        .unwrap();
    // the last word: the market's id first, its spacing before the two token ids
    let data = listed["data"]
        .as_str()
        .unwrap()
        .replace("000000030001001f4753", "000000040001001f4753")
        .replace("0fa0640000000200000003", "0fa00a0000000200000003");
    let log = RawLog {
        address: listed["address"].as_str().unwrap().parse().unwrap(),
        topics: vec![
            listed["topics"][0].as_str().unwrap().parse().unwrap(),
            B256::with_last_byte(4),
        ],
        data: alloy_primitives::hex::decode(data).unwrap(),
        log_index: 0,
        tx_hash: B256::repeat_byte(0x44),
        tx_index: 0,
    };
    let cursor = *state.book().cursor();
    let (number, hash) = (cursor.block + 1, B256::repeat_byte(0x45));
    state
        .apply_block(&BlockInput {
            number,
            hash,
            time: cursor.time + 12,
            sources: None,
            logs: &[log],
            senders: &BTreeMap::new(),
        })
        .unwrap();
    commit(db, (number, hash)).await;
}

/// One take of one fill of `owner`'s pool order in `market`, version 1, at tick 26212300 (2.123e-9 quote wei per base
/// wei) with q = 10, at `(block, log_index)` and `time`.
pub(crate) async fn one_fill(
    db: &TestDb,
    (market, log_index): (i64, i32),
    owner: &[u8],
    (block, time): (u64, u64),
    (units, open_after): (i64, &str),
) {
    let (block, time) = (i64::try_from(block).unwrap(), i64::try_from(time).unwrap());
    sqlx::query(
        "INSERT INTO takes (dep, block_number, log_index, block_time, tx_hash, market_id, version, taker, owner, is_buy,
                            base, quote, fee, fill_count, first_tick, last_tick)
         SELECT dep, $1, $2, to_timestamp($3), decode(repeat('aa', 32), 'hex'), $4, 1, decode(repeat('bb', 20), 'hex'),
                decode(repeat('bb', 20), 'hex'), true, 0, 0, 0, 1, 26212300, 26212300
           FROM deployments",
    )
    .bind(block)
    .bind(log_index)
    .bind(time)
    .bind(market)
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO fills (dep, block_number, log_index, sub_index, block_time, market_id, version, kind, pos,
                            incarnation, maker, owner, is_bid, tick, q, units, open_after, unclaimed_after, self_trade)
         SELECT dep, $1, $2, 0, to_timestamp($3), $4, 1, 0, 900000, 1, $5, $5, false, 26212300, 10, $6, $7::numeric, 0,
                false
           FROM deployments",
    )
    .bind(block)
    .bind(log_index)
    .bind(time)
    .bind(market)
    .bind(owner)
    .bind(units)
    .bind(open_after)
    .execute(&db.pool)
    .await
    .unwrap();
}

/// `apr`, `rebate24h` and `avgLiquidity24h` of the answer, or of one of its `markets`.
fn figures(of: &Value) -> [Value; 3] {
    ["apr", "rebate24h", "avgLiquidity24h"].map(|field| of[field].clone())
}

/// Spec: ALGORITHMS 9.1 (`L = max(mean, Σ r × O / Σ r)`, `O` the value of the orders a fill's take filled, right before
/// it; a pair's `L` reckoned from the pair's own fills and values, not the sum of its markets'; `L = mean` when the
/// window is not covered, and no APR then or when `L = 0`), 6 (per fill), 1.5; API 6.4 (`apr`, `avgLiquidity24h`,
/// `markets`)
///
/// O's open orders are worth 856615702 in market 3 and nothing in market 4, and no hour has passed, so the mean is
/// 856615702 / 25 = 34264628.08 for market 3 and for the pair. Fills: in market 3, 1e16 base of an order it filled
/// whole, O = 21230000, rebate 7961; in market 4, 2e16 base of an order with 1e18 left, O = 2165460000, rebate 15922.
/// So the mean decides market 3, the orders' value market 4 and the pair, (7961 × 21230000 + 15922 × 2165460000) /
/// 23883.
#[tokio::test]
async fn a_days_rebates_are_divided_by_at_least_the_value_of_the_orders_that_earned_them() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let (deployment, mut state, _) = scenario_a(&db).await;
    let (_, d) = expected();
    let address = d["actors"]["O"].as_str().unwrap().to_lowercase();
    let owner = alloy_primitives::hex::decode(address.trim_start_matches("0x")).unwrap();
    let filled = (state.book().cursor().block, state.book().cursor().time);
    list_market_4(&db, &mut state).await;
    sqlx::query("DELETE FROM fills WHERE owner = $1")
        .bind(&owner)
        .execute(&db.pool)
        .await
        .unwrap();
    one_fill(&db, (3, 900), &owner, filled, (1_000_000, "0")).await;
    one_fill(
        &db,
        (4, 901),
        &owner,
        filled,
        (2_000_000, "1000000000000000000"),
    )
    .await;
    let now = state.book().cursor().time;
    let (base, _, cancel) = serving(&db, (&deployment, state), None, 0).await;
    let url = format!(
        "{base}/v1/31337/accounts/{address}/rebates?base={}&quote={}",
        d["base"].as_str().unwrap(),
        d["quote"].as_str().unwrap()
    );
    let expected = |apr: Option<&str>, rebate: Option<&str>, liquidity: &str| {
        [
            Value::from(apr),
            Value::from(rebate),
            Value::from(liquidity),
        ]
    };

    let (status, pair) = get(&url).await;
    assert_eq!(status, 200, "{pair}");
    assert_eq!(pair["covered24h"], true);
    assert_eq!(pair["openValue"], "856615702");
    let [three, four] = [&pair["markets"][0], &pair["markets"][1]];
    assert_eq!(
        (&three["marketId"], &four["marketId"]),
        (&3.into(), &4.into())
    );
    assert_eq!(
        figures(three),
        expected(Some("0.08480363"), Some("7961"), "34264628"),
        "the mean"
    );
    assert_eq!(
        figures(four),
        expected(Some("0.00268373"), Some("15922"), "2165460000"),
        "the orders' value"
    );
    assert_eq!(
        figures(&pair),
        expected(Some("0.00600895"), Some("23883"), "1450716666"),
        "the pair's own fills and values"
    );

    // the history starts within the window: no rebate, and the mean alone
    sqlx::query(
        "UPDATE deployments SET history_from_block = book_start_block + 1, history_from_time = to_timestamp($1)",
    )
    .bind(i64::try_from(now - 3_600).unwrap())
    .execute(&db.pool)
    .await
    .unwrap();
    let (status, pair) = get(&url).await;
    assert_eq!(status, 200, "{pair}");
    assert_eq!(pair["covered24h"], false);
    assert_eq!(pair["uncoveredReason"], "history_incomplete");
    assert_eq!(figures(&pair), expected(None, None, "34264628"));
    assert_eq!(
        figures(&pair["markets"][0]),
        expected(None, None, "34264628")
    );
    assert_eq!(figures(&pair["markets"][1]), expected(None, None, "0"));
    cancel.cancel();
}
