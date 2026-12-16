//! An owner's rebates over HTTP (API.md 6.4; ALGORITHMS.md 6) on scenario A's committed state, against what the
//! independent computation expects (tests/acceptance/expected/A.json `state`, `history` and `api.history`).

use serde_json::Value;

use crate::api::{get, server, tls};
use crate::orders::expected;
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
