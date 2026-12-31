//! A Hosting over HTTP (API.md 6.6; ALGORITHMS.md 11) on scenario A's committed state, against what the independent
//! computation expects at its end (tests/acceptance/expected/A.json `state` and `history`).

use serde_json::Value;

use crate::api::{get, server, tls};
use crate::orders::expected;
use crate::support::pg::TestDb;

/// The Hosting's totals against `hosting_totals` (API 6.6 `deposited`, `withdrawn`).
fn check_totals(hosting: &Value, a: &Value) {
    for (field, amount, value) in [
        ("deposited", "deposited", "depositedValue"),
        ("withdrawn", "withdrawn", "withdrawnValue"),
    ] {
        let mut got: Vec<(u64, String, Value)> = hosting[field]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| {
                (
                    t["tokenId"].as_u64().unwrap(),
                    t["amount"].as_str().unwrap().to_owned(),
                    t["valueQuote"].clone(),
                )
            })
            .collect();
        got.sort_by_key(|t| t.0);
        let want: Vec<(u64, String, Value)> = a["state"]["hosting_totals"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| {
                (
                    t["tokenId"].as_u64().unwrap(),
                    t[amount].as_str().unwrap().to_owned(),
                    t[value].clone(),
                )
            })
            .collect();
        assert_eq!(got, want, "{field}");
    }
}

/// Every page of the Hosting's transfers, one per page, newest first, against `broker_transfers` (API 6.6, 1.6 list 9).
async fn check_transfers(url: &str, first: &Value, a: &Value) {
    // the transfers, newest first, one per page
    let mut transfers: Vec<Value> = first["hosting"]["transfers"].as_array().unwrap().clone();
    let mut next = first["next"].as_str().map(str::to_owned);
    while let Some(cursor) = next {
        let (status, page) = get(&format!("{url}?limit=1&before={cursor}")).await;
        assert_eq!(status, 200, "{page}");
        transfers.extend(
            page["hosting"]["transfers"]
                .as_array()
                .unwrap()
                .iter()
                .cloned(),
        );
        next = page["next"].as_str().map(str::to_owned);
    }
    let mut want: Vec<&Value> = a["history"]["broker_transfers"]
        .as_array()
        .unwrap()
        .iter()
        .collect();
    want.reverse();
    assert_eq!(transfers.len(), want.len());
    for (got, want) in transfers.iter().zip(want) {
        assert_eq!(
            (&got["block"], &got["logIndex"], &got["time"]),
            (&want["block"], &want["logIndex"], &want["time"])
        );
        assert_eq!(
            (&got["tokenId"], &got["amount"], &got["attributed"]),
            (&want["tokenId"], &want["amount"], &want["attributed"])
        );
        assert_eq!(got["valueQuote"], want["valueQuote"]);
        // SCHEMA 1.3 `broker_transfers.direction`
        let direction = if want["direction"] == 0 {
            "deposit"
        } else {
            "withdrawal"
        };
        assert_eq!(got["direction"], direction);
    }
}

/// Spec: API 6.6 (a Hosting: its owner, strategies with their factory, policy, flips and round trips, and home market;
/// its totals per token from `hosting_totals`; its transfers newest first, paged by list 9; its flips and round trips;
/// `404` for a clone without a strategy, or unknown; `value` and `pnl` null while a book balance of the clone is not
/// current); ALGORITHMS 11.1, 11.3, 11.4
#[tokio::test]
async fn a_hosting_answers_its_totals_transfers_and_flips() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let (base, _, cancel) = server(&db, None).await;
    let (a, d) = expected();
    let lower = |name: &str| d[name].as_str().unwrap().to_lowercase();
    let clone = lower("clone");
    let url = format!("{base}/v1/31337/hostings/{clone}");
    let (status, first) = get(&format!("{url}?limit=1")).await;
    assert_eq!(status, 200, "{first}");
    let hosting = &first["hosting"];
    let broker = &a["state"]["brokers"][0];
    assert_eq!(hosting["clone"], clone);
    assert_eq!(
        hosting["owner"],
        d["actors"]["O"].as_str().unwrap().to_lowercase()
    );
    assert_eq!(hosting["homeMarketId"], broker["homeMarketId"]);
    assert_eq!(hosting["unknownTransfers"], broker["unknownTransfers"]);
    // one strategy: its flips and round trips are the Hosting's
    let strategies = hosting["strategies"].as_array().unwrap();
    assert_eq!(strategies.len(), 1);
    assert_eq!(strategies[0]["address"], lower("strategy"));
    assert_eq!(strategies[0]["factory"], lower("flipFactory"));
    let policy = &a["state"]["flip_strategies"][0]["policy"];
    assert_eq!(strategies[0]["policy"]["enabled"], policy["enabled"]);
    assert_eq!(
        strategies[0]["policy"]["minEligibleFilled"],
        policy["minEligibleFilled"].to_string()
    );
    assert_eq!(strategies[0]["flips"], a["hosting"]["flips"]);
    assert_eq!(strategies[0]["roundTrips"], a["hosting"]["roundTrips"]);
    check_totals(hosting, &a);
    // backfill reads no balance (SYNC 5.1): the clone's value is unknown, so is its PnL (ALGORITHMS 11.1, 11.3)
    assert!(
        hosting["value"].is_null() && hosting["pnl"].is_null(),
        "{hosting}"
    );
    // the strategy's retired counts plus its live pairs' (ALGORITHMS 11.4): A23 cancelled its one pair
    assert_eq!(hosting["flips"], a["hosting"]["flips"]);
    assert_eq!(hosting["roundTrips"], a["hosting"]["roundTrips"]);
    check_transfers(&url, &first, &a).await;
    let operator = d["actors"]["O"].as_str().unwrap().to_lowercase();
    let (status, _) = get(&format!("{base}/v1/31337/hostings/{operator}")).await;
    assert_eq!(status, 404, "a wallet is no Hosting");
    cancel.cancel();
}
