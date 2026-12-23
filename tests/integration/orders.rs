//! An owner's orders over HTTP (API.md 6.2, 3.1) on scenario A's committed state, against the records the independent
//! computation expects at its end (tests/acceptance/expected/A.json `state`).

use serde_json::{Value, json};
use std::collections::BTreeMap;

use crate::account_history::names;
use crate::api::{ACCEPTANCE, get, server, tls};
use crate::support::pg::TestDb;

pub(crate) fn expected() -> (Value, Value) {
    let read = |path: &str| -> Value {
        serde_json::from_str(&std::fs::read_to_string(format!("{ACCEPTANCE}/{path}")).unwrap())
            .unwrap()
    };
    (read("expected/A.json"), read("fixtures/deployment.json"))
}

/// SCHEMA 1.3: `pool_orders.status` and `batch_orders.status` by code.
fn status_name(kind: &str, code: u64) -> &'static str {
    match (kind, code) {
        (_, 0) => "open",
        (_, 1) => "partially_filled",
        (_, 2) => "filled",
        ("pool", 3) => "claimed",
        ("batch", 3) => "settled",
        (_, 4) => "cancelled",
        _ => panic!("no status {code}"),
    }
}

/// An expected record as the identity and fields an Order carries, with its list key (API 1.6, lists 5 and 6).
struct Expected {
    identity: (String, u64, Option<u64>, Option<u64>, Option<u64>, u64),
    open_key: (u64, u64, u64),
    closed_key: Option<(u64, u64)>,
    /// API 3.1 `closed.open`: `openBefore` of the record's last `order_events` row at its closing log.
    closed_open: Value,
    /// API 3.1 `pair`, A.json's `api.orderPairs` with its names' addresses.
    pair: Value,
    record: Value,
    kind: &'static str,
}

/// The `openBefore` of the record's last row, by `(subIndex, seq)`, of A.json's `order_events` at its closing log
/// (SCHEMA 4.3): a pool record's by its position, a batch sub-order's by its slot and index; null when it has none.
fn closed_open(a: &Value, r: &Value) -> Value {
    let Some(closed) = r["closed"].as_object() else {
        return Value::Null;
    };
    let same = |e: &&Value| {
        ["marketId", "version", "incarnation", "pos", "slot", "idx"]
            .iter()
            .all(|k| e[*k] == r.get(*k).cloned().unwrap_or(Value::Null))
            && (r.get("slot").is_none() || e["maker"] == r["maker"])
            && e["block"] == closed["block"]
            && e["logIndex"] == closed["logIndex"]
    };
    let events = a["history"]["order_events"].as_array().unwrap();
    events
        .iter()
        .filter(same)
        .max_by_key(|e| (e["subIndex"].as_u64(), e["seq"].as_u64()))
        .map_or(Value::Null, |e| e["openBefore"].clone())
}

/// A record's expected `pair`: A.json's `api.orderPairs` row of its key, its names as addresses; null when none.
fn pair_of(a: &Value, names: &BTreeMap<String, String>, r: &Value) -> Value {
    let records = a["api"]["orderPairs"]["records"].as_array().unwrap();
    let same = |p: &&Value| {
        ["marketId", "version", "pos", "incarnation"]
            .iter()
            .all(|k| r.get(*k) == Some(&p[*k]))
    };
    let address = |name: &Value| &names[name.as_str().unwrap()];
    records.iter().find(same).map_or(Value::Null, |p| {
        json!({
            "strategy": address(&p["pair"]["strategy"]),
            "clone": address(&p["pair"]["clone"]),
            "pairId": p["pair"]["pairId"],
        })
    })
}

fn records_of(a: &Value, names: &BTreeMap<String, String>, owner: &str) -> Vec<Expected> {
    let mut out = Vec::new();
    for (table, kind) in [("pool_orders", "pool"), ("batch_orders", "batch")] {
        for r in a["state"][table].as_array().unwrap() {
            if r["owner"] != owner {
                continue;
            }
            let created = &r["created"];
            let sub = if kind == "pool" {
                created["subIndex"].as_u64().unwrap()
            } else {
                r["idx"].as_u64().unwrap()
            };
            out.push(Expected {
                identity: (
                    kind.to_owned(),
                    r["marketId"].as_u64().unwrap(),
                    r["pos"].as_u64(),
                    r["slot"].as_u64(),
                    r["idx"].as_u64(),
                    r["incarnation"].as_u64().unwrap(),
                ),
                open_key: (
                    created["block"].as_u64().unwrap(),
                    created["logIndex"].as_u64().unwrap(),
                    sub,
                ),
                closed_key: r["closed"].as_object().map(|c| {
                    (
                        c["block"].as_u64().unwrap(),
                        c["logIndex"].as_u64().unwrap(),
                    )
                }),
                closed_open: closed_open(a, r),
                pair: pair_of(a, names, r),
                record: r.clone(),
                kind,
            });
        }
    }
    out
}

fn identity_of(order: &Value) -> (String, u64, Option<u64>, Option<u64>, Option<u64>, u64) {
    (
        order["kind"].as_str().unwrap().to_owned(),
        order["marketId"].as_u64().unwrap(),
        order["pos"].as_u64(),
        order["slot"].as_u64(),
        order["index"].as_u64(),
        order["incarnation"].as_u64().unwrap(),
    )
}

/// Every page of a list read with `limit` from the first, following `next`.
async fn walk(url: &str, limit: u64) -> Vec<Value> {
    let mut rows = Vec::new();
    let mut before: Option<String> = None;
    loop {
        let page_url = match &before {
            Some(c) => format!("{url}&limit={limit}&before={c}"),
            None => format!("{url}&limit={limit}"),
        };
        let (status, page) = get(&page_url).await;
        assert_eq!(status, 200, "{page}");
        let orders = page["orders"].as_array().unwrap();
        assert!(orders.len() <= usize::try_from(limit).unwrap());
        rows.extend(orders.iter().cloned());
        match page["next"].as_str() {
            Some(next) => before = Some(next.to_owned()),
            None => return rows,
        }
    }
}

/// An Order's fields against its expected record (API 3.1; SCHEMA 1.3).
fn check_fields(order: &Value, expected: &Expected) {
    let r = &expected.record;
    let at = |field: &str| &order[field];
    assert_eq!(at("side"), if r["isBid"] == true { "bid" } else { "ask" });
    for (api, record) in [
        ("tick", "tick"),
        ("q", "q"),
        ("placedTick", "placedTick"),
        ("placedAmount", "placedAmount"),
        ("open", "open"),
        ("unclaimed", "unclaimed"),
        ("filledTotal", "filledTotal"),
        ("claimedTotal", "claimedTotal"),
        ("rebatePaid", "makerPartTotal"),
        ("modifications", "modifications"),
        ("crossing", "crossing"),
    ] {
        assert_eq!(at(api), &r[record], "{api} of {order}");
    }
    assert_eq!(at("proceedsTotal")["base"], r["proceedsBaseTotal"]);
    assert_eq!(at("proceedsTotal")["quote"], r["proceedsQuoteTotal"]);
    assert_eq!(at("refundedTotal")["base"], r["refundedBaseTotal"]);
    assert_eq!(at("refundedTotal")["quote"], r["refundedQuoteTotal"]);
    assert_eq!(
        at("status"),
        status_name(expected.kind, r["status"].as_u64().unwrap())
    );
    let created = at("created");
    assert_eq!(created["block"], r["created"]["block"]);
    assert_eq!(created["logIndex"], r["created"]["logIndex"]);
    assert_eq!(created["time"], r["created"]["time"]);
    assert_eq!(created["subIndex"].as_u64(), Some(expected.open_key.2));
    match r["closed"].as_object() {
        None => assert!(at("closed").is_null()),
        Some(closed) => {
            assert_eq!(at("closed")["block"], closed["block"]);
            assert_eq!(at("closed")["logIndex"], closed["logIndex"]);
            assert_eq!(at("closed")["time"], closed["time"]);
            assert!(expected.closed_open.is_string(), "{order}: its ending row");
            assert_eq!(at("closed")["open"], expected.closed_open, "{order}");
        }
    }
    assert_eq!(at("pair"), &expected.pair, "the pair of {order}");
    // EVENTS 1.2: the queue ordinal `block × 2^40 + logIndex × 2^16 + subIndex`
    let queue = r["queue"].as_array().map(|q| {
        let n = |i: usize| u128::from(q[i].as_u64().unwrap());
        ((n(0) << 40) | (n(1) << 16) | n(2)).to_string()
    });
    assert_eq!(at("queue").as_str(), queue.as_deref(), "queue of {order}");
}

/// Spec: API 6.2 (open: status open, partially_filled, filled, newest created first by list 5's key; closed: claimed,
/// settled, cancelled, newest closed first by list 6's; `market` and the pair filter), 3.1 (the Order's fields;
/// `orderId` pool only, `pos | tag << 206`; a batch sub-order's `subIndex` its index; `closed.open` the `openBefore` of
/// its ending row; `pair` the record's, though no pair is live after A23), 1.6 (pages by `before` and `limit`: none twice, none skipped; a
/// cursor of another list or filter is `400 bad_cursor`); OI 1.4; SCHEMA 1.3, 4.3
#[tokio::test]
async fn an_owners_open_and_closed_orders_page_in_their_keys_order() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let (base, _, cancel) = server(&db, None).await;
    let (a, d) = expected();
    for owner in ["O", "W1"] {
        let address = d["actors"][owner].as_str().unwrap().to_lowercase();
        let url = format!("{base}/v1/31337/accounts/{address}/orders?");
        let mut records = records_of(&a, &names(&d), owner);
        let (mut open, mut closed): (Vec<Expected>, Vec<Expected>) = records
            .drain(..)
            .partition(|e| e.record["status"].as_u64().unwrap() < 3);
        open.sort_by_key(|e| std::cmp::Reverse(e.open_key));
        closed.sort_by_key(|e| std::cmp::Reverse((e.closed_key.unwrap(), e.open_key)));
        assert!(
            !open.is_empty() && !closed.is_empty(),
            "scenario A gives {owner} both"
        );
        for (status, want) in [("open", &open), ("closed", &closed)] {
            let got = walk(&format!("{url}status={status}"), 2).await;
            let ids: Vec<_> = got.iter().map(identity_of).collect();
            let want_ids: Vec<_> = want.iter().map(|e| e.identity.clone()).collect();
            assert_eq!(ids, want_ids, "{owner}'s {status} orders in order");
            for (order, expected) in got.iter().zip(want.iter()) {
                check_fields(order, expected);
                assert_eq!(order["owner"], address);
                if expected.kind == "pool" {
                    let id = alloy_primitives::U256::from_str_radix(
                        order["orderId"].as_str().unwrap().trim_start_matches("0x"),
                        16,
                    )
                    .unwrap();
                    // OI 1.4: the position in bits 0 to 31, the version in bits 240 to 255
                    assert_eq!(
                        id & alloy_primitives::U256::from(u32::MAX),
                        alloy_primitives::U256::from(expected.identity.2.unwrap())
                    );
                    assert_eq!(
                        id >> 240_usize,
                        alloy_primitives::U256::from(expected.record["version"].as_u64().unwrap())
                    );
                } else {
                    assert!(order["orderId"].is_null() && order["savedVsTaking"].is_null());
                    assert_eq!(order["flipPending"], false);
                }
                assert!(order["rebateUnclaimed"].is_string() && order["flipPending"].is_boolean());
            }
        }
    }
    filters_and_errors(&base, &d).await;
    cancel.cancel();
}

/// API 6.2's filters and errors on O's orders: scenario A's orders are all in market 3 (BASE/QUOTE), market 1 holds
/// none; a pair needs both tokens; a cursor of another list or filter is `400 bad_cursor` (1.6).
async fn filters_and_errors(base: &str, d: &Value) {
    let operator = d["actors"]["O"].as_str().unwrap().to_lowercase();
    let url = format!("{base}/v1/31337/accounts/{operator}/orders");
    let (_, all) = get(&format!("{url}?status=open")).await;
    let (_, market) = get(&format!("{url}?status=open&market=3")).await;
    assert_eq!(all["orders"], market["orders"]);
    let (_, none) = get(&format!("{url}?market=1")).await;
    assert_eq!(none["orders"], serde_json::json!([]));
    let pair = format!(
        "base={}&quote={}",
        d["base"].as_str().unwrap(),
        d["quote"].as_str().unwrap()
    );
    let (_, by_pair) = get(&format!("{url}?{pair}")).await;
    assert_eq!(by_pair["orders"], all["orders"]);
    let (_, reversed) = get(&format!(
        "{url}?base={}&quote={}",
        d["quote"].as_str().unwrap(),
        d["base"].as_str().unwrap()
    ))
    .await;
    assert_eq!(reversed["orders"], serde_json::json!([]));
    // errors
    let (status, error) = get(&format!("{url}?status=gone")).await;
    assert_eq!(
        (status, error["error"]["code"].as_str()),
        (400, Some("bad_request"))
    );
    let (status, _) = get(&format!("{url}?base={}", d["base"].as_str().unwrap())).await;
    assert_eq!(status, 400, "a pair needs both tokens");
    let (_, first) = get(&format!("{url}?limit=1")).await;
    let cursor = first["next"].as_str().unwrap();
    let (status, error) = get(&format!("{url}?status=closed&before={cursor}")).await;
    assert_eq!(
        (status, error["error"]["code"].as_str()),
        (400, Some("bad_cursor"))
    );
    let (status, error) = get(&format!("{url}?market=3&before={cursor}")).await;
    assert_eq!(
        (status, error["error"]["code"].as_str()),
        (400, Some("bad_cursor")),
        "another filter"
    );
}
