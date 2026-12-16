//! The batch calls and anomalies lists over HTTP (API.md 5.3, 2.3) on scenario A's committed state: the calls against
//! the independent computation's (tests/acceptance/expected/A.json `history.batch_updates` and `order_events`), the
//! anomalies against rows written here as SCHEMA.md 4.6 defines them.

use serde_json::{Value, json};

use crate::account_history::names;
use crate::api::{get, server, tls};
use crate::orders::expected;
use crate::support::pg::TestDb;

/// SCHEMA 1.3 `batch_updates.kind`.
const KINDS: [&str; 5] = ["post", "replace", "modify", "cancel", "claim"];

/// Every page of `url` with `limit` 1, following `next`; the rows under `field`.
async fn walk(url: &str, field: &str) -> Vec<Value> {
    let mut rows = Vec::new();
    let mut before: Option<String> = None;
    loop {
        let sep = if url.contains('?') { '&' } else { '?' };
        let page_url = match &before {
            Some(c) => format!("{url}{sep}limit=1&before={c}"),
            None => format!("{url}{sep}limit=1"),
        };
        let (status, page) = get(&page_url).await;
        assert_eq!(status, 200, "{page}");
        rows.extend(page[field].as_array().unwrap().iter().cloned());
        match page["next"].as_str() {
            Some(next) => before = Some(next.to_owned()),
            None => return rows,
        }
    }
}

/// A call against its expected `batch_updates` row and `order_events` rows (API 5.3).
fn check_call(
    call: &Value,
    update: &Value,
    a: &Value,
    names: &std::collections::BTreeMap<String, String>,
) {
    for field in [
        "block",
        "logIndex",
        "time",
        "marketId",
        "version",
        "slot",
        "acted",
        "wordBefore",
        "setBefore",
    ] {
        assert_eq!(call[field], update[field], "{field}");
    }
    for field in ["wordAfter", "setAfter", "fee", "makerPart"] {
        assert_eq!(call[field], update[field], "{field}");
    }
    assert_eq!(
        call["kind"],
        KINDS[usize::try_from(update["kind"].as_u64().unwrap()).unwrap()]
    );
    assert_eq!(
        call["maker"].as_str(),
        names
            .get(update["maker"].as_str().unwrap())
            .map(String::as_str)
    );
    assert_eq!(
        call["owner"].as_str(),
        names
            .get(update["owner"].as_str().unwrap())
            .map(String::as_str)
    );
    let mut subs: Vec<&Value> = a["history"]["order_events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["block"] == update["block"] && e["logIndex"] == update["logIndex"])
        .filter(|e| e["kind"].as_u64().unwrap() >= 10)
        .collect();
    subs.sort_by_key(|e| (e["subIndex"].as_u64(), e["seq"].as_u64()));
    let got = call["subOrders"].as_array().unwrap();
    assert_eq!(got.len(), subs.len(), "{call}");
    for (sub, want) in got.iter().zip(subs) {
        assert_eq!(sub["index"], want["subIndex"]);
        for (api, row) in [
            ("incarnation", "incarnation"),
            ("seq", "seq"),
            ("fee", "fee"),
            ("makerPart", "makerPart"),
            ("filledPaid", "filledPaid"),
            ("proceeds", "proceeds"),
            ("refund", "refund"),
            ("escrow", "escrow"),
            ("giveBack", "giveBack"),
        ] {
            assert_eq!(sub[api], want[row], "{api}");
        }
    }
}

/// Spec: API 5.3 (the calls newest first with their words, totals and sub-orders from the call's `order_events`
/// rows; `owner`, `market`, or `market` with `maker` and `slot`; at most one), 1.6 list 4; SCHEMA 1.3, 4.7
#[tokio::test]
async fn batch_calls_page_with_their_sub_orders() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let (base, _, cancel) = server(&db, None).await;
    let (a, d) = expected();
    let names = names(&d);
    let url = format!("{base}/v1/31337/batch-updates");
    let calls = walk(&url, "calls").await;
    let mut updates: Vec<&Value> = a["history"]["batch_updates"]
        .as_array()
        .unwrap()
        .iter()
        .collect();
    updates.reverse();
    assert_eq!(calls.len(), updates.len());
    for (call, update) in calls.iter().zip(&updates) {
        check_call(call, update, &a, &names);
    }
    let count = |rows: &[Value]| rows.len();
    assert_eq!(
        count(&walk(&format!("{url}?owner={}", names["O"]), "calls").await),
        updates.len()
    );
    assert_eq!(
        count(&walk(&format!("{url}?owner={}", names["W1"]), "calls").await),
        0
    );
    assert_eq!(
        count(&walk(&format!("{url}?market=3"), "calls").await),
        updates.len()
    );
    let slot = walk(
        &format!("{url}?market=3&maker={}&slot=1", names["C"]),
        "calls",
    )
    .await;
    let in_slot = updates.iter().filter(|u| u["slot"] == 1).count();
    assert_eq!(slot.len(), in_slot);
    assert!(slot.iter().all(|c| c["slot"] == 1));
    let (status, _) = get(&format!("{url}?maker={}&slot=1", names["C"])).await;
    assert_eq!(status, 400, "a slot needs its market");
    let (status, _) = get(&format!("{url}?owner={}&market=3", names["O"])).await;
    assert_eq!(status, 400, "at most one filter");
    cancel.cancel();
}

/// Spec: API 2.3 (the anomalies newest first with their emitter, kind and detail, paged), 1.6 list 1; SCHEMA 4.6
#[tokio::test]
async fn anomalies_page_newest_first() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let (base, _, cancel) = server(&db, None).await;
    let emitter = "0x00000000000000000000000000000000000000aa";
    for (block, log, kind) in [(40_i64, 3_i32, "decode"), (44, 1, "registration_mismatch")] {
        sqlx::query(
            "INSERT INTO anomalies (dep, block_number, log_index, block_time, tx_hash, emitter, kind, detail)
             SELECT dep, $1, $2, to_timestamp(1800000000 + $1), decode(repeat('ab', 32), 'hex'),
                    decode(substr($3, 3), 'hex'), $4, jsonb_build_object('expected', 'x')
               FROM deployments",
        )
        .bind(block)
        .bind(log)
        .bind(emitter)
        .bind(kind)
        .execute(&db.pool)
        .await
        .unwrap();
    }
    let rows = walk(&format!("{base}/v1/31337/anomalies"), "anomalies").await;
    let got: Vec<(u64, u64, &str)> = rows
        .iter()
        .map(|r| {
            (
                r["block"].as_u64().unwrap(),
                r["logIndex"].as_u64().unwrap(),
                r["kind"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        got,
        vec![(44, 1, "registration_mismatch"), (40, 3, "decode")]
    );
    assert_eq!(rows[0]["emitter"], emitter);
    assert_eq!(rows[0]["detail"], json!({ "expected": "x" }));
    assert_eq!(rows[0]["time"], 1_800_000_044);
    assert_eq!(rows[0]["tx"], format!("0x{}", "ab".repeat(32)));
    cancel.cancel();
}
