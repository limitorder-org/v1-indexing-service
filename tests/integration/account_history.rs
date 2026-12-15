//! An owner's History over HTTP (API.md 6.3; ALGORITHMS.md 10) on scenario A's committed state, row by row against
//! the rows the independent computation expects (tests/acceptance/expected/A.json `api.history`).

use serde_json::Value;
use std::collections::BTreeMap;

use crate::api::{get, server, tls};
use crate::orders::expected;
use crate::support::pg::TestDb;

/// The expected files' names (A.json `names`) as the API writes them: lowercase addresses.
pub(crate) fn names(d: &Value) -> BTreeMap<String, String> {
    let lower = |key: &str| d[key].as_str().unwrap().to_lowercase();
    let mut names: BTreeMap<String, String> = d["actors"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(name, address)| (name.clone(), address.as_str().unwrap().to_lowercase()))
        .collect();
    for (name, key) in [
        ("book", "book"),
        ("router", "router"),
        ("C", "clone"),
        ("S", "strategy"),
        ("WETH", "weth"),
        ("QUOTE", "quote"),
        ("BASE", "base"),
    ] {
        names.insert(name.to_owned(), lower(key));
    }
    names
}

/// Whether `actual` is `expected` (ACCEPTANCE 1's comparison): a name stands for its address, and `{"compare":
/// "presence and form", "form": f}` for any value of form `f` (a cursor, a hash).
fn check(expected: &Value, actual: &Value, names: &BTreeMap<String, String>, path: &str) {
    match expected {
        Value::Object(e) if e.get("compare").is_some() => {
            let text = actual
                .as_str()
                .unwrap_or_else(|| panic!("{path}: {actual} is no string"));
            match e["form"].as_str() {
                Some("hash") => assert!(
                    text.len() == 66 && text.starts_with("0x"),
                    "{path}: {text} is no hash"
                ),
                Some("cursor") => assert!(
                    !text.is_empty()
                        && text
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'),
                    "{path}: {text} is no cursor"
                ),
                other => panic!("{path}: no form {other:?}"),
            }
        }
        Value::Object(e) => {
            let a = actual
                .as_object()
                .unwrap_or_else(|| panic!("{path}: {actual} is no object"));
            for (key, value) in e {
                let field = a
                    .get(key)
                    .unwrap_or_else(|| panic!("{path}.{key} is missing"));
                check(value, field, names, &format!("{path}.{key}"));
            }
        }
        Value::Array(e) => {
            let a = actual
                .as_array()
                .unwrap_or_else(|| panic!("{path}: {actual} is no array"));
            assert_eq!(a.len(), e.len(), "{path}: length");
            for (i, (value, field)) in e.iter().zip(a).enumerate() {
                check(value, field, names, &format!("{path}[{i}]"));
            }
        }
        Value::String(text) if names.contains_key(text) => {
            assert_eq!(
                actual.as_str(),
                names.get(text).map(String::as_str),
                "{path}"
            );
        }
        other => assert_eq!(actual, other, "{path}"),
    }
}

/// `value` without its `cursor` fields, at any depth.
fn uncursored(value: &Value) -> Value {
    match value {
        Value::Object(o) => Value::Object(
            o.iter()
                .filter(|(k, _)| *k != "cursor")
                .map(|(k, v)| (k.clone(), uncursored(v)))
                .collect(),
        ),
        Value::Array(a) => Value::Array(a.iter().map(uncursored).collect()),
        other => other.clone(),
    }
}

/// Spec: API 6.3 (the rows of ALGORITHMS 10 newest first by their full key, every field of each kind, null where it
/// has none; each Take with its fills; pages by `before`, none twice and none skipped; `kinds`, `market` and the
/// pair), ALGORITHMS 10 (Fill, Claim, Cancel, Market order and Swap rows; a cancel paying fills gives a Claim ranked
/// 0 and a Cancel ranked 1), 10.1 (the swap's sides), 6 (a fill's rebate); 1.6 list 7
#[tokio::test]
async fn an_owners_history_lists_the_expected_rows_page_by_page() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let (base, _, cancel) = server(&db, None).await;
    let (a, d) = expected();
    let names = names(&d);
    for (owner, rows) in a["api"]["history"].as_object().unwrap() {
        let address = &names[owner];
        let url = format!("{base}/v1/31337/accounts/{address}/history");
        let mut got: Vec<Value> = Vec::new();
        let mut before: Option<String> = None;
        loop {
            let page_url = match &before {
                Some(c) => format!("{url}?limit=2&before={c}"),
                None => format!("{url}?limit=2"),
            };
            let (status, page) = get(&page_url).await;
            assert_eq!(status, 200, "{page}");
            got.extend(page["rows"].as_array().unwrap().iter().cloned());
            match page["next"].as_str() {
                Some(next) => before = Some(next.to_owned()),
                None => break,
            }
        }
        let want: Vec<&Value> = rows.as_array().unwrap().iter().map(|r| &r["row"]).collect();
        assert_eq!(got.len(), want.len(), "{owner}'s rows: {got:#?}");
        for (i, (row, expected)) in got.iter().zip(want).enumerate() {
            check(expected, row, &names, &format!("{owner}[{i}]"));
        }
        // one kind alone keeps its rows in order
        for kind in ["fill", "claim", "cancel", "market", "swap"] {
            let (_, page) = get(&format!("{url}?kinds={kind}&limit=1000")).await;
            let kinds: Vec<&str> = page["rows"]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| r["kind"].as_str().unwrap())
                .collect();
            let expected: Vec<&str> = got
                .iter()
                .map(|r| r["kind"].as_str().unwrap())
                .filter(|k| *k == kind)
                .collect();
            assert_eq!(kinds, expected, "{owner} kinds={kind}");
        }
    }
    let w1 = &names["W1"];
    let url = format!("{base}/v1/31337/accounts/{w1}/history");
    let (_, all) = get(&url).await;
    let (_, market) = get(&format!("{url}?market=3")).await;
    // a cursor carries its filter (API 1.6): rows of two filters compare without theirs
    assert_eq!(
        uncursored(&all["rows"]),
        uncursored(&market["rows"]),
        "every row of scenario A is market 3's"
    );
    let (_, none) = get(&format!("{url}?market=1")).await;
    assert_eq!(none["rows"], serde_json::json!([]));
    let (status, _) = get(&format!(
        "{url}?market=3&base={}&quote={}",
        names["BASE"], names["QUOTE"]
    ))
    .await;
    assert_eq!(status, 400, "at most one of market and the pair");
    let (status, _) = get(&format!("{url}?kinds=fill,bogus")).await;
    assert_eq!(status, 400);
    let (_, by_pair) = get(&format!(
        "{url}?base={}&quote={}",
        names["BASE"], names["QUOTE"]
    ))
    .await;
    assert_eq!(uncursored(&by_pair["rows"]), uncursored(&all["rows"]));
    cancel.cancel();
}
