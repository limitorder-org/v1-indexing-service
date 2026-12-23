//! An owner's History over HTTP (API.md 6.3; ALGORITHMS.md 10) on scenario A's committed state, row by row against
//! the rows the independent computation expects (tests/acceptance/expected/A.json `api.history`); and `flip_pair_events`
//! rows of every kind, which scenario A does not all make, written and read back by kind and by pair (SCHEMA.md 4.9).

use alloy_primitives::{Address, B256, U256};
use olobook_core::protocol::ids::{MarketId, Pos, Tick, VersionNo};
use olobook_core::state::rows::{FlipPairEventRow, HistoryRows, PairEventKind};
use olobook_indexer::store::rows::read_account::{self, Source};
use olobook_indexer::store::rows::{history, read_pairs};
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

/// Whether `actual` is `expected`, with no field more (ACCEPTANCE 1's comparison): a name stands for its address, and
/// `{"compare": "presence and form", "form": f}` for any value of form `f` (a cursor, a hash).
pub(crate) fn check(
    expected: &Value,
    actual: &Value,
    names: &BTreeMap<String, String>,
    path: &str,
) {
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
            let more = a.keys().find(|key| !e.contains_key(*key));
            assert_eq!(more, None, "{path}: a field no document names");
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
pub(crate) fn uncursored(value: &Value) -> Value {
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

/// One kind alone keeps its rows in order (API.md 6.3 `kinds`): `got` the owner's rows of every kind.
async fn each_kind_alone(url: &str, got: &[Value], owner: &str) {
    for kind in [
        "fill",
        "claim",
        "cancel",
        "market",
        "swap",
        "flip",
        "batch_settle",
        "pair_hosted",
        "pair_updated",
        "pair_moved",
        "pair_cancelled",
    ] {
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

/// Spec: API 6.3 (the rows of ALGORITHMS 10 newest first by their full key, every field of each kind, null where it
/// has none; each Take with its fills; pages by `before`, none twice and none skipped; `kinds`, `market` and the
/// pair), ALGORITHMS 10 (Fill, Claim, Cancel, Market order, Swap, Flip, Batch settle and Pair rows; a cancel paying
/// fills gives a Claim ranked 0 and a Cancel ranked 1; a flip of the owner's strategy, a batch call that settled fills
/// and a PairSet or PairCancelled of the owner's pair, each alone at its log), 10.1 (the swap's sides), 6 (a fill's
/// rebate); EVENTS 5.6 (the pair rows' kinds and legs' amounts); 1.6 list 7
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
        each_kind_alone(&url, &got, owner).await;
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

const PAIR_OWNER: Address = Address::repeat_byte(0x0a);
const PAIR_STRATEGY: Address = Address::repeat_byte(0x5a);

/// A `flip_pair_events` row of `PAIR_STRATEGY`'s pair at `block`, its values all from the block.
fn pair_event(block: u64, pair_id: u32, kind: PairEventKind) -> FlipPairEventRow {
    FlipPairEventRow {
        block_number: block,
        log_index: 2,
        block_time: 1_800_000_000 + block,
        tx_hash: B256::repeat_byte(u8::try_from(block).unwrap()),
        strategy: PAIR_STRATEGY,
        clone: Address::repeat_byte(0xc1),
        owner: PAIR_OWNER,
        pair_id,
        kind,
        market_id: MarketId(3),
        version: VersionNo(u16::try_from(block).unwrap()),
        bid_pos: Pos(9),
        ask_pos: Pos(10),
        bid_tick: Tick(100),
        ask_tick: Tick(200),
        bid_amount: U256::from(block * 10),
        ask_amount: U256::from(block * 20),
    }
}

/// A hosting's values, or a hosted row's.
type HostedOf = Option<(u64, u64, B256, U256, U256)>;

fn hosted_of(hosting: &(Option<read_pairs::Hosted>, Option<u64>)) -> HostedOf {
    hosting
        .0
        .as_ref()
        .map(|h| (h.block, h.time, h.tx, h.bid_amount, h.ask_amount))
}

fn row_of(e: &FlipPairEventRow) -> HostedOf {
    Some((
        e.block_number,
        e.block_time,
        e.tx_hash,
        e.bid_amount,
        e.ask_amount,
    ))
}

/// Spec: SCHEMA 4.9 (a row per PairSet and PairCancelled, its kind 0 hosted, 1 updated, 2 moved, 3 cancelled), 6 step 2
/// (written by COPY); API 6.3 (`kinds` keeps the pair rows of the kinds named, newest first); ALGORITHMS 11.5 (a pair's
/// hosting is its `hosted` row, its last update its newest `updated` row's time, each none when no such row is held)
#[tokio::test]
async fn pair_rows_of_each_kind_read_back_by_kind_and_by_pair() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    // pair 0 hosted, amended twice, moved; pair 1 hosted and cancelled; pair 2 has no row (hosted before an import)
    let events = vec![
        pair_event(10, 0, PairEventKind::Hosted),
        pair_event(11, 0, PairEventKind::Updated),
        pair_event(12, 0, PairEventKind::Updated),
        pair_event(13, 0, PairEventKind::Moved),
        pair_event(14, 1, PairEventKind::Hosted),
        pair_event(15, 1, PairEventKind::Cancelled),
    ];
    let mut conn = db.pool.acquire().await.unwrap();
    let rows = HistoryRows {
        flip_pair_events: events.clone(),
        ..HistoryRows::default()
    };
    history::write(&mut conn, 1, &rows).await.unwrap();
    let source = Source {
        dep: 1,
        owner: PAIR_OWNER,
        markets: None,
        floor: 0,
        limit: 100,
    };
    for (code, kind) in [
        (0, PairEventKind::Hosted),
        (1, PairEventKind::Updated),
        (2, PairEventKind::Moved),
        (3, PairEventKind::Cancelled),
    ] {
        let got = read_account::pair_events(&mut conn, &source, &[code], (i64::MAX, i32::MAX))
            .await
            .unwrap();
        let want: Vec<FlipPairEventRow> = events
            .iter()
            .rev()
            .filter(|e| e.kind == kind)
            .cloned()
            .collect();
        assert_eq!(got, want, "kind {code}");
    }
    let pairs = [(PAIR_STRATEGY, 0), (PAIR_STRATEGY, 1), (PAIR_STRATEGY, 2)];
    let hostings = read_pairs::hostings(&mut conn, 1, &pairs).await.unwrap();
    assert_eq!(
        hosted_of(&hostings[0]),
        row_of(&events[0]),
        "pair 0's hosting"
    );
    assert_eq!(
        hostings[0].1,
        Some(events[2].block_time),
        "pair 0's last update"
    );
    assert_eq!(
        hosted_of(&hostings[1]),
        row_of(&events[4]),
        "pair 1's hosting"
    );
    assert_eq!(hostings[1].1, None, "pair 1 was never updated");
    assert_eq!(hosted_of(&hostings[2]), None, "pair 2 has no row");
    assert_eq!(hostings[2].1, None, "pair 2 has no row");
}
