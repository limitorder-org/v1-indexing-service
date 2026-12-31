//! The global fill feed with its flips (API.md 5.2, `flips=true`; 1.6, list 10; 3.3 `pair`; 3.5) over HTTP on
//! scenario A's committed state, against the rows the independent computation expects
//! (tests/acceptance/expected/A.json `api.feed`); and what each flip paid where a transaction flips several pairs, which
//! scenario A does not do, on rows written by hand.

use alloy_primitives::{Address, B256, U256};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use olobook_core::protocol::ids::{MarketId, Pos, Tick, VersionNo};
use olobook_core::state::rows::{FlipRow, HistoryRows, OrderEventKind, OrderEventRow, RowOrder};
use olobook_indexer::store::partitions::{self, Month};
use olobook_indexer::store::rows::{history, read_flips};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::account_history::{check, names, uncursored};
use crate::api::{get, server, tls};
use crate::orders::expected;
use crate::support::pg::TestDb;

/// A row's place in the list and its kind.
type Key = (u64, u64, u64, &'static str);

fn rows<'v>(page: &'v Value, name: &str) -> &'v Vec<Value> {
    page[name].as_array().unwrap()
}

/// A page's rows of both kinds in the list's order, `(block, logIndex, subIndex)`, a flip's `subIndex` 0.
fn merged(page: &Value) -> Vec<(Key, &Value)> {
    let at = |row: &Value, name: &str| row[name].as_u64().unwrap();
    let fills = rows(page, "fills").iter().map(|r| {
        (
            (at(r, "block"), at(r, "logIndex"), at(r, "subIndex"), "fill"),
            r,
        )
    });
    let flips = rows(page, "flips")
        .iter()
        .map(|r| ((at(r, "block"), at(r, "logIndex"), 0, "flip"), r));
    let mut all: Vec<(Key, &Value)> = fills.chain(flips).collect();
    all.sort_by_key(|(key, _)| *key);
    all
}

fn keys(page: &Value) -> Vec<Key> {
    merged(page).into_iter().map(|(key, _)| key).collect()
}

/// `api.feed`'s keys, in the list's order.
fn expected_keys(feed: &Value) -> Vec<Key> {
    rows(feed, "keys")
        .iter()
        .map(|k| {
            let kind = match k[3].as_str().unwrap() {
                "fill" => "fill",
                "flip" => "flip",
                other => panic!("no kind {other}"),
            };
            (
                k[0].as_u64().unwrap(),
                k[1].as_u64().unwrap(),
                k[2].as_u64().unwrap(),
                kind,
            )
        })
        .collect()
}

/// Every fill a take embeds (API.md 3.4) names the pair its row of the feed does, an order of a pair's among them.
async fn takes_name_the_same_pairs(base: &str, fills: &Value) {
    let key = |f: &Value| {
        (
            f["block"].as_u64(),
            f["logIndex"].as_u64(),
            f["subIndex"].as_u64(),
        )
    };
    let (status, page) = get(&format!("{base}/v1/31337/takes?limit=1000")).await;
    assert_eq!(status, 200, "{page}");
    let mut named = 0;
    for take in page["takes"].as_array().unwrap() {
        for fill in take["fills"].as_array().unwrap() {
            let listed = (fills.as_array().unwrap().iter())
                .find(|f| key(f) == key(fill))
                .unwrap();
            assert_eq!(fill["pair"], listed["pair"], "{fill}");
            named += usize::from(!fill["pair"].is_null());
        }
    }
    assert!(named > 0, "scenario A's takes fill orders of its pair");
}

/// Spec: API 5.2 (`flips=true`: one list of the fills and the flips in log order, `limit` counting both, `next` the last
/// row's cursor of either kind; without it `flips` is null and the fills are the same), 1.6 (list 10: every row's
/// cursor resumes after it, a page boundary skips and repeats none; oldest first, an empty page's `next` is the
/// request's cursor), 3.3 (`pair`), 3.4 (a take's fills), 3.5 (every field of a Flip, and no other); ACCEPTANCE 2 ("Fills and flips")
#[tokio::test]
async fn the_feed_lists_the_fills_and_the_flips_as_one_list() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let (base, _, cancel) = server(&db, None).await;
    let (a, d) = expected();
    let (feed, names) = (&a["api"]["feed"], names(&d));
    let want = expected_keys(feed);
    let url = format!("{base}/v1/31337/fills");

    let (status, whole) = get(&format!("{url}?fromBlock=0&flips=true&limit=1000")).await;
    assert_eq!(status, 200, "{whole}");
    assert_eq!(keys(&whole), want);
    for name in ["fills", "flips"] {
        check(&feed[name], &whole[name], &names, name);
    }
    let fields =
        |row: &Value| -> Vec<String> { row.as_object().unwrap().keys().cloned().collect() };
    assert_eq!(
        fields(&whole["flips"][0]),
        fields(&feed["flips"][0]),
        "a Flip's fields are 3.5's"
    );

    for limit in [1, 2, 3] {
        let (mut got, mut next) = (Vec::new(), None::<String>);
        loop {
            let from = next
                .as_ref()
                .map_or("fromBlock=0".to_owned(), |c| format!("after={c}"));
            let (_, page) = get(&format!("{url}?{from}&flips=true&limit={limit}")).await;
            let page_keys = keys(&page);
            assert!(page_keys.len() <= limit, "limit counts both kinds");
            if let Some((_, last)) = merged(&page).last() {
                assert_eq!(
                    page["next"], last["cursor"],
                    "the last row's, of either kind"
                );
            } else {
                assert_eq!(
                    page["next"].as_str(),
                    next.as_deref(),
                    "an empty page's next"
                );
                break;
            }
            next = page["next"].as_str().map(str::to_owned);
            got.extend(page_keys);
        }
        assert_eq!(got, want, "pages of {limit}");
    }
    for (i, (_, row)) in merged(&whole).into_iter().enumerate() {
        let after = row["cursor"].as_str().unwrap();
        let (_, page) = get(&format!("{url}?after={after}&flips=true&limit=1000")).await;
        assert_eq!(keys(&page), want[i + 1..], "after row {i}");
    }
    let flip = want.iter().find(|k| k.3 == "flip").unwrap().0;
    for from in [flip, flip + 1] {
        let (_, page) = get(&format!("{url}?fromBlock={from}&flips=true&limit=1000")).await;
        let of: Vec<Key> = want.iter().copied().filter(|k| k.0 >= from).collect();
        assert_eq!(keys(&page), of, "from block {from}");
    }

    takes_name_the_same_pairs(&base, &whole["fills"]).await;
    let (_, alone) = get(&format!("{url}?fromBlock=0&limit=1000")).await;
    assert_eq!(alone["flips"], Value::Null, "not asked for");
    assert_eq!(uncursored(&alone["fills"]), uncursored(&whole["fills"]));
    cancel.cancel();
}

/// Spec: API 5.2 (`flips`: a boolean, false by default, `400 bad_request` on any request but the global fill feed's), 1.5
/// (`details.param` names it), 1.6 (a cursor of list 3 is none of list 10, nor one of list 10 of list 3; `flips` is no
/// filter parameter, so the fills list's cursors stay what they were)
#[tokio::test]
async fn only_the_global_feed_takes_flips_and_its_cursors_are_its_own() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let (base, _, cancel) = server(&db, None).await;
    let url = format!("{base}/v1/31337/fills");
    let owner = format!("{:#x}", Address::repeat_byte(1));
    let (_, fills) = get(&format!("{url}?fromBlock=0&limit=1")).await;
    let (_, both) = get(&format!("{url}?fromBlock=0&flips=true&limit=1")).await;
    let (of_fills, of_both) = (
        fills["next"].as_str().unwrap(),
        both["next"].as_str().unwrap(),
    );
    for query in [
        "flips=true".to_owned(),
        format!("flips=true&before={of_fills}"),
        "flips=true&fromBlock=0&market=3".to_owned(),
        format!("flips=true&fromBlock=0&owner={owner}"),
        "flips=true&fromBlock=0&take=41.0".to_owned(),
        "flips=1&fromBlock=0".to_owned(),
    ] {
        let (status, body) = get(&format!("{url}?{query}")).await;
        assert_eq!(
            (
                status,
                body["error"]["code"].as_str(),
                body["error"]["details"]["param"].as_str()
            ),
            (400, Some("bad_request"), Some("flips")),
            "{query}"
        );
    }
    for query in ["flips=false", "flips=false&fromBlock=0&market=3"] {
        let (status, page) = get(&format!("{url}?{query}")).await;
        assert_eq!((status, &page["flips"]), (200, &Value::Null), "{query}");
    }
    for query in [
        format!("after={of_fills}&flips=true"),
        format!("after={of_both}"),
    ] {
        let (status, body) = get(&format!("{url}?{query}")).await;
        assert_eq!(
            (status, body["error"]["code"].as_str()),
            (400, Some("bad_cursor")),
            "{query}"
        );
    }
    let filter = Sha256::digest(b"market=&owner=&take=");
    let bytes = URL_SAFE_NO_PAD.decode(of_fills).unwrap();
    assert_eq!((bytes[1], &bytes[7..15]), (3, &filter[..8]), "list 3's");
    let bytes = URL_SAFE_NO_PAD.decode(of_both).unwrap();
    assert_eq!((bytes[1], &bytes[7..15]), (10, &filter[..8]), "list 10's");
    cancel.cancel();
}

/// Spec: API 1.6 ("The page": never a row below `meta.historyFrom.block`), 5.2, 3.5 (every flip listed has its `paid`):
/// `flips` rows outlive a dropped month, whose `order_events` do not (SCHEMA 5), so the feed from before the coverage
/// starts at it, for the flips as for the fills
#[tokio::test]
async fn the_feed_starts_at_the_history_it_covers() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let (base, _, cancel) = server(&db, None).await;
    let (a, _) = expected();
    let want = expected_keys(&a["api"]["feed"]);
    let first = want.iter().find(|k| k.3 == "flip").unwrap().0;
    let covered = i64::try_from(first + 1).unwrap();
    for sql in [
        "UPDATE deployments SET history_from_block = $1",
        "DELETE FROM order_events WHERE block_number < $1",
    ] {
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(covered)
            .execute(&db.pool)
            .await
            .unwrap();
    }
    let url = format!("{base}/v1/31337/fills?fromBlock=0&flips=true&limit=1000");
    let (status, page) = get(&url).await;
    assert_eq!(status, 200, "{page}");
    let of: Vec<Key> = want.iter().copied().filter(|k| k.0 > first).collect();
    assert_eq!(keys(&page), of, "from the coverage's first block");
    cancel.cancel();
}

const DEP: i16 = 1;
const BLOCK: u64 = 50;
const OWNER: Address = Address::repeat_byte(0x0a);
const CLONE: Address = Address::repeat_byte(0xc1);
const STRATEGY: Address = Address::repeat_byte(0x5a);

/// A pool order's row of `CLONE` in market 3, version 2, of `BLOCK`'s first transaction: at `log`, on the bid's side or
/// the ask's, at `tick`, `paid` fills settled.
fn event(log: u32, kind: OrderEventKind, is_bid: bool, tick: u32, paid: u64) -> OrderEventRow {
    OrderEventRow {
        block_number: BLOCK,
        log_index: log,
        sub_index: 0,
        seq: 0,
        block_time: 1_800_000_000 + BLOCK,
        tx_hash: B256::repeat_byte(1),
        call_log_index: log,
        kind,
        market_id: MarketId(3),
        version: VersionNo(2),
        order: RowOrder::Pool { pos: Pos(log) },
        incarnation: 1,
        maker: CLONE,
        owner: OWNER,
        is_bid_before: Some(is_bid),
        is_bid_after: Some(is_bid),
        tick_before: Some(Tick(tick)),
        tick_after: Some(Tick(tick)),
        open_before: U256::from(1),
        open_after: U256::from(1),
        filled_paid: U256::from(paid),
        proceeds: U256::ZERO,
        fee: U256::ZERO,
        maker_part: U256::ZERO,
        refund: U256::ZERO,
        escrow: U256::ZERO,
        give_back: U256::ZERO,
    }
}

/// A flip of `STRATEGY`'s pair `pair_id` in `BLOCK`'s first transaction: at `log`, the leg grown on the bid's side or
/// the ask's.
fn flip(log: u32, pair_id: u32, leg_is_bid: bool) -> FlipRow {
    FlipRow {
        block_number: BLOCK,
        log_index: log,
        block_time: 1_800_000_000 + BLOCK,
        tx_hash: B256::repeat_byte(1),
        strategy: STRATEGY,
        caller: OWNER,
        pair_id,
        market_id: MarketId(3),
        version: VersionNo(2),
        from_version: VersionNo(2),
        leg_pos: Pos(log),
        leg_incarnation: 1,
        leg_tick: Tick(500),
        leg_is_bid,
        leg_amount: U256::from(9),
        grown_by: U256::from(9),
        round_trip: false,
    }
}

/// Writes `CLONE`'s strategy and `rows` to an empty database.
async fn written(rows: &HistoryRows) -> Option<TestDb> {
    let db = TestDb::new().await?;
    let mut conn = db.pool.acquire().await.unwrap();
    for sql in [
        "SET session_replication_role = replica",
        "INSERT INTO flip_strategies (dep, strategy, broker, owner, enabled, min_eligible_filled, retired_flips,
           retired_round_trips, created_block, factory)
         VALUES (1, decode(repeat('5a', 20), 'hex'), decode(repeat('c1', 20), 'hex'), decode(repeat('0a', 20), 'hex'),
           true, 0, 0, 0, 1, decode(repeat('f1', 20), 'hex'))",
        "SET session_replication_role = origin",
    ] {
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .execute(&mut *conn)
            .await
            .unwrap();
    }
    let month = Month::of(1_800_000_000 + BLOCK).unwrap();
    partitions::ensure(&db.pool, &[month].into()).await.unwrap();
    history::write(&mut conn, DEP, rows).await.unwrap();
    drop(conn);
    Some(db)
}

/// Spec: API 3.5 (`paid`: the last row before the `Flipped` in its transaction, of the clone's orders in `fromVersion`
/// of the market, on the other side, with `filled_paid > 0`, so this pair's however many the transaction flips; a flip
/// that grows both legs is two), 5.2 (oldest first above the key)
#[tokio::test]
async fn each_flip_of_a_transaction_names_the_fills_it_paid() {
    use OrderEventKind::{Claim, Modify};
    let other = |mut row: OrderEventRow, change: fn(&mut OrderEventRow)| {
        change(&mut row);
        row
    };
    let rows = HistoryRows {
        order_events: vec![
            // before the flips, in the same transaction or another: none is what a flip paid
            event(1, Claim, true, 90, 1),
            event(2, Claim, false, 190, 1),
            // pair 0, both legs filled: the bid claimed, the ask modified with its own fills paid, the ask grown; then
            // the bid modified, no fill left to pay, and grown
            event(3, Claim, true, 100, 5),
            event(4, Modify, false, 200, 2),
            event(6, Modify, true, 100, 0),
            // pair 1: its bid claimed, its empty ask placed and grown
            event(8, Claim, true, 110, 7),
            // rows that differ from what pair 1 paid in one thing each, nearer its flip: the first paid no fill
            event(9, Modify, true, 115, 0),
            other(event(9, Claim, true, 111, 1), |r| r.maker = OWNER),
            other(event(9, Claim, true, 112, 1), |r| r.market_id = MarketId(4)),
            other(event(9, Claim, true, 113, 1), |r| r.version = VersionNo(1)),
            other(event(9, Claim, true, 114, 1), |r| {
                r.tx_hash = B256::repeat_byte(2)
            }),
            // after pair 1's flip
            event(11, Claim, true, 120, 1),
        ],
        flips: vec![flip(5, 0, false), flip(7, 0, true), flip(10, 1, false)],
        ..HistoryRows::default()
    };
    let Some(db) = written(&rows).await else {
        return;
    };
    let mut conn = db.pool.acquire().await.unwrap();
    let block = i64::try_from(BLOCK).unwrap();
    let got = read_flips::feed(&mut conn, DEP, (block, -1), 10)
        .await
        .unwrap();
    let paid: Vec<(u32, u32, u64)> = got
        .iter()
        .map(|f| (f.row.log_index, f.paid.tick.0, f.paid.base.to()))
        .collect();
    assert_eq!(paid, vec![(5, 100, 5), (7, 200, 2), (10, 110, 7)]);
    assert!(got.iter().zip(&rows.flips).all(|(g, w)| g.row == *w));
    assert!(got.iter().all(|f| (f.clone, f.owner) == (CLONE, OWNER)));
    let above = read_flips::feed(&mut conn, DEP, (block, 5), 1)
        .await
        .unwrap();
    assert_eq!(above.len(), 1);
    assert_eq!(above[0].row.log_index, 7, "strictly above the key");
    assert!(
        read_flips::feed(&mut conn, DEP, (block, 10), 10)
            .await
            .unwrap()
            .is_empty()
    );
}

/// Spec: API 3.5 (every flip has its `paid`), 1.2 (a value is never made up): a flip whose paid fills are missing is an
/// error of the read, not a row without them
#[tokio::test]
async fn a_flip_without_the_fills_it_paid_is_an_error() {
    let rows = HistoryRows {
        flips: vec![flip(5, 0, false)],
        ..HistoryRows::default()
    };
    let Some(db) = written(&rows).await else {
        return;
    };
    let mut conn = db.pool.acquire().await.unwrap();
    let error = read_flips::feed(&mut conn, DEP, (0, -1), 10)
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("block 50, log 5"),
        "it names the flip: {error}"
    );
}
