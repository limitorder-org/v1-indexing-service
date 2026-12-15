//! The takes and fills lists read back (API.md 5.1, 5.2, 1.6; SCHEMA.md 4.1, 4.2) on scenario A's stream: pages in the order of the
//! full key, newest first below a bound or oldest first above one, every take exactly once; each filter's pages are the
//! matching takes of the whole list; no take below the history coverage; each take's first fills in record order.

use olobook_core::protocol::topics;
use olobook_core::state::rows::{FillRow, TakeRow};
use olobook_indexer::store::rows::read_fills::{FillBound, FillFilter, fills};
use olobook_indexer::store::rows::read_takes::{Bound, TakeFilter, first_fills, takes};
use serde_json::Value;

use crate::round_trip::scenario_a;
use crate::support::fake_chain::read_stream;
use crate::support::pg::TestDb;

const ACCEPTANCE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/acceptance");
const TOP: (i64, i32) = (i64::MAX, i32::MAX);

/// Every page of `filter`, newest first, `limit` a page.
async fn newest(
    db: &TestDb,
    dep: i16,
    filter: TakeFilter,
    min_block: i64,
    limit: i64,
) -> Vec<TakeRow> {
    let mut conn = db.pool.acquire().await.unwrap();
    let (mut all, mut key) = (Vec::new(), TOP);
    loop {
        let page = takes(
            &mut conn,
            dep,
            filter,
            Bound::Below { key, min_block },
            limit,
        )
        .await
        .unwrap();
        assert!(page.len() <= usize::try_from(limit).unwrap());
        let Some(last) = page.last() else { return all };
        let next = (
            i64::try_from(last.block_number).unwrap(),
            i32::try_from(last.log_index).unwrap(),
        );
        assert!(next < key, "a page moves below its cursor {key:?}");
        key = next;
        all.extend(page);
    }
}

/// Every page of every take, oldest first from block `from`.
async fn oldest(db: &TestDb, dep: i16, from: u64, limit: i64) -> Vec<TakeRow> {
    let mut conn = db.pool.acquire().await.unwrap();
    let (mut all, mut key) = (Vec::new(), (i64::try_from(from).unwrap(), -1));
    loop {
        let page = takes(&mut conn, dep, TakeFilter::All, Bound::Above { key }, limit)
            .await
            .unwrap();
        let Some(last) = page.last() else { return all };
        let next = (
            i64::try_from(last.block_number).unwrap(),
            i32::try_from(last.log_index).unwrap(),
        );
        assert!(next > key, "a page moves above its cursor {key:?}");
        key = next;
        all.extend(page);
    }
}

/// Spec: API 1.6 (list 2, takes: newest first, oldest first from `after` or `fromBlock`; the full key `(block,
/// logIndex)`; a strict comparison with a cursor skips no row; never a row below `historyFrom.block`), 5.1 (at most one
/// of market, owner, tx); EVENTS 4.11 (one take row per Take log)
#[tokio::test]
async fn takes_page_by_their_full_key_with_each_filter() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let (deployment, _, _) = scenario_a(&db).await;
    let dep = deployment.dep;
    let stream = read_stream(&format!("{ACCEPTANCE}/expected/oracle/a/blocks.jsonl"));
    let take_logs = stream
        .iter()
        .flat_map(|b| &b.logs)
        .filter(|log: &&Value| log["topics"][0].as_str() == Some(&format!("{:#x}", topics::TAKE)))
        .count();

    let all = newest(&db, dep, TakeFilter::All, 0, 2).await;
    assert_eq!(all.len(), take_logs, "one row per Take log");
    let keys: Vec<(u64, u32)> = all.iter().map(|t| (t.block_number, t.log_index)).collect();
    assert!(
        keys.windows(2).all(|w| w[0] > w[1]),
        "strictly newest first: {keys:?}"
    );
    assert_eq!(
        newest(&db, dep, TakeFilter::All, 0, 1_000).await,
        all,
        "the page size changes nothing"
    );

    let from = keys[keys.len() / 2].0;
    let mut expected: Vec<TakeRow> = all
        .iter()
        .filter(|t| t.block_number >= from)
        .cloned()
        .collect();
    expected.reverse();
    assert_eq!(
        oldest(&db, dep, from, 2).await,
        expected,
        "oldest first from a block"
    );
    let covered: Vec<TakeRow> = all
        .iter()
        .filter(|t| t.block_number >= from)
        .cloned()
        .collect();
    assert_eq!(
        newest(&db, dep, TakeFilter::All, i64::try_from(from).unwrap(), 2).await,
        covered,
        "the coverage"
    );

    assert_filters(&db, dep, &all).await;
    assert_first_fills(&db, dep, &all).await;
}

/// Each filter's pages are the whole list's matching takes (API.md 5.1).
async fn assert_filters(db: &TestDb, dep: i16, all: &[TakeRow]) {
    let take = all[0].clone();
    for filter in [
        TakeFilter::Market(take.market_id),
        TakeFilter::Owner(take.owner),
        TakeFilter::Tx(take.tx_hash),
    ] {
        let matching: Vec<TakeRow> = all
            .iter()
            .filter(|t| match filter {
                TakeFilter::Market(m) => t.market_id == m,
                TakeFilter::Owner(o) => t.owner == o,
                TakeFilter::Tx(h) => t.tx_hash == h,
                TakeFilter::All => true,
            })
            .cloned()
            .collect();
        assert_eq!(newest(db, dep, filter, 0, 2).await, matching, "{filter:?}");
    }
}

/// Each take's first `n` fills, in record order (API.md 5.1, 3.4 `fills`).
async fn assert_first_fills(db: &TestDb, dep: i16, all: &[TakeRow]) {
    let mut conn = db.pool.acquire().await.unwrap();
    let keys: Vec<(u64, u32)> = all.iter().map(|t| (t.block_number, t.log_index)).collect();
    for n in [1, 10] {
        let fills = first_fills(&mut conn, dep, &keys, n).await.unwrap();
        for t in all {
            let of = fills
                .get(&(t.block_number, t.log_index))
                .cloned()
                .unwrap_or_default();
            assert_eq!(
                of.len(),
                usize::try_from(t.fill_count.min(n)).unwrap(),
                "take {:?}",
                (t.block_number, t.log_index)
            );
            let subs: Vec<u32> = of.iter().map(|f| f.sub_index).collect();
            assert_eq!(
                subs,
                (0..u32::try_from(of.len()).unwrap()).collect::<Vec<_>>(),
                "record order"
            );
        }
    }
}

/// Every page of fills of `filter`, `limit` a page, newest first, or oldest first from the start.
async fn fill_pages(
    db: &TestDb,
    dep: i16,
    filter: FillFilter,
    newest_first: bool,
    limit: i64,
) -> Vec<FillRow> {
    let mut conn = db.pool.acquire().await.unwrap();
    let (mut all, mut key) = (
        Vec::new(),
        if newest_first {
            (i64::MAX, i32::MAX, i32::MAX)
        } else {
            (0, -1, -1)
        },
    );
    loop {
        let bound = if newest_first {
            FillBound::Below { key, min_block: 0 }
        } else {
            FillBound::Above { key }
        };
        let page: Vec<FillRow> = (fills(&mut conn, dep, filter, bound, limit)
            .await
            .unwrap()
            .into_iter())
        .map(|(fill, _)| fill)
        .collect();
        let Some(last) = page.last() else { return all };
        let next = (
            i64::try_from(last.block_number).unwrap(),
            i32::try_from(last.log_index).unwrap(),
            i32::try_from(last.sub_index).unwrap(),
        );
        assert!(
            if newest_first { next < key } else { next > key },
            "a page moves past its cursor {key:?}"
        );
        key = next;
        all.extend(page);
    }
}

/// Spec: API 1.6 (list 3, fills: the full key `(block, logIndex, subIndex)`; newest first, oldest first from
/// `after`), 5.2 (one filter of market, owner or take; the global fill feed oldest first; a take's fills in record
/// order); EVENTS 4.11 (a fill row per record of a Take: the record count in its data's first word above bit 8)
#[tokio::test]
async fn fills_page_by_their_full_key_with_each_filter() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let (deployment, _, _) = scenario_a(&db).await;
    let dep = deployment.dep;
    let stream = read_stream(&format!("{ACCEPTANCE}/expected/oracle/a/blocks.jsonl"));
    let take = format!("{:#x}", topics::TAKE);
    let records: usize = (stream.iter().flat_map(|b| &b.logs))
        .filter(|log: &&Value| log["topics"][0].as_str() == Some(&take))
        .map(|log| {
            let data = alloy_primitives::hex::decode(log["data"].as_str().unwrap()).unwrap();
            usize::try_from(alloy_primitives::U256::from_be_slice(&data[..32]) >> 8_usize).unwrap()
        })
        .sum();

    let all = fill_pages(&db, dep, FillFilter::All, true, 3).await;
    assert_eq!(all.len(), records, "one row per record");
    let keys: Vec<(u64, u32, u32)> = all
        .iter()
        .map(|f| (f.block_number, f.log_index, f.sub_index))
        .collect();
    assert!(
        keys.windows(2).all(|w| w[0] > w[1]),
        "strictly newest first"
    );
    let mut feed = fill_pages(&db, dep, FillFilter::All, false, 3).await;
    feed.reverse();
    assert_eq!(feed, all, "the global feed is the same rows oldest first");

    let first = all[0].clone();
    for filter in [
        FillFilter::Market(first.market_id),
        FillFilter::Owner(first.owner),
    ] {
        let matching: Vec<FillRow> = all
            .iter()
            .filter(|f| match filter {
                FillFilter::Market(m) => f.market_id == m,
                FillFilter::Owner(o) => f.owner == o,
                FillFilter::All | FillFilter::Take(_) => true,
            })
            .cloned()
            .collect();
        assert_eq!(
            fill_pages(&db, dep, filter, true, 2).await,
            matching,
            "{filter:?}"
        );
    }
    let one = (first.block_number, first.log_index);
    let of_take: Vec<FillRow> = fill_pages(&db, dep, FillFilter::Take(one), false, 2).await;
    let mut expected: Vec<FillRow> = all
        .iter()
        .filter(|f| (f.block_number, f.log_index) == one)
        .cloned()
        .collect();
    expected.reverse();
    assert_eq!(of_take, expected, "the take's fills in record order");
}
