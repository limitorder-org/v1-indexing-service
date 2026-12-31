//! An owner's swaps (SCHEMA.md 4.10; ALGORITHMS.md 10.1; API.md 6.3), of both kinds and of an executor alone: written as a
//! batch writes them, read back with their own takes by every filter, and answered over HTTP.

use alloy_primitives::{Address, B256, U256, hex};
use olobook_core::protocol::ids::{MarketId, Tick, VersionNo};
use olobook_core::state::rows::{HistoryRows, SwapExecutor, SwapRow, SwapSide, TakeRow};
use olobook_indexer::store::partitions::{self, Month};
use olobook_indexer::store::rows::read_account::{self, Source};
use olobook_indexer::store::rows::{history, read_swaps};
use serde_json::{Value, json};
use std::collections::BTreeMap;

use crate::api::{get, server, tls};
use crate::orders::expected;
use crate::support::pg::TestDb;

/// The owner of the swaps and takes below, two listed routers, and an executor.
const SENDER: Address = Address::repeat_byte(0x0b);
const ROUTERS: [Address; 2] = [Address::repeat_byte(0x51), Address::repeat_byte(0x52)];
const EXECUTOR: Address = Address::repeat_byte(0xe0);

/// When block `block` was made.
fn time_of(block: u64) -> u64 {
    1_800_000_000 + block
}

/// The one transaction of block `block`.
fn tx_of(block: u64) -> B256 {
    B256::with_last_byte(u8::try_from(block % 251).unwrap())
}

/// A buy of `SENDER`'s of 10 base for 20 quote and a fee of 1, at `(block, log_index)` on `market`, by `taker`, a part of
/// the swap at `swap` when `taker` is a router, which `SENDER` then paid and which gave to `OTHER`.
fn take((block, log_index): (u64, u32), taker: Address, market: u32, swap: Option<u32>) -> TakeRow {
    TakeRow {
        block_number: block,
        log_index,
        block_time: time_of(block),
        tx_hash: tx_of(block),
        market_id: MarketId(market),
        version: VersionNo(2),
        taker,
        owner: SENDER,
        is_buy: true,
        base: U256::from(10),
        quote: U256::from(20),
        fee: U256::ONE,
        fill_count: 1,
        first_tick: Tick(100),
        last_tick: Tick(100),
        in_from: swap.map(|_| SENDER),
        out_to: swap.map(|_| OTHER),
        flows_known: swap.map(|_| true),
        swap_log_index: swap,
    }
}

/// `amount` of `token`, of or for `party`: native ETH without one.
fn part(token: Address, amount: u64, party: Option<Address>) -> Option<SwapSide> {
    Some(SwapSide {
        token,
        amount: U256::from(amount),
        native: party.is_none(),
        party,
    })
}

/// `SENDER`'s swap at `(block, log_index, sub_index)`, which paid `pay` and gave `receive`.
fn swap(
    (block, log_index, sub_index): (u64, u32, u32),
    pay: Option<SwapSide>,
    receive: Option<SwapSide>,
) -> SwapRow {
    SwapRow {
        block_number: block,
        log_index,
        sub_index,
        block_time: time_of(block),
        tx_hash: tx_of(block),
        sender: SENDER,
        owner: SENDER,
        flows_known: pay.is_some() || receive.is_some(),
        pay,
        receive,
        kept: None,
        channel: 0,
        executor: None,
        markets: Vec::new(),
    }
}

/// `row`, its takes on `markets`.
fn on(markets: &[u32], row: SwapRow) -> SwapRow {
    SwapRow {
        markets: markets.iter().copied().map(MarketId).collect(),
        ..row
    }
}

/// The first 2,048 bytes of an answer of `length` bytes.
fn first_bytes(length: usize) -> Vec<u8> {
    (0..=255).cycle().take(length.min(2_048)).collect()
}

/// What [`EXECUTOR`] answered, `length` bytes.
fn answered(length: usize) -> Option<SwapExecutor> {
    Some(SwapExecutor {
        address: EXECUTOR,
        fills_length: length,
        fills: first_bytes(length),
    })
}

/// An `account_mismatches` row of `account` whose window is block `block` alone.
fn mismatch(account: Address, block: u64) -> history::MismatchRow {
    history::MismatchRow {
        block_number: block,
        block_time: time_of(block),
        batch_from: block,
        account,
        token_id: 1,
        read_before: 0,
        balance_before: U256::ZERO,
        balance_after: U256::ONE,
        gross: (U256::ZERO, false),
        external: (U256::ZERO, false),
    }
}

/// Writes `takes`, `swaps` and `mismatches` as a batch of deployment 1 does.
async fn write(
    db: &TestDb,
    (takes, swaps): (&[TakeRow], &[SwapRow]),
    mismatches: &[history::MismatchRow],
) {
    let month = Month::of(time_of(0)).unwrap();
    partitions::ensure(&db.pool, &[month].into()).await.unwrap();
    let mut conn = db.pool.acquire().await.unwrap();
    let rows = HistoryRows {
        takes: takes.to_vec(),
        swaps: swaps.to_vec(),
        ..HistoryRows::default()
    };
    history::write(&mut conn, 1, &rows).await.unwrap();
    history::write_mismatches(&mut conn, 1, mismatches)
        .await
        .unwrap();
}

/// `SENDER`'s swaps of deployment 1, of every market or of those given, 100 at most.
fn source(markets: Option<Vec<i64>>) -> Source {
    Source {
        dep: 1,
        owner: SENDER,
        markets,
        floor: 0,
        limit: 100,
    }
}

const NEWEST: (i64, i32, i32) = (i64::MAX, i32::MAX, i32::MAX);
/// Three tokens.
const A: Address = Address::repeat_byte(0xaa);
const X: Address = Address::repeat_byte(0xcc);
const B: Address = Address::repeat_byte(0xbb);
const OTHER: Address = Address::repeat_byte(0x0d);

/// Block 1, one transaction: a trade with an event, a clone's take, then a trade without one through both routers, whose
/// flows are not known. Block 2: a route from `A` to `B` over `X`.
fn takes() -> [TakeRow; 6] {
    let [one, two] = ROUTERS;
    [
        take((1, 3), two, 3, Some(6)),
        take((1, 5), Address::repeat_byte(0xc1), 3, None),
        take((1, 7), one, 4, Some(9)),
        take((1, 9), two, 5, Some(9)),
        take((2, 1), two, 6, Some(3)),
        take((2, 2), two, 7, Some(3)),
    ]
}

/// The swaps of [`takes`] and, in block 3, one of an executor alone and somebody else's, newest first.
fn swaps() -> [SwapRow; 5] {
    let by_sender = |token, amount| part(token, amount, Some(SENDER));
    let theirs = SwapRow {
        owner: OTHER,
        executor: answered(0),
        ..swap((3, 8, 0), by_sender(A, 1), by_sender(B, 1))
    };
    let with_event = SwapRow {
        channel: 16_777_215,
        kept: Some(U256::MAX),
        ..swap((1, 6, 0), by_sender(A, 21), part(X, 10, None))
    };
    let route = SwapRow {
        kept: Some(U256::ZERO),
        ..swap((2, 3, 0), part(A, 21, None), part(B, 10, Some(OTHER)))
    };
    [
        on(&[3], theirs),
        SwapRow {
            executor: answered(5_000),
            ..swap((3, 4, 0), by_sender(B, 7), by_sender(A, 8))
        },
        on(&[6, 7], route),
        on(&[4, 5], swap((1, 9, 1), None, None)),
        on(&[3], with_event),
    ]
}

/// Spec: SCHEMA 4.10 (a row a trade, every column as it was written, `fills` its first 2,048 bytes beside its length, the
/// `markets` of its takes, none of an executor alone), 6 step 2; API 6.3 ("Query": the owner's, newest first from the key
/// down; "Filters": a swap matches a market when one of its takes does, and the pair also when its two tokens are the
/// pair's, either way round)
#[tokio::test]
async fn an_owners_swaps_read_back_by_key_market_and_pair() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let swaps = swaps();
    write(&db, (&takes(), &swaps), &[]).await;
    let all = &swaps[1..];
    let mut conn = db.pool.acquire().await.unwrap();
    let mut read = async |source: Source, pair, at_most| {
        (read_swaps::of_owner(&mut conn, &source, pair, at_most).await).unwrap()
    };
    assert_eq!(read(source(None), None, NEWEST).await, all);
    // from a key down, the key's own row with it, and not below the history's first block
    assert_eq!(read(source(None), None, (1, 9, 1)).await, all[2..]);
    assert_eq!(read(source(None), None, (1, 9, 0)).await, all[3..]);
    let from_2 = |limit| Source {
        floor: 2,
        limit,
        ..source(None)
    };
    assert_eq!(read(from_2(1), None, (3, 3, 0)).await, all[1..2]);
    assert_eq!(read(from_2(100), None, (3, 3, 0)).await, all[1..2]);
    // a market of a take of its own
    assert_eq!(read(source(Some(vec![3])), None, NEWEST).await, all[3..]);
    assert_eq!(read(source(Some(vec![5])), None, NEWEST).await, all[2..3]);
    // or of any of a pair's markets
    assert_eq!(
        read(source(Some(vec![1, 5, 6])), None, NEWEST).await,
        all[1..3]
    );
    // the pair of `A` and `B`: its market is none of the takes', and two swaps have its tokens, one each way round
    let markets = || source(Some(vec![1]));
    for pair in [(A, B), (B, A)] {
        assert_eq!(read(markets(), Some(pair), NEWEST).await, all[..2]);
    }
    assert_eq!(read(markets(), Some((X, B)), NEWEST).await, []);
}

/// Spec: SCHEMA 4.1 (every column as it was written, `in_from` and `out_to` among them; `swap_log_index`: the swap a
/// router's take is a part of; a take that is no router's is of none); API 6.3 ("Query": a swap's takes, in log order; the
/// Market orders are the takes of no router); ALGORITHMS 10.1 (the mismatch windows of its takes' routers)
#[tokio::test]
async fn a_swaps_takes_are_those_that_name_it() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let [one, two] = ROUTERS;
    let (takes, swaps) = (takes(), swaps());
    let mismatches =
        [(one, 1), (two, 2), (OTHER, 2), (two, 3)].map(|(account, at)| mismatch(account, at));
    write(&db, (&takes, &swaps), &mismatches).await;
    let mut conn = db.pool.acquire().await.unwrap();
    let parts = read_swaps::takes_of(&mut conn, 1, &swaps).await.unwrap();
    let expected = BTreeMap::from([
        ((tx_of(1), 6), takes[..1].to_vec()),
        ((tx_of(1), 9), takes[2..4].to_vec()),
        ((tx_of(2), 3), takes[4..].to_vec()),
    ]);
    assert_eq!(parts, expected);
    let newest = (NEWEST.0, NEWEST.1);
    let market = read_account::market_takes(&mut conn, &source(None), newest).await;
    assert_eq!(market.unwrap(), takes[1..2], "the clone's take alone");

    let mut windows = async |blocks| {
        let windows = read_swaps::mismatch_windows(&mut conn, 1, &ROUTERS, blocks).await;
        let mut windows: Vec<_> = (windows.unwrap().iter())
            .map(|w| (w.account, w.batch_from, w.block))
            .collect();
        windows.sort_unstable();
        windows
    };
    assert_eq!(windows((2, 3)).await, [(two, 2, 2), (two, 3, 3)]);
    assert_eq!(windows((1, 2)).await, [(one, 1, 1), (two, 2, 2)]);
    assert_eq!(windows((4, 9)).await, []);
}

/// The address of the token A.json registers as `id`.
fn token_of_a(id: u64) -> Address {
    let (a, d) = expected();
    let tokens = a["state"]["tokens"].as_array().unwrap();
    let of = tokens.iter().find(|t| t["tokenId"] == id).unwrap();
    let name = of["address"].as_str().unwrap().to_lowercase();
    d[name].as_str().unwrap().parse().unwrap()
}

/// The fields of a swap that say what it was, in the order of [`Expected`], and the count of its takes.
const FIELDS: [&str; 14] = [
    "sender",
    "flowsKnown",
    "tokenIn",
    "amountIn",
    "payer",
    "nativeIn",
    "tokenOut",
    "amountOut",
    "recipient",
    "nativeOut",
    "kept",
    "channel",
    "executor",
    "takes",
];
type Expected = [Value; 14];

/// The swaps that `query` of `SENDER`'s history answers, oldest first: each its fields, and no other.
async fn swaps_answered(base: &str, query: &str) -> Vec<Expected> {
    let url = format!("{base}/v1/31337/accounts/{SENDER:#x}/history?kinds=swap{query}");
    let (status, page) = get(&url).await;
    assert_eq!(status, 200, "{page}");
    let of = |row: &Value| {
        assert_eq!(row["marketId"], Value::Null, "{row}");
        let mut swap = row["swap"].clone();
        let takes = swap["takes"].as_array().unwrap();
        assert!(takes.iter().all(|t| t["viaRouter"] == true), "{swap}");
        swap["takes"] = json!(takes.len());
        assert_eq!(swap.as_object().unwrap().len(), FIELDS.len(), "{swap}");
        FIELDS.map(|field| swap[field].clone())
    };
    let rows = page["rows"].as_array().unwrap();
    rows.iter().rev().map(of).collect()
}

/// What a swap of `SENDER`'s answers: whether its flows are known, its two sides, then `kept`, `channel`, `executor` and the
/// count of its takes.
fn answer(known: bool, pay: [Value; 4], receive: [Value; 4], rest: [Value; 4]) -> Expected {
    let all = [hex(SENDER), json!(known)].into_iter().chain(pay);
    let all: Vec<Value> = all.chain(receive).chain(rest).collect();
    all.try_into().unwrap()
}

fn hex(address: Address) -> Value {
    json!(format!("{address:#x}"))
}

/// Spec: API 6.3 (`swap`: every field, each side's null when it is not determined, `channel` 0 for none, `executor` with the
/// length and the first 2,048 bytes of what it answered; a swap of its executor alone has no take and no market, and is
/// found by its tokens); ALGORITHMS 10.1 ("On a read": a mismatch of a router of its takes over its block hides the two
/// sides of a swap without an event, and nothing of one with an event, on the book alone or by its `Traded`)
#[tokio::test]
async fn a_swap_answers_its_two_sides_its_channel_and_its_executor() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let (base, api, _cancel) = server(&db, None).await;
    let tip = api.registry.get("31337").unwrap().publisher.view().block;
    let [one, two] = ROUTERS;
    let [quote, bought] = [2, 3].map(token_of_a);
    let unlisted = Address::repeat_byte(0xdd);
    let paid = part(quote, 21, Some(SENDER));
    let got = part(bought, 10, Some(two));
    let executed = |at, length, pay, receive| SwapRow {
        executor: answered(length),
        ..swap(at, pay, receive)
    };
    let on_book = SwapRow {
        channel: 7,
        ..swap((tip - 2, 901, 0), paid, got)
    };
    let swaps = [
        // native ETH in through both routers, and out, with no log that names whose it was
        swap(
            (tip - 3, 901, 1),
            part(quote, 42, None),
            part(bought, 20, None),
        ),
        on_book,
        swap((tip - 1, 901, 1), paid, got),
        executed((tip, 901, 0), 3, paid, got),
        executed((tip, 905, 0), 2_049, part(unlisted, 5, Some(SENDER)), paid),
    ];
    let swaps = swaps.map(|row| on(if row.log_index == 901 { &[3] } else { &[] }, row));
    let by = |block, log, router| take((block, log), router, 3, Some(901));
    let takes = [
        by(tip - 3, 900, one),
        by(tip - 3, 901, two),
        by(tip - 2, 900, one),
        by(tip - 1, 901, one),
        by(tip, 900, one),
    ];
    // the first router's money did not add up over the last three blocks, nor did a third router's over the first
    let mut mismatches = vec![mismatch(Address::repeat_byte(0x53), tip - 3)];
    mismatches.extend([tip - 2, tip - 1, tip].map(|block| mismatch(one, block)));
    write(&db, (&takes, &swaps), &mismatches).await;

    let says = |length: usize| {
        let fills = hex::encode_prefixed(first_bytes(length));
        json!({ "address": hex(EXECUTOR), "fillsLength": length, "fills": fills })
    };
    let (no, none) = (|| json!(false), || Value::Null);
    let pay = || [hex(quote), json!("21"), hex(SENDER), no()];
    let receive = || [hex(bought), json!("10"), hex(two), no()];
    let in_eth = |token, amount: &str| [hex(token), json!(amount), none(), json!(true)];
    let hidden = || [none(), none(), none(), none()];
    let rest =
        |channel: u32, executor, takes: usize| [none(), json!(channel), executor, json!(takes)];
    let of_unlisted = [hex(unlisted), json!("5"), hex(SENDER), no()];
    let expected = [
        answer(
            true,
            in_eth(quote, "42"),
            in_eth(bought, "20"),
            rest(0, none(), 2),
        ),
        answer(true, pay(), receive(), rest(7, none(), 1)),
        answer(false, hidden(), hidden(), rest(0, none(), 1)),
        answer(true, pay(), receive(), rest(0, says(3), 1)),
        answer(true, of_unlisted, pay(), rest(0, says(2_049), 0)),
    ];
    assert_eq!(swaps_answered(&base, "").await, expected);
    assert_eq!(swaps_answered(&base, "&market=3").await, expected[..4]);
    let by_tokens = format!("&base={unlisted:#x}&quote={quote:#x}");
    assert_eq!(swaps_answered(&base, &by_tokens).await, expected[4..]);
}

/// Spec: API 6.3 (`kept` an amount of `tokenOut`, `"0"` for nothing, or null; `amountOut` `"0"` when all of the output stayed);
/// ALGORITHMS 10.1 ("On a read": a mismatch hides nothing of a swap with an event)
#[tokio::test]
async fn a_swap_answers_what_stayed_with_the_router() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let (base, api, _cancel) = server(&db, None).await;
    let tip = api.registry.get("31337").unwrap().publisher.view().block;
    let router = ROUTERS[1];
    let paid = part(A, 21, Some(SENDER));
    // each its place, what the recipient got and what stayed of it
    let cases = [
        (2, part(B, 6, Some(OTHER)), Some(4)),
        (5, part(B, 10, Some(OTHER)), Some(0)),
        (8, part(B, 0, Some(OTHER)), Some(10)),
        (11, part(B, 10, Some(OTHER)), None),
    ];
    let swaps = cases.map(|(log, receive, kept)| {
        let row = SwapRow {
            kept: kept.map(U256::from),
            ..swap((tip, log, 0), paid, receive)
        };
        on(&[3], row)
    });
    let takes = cases.map(|(log, ..)| take((tip, log - 1), router, 3, Some(log)));
    write(&db, (&takes, &swaps), &[mismatch(router, tip)]).await;

    let expected = [
        (json!("6"), json!("4")),
        (json!("10"), json!("0")),
        (json!("0"), json!("10")),
        (json!("10"), Value::Null),
    ];
    let expected = expected.map(|(received, kept)| {
        let pay = [hex(A), json!("21"), hex(SENDER), json!(false)];
        let receive = [hex(B), received, hex(OTHER), json!(false)];
        answer(true, pay, receive, [kept, json!(0), Value::Null, json!(1)])
    });
    assert_eq!(swaps_answered(&base, "").await, expected);
}
