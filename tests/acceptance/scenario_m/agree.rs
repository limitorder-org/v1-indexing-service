//! What scenario M's processes say (ACCEPTANCE.md 8, "Expected"), held to the chain, to what the script sent and to the
//! reference's blocks, tables and answers.

use alloy_primitives::{Address, U256};
use olobook_core::derived::balances::flip_pending_records;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

use super::script::{Clones, PAIRS, Script, X2, Y, Y2};
use crate::reads;
use crate::support::anvil::{Anvil, Fixture};
use crate::support::dump;
use crate::support::metrics::series;
use crate::support::pg::TestDb;
use crate::support::recorder::{Heard, Recorder};
use crate::support::service;
use crate::support::strategy::{leg_pair_of, pair_of};

/// The pair ids a strategy of the script gives: 0, 1 and 2, and one it never gives.
const PAIR_IDS: std::ops::Range<u32> = 0..4;

/// A successful read of the process at `base`, under `/v1/31337`.
pub(super) async fn read(base: &str, path: &str) -> Value {
    let (status, body) = service::get(&format!("{base}/v1/31337/{path}")).await;
    assert_eq!(status, 200, "{path}: {body}");
    body
}

pub(super) fn address(value: &Value) -> Address {
    value
        .as_str()
        .and_then(|text| text.parse().ok())
        .unwrap_or_else(|| panic!("no address: {value}"))
}

/// An amount of API.md 1.2, a decimal string.
pub(super) fn amount(value: &Value) -> U256 {
    value
        .as_str()
        .and_then(|text| U256::from_str_radix(text, 10).ok())
        .unwrap_or_else(|| panic!("no amount: {value}"))
}

/// The rows of `answer`'s list `name`, which one page holds.
pub(super) fn page<'a>(answer: &'a Value, name: &str) -> &'a Vec<Value> {
    assert!(answer["next"].is_null(), "{name}: one page: {answer}");
    answer[name].as_array().unwrap()
}

/// "The chain agrees": each of `strategies`' bindings in the service are its `legPairOf` at every position the script
/// names, and each live pair's positions and ticks its `pairOf`.
pub(super) async fn chain_agrees(
    db: &TestDb,
    anvil: &Anvil,
    script: &Script<'_>,
    strategies: &[Address],
) {
    let named: BTreeSet<u32> = (PAIRS.into_iter().chain([Y, X2, Y2]))
        .flat_map(|pair| [pair.bid.0, pair.ask.0])
        .collect();
    let mut bindings = BTreeSet::new();
    let mut pairs = BTreeSet::new();
    for strategy in strategies {
        for pos in &named {
            if let Some(pair) = leg_pair_of(anvil, *strategy, script.c, *pos).await {
                bindings.insert((*strategy, i64::from(*pos), i64::from(pair)));
            }
        }
        for id in PAIR_IDS {
            if let Some(legs) = pair_of(anvil, *strategy, script.c, id).await {
                let positions = (i64::from(legs.bid_pos), i64::from(legs.ask_pos));
                let ticks = (i64::from(legs.bid_tick), i64::from(legs.ask_tick));
                pairs.insert((*strategy, i64::from(id), positions, ticks));
            }
        }
    }
    let rows: Vec<(Vec<u8>, i64, i64)> =
        sqlx::query_as("SELECT strategy, pos, pair_id FROM flip_leg_bindings")
            .fetch_all(&db.pool)
            .await
            .unwrap();
    let served: BTreeSet<_> = rows
        .into_iter()
        .map(|(strategy, pos, pair)| (Address::from_slice(&strategy), pos, pair))
        .collect();
    assert_eq!(served, bindings, "the bindings against legPairOf");
    let rows: Vec<(Vec<u8>, i64, i64, i64, i32, i32)> = sqlx::query_as(
        "SELECT strategy, pair_id, bid_pos, ask_pos, bid_tick, ask_tick FROM flip_pairs",
    )
    .fetch_all(&db.pool)
    .await
    .unwrap();
    let served: BTreeSet<_> = rows
        .into_iter()
        .map(|(strategy, id, bid, ask, bid_tick, ask_tick)| {
            let ticks = (i64::from(bid_tick), i64::from(ask_tick));
            (Address::from_slice(&strategy), id, (bid, ask), ticks)
        })
        .collect();
    assert_eq!(served, pairs, "the live pairs against pairOf");
}

/// A clone, its BrokerFactory and its strategies with their factories.
pub(super) type Registered = (Address, Address, Vec<(Address, Address)>);

/// "Registration": API 6.5 lists exactly the clones `expected` of `owner`, each with its factory and its strategies by
/// address, and no anomaly row exists.
pub(super) async fn registered(base: &str, owner: Address, mut expected: Vec<Registered>) {
    for (_, _, strategies) in &mut expected {
        strategies.sort_unstable();
    }
    expected.sort_unstable();
    let answer = read(base, &format!("accounts/{owner:#x}/brokers")).await;
    let mut listed: Vec<Registered> = (answer["brokers"].as_array().unwrap().iter())
        .map(|broker| {
            let strategies = (broker["strategies"].as_array().unwrap().iter())
                .map(|s| (address(&s["address"]), address(&s["factory"])))
                .collect();
            (
                address(&broker["clone"]),
                address(&broker["factory"]),
                strategies,
            )
        })
        .collect();
    listed.sort_unstable_by_key(|broker| broker.0);
    assert_eq!(listed, expected);
    let anomalies = read(base, "anomalies").await;
    assert_eq!(anomalies["anomalies"], json!([]));
}

/// "The pairs are apart": API 6.7 lists the `owner`'s pairs `expected` `(clone, strategy, pair id)`, by clone, strategy
/// and pair id.
pub(super) async fn pairs_listed(
    base: &str,
    owner: Address,
    mut expected: Vec<(Address, Address, u64)>,
) {
    expected.sort_unstable();
    let answer = read(base, &format!("accounts/{owner:#x}/pairs")).await;
    let listed: Vec<(Address, Address, u64)> = (answer["pairs"].as_array().unwrap().iter())
        .map(|pair| {
            (
                address(&pair["clone"]),
                address(&pair["strategy"]),
                pair["pairId"].as_u64().unwrap(),
            )
        })
        .collect();
    assert_eq!(listed, expected);
}

/// The block of `receipt`, and the one before it, as JSON-RPC names them.
pub(super) fn around(receipt: &Value) -> (String, String) {
    let block = receipt["blockNumber"].as_str().unwrap();
    let number = u64::from_str_radix(block.trim_start_matches("0x"), 16).unwrap();
    (format!("{:#x}", number - 1), block.to_owned())
}

/// What `holder` gained of `token`, or of native ETH for `0`, in `receipt`'s block, negative as `Err` of what it lost.
pub(super) async fn gained(
    script: &Script<'_>,
    token: Address,
    holder: Address,
    receipt: &Value,
) -> Result<U256, U256> {
    let (before, at) = around(receipt);
    let held = async |block: &str| script.balance(token, holder, block).await;
    let (old, new) = (held(&before).await, held(&at).await);
    new.checked_sub(old).ok_or_else(|| old - new)
}

/// "Takes and swaps": each of M4's four transactions is one swap row of `W2`, every take of it `W2`'s with its flows
/// known, and the row through both routers has the sums of both, from what the chain's balances say.
pub(super) async fn swaps_of_m4(
    base: &str,
    fixture: &Fixture,
    script: &Script<'_>,
    receipts: &[Value; 4],
) {
    let (w2, z) = (script.w2, script.z);
    let weth: Address = address(&fixture.deployment["weth"]);
    let history = read(base, &format!("accounts/{w2:#x}/history?kinds=swap")).await;
    let rows = page(&history, "rows");
    assert_eq!(rows.len(), 4, "{history}");
    for (receipt, takes) in receipts.iter().zip([1, 1, 2, 2]) {
        let tx = &receipt["transactionHash"];
        let mut of_tx = rows.iter().filter(|row| row["tx"] == *tx);
        let (Some(row), None) = (of_tx.next(), of_tx.next()) else {
            panic!("not one swap row of {tx}: {history}");
        };
        let swap = &row["swap"];
        assert_eq!(address(&swap["sender"]), w2, "{swap}");
        assert_eq!(swap["flowsKnown"], true, "{swap}");
        let parts = swap["takes"].as_array().unwrap();
        assert_eq!(parts.len(), takes, "{swap}");
        for take in parts {
            assert_eq!(address(&take["owner"]), w2, "{take}");
            assert_eq!(take["flowsKnown"], true, "{take}");
        }
    }
    // through `Z`, paid from its own tokens, then in native ETH
    for (receipt, native) in [(&receipts[2], false), (&receipts[3], true)] {
        let row = rows.iter().find(|r| r["tx"] == receipt["transactionHash"]);
        let swap = &row.unwrap()["swap"];
        assert_eq!(address(&swap["recipient"]), w2, "{swap}");
        assert_eq!(address(&swap["tokenOut"]), script.base, "{swap}");
        let got = gained(script, script.base, w2, receipt).await.unwrap();
        assert_eq!(amount(&swap["amountOut"]), got, "{swap}");
        assert_eq!(swap["nativeIn"], native, "{swap}");
        let paid = if native {
            assert_eq!(swap["payer"], Value::Null, "{swap}");
            assert_eq!(address(&swap["tokenIn"]), weth, "{swap}");
            // `Z` was sent twice what each swap may spend and keeps what its routers gave back
            let sent = U256::from(2 * super::script::NATIVE);
            let kept = gained(script, Address::ZERO, z, receipt).await.unwrap();
            // each take paid by ETH to its own router
            let parts = swap["takes"].as_array().unwrap();
            let from: Vec<Address> = parts.iter().map(|t| address(&t["inFrom"])).collect();
            let routers: Vec<Address> = parts.iter().map(|t| address(&t["taker"])).collect();
            assert_eq!(from, routers, "{swap}");
            assert_eq!(routers, [script.set1.router, script.set2.router], "{swap}");
            sent - kept
        } else {
            assert_eq!(address(&swap["payer"]), z, "{swap}");
            assert_eq!(address(&swap["tokenIn"]), script.quote, "{swap}");
            gained(script, script.quote, z, receipt).await.unwrap_err()
        };
        assert_eq!(amount(&swap["amountIn"]), paid, "{swap}");
    }
}

/// SYNC.md 5.4 as the `metrics` of the process that applied the router takes count it: the routers' pairs checked ok
/// `ok` times and skipped at their first touch `unread` times, and nothing else of any account.
pub(super) fn reconciled(metrics: &str, ok: u64, unread: u64) {
    let counts = series(metrics, "olobook_reconcile_total", &["account", "outcome"]);
    assert_eq!(counts.get("router/ok"), Some(&ok), "{counts:?}");
    assert_eq!(
        counts.get("router/skipped_unread"),
        Some(&unread),
        "{counts:?}"
    );
    for outcome in ["mismatch", "skipped_unknown", "skipped_unexpected"] {
        for account in ["router", "clone"] {
            let key = format!("{account}/{outcome}");
            assert_eq!(counts.get(&key), None, "{counts:?}");
        }
    }
}

/// The order of `owner` at position `pos` of the latest incarnation, open or closed.
async fn order_at(base: &str, owner: Address, pos: u32) -> Value {
    let mut latest: Option<Value> = None;
    for status in ["open", "closed"] {
        let path = format!("accounts/{owner:#x}/orders?status={status}&limit=1000");
        let answer = read(base, &path).await;
        for order in page(&answer, "orders") {
            let newer = latest
                .as_ref()
                .is_none_or(|l| l["incarnation"].as_u64() < order["incarnation"].as_u64());
            if order["pos"] == pos && newer {
                latest = Some(order.clone());
            }
        }
    }
    latest.unwrap_or_else(|| panic!("no order at {pos}"))
}

/// The order at `pos` was placed for the pair `id` of `strategy`.
pub(super) async fn order_is_of(
    base: &str,
    owner: Address,
    pos: u32,
    (strategy, id): (Address, u32),
) {
    let order = order_at(base, owner, pos).await;
    let pair = &order["pair"];
    assert_eq!(
        (address(&pair["strategy"]), pair["pairId"].as_u64()),
        (strategy, Some(u64::from(id))),
        "{order}"
    );
}

/// "One order, two pairs", after M5: the order at `p` is of `Y` and the bid leg of `X` and of `Y`; it is flip-pending
/// once, by the pair `by` `(strategy, pair id, the other leg)`, its JIT order and the balances' `flipPending` counting
/// its fill once.
pub(super) async fn flip_pending_once(
    (base, db): (&str, &TestDb),
    fixture: &Fixture,
    script: &Script<'_>,
    clones: &Clones,
    by: (Address, u32, (u32, u32)),
) {
    let [s1, s2, _] = clones.strategies;
    let (strategy, pair_id, other) = by;
    let filled = script.order(Y.bid.0).await.2;
    order_is_of(base, script.o, Y.bid.0, (s2, 1)).await;

    // both pairs list it as their bid leg
    let answer = read(base, &format!("accounts/{:#x}/pairs", script.o)).await;
    for (leg, id) in [(s1, 0_u64), (s2, 1)] {
        let pair = (answer["pairs"].as_array().unwrap().iter())
            .find(|p| address(&p["strategy"]) == leg && p["pairId"] == id)
            .unwrap_or_else(|| panic!("no pair {id} of {leg:#x}: {answer}"));
        assert_eq!(pair["bid"]["pos"], Y.bid.0, "{pair}");
        assert_eq!(address(&pair["bid"]["pair"]["strategy"]), s2, "{pair}");
    }

    let order = order_at(base, script.o, Y.bid.0).await;
    assert_eq!(order["flipPending"], true, "{order}");

    // the JIT orders (ALGORITHMS.md 7.3), which the API does not serve: one of the order
    let state = dump::loaded(&db.pool, reads::config(fixture)).await;
    let records = flip_pending_records(&state, script.o).unwrap();
    let of_it: Vec<_> = (records.iter())
        .filter(|(key, _)| key.2.0 == Y.bid.0)
        .collect();
    let [(_, jit)] = of_it.as_slice() else {
        panic!("not one flip-pending record at {}: {records:?}", Y.bid.0);
    };
    assert_eq!(
        (jit.strategy, jit.pair_id, jit.pos.0, jit.tick.0),
        (strategy, pair_id, other.0, other.1),
        "{jit:?}"
    );
    assert_eq!(jit.size(), filled, "{jit:?}");

    // the base a claim of the flip-pending records pays is the bid's fill, once: the other flip-pending one is an ask
    let balances = read(base, &format!("accounts/{:#x}/balances", script.o)).await;
    let of_base = (balances["balances"].as_array().unwrap().iter())
        .find(|b| address(&b["token"]) == script.base)
        .unwrap_or_else(|| panic!("no base balance: {balances}"));
    assert_eq!(amount(&of_base["flipPending"]), filled, "{balances}");
}

/// The `flip` rows of `owner`'s history, oldest first.
pub(super) async fn flip_rows(base: &str, owner: Address) -> Vec<Value> {
    let path = format!("accounts/{owner:#x}/history?kinds=flip&limit=1000");
    let mut rows = page(&read(base, &path).await, "rows").clone();
    rows.reverse();
    rows
}

/// A flip row's strategy and pair id.
pub(super) fn flipped_pair(row: &Value) -> (Address, u64) {
    (
        address(&row["pair"]["strategy"]),
        row["pair"]["pairId"].as_u64().unwrap(),
    )
}

/// "M6c", of its swap's `receipt`: two flips rows, of `X'` and `Y'`, each grown by what its own bid leg had filled, into
/// the one ask order, which is `Y'`'s; the swap's take fills what it held open after both.
pub(super) async fn both_flips_grew_one_order(
    base: &str,
    script: &Script<'_>,
    clones: &Clones,
    receipt: &Value,
) {
    let [s1, s2, _] = clones.strategies;
    let tx = &receipt["transactionHash"];
    let rows: Vec<Value> = (flip_rows(base, script.o).await.into_iter())
        .filter(|row| row["tx"] == *tx)
        .collect();
    let [first, second] = rows.as_slice() else {
        panic!("not two flips of {tx}: {rows:?}");
    };
    assert_eq!(flipped_pair(first), (s1, 1), "{first}");
    assert_eq!(flipped_pair(second), (s2, 2), "{second}");
    let before = around(receipt).0;
    let filled_of = async |pos: u32| script.order_at(pos, &before).await.2;
    let open = script.order_at(X2.ask.0, &before).await.1;
    let grown = (filled_of(X2.bid.0).await, filled_of(Y2.bid.0).await);
    assert_eq!(amount(&first["flip"]["grownBy"]), grown.0, "{first}");
    assert_eq!(
        amount(&first["flip"]["legAmount"]),
        open + grown.0,
        "{first}"
    );
    assert_eq!(amount(&second["flip"]["grownBy"]), grown.1, "{second}");
    let after = open + grown.0 + grown.1;
    assert_eq!(amount(&second["flip"]["legAmount"]), after, "{second}");
    order_is_of(base, script.o, X2.ask.0, (s2, 2)).await;
    // the swap's take fills all of it
    let path = format!("accounts/{:#x}/history?kinds=swap", script.w2);
    let history = read(base, &path).await;
    let row = history["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["tx"] == *tx);
    let takes = row.unwrap()["swap"]["takes"].as_array().unwrap();
    assert_eq!(takes.len(), 1, "{takes:?}");
    assert_eq!(amount(&takes[0]["base"]), after, "{takes:?}");
}

/// The blocks whose message set the lists, in the order `recorder` heard them.
pub(super) fn listings(recorder: &Recorder) -> Vec<u64> {
    (recorder.heard().iter())
        .filter_map(|heard| match heard {
            Heard::Block { number, message } => (!message["sources"].is_null()).then_some(*number),
            _ => None,
        })
        .collect()
}

/// The closes `recorder` heard: none when the process never made it load the snapshot again (API.md 4.3).
pub(super) fn closes(recorder: &Recorder) -> Vec<u16> {
    (recorder.heard().iter())
        .filter_map(|heard| match heard {
            Heard::Closed(code) => Some(*code),
            _ => None,
        })
        .collect()
}

/// The messages of a process's blocks, by number.
pub(super) type Blocks = BTreeMap<u64, Value>;

/// The hashes of the blocks `from..=to` of `blocks`.
fn hashes(blocks: &Blocks, from: u64, to: u64) -> Vec<(u64, Value, Value)> {
    (from..=to)
        .map(|number| {
            let message = (blocks.get(&number))
                .unwrap_or_else(|| panic!("no message of block {number}: {blocks:?}"));
            (
                number,
                message["bookHash"].clone(),
                message["fullHash"].clone(),
            )
        })
        .collect()
}

/// Every block `from..=to` has the reference's book hash and full hash.
pub(super) fn same_blocks(reference: &Blocks, other: &Blocks, from: u64, to: u64) {
    assert!(from <= to, "no block to compare");
    assert_eq!(hashes(other, from, to), hashes(reference, from, to));
}

/// Every block `from..=to` has the reference's book hash and another full hash: the state lists other sources.
pub(super) fn same_book_alone(reference: &Blocks, other: &Blocks, from: u64, to: u64) {
    assert!(from <= to, "no block to compare");
    for (ours, theirs) in hashes(other, from, to)
        .into_iter()
        .zip(hashes(reference, from, to))
    {
        assert_eq!((ours.0, &ours.1), (theirs.0, &theirs.1), "the book hash");
        assert_ne!(ours.2, theirs.2, "block {}: the full hash", ours.0);
    }
}

/// Without what a process's answer says of its own reading: `meta`, the list cursors, which carry its generation, and
/// the block it read each balance at (ACCEPTANCE.md 1: `book_accounts.read_block`).
fn comparable(value: &mut Value) {
    match value {
        Value::Object(fields) => {
            fields.retain(|name, _| {
                !["meta", "cursor", "next", "readBlock"].contains(&name.as_str())
            });
            fields.values_mut().for_each(comparable);
        }
        Value::Array(items) => items.iter_mut().for_each(comparable),
        _ => {}
    }
}

/// The answers of the process at `base`, of the reads of the script's `accounts` and `clones` and the feeds.
pub(super) async fn answers(
    base: &str,
    script: &Script<'_>,
    clones: &Clones,
) -> BTreeMap<String, Value> {
    let mut paths: Vec<String> = ["takes", "fills", "batch-updates", "anomalies"]
        .map(str::to_owned)
        .to_vec();
    let accounts = [
        script.o,
        script.w2,
        script.z,
        script.parts.z2,
        clones.c1,
        clones.c2,
    ];
    for account in accounts {
        for read in [
            "balances",
            "orders?status=open&limit=1000",
            "orders?status=closed&limit=1000",
            "history?limit=1000",
            "brokers",
            "pairs",
        ] {
            paths.push(format!("accounts/{account:#x}/{read}"));
        }
        paths.push(format!(
            "accounts/{account:#x}/rebates?market={}",
            script.market
        ));
    }
    for clone in [clones.c1, clones.c2] {
        paths.push(format!("hostings/{clone:#x}"));
    }
    let mut out = BTreeMap::new();
    for path in paths {
        let mut answer = read(base, &path).await;
        comparable(&mut answer);
        out.insert(path, answer);
    }
    let (status, info) = service::get(&format!("{base}/v1/info")).await;
    assert_eq!(status, 200, "{info}");
    out.insert("info".to_owned(), info["chains"][0]["sources"].clone());
    out
}
