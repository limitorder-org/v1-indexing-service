//! `GET /v1/{chain}/accounts/{owner}/history` (API.md 6.3; ALGORITHMS.md 10): the owner's History rows newest first by
//! their full key `(block, logIndex, subIndex, seq, rank)` (list 7). Seven sources, each read from the cursor's key
//! down by its index with the filters applied (fills; claim and cancel `order_events`; market-order takes; the last
//! router take of each transaction, standing for its swap; the flips of the owner's strategies, which the published
//! view names; its batch calls that settled fills; its pairs' `flip_pair_events` rows), merged by the full key. Each
//! row's values come from the olobook-core derived layer at the served state at the response's view (`fill_row`,
//! `settle_rows`, `market_order_row`, `swap_row`); a flip's, a batch settle's and a pair row's are their rows' own
//! (ALGORITHMS.md 10).

use alloy_primitives::{Address, U256};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::Response;
use olobook_core::derived::history::{
    FullKey, MismatchWindow, SettleHistory, SwapSide, fill_row, settle_rows, swap_row, take_key,
};
use olobook_core::protocol::ids::MarketId;
use olobook_core::state::DeploymentState;
use olobook_core::state::rows::{
    FillRow, FlipPairEventRow, FlipRow, OrderEventRow, PairEventKind, RowOrder, TakeRow,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use super::accounts::owner_param;
use super::cursor::{List, Scope, filter_of};
use super::error::ApiError;
use super::history::{all_takes, store, take_object};
use super::list::{
    Canonical, PageOf, cut, generation, hex_address, key_of, next, page_before, signed, small,
};
use super::meta::{Attempts, Meta, Needs, at_one_view, at_view, consistent};
use super::order_pairs::{Pairs, Record};
use super::orders::markets_of;
use super::params::Params;
use super::server::json_response;
use super::state::{ApiState, Served};
use super::stream::served;
use crate::store::rows::periphery::pair_event_code;
use crate::store::rows::read_account::{self, BatchSettleRow, Source};
use crate::store::rows::read_events::{self, EventsQuery};
use crate::store::rows::read_fills::TakeOf;
use crate::store::rows::read_flips;
use crate::store::rows::read_takes;

/// API.md 6.3: the parameters.
pub const PARAMS: &[&str] = &["kinds", "market", "base", "quote", "before", "limit"];
/// API.md 6.3: the row kinds, in canonical (sorted) order.
const KINDS: [&str; 11] = [
    "batch_settle",
    "cancel",
    "claim",
    "fill",
    "flip",
    "market",
    "pair_cancelled",
    "pair_hosted",
    "pair_moved",
    "pair_updated",
    "swap",
];
/// The `flip_pair_events` kinds (EVENTS.md 5.6).
const PAIR_KINDS: [PairEventKind; 4] = [
    PairEventKind::Hosted,
    PairEventKind::Updated,
    PairEventKind::Moved,
    PairEventKind::Cancelled,
];

/// API.md 6.3: a `flip_pair_events` kind's History kind.
fn pair_kind(kind: PairEventKind) -> &'static str {
    match kind {
        PairEventKind::Hosted => "pair_hosted",
        PairEventKind::Updated => "pair_updated",
        PairEventKind::Moved => "pair_moved",
        PairEventKind::Cancelled => "pair_cancelled",
    }
}
/// API.md 6.3: a Take in a row carries its first 10 fills, 5.1's default.
const ROW_FILLS: u32 = 10;
/// Each source reads this many rows more than the page: the rows at the cursor's own position that its strict bound
/// drops, and one more to know whether older rows follow.
const SOURCE_SLACK: i64 = 3;

/// Each take's first fills, by the take's `(block, log_index)`.
type FirstFills = BTreeMap<(u64, u32), Vec<FillRow>>;

/// One History row (ALGORITHMS.md 10) and what it is made of.
enum Row {
    Fill(FillRow, TakeOf),
    Settle(Box<(OrderEventRow, SettleHistory)>),
    Market(TakeRow),
    Swap(Vec<TakeRow>),
    /// A flip of one of the owner's strategies, with the strategy's clone.
    Flip(FlipRow, Address),
    BatchSettle(BatchSettleRow),
    /// A `PairSet` or `PairCancelled` of one of the owner's pairs.
    Pair(FlipPairEventRow),
}

/// A row that stands alone at its log (ALGORITHMS.md 10): `(block, logIndex, 0, 0, 0)`.
fn at_log(block: u64, log_index: u32) -> FullKey {
    FullKey {
        block,
        log_index,
        sub_index: 0,
        seq: 0,
        rank: 0,
    }
}

fn tuple(key: FullKey) -> [u64; 5] {
    [
        key.block,
        u64::from(key.log_index),
        u64::from(key.sub_index),
        u64::from(key.seq),
        u64::from(key.rank),
    ]
}

impl Row {
    fn key(&self) -> [u64; 5] {
        let key = match self {
            Row::Fill(fill, _) => FullKey {
                block: fill.block_number,
                log_index: fill.log_index,
                sub_index: fill.sub_index,
                seq: 0,
                rank: 0,
            },
            Row::Settle(settle) => match &settle.1 {
                SettleHistory::Claim { key, .. } | SettleHistory::Cancel { key, .. } => *key,
            },
            Row::Market(take) => take_key(take),
            Row::Swap(takes) => takes.last().map_or(
                FullKey {
                    block: 0,
                    log_index: 0,
                    sub_index: 0,
                    seq: 0,
                    rank: 0,
                },
                take_key,
            ),
            Row::Flip(flip, _) => at_log(flip.block_number, flip.log_index),
            Row::BatchSettle(call) => at_log(call.block_number, call.log_index),
            Row::Pair(event) => at_log(event.block_number, event.log_index),
        };
        tuple(key)
    }

    fn takes(&self) -> &[TakeRow] {
        match self {
            Row::Market(take) => std::slice::from_ref(take),
            Row::Swap(takes) => takes,
            Row::Fill(..)
            | Row::Settle(..)
            | Row::Flip(..)
            | Row::BatchSettle(..)
            | Row::Pair(..) => &[],
        }
    }
}

/// The request's filter (API.md 6.3): `kinds`, and at most one of `market` and the pair.
struct Filter {
    kinds: BTreeSet<&'static str>,
    market: Option<MarketId>,
    pair: Option<(Address, Address)>,
    canonical: Canonical,
}

fn filter(params: &Params, owner: Address) -> Result<Filter, ApiError> {
    let kinds: BTreeSet<&'static str> = match params.text("kinds") {
        None => KINDS.into_iter().collect(),
        Some(text) => text
            .split(',')
            .map(|k| {
                KINDS.into_iter().find(|known| *known == k).ok_or_else(|| {
                    ApiError::bad_request("kinds", format!("{k} is no history kind"))
                })
            })
            .collect::<Result<_, _>>()?,
    };
    if params.has("market") && (params.has("base") || params.has("quote")) {
        return Err(ApiError::bad_request(
            "market",
            "at most one of market and the pair",
        ));
    }
    let market = params.number("market", 0, u64::from(u32::MAX))?;
    let pair = match (params.address("base")?, params.address("quote")?) {
        (Some(base), Some(quote)) => Some((base, quote)),
        (None, None) => None,
        (Some(_), None) => return Err(ApiError::bad_request("quote", "base needs quote")),
        (None, Some(_)) => return Err(ApiError::bad_request("base", "quote needs base")),
    };
    let canonical = vec![
        ("kinds", kinds.iter().copied().collect::<Vec<_>>().join(",")),
        ("market", market.map(|m| m.to_string()).unwrap_or_default()),
        ("base", pair.map(|p| hex_address(p.0)).unwrap_or_default()),
        ("quote", pair.map(|p| hex_address(p.1)).unwrap_or_default()),
        ("owner", hex_address(owner)),
    ];
    Ok(Filter {
        kinds,
        // below u32::MAX by the range above
        market: market.map(|m| MarketId(u32::try_from(m).unwrap_or(u32::MAX))),
        pair,
        canonical,
    })
}

/// The order_events kinds a page reads (SCHEMA.md 1.3: 0 claim, 1 cancel, 2 modify), so that each row read gives a
/// row of a kind asked for (ALGORITHMS.md 10): a claim always gives a Claim; a cancel a Cancel, and a Claim when it
/// paid fills; a modify a Claim only when it paid fills.
fn event_kinds(kinds: &BTreeSet<&str>) -> (Vec<i16>, Vec<i16>) {
    match (kinds.contains("claim"), kinds.contains("cancel")) {
        (true, true) => (vec![0, 1], vec![2]),
        (true, false) => (vec![0], vec![1, 2]),
        (false, true) => (vec![1], vec![]),
        (false, false) => (vec![], vec![]),
    }
}

/// The page's candidate rows from the sources, each at or below the cursor's key; `strategies` are the owner's, each
/// with its clone.
async fn candidates(
    tx: &mut sqlx::PgConnection,
    (served, source): (&Served, &Source),
    (kinds, strategies): (&BTreeSet<&str>, &[(Address, Address)]),
    at: [u64; 5],
) -> Result<Vec<Row>, ApiError> {
    let [block, log, sub, seq, _] = at;
    let (b, l, s) = (signed(block), small(log), small(sub));
    let mut rows = Vec::new();
    if kinds.contains("fill") {
        let fills = read_account::fills(tx, source, (b, l, s))
            .await
            .map_err(store)?;
        rows.extend(fills.into_iter().map(|(f, t)| Row::Fill(f, t)));
    }
    let (always, paid) = event_kinds(kinds);
    if !always.is_empty() {
        let query = EventsQuery {
            dep: source.dep,
            owner: source.owner,
            kinds: always,
            paid_kinds: paid,
            markets: source.markets.clone(),
            at_most: (b, l, s, i16::try_from(seq).unwrap_or(i16::MAX)),
            floor: source.floor,
            limit: source.limit,
        };
        for event in read_events::owner_events(tx, &query).await.map_err(store)? {
            rows.extend(settle_rows(&event).into_iter().filter_map(|settle| {
                let kind = match settle {
                    SettleHistory::Claim { .. } => "claim",
                    SettleHistory::Cancel { .. } => "cancel",
                };
                kinds
                    .contains(kind)
                    .then(|| Row::Settle(Box::new((event.clone(), settle))))
            }));
        }
    }
    rows.extend(take_rows(tx, (served, source), kinds, (b, l)).await?);
    if kinds.contains("flip") && !strategies.is_empty() {
        let of: Vec<Address> = strategies.iter().map(|(s, _)| *s).collect();
        let flips = read_flips::of_strategies(tx, source, &of, (b, l))
            .await
            .map_err(store)?;
        rows.extend(flips.into_iter().filter_map(|flip| {
            let clone = strategies.iter().find(|(s, _)| *s == flip.strategy)?.1;
            Some(Row::Flip(flip, clone))
        }));
    }
    if kinds.contains("batch_settle") {
        let calls = read_account::batch_settles(tx, source, (b, l))
            .await
            .map_err(store)?;
        rows.extend(calls.into_iter().map(Row::BatchSettle));
    }
    let codes: Vec<i16> = PAIR_KINDS
        .into_iter()
        .filter(|kind| kinds.contains(pair_kind(*kind)))
        .map(pair_event_code)
        .collect();
    if !codes.is_empty() {
        let events = read_account::pair_events(tx, source, &codes, (b, l))
            .await
            .map_err(store)?;
        rows.extend(events.into_iter().map(Row::Pair));
    }
    Ok(rows)
}

/// The Market order and Swap rows at or below `(block, log_index)`.
async fn take_rows(
    tx: &mut sqlx::PgConnection,
    (served, source): (&Served, &Source),
    kinds: &BTreeSet<&str>,
    at: (i64, i32),
) -> Result<Vec<Row>, ApiError> {
    let router = served.chain.router.as_ref().map(|s| s.address.0);
    let mut rows = Vec::new();
    if kinds.contains("market") {
        let routed: Vec<Address> = router.into_iter().collect();
        let takes = read_account::market_takes(tx, source, &routed, at)
            .await
            .map_err(store)?;
        rows.extend(takes.into_iter().map(Row::Market));
    }
    if let Some(router) = router.filter(|_| kinds.contains("swap")) {
        let anchors = read_account::swap_anchors(tx, source, router, at)
            .await
            .map_err(store)?;
        let txs: Vec<_> = anchors.iter().map(|t| t.tx_hash).collect();
        let parts = read_account::swap_takes(tx, (source.dep, source.owner, router), &txs)
            .await
            .map_err(store)?;
        let mut by_tx: BTreeMap<_, Vec<TakeRow>> = BTreeMap::new();
        for take in parts {
            by_tx.entry(take.tx_hash).or_default().push(take);
        }
        rows.extend(txs.iter().filter_map(|t| by_tx.remove(t)).map(Row::Swap));
    }
    Ok(rows)
}

fn amount(value: Option<U256>) -> Value {
    value.map_or(Value::Null, |v| Value::String(v.to_string()))
}

fn order_json(order: RowOrder, incarnation: u32) -> Value {
    let (kind, pos, slot, index) = match order {
        RowOrder::Pool { pos } => ("pool", Some(pos.0), None, None),
        RowOrder::Batch { slot, idx } => ("batch", None, Some(slot.0), Some(idx)),
    };
    json!({ "kind": kind, "pos": pos, "slot": slot, "index": index, "incarnation": incarnation })
}

/// A swap side's four fields (API.md 6.3 `swap`): all null when it is not determined (ALGORITHMS.md 10.1).
fn side_json(side: Option<&SwapSide>) -> (Value, Value, Value, Value) {
    side.map_or((Value::Null, Value::Null, Value::Null, Value::Null), |s| {
        (
            Value::String(hex_address(s.token)),
            Value::String(s.amount.to_string()),
            s.party
                .map_or(Value::Null, |p| Value::String(hex_address(p))),
            Value::Bool(s.native),
        )
    })
}

/// Every field of a History row, null where the kind has none (API.md 6.3, 1.2).
fn blank(kind: &str, cursor: String, key: [u64; 5], (time, tx): (u64, String)) -> Value {
    let [block, log, sub, seq, _] = key;
    json!({
        "kind": kind, "cursor": cursor, "block": block, "logIndex": log, "subIndex": sub, "seq": seq,
        "time": time, "tx": tx, "marketId": null, "version": null, "order": null, "side": null, "tick": null,
        "base": null, "quote": null, "fee": null, "rebate": null, "orders": null, "take": null, "swap": null,
        "pair": null, "flip": null, "legs": null,
    })
}

fn set(row: &mut Value, fields: Value) {
    if let (Some(to), Value::Object(from)) = (row.as_object_mut(), fields) {
        to.extend(from);
    }
}

/// What a row's JSON needs besides the row: the served deployment and state, the takes' first fills, the orders'
/// pairs, the scopes.
struct Render<'a> {
    served: &'a Served,
    state: &'a DeploymentState,
    first: &'a BTreeMap<(u64, u32), Vec<FillRow>>,
    pairs: &'a Pairs,
    takes: Scope,
    mismatches: &'a [MismatchWindow],
}

impl Render<'_> {
    fn takes(&self, takes: &[TakeRow]) -> Result<Vec<Value>, ApiError> {
        takes
            .iter()
            .map(|t| {
                take_object(
                    (self.served, self.state, self.pairs),
                    t,
                    self.first,
                    &self.takes,
                )
            })
            .collect()
    }

    fn row(&self, row: &Row, cursor: String) -> Result<Value, ApiError> {
        let derived =
            |e: olobook_core::derived::error::DerivedError| ApiError::internal(e.to_string());
        let key = row.key();
        Ok(match row {
            Row::Fill(fill, take) => {
                let figures = fill_row(self.state, fill).map_err(derived)?;
                let mut out = blank(
                    "fill",
                    cursor,
                    key,
                    (fill.block_time, format!("{:#x}", take.tx)),
                );
                set(
                    &mut out,
                    json!({
                        "marketId": fill.market_id.0, "version": fill.version.0,
                        "order": order_json(fill.order, fill.incarnation),
                        "side": if fill.is_bid { "bid" } else { "ask" }, "tick": fill.tick.0,
                        "base": figures.base.to_string(), "quote": figures.quote.to_string(),
                        "rebate": figures.rebate.to_string(),
                        "pair": self.pair(Record::filled(fill)),
                    }),
                );
                out
            }
            Row::Settle(settle) => self.settle(&settle.0, &settle.1, cursor, key),
            Row::Market(take) => {
                let mut out = blank(
                    "market",
                    cursor,
                    key,
                    (take.block_time, format!("{:#x}", take.tx_hash)),
                );
                set(
                    &mut out,
                    json!({
                        "marketId": take.market_id.0, "version": take.version.0,
                        "side": if take.is_buy { "buy" } else { "sell" },
                        "base": take.base.to_string(), "quote": take.quote.to_string(), "fee": take.fee.to_string(),
                        "take": self.takes(std::slice::from_ref(take))?.pop(),
                    }),
                );
                out
            }
            Row::Swap(takes) => self.swap(takes, cursor, key)?,
            Row::Flip(flip, clone) => flip_json(flip, *clone, cursor, key),
            Row::BatchSettle(call) => batch_settle_json(call, cursor, key),
            Row::Pair(event) => pair_json(event, cursor, key),
        })
    }

    /// The `pair` of the order a row concerns (API.md 3.1): null for a batch sub-order.
    fn pair(&self, record: Option<Record>) -> Value {
        record.map_or(Value::Null, |r| self.pairs.of(self.state, r))
    }

    fn settle(
        &self,
        event: &OrderEventRow,
        settle: &SettleHistory,
        cursor: String,
        key: [u64; 5],
    ) -> Value {
        let (kind, is_bid, base, quote, rebate) = match settle {
            SettleHistory::Claim {
                is_bid,
                base,
                quote,
                rebate,
                ..
            } => ("claim", *is_bid, *base, *quote, Some(*rebate)),
            SettleHistory::Cancel {
                is_bid,
                base,
                quote,
                ..
            } => ("cancel", *is_bid, *base, *quote, None),
        };
        let mut out = blank(
            kind,
            cursor,
            key,
            (event.block_time, format!("{:#x}", event.tx_hash)),
        );
        set(
            &mut out,
            json!({
                "marketId": event.market_id.0, "version": event.version.0,
                "order": order_json(event.order, event.incarnation),
                "side": if is_bid { "bid" } else { "ask" }, "tick": event.tick_before.map(|t| t.0),
                "base": amount(base), "quote": amount(quote), "rebate": amount(rebate),
                "pair": self.pair(Record::changed(event)),
            }),
        );
        out
    }

    fn swap(&self, takes: &[TakeRow], cursor: String, key: [u64; 5]) -> Result<Value, ApiError> {
        let swap = swap_row(self.state, takes, self.mismatches)
            .map_err(|e| ApiError::internal(e.to_string()))?;
        let last = takes
            .last()
            .ok_or_else(|| ApiError::internal("a swap of no take"))?;
        let (token_in, amount_in, payer, native_in) = side_json(swap.pay.as_ref());
        let (token_out, amount_out, recipient, native_out) = side_json(swap.receive.as_ref());
        let mut out = blank(
            "swap",
            cursor,
            key,
            (last.block_time, format!("{:#x}", last.tx_hash)),
        );
        set(
            &mut out,
            json!({ "swap": {
                "sender": hex_address(swap.sender), "flowsKnown": swap.flows_known,
                "tokenIn": token_in, "amountIn": amount_in, "payer": payer, "nativeIn": native_in,
                "tokenOut": token_out, "amountOut": amount_out, "recipient": recipient, "nativeOut": native_out,
                "takes": self.takes(takes)?,
            }}),
        );
        Ok(out)
    }
}

/// A Flip row (ALGORITHMS.md 10; API.md 6.3): the leg grown, its pair, and the flip's own values.
fn flip_json(flip: &FlipRow, clone: Address, cursor: String, key: [u64; 5]) -> Value {
    let mut out = blank(
        "flip",
        cursor,
        key,
        (flip.block_time, format!("{:#x}", flip.tx_hash)),
    );
    set(
        &mut out,
        json!({
            "marketId": flip.market_id.0, "version": flip.version.0,
            "order": order_json(RowOrder::Pool { pos: flip.leg_pos }, flip.leg_incarnation),
            "side": if flip.leg_is_bid { "bid" } else { "ask" }, "tick": flip.leg_tick.0,
            "pair": { "strategy": hex_address(flip.strategy), "clone": hex_address(clone), "pairId": flip.pair_id },
            "flip": {
                "caller": hex_address(flip.caller), "fromVersion": flip.from_version.0,
                "grownBy": flip.grown_by.to_string(), "legAmount": flip.leg_amount.to_string(),
                "roundTrip": flip.round_trip,
            },
        }),
    );
    out
}

/// A Batch settle row (ALGORITHMS.md 10; API.md 6.3): the call's slot, its sub-orders with fills settled, what they
/// received, and the call's fee and maker part.
fn batch_settle_json(call: &BatchSettleRow, cursor: String, key: [u64; 5]) -> Value {
    let mut out = blank(
        "batch_settle",
        cursor,
        key,
        (call.block_time, format!("{:#x}", call.tx_hash)),
    );
    set(
        &mut out,
        json!({
            "marketId": call.market_id.0, "version": call.version.0,
            "order": { "kind": "batch", "pos": null, "slot": call.slot.0, "index": null, "incarnation": null },
            "base": call.base.to_string(), "quote": call.quote.to_string(), "fee": call.fee.to_string(),
            "rebate": call.maker_part.to_string(), "orders": call.orders,
        }),
    );
    out
}

/// A Pair row (ALGORITHMS.md 10; API.md 6.3): its kind, the pair, its word and its legs' amounts.
fn pair_json(event: &FlipPairEventRow, cursor: String, key: [u64; 5]) -> Value {
    let mut out = blank(
        pair_kind(event.kind),
        cursor,
        key,
        (event.block_time, format!("{:#x}", event.tx_hash)),
    );
    set(
        &mut out,
        json!({
            "marketId": event.market_id.0, "version": event.version.0,
            "pair": {
                "strategy": hex_address(event.strategy), "clone": hex_address(event.clone), "pairId": event.pair_id,
            },
            "legs": {
                "bidPos": event.bid_pos.0, "askPos": event.ask_pos.0, "bidTick": event.bid_tick.0,
                "askTick": event.ask_tick.0, "bidAmount": event.bid_amount.to_string(),
                "askAmount": event.ask_amount.to_string(),
            },
        }),
    );
    out
}

/// The page's rows strictly below `below`, newest first, at most `limit`; whether more follow.
fn page(mut rows: Vec<Row>, below: Option<[u64; 5]>, limit: usize) -> (Vec<Row>, bool) {
    rows.retain(|row| below.is_none_or(|b| row.key() < b));
    rows.sort_by_key(|row| std::cmp::Reverse(row.key()));
    let more = rows.len() > limit;
    rows.truncate(limit);
    (rows, more)
}

/// The pool records the rows name: a fill's, a claim's and a cancel's, and each embedded fill's.
fn records<'a>(rows: &'a [Row], first: &'a FirstFills) -> impl Iterator<Item = Record> + 'a {
    let of_rows = rows.iter().filter_map(|row| match row {
        Row::Fill(fill, _) => Record::filled(fill),
        Row::Settle(settle) => Record::changed(&settle.0),
        Row::Market(_) | Row::Swap(_) | Row::Flip(..) | Row::BatchSettle(_) | Row::Pair(_) => None,
    });
    of_rows.chain(first.values().flatten().filter_map(Record::filled))
}

/// The takes' first fills and, with a swap among the rows, the router's mismatch windows from its first take on.
async fn row_extras(
    tx: &mut sqlx::PgConnection,
    served: &Served,
    rows: &[Row],
) -> Result<(BTreeMap<(u64, u32), Vec<FillRow>>, Vec<MismatchWindow>), ApiError> {
    let dep = served.target.dep;
    let keys: Vec<(u64, u32)> = rows
        .iter()
        .flat_map(Row::takes)
        .map(|t| (t.block_number, t.log_index))
        .collect();
    let first = read_takes::first_fills(tx, dep, &keys, ROW_FILLS)
        .await
        .map_err(store)?;
    let earliest = rows
        .iter()
        .filter(|r| matches!(r, Row::Swap(_)))
        .flat_map(Row::takes)
        .map(|t| t.block_number)
        .min();
    let router = served.chain.router.as_ref().map(|s| s.address.0);
    let mismatches = match (earliest, router) {
        (Some(from), Some(router)) => read_account::mismatch_windows(tx, dep, router, signed(from))
            .await
            .map_err(store)?,
        _ => Vec::new(),
    };
    Ok((first, mismatches))
}

/// The JSON of the page's rows at the served state at the response's view.
fn render(
    (served, meta): (&Served, &Meta),
    rows: &[Row],
    (first, mismatches, pairs): (&FirstFills, &[MismatchWindow], &Pairs),
    scope: &Scope,
) -> Result<Vec<Value>, ApiError> {
    at_view(&served.publisher, meta, |state| {
        let render = Render {
            served,
            state,
            first,
            pairs,
            takes: all_takes(scope.generation),
            mismatches,
        };
        rows.iter()
            .map(|row| render.row(row, scope.encode(&row.key())))
            .collect::<Result<Vec<_>, _>>()
    })?
}

/// `GET /v1/{chain}/accounts/{owner}/history` (API.md 6.3).
pub async fn history(
    State(state): State<Arc<ApiState>>,
    Path((chain, owner)): Path<(String, String)>,
    Query(pairs): Query<Vec<(String, String)>>,
) -> Result<Response, ApiError> {
    let served = served(&state, &chain)?;
    let owner = owner_param(&owner)?;
    let params = Params::new(pairs, PARAMS)?;
    let filter = filter(&params, owner)?;
    let page_of = page_before(&params)?;
    let min_block = params.min_block()?;
    let request = (&filter, &page_of, min_block);
    at_one_view(|attempts| history_at((&state, &served), owner, request, attempts)).await
}

/// One attempt at an owner's history (API.md 6.3), every value from its view (1.3).
async fn history_at(
    (state, served): (&ApiState, &Served),
    owner: Address,
    (filter, page_of, min_block): (&Filter, &PageOf, Option<u64>),
    attempts: Attempts,
) -> Result<Response, ApiError> {
    let view = || served.publisher.view();
    let (meta, mut tx) = consistent(
        &state.pool,
        served.target,
        view,
        Needs::Live,
        min_block,
        &attempts,
    )
    .await?;
    let scope = Scope {
        list: List::History,
        direction: page_of.direction,
        filter: filter_of(&filter.canonical),
        generation: generation(&meta),
    };
    let below = page_of
        .cursor
        .as_deref()
        .map(|c| {
            scope
                .decode(c, meta.history_from.block)
                .and_then(|k| key_of::<5>(&k))
        })
        .transpose()?;
    let (markets, strategies) = at_view(&served.publisher, &meta, |s| {
        let strategies: Vec<(Address, Address)> = (s.book().strategies())
            .filter(|(_, st)| st.owner == owner)
            .map(|(address, st)| (*address, st.broker))
            .collect();
        (markets_of(s, filter.market, filter.pair), strategies)
    })?;
    let limit = usize::try_from(page_of.limit).unwrap_or(usize::MAX);
    let source = Source {
        dep: served.target.dep,
        owner,
        markets: markets.map(|m| m.iter().map(|id| i64::from(id.0)).collect()),
        floor: signed(meta.history_from.block),
        // at most 1,000 by the parameter's range
        limit: signed(page_of.limit).saturating_add(SOURCE_SLACK),
    };
    let at = below.unwrap_or([
        u64::MAX >> 1,
        u64::from(u32::MAX >> 1),
        u64::from(u32::MAX >> 1),
        1,
        1,
    ]);
    let kinds = (&filter.kinds, strategies.as_slice());
    let rows = candidates(&mut tx, (served, &source), kinds, at).await?;
    let (mut rows, more) = page(rows, below, limit);
    let (first, mismatches) = row_extras(&mut tx, served, &rows).await?;
    let pairs = Pairs::read(
        &mut tx,
        (&served.publisher, &meta, served.target.dep),
        records(&rows, &first),
    )
    .await?;
    drop(tx);
    let read = (&first, mismatches.as_slice(), &pairs);
    let mut json_rows = render((served, &meta), &rows, read, &scope)?;
    let more = cut(&mut rows, &mut json_rows, 0) || more;
    let last = rows.last().map(|r| scope.encode(&r.key()));
    let body = json!({ "meta": meta, "rows": json_rows, "next": next(page_of, last, more) });
    Ok(json_response(StatusCode::OK, &body))
}
