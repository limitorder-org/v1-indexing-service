//! The history lists (API.md 5.1, 5.2) and their objects (3.3 Fill, 3.4 Take, 3.5 Flip): a page of rows read in the
//! order of the list's full key at the response's view (1.3), its cursors (1.6), each fill's base, quote and rebate from
//! the olobook-core derived layer at the served state (ALGORITHMS.md 6, 10) and its pair from that state's bindings
//! (EVENTS.md 5.6). With `flips=true` the global fill feed is one list of the fills and the flips.

use alloy_primitives::Address;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::Response;
use olobook_core::derived::rebates::{fill_base, fill_quote, fill_rebate};
use olobook_core::protocol::ids::MarketId;
use olobook_core::state::DeploymentState;
use olobook_core::state::rows::{FillRow, RowOrder, TakeRow};
use serde_json::{Value, json};
use std::sync::Arc;

use super::cursor::{Direction, List, Scope, filter_of};
use super::error::ApiError;
use super::list::{
    Canonical, PageOf, cut, generation, hex_address, key_of, limits, next, ordinal, page_of,
    signed, small,
};
use super::meta::{Attempts, Meta, Needs, at_one_view, at_view, consistent};
use super::params::Params;
use super::server::json_response;
use super::state::{ApiState, Served};
use super::stream::served;
use crate::store::rows::read_fills::{self, FillBound, FillFilter, TakeOf};
use crate::store::rows::read_flips::{self, FeedFlip};
use crate::store::rows::read_takes::{self, Bound, TakeFilter};

/// API.md 5.1: the takes' parameters.
pub const TAKES_PARAMS: &[&str] = &[
    "market",
    "owner",
    "tx",
    "fills",
    "before",
    "after",
    "fromBlock",
    "limit",
];
/// API.md 5.2: the fills' parameters.
pub const FILLS_PARAMS: &[&str] = &[
    "market",
    "owner",
    "take",
    "flips",
    "before",
    "after",
    "fromBlock",
    "limit",
];
/// API.md 5.1: `fills` 0 to 100, 10 by default.
const DEFAULT_FILLS: u64 = 10;
const MAX_FILLS: u64 = 100;

/// A Fill's `legPair` (API.md 3.3): the pair whose leg the maker's strategy last rested at the order's position, the
/// binding of EVENTS.md 5.6; null for a batch sub-order, a maker with no strategy and a position it rested no leg at.
fn leg_pair(state: &DeploymentState, fill: &FillRow) -> Value {
    let RowOrder::Pool { pos } = fill.order else {
        return Value::Null;
    };
    let book = state.book();
    let Some(strategy) = book.broker(fill.maker).and_then(|b| b.strategy) else {
        return Value::Null;
    };
    book.binding((strategy, fill.market_id, fill.version, pos))
        .map_or(Value::Null, |id| pair_json(strategy, fill.maker, id))
}

/// A Flip to Make pair as a row names it: `{ strategy, clone, pairId }`.
fn pair_json(strategy: Address, clone: Address, pair_id: u32) -> Value {
    json!({ "strategy": hex_address(strategy), "clone": hex_address(clone), "pairId": pair_id })
}

/// A Fill (API.md 3.3).
pub(super) fn fill_json(
    state: &DeploymentState,
    fill: &FillRow,
    take: &TakeOf,
    cursor: String,
) -> Result<Value, ApiError> {
    let derived =
        |error: olobook_core::derived::error::DerivedError| ApiError::internal(error.to_string());
    let (kind, pos, slot, index) = match fill.order {
        RowOrder::Pool { pos } => ("pool", Some(pos.0), None, None),
        RowOrder::Batch { slot, idx } => ("batch", None, Some(slot.0), Some(idx)),
    };
    Ok(json!({
        "cursor": cursor,
        "ordinal": ordinal(fill.block_number, fill.log_index, fill.sub_index),
        "block": fill.block_number,
        "logIndex": fill.log_index,
        "subIndex": fill.sub_index,
        "time": fill.block_time,
        "tx": format!("{:#x}", take.tx),
        "marketId": fill.market_id.0,
        "version": fill.version.0,
        "kind": kind,
        "pos": pos,
        "slot": slot,
        "index": index,
        "incarnation": fill.incarnation,
        "maker": hex_address(fill.maker),
        "owner": hex_address(fill.owner),
        "side": if fill.is_bid { "bid" } else { "ask" },
        "tick": fill.tick.0,
        "q": fill.q,
        "units": fill.units,
        "base": fill_base(fill).map_err(derived)?.to_string(),
        "quote": fill_quote(fill).map_err(derived)?.to_string(),
        "openAfter": fill.open_after.to_string(),
        "unclaimedAfter": fill.unclaimed_after.to_string(),
        "taker": hex_address(take.taker),
        "takerOwner": hex_address(take.owner),
        "selfTrade": fill.self_trade,
        "rebate": fill_rebate(state, fill).map_err(derived)?.to_string(),
        "legPair": leg_pair(state, fill),
    }))
}

/// A Flip (API.md 3.5).
fn flip_json(flip: &FeedFlip, cursor: String) -> Value {
    let row = &flip.row;
    let side = |is_bid: bool| if is_bid { "bid" } else { "ask" };
    json!({
        "cursor": cursor,
        "block": row.block_number,
        "logIndex": row.log_index,
        "time": row.block_time,
        "tx": format!("{:#x}", row.tx_hash),
        "pair": pair_json(row.strategy, flip.clone, row.pair_id),
        "owner": hex_address(flip.owner),
        "caller": hex_address(row.caller),
        "marketId": row.market_id.0,
        "version": row.version.0,
        "fromVersion": row.from_version.0,
        "pos": row.leg_pos.0,
        "incarnation": row.leg_incarnation,
        "side": side(row.leg_is_bid),
        "tick": row.leg_tick.0,
        "grownBy": row.grown_by.to_string(),
        "legAmount": row.leg_amount.to_string(),
        "roundTrip": row.round_trip,
        "paid": {
            "side": side(!row.leg_is_bid),
            "tick": flip.paid.tick.0,
            "base": flip.paid.base.to_string(),
        },
    })
}

/// A row of the fills list, or of the fills and flips' (API.md 5.2).
enum FeedRow {
    Fill(FillRow, TakeOf),
    Flip(FeedFlip),
}

impl FeedRow {
    /// Its full key, `(block, logIndex, subIndex)` (API.md 1.6, lists 3 and 10): a flip's `subIndex` is 0.
    fn key(&self) -> [u64; 3] {
        match self {
            FeedRow::Fill(f, _) => [
                f.block_number,
                u64::from(f.log_index),
                u64::from(f.sub_index),
            ],
            FeedRow::Flip(f) => [f.row.block_number, u64::from(f.row.log_index), 0],
        }
    }
}

/// The cursor of a take's embedded fill: the take's fill list's, oldest first (API.md 5.2 `take`, 3.4 `fills`), so
/// its remaining fills page on from it.
fn embedded_scope(take: &TakeRow, generation: u64) -> Scope {
    Scope {
        list: List::Fills,
        direction: Direction::After,
        filter: filter_of(&fill_filters(
            None,
            None,
            Some((take.block_number, take.log_index)),
        )),
        generation,
    }
}

/// A Take (API.md 3.4).
fn take_json(served: &Served, take: &TakeRow, cursor: String, fills: Vec<Value>) -> Value {
    let chain = &served.chain;
    let router = chain.router.as_ref().map(|s| s.address.0);
    json!({
        "cursor": cursor,
        "ordinal": ordinal(take.block_number, take.log_index, 0),
        "block": take.block_number,
        "logIndex": take.log_index,
        "time": take.block_time,
        "tx": format!("{:#x}", take.tx_hash),
        "marketId": take.market_id.0,
        "version": take.version.0,
        "taker": hex_address(take.taker),
        "owner": hex_address(take.owner),
        "viaRouter": Some(take.taker) == router,
        "side": if take.is_buy { "buy" } else { "sell" },
        "base": take.base.to_string(),
        "quote": take.quote.to_string(),
        "fee": take.fee.to_string(),
        "fillCount": take.fill_count,
        "firstTick": take.first_tick.0,
        "lastTick": take.last_tick.0,
        "inFrom": take.in_from.map(hex_address),
        "outTo": take.out_to.map(hex_address),
        "flowsKnown": take.flows_known,
        "fills": fills,
    })
}

/// A decoded cursor's `(block, logIndex)`.
fn key2(key: &[u64]) -> Result<(i64, i32), ApiError> {
    let [block, index] = key_of::<2>(key)?;
    Ok((signed(block), small(index)))
}

/// A decoded cursor's `(block, logIndex, subIndex)`.
fn key3(key: &[u64]) -> Result<(i64, i32, i32), ApiError> {
    let [block, index, sub] = key_of::<3>(key)?;
    Ok((signed(block), small(index), small(sub)))
}

/// The takes list's filter and its canonical parameters (API.md 5.1, 1.6).
fn take_filter(params: &Params) -> Result<(TakeFilter, Canonical), ApiError> {
    params.at_most_one(&["market", "owner", "tx"])?;
    let market = params.number("market", 0, u64::from(u32::MAX))?;
    let (owner, tx_hash) = (params.address("owner")?, params.hash("tx")?);
    let filter = match (market, owner, tx_hash) {
        // below u32::MAX by the range above
        (Some(m), _, _) => TakeFilter::Market(MarketId(u32::try_from(m).unwrap_or(u32::MAX))),
        (_, Some(o), _) => TakeFilter::Owner(o),
        (_, _, Some(t)) => TakeFilter::Tx(t),
        _ => TakeFilter::All,
    };
    let canonical = vec![
        ("market", market.map(|m| m.to_string()).unwrap_or_default()),
        ("owner", owner.map(hex_address).unwrap_or_default()),
        ("tx", tx_hash.map(|t| format!("{t:#x}")).unwrap_or_default()),
    ];
    Ok((filter, canonical))
}

/// The takes page's bound (API.md 1.6, "Reading a page").
fn take_bound(page: &PageOf, key: Option<Vec<u64>>, floor: i64) -> Result<Bound, ApiError> {
    Ok(match (page.direction, key) {
        (Direction::Before, Some(k)) => Bound::Below {
            key: key2(&k)?,
            min_block: floor,
        },
        (Direction::Before, None) => Bound::Below {
            key: (i64::MAX, i32::MAX),
            min_block: floor,
        },
        (Direction::After, Some(k)) => Bound::Above { key: key2(&k)? },
        (Direction::After, None) => Bound::Above {
            key: (signed(page.from_block.unwrap_or(0)).max(floor), -1),
        },
    })
}

/// A take as a Take object with its first fills (API.md 3.4), its cursor `scope`'s, each fill's the take's fill list's.
pub(super) fn take_object(
    (served, state): (&Served, &DeploymentState),
    take: &TakeRow,
    first: &std::collections::BTreeMap<(u64, u32), Vec<FillRow>>,
    scope: &Scope,
) -> Result<Value, ApiError> {
    let of = TakeOf {
        tx: take.tx_hash,
        taker: take.taker,
        owner: take.owner,
    };
    let fill_scope = embedded_scope(take, scope.generation);
    let fills = first
        .get(&(take.block_number, take.log_index))
        .map_or(&[][..], Vec::as_slice)
        .iter()
        .map(|f| {
            let key = [
                f.block_number,
                u64::from(f.log_index),
                u64::from(f.sub_index),
            ];
            fill_json(state, f, &of, fill_scope.encode(&key))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let cursor = scope.encode(&[take.block_number, u64::from(take.log_index)]);
    Ok(take_json(served, take, cursor, fills))
}

/// The takes list without a filter, newest first (API.md 5.1, 1.6): the cursor of a Take embedded in another list's
/// row.
pub(super) fn all_takes(generation: u64) -> Scope {
    Scope {
        list: List::Takes,
        direction: Direction::Before,
        filter: filter_of(&[
            ("market", String::new()),
            ("owner", String::new()),
            ("tx", String::new()),
        ]),
        generation,
    }
}

/// The page's takes as Take objects, each with its first fills (API.md 3.4).
fn render_takes(
    (served, meta): (&Served, &Meta),
    rows: &[TakeRow],
    first: &std::collections::BTreeMap<(u64, u32), Vec<FillRow>>,
    scope: &Scope,
) -> Result<Vec<Value>, ApiError> {
    at_view(&served.publisher, meta, |s| {
        rows.iter()
            .map(|take| take_object((served, s), take, first, scope))
            .collect::<Result<Vec<_>, ApiError>>()
    })?
}

pub(super) fn store(error: crate::store::StoreError) -> ApiError {
    ApiError::internal(error.to_string())
}

/// `GET /v1/{chain}/takes` (API.md 5.1).
pub async fn takes(
    State(state): State<Arc<ApiState>>,
    Path(chain): Path<String>,
    Query(pairs): Query<Vec<(String, String)>>,
) -> Result<Response, ApiError> {
    let served = served(&state, &chain)?;
    let params = Params::new(pairs, TAKES_PARAMS)?;
    let (filter, canonical) = take_filter(&params)?;
    let fills = params
        .number("fills", 0, MAX_FILLS)?
        .unwrap_or(DEFAULT_FILLS);
    let page = page_of(&params)?;
    let min_block = params.min_block()?;
    let request = (filter, &canonical, fills, &page);
    at_one_view(|attempts| takes_at((&state, &served), request, min_block, attempts)).await
}

/// One attempt at the takes (API.md 5.1), every value from its view (1.3): `fills` first fills of each.
async fn takes_at(
    (state, served): (&ApiState, &Served),
    (filter, canonical, fills, page): (TakeFilter, &Canonical, u64, &PageOf),
    min_block: Option<u64>,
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
        list: List::Takes,
        direction: page.direction,
        filter: filter_of(canonical),
        generation: generation(&meta),
    };
    let key = page
        .cursor
        .as_deref()
        .map(|c| scope.decode(c, meta.history_from.block))
        .transpose()?;
    let bound = take_bound(page, key, signed(meta.history_from.block))?;
    let (limit, fetch) = limits(page);
    let mut rows = read_takes::takes(&mut tx, served.target.dep, filter, bound, fetch)
        .await
        .map_err(store)?;
    let more = rows.len() > limit;
    rows.truncate(limit);
    let keys: Vec<(u64, u32)> = rows.iter().map(|t| (t.block_number, t.log_index)).collect();
    let fills = u32::try_from(fills).unwrap_or(0);
    let first = read_takes::first_fills(&mut tx, served.target.dep, &keys, fills)
        .await
        .map_err(store)?;
    drop(tx);
    let mut takes = render_takes((served, &meta), &rows, &first, &scope)?;
    let more = cut(&mut rows, &mut takes, 0) || more;
    let last = rows
        .last()
        .map(|t| scope.encode(&[t.block_number, u64::from(t.log_index)]));
    let body = json!({ "meta": meta, "takes": takes, "next": next(page, last, more) });
    Ok(json_response(StatusCode::OK, &body))
}

/// The fills list's filter parameters in canonical form (API.md 1.6): `market`, `owner`, `take` (`<block>.<logIndex>`).
fn fill_filters(
    market: Option<u64>,
    owner: Option<Address>,
    take: Option<(u64, u32)>,
) -> Vec<(&'static str, String)> {
    vec![
        ("market", market.map(|m| m.to_string()).unwrap_or_default()),
        ("owner", owner.map(hex_address).unwrap_or_default()),
        (
            "take",
            take.map(|(b, l)| format!("{b}.{l}")).unwrap_or_default(),
        ),
    ]
}

fn take_param(params: &Params) -> Result<Option<(u64, u32)>, ApiError> {
    params
        .text("take")
        .map(|text| {
            let bad = || ApiError::bad_request("take", "take must be <block>.<logIndex>");
            let (block, log) = text.split_once('.').ok_or_else(bad)?;
            Ok((
                block.parse().map_err(|_| bad())?,
                log.parse().map_err(|_| bad())?,
            ))
        })
        .transpose()
}

/// The fills list's filter (API.md 5.2).
fn fill_filter(params: &Params) -> Result<(FillFilter, Canonical), ApiError> {
    params.at_most_one(&["market", "owner", "take"])?;
    let market = params.number("market", 0, u64::from(u32::MAX))?;
    let owner = params.address("owner")?;
    let take = take_param(params)?;
    let filter = match (market, owner, take) {
        // below u32::MAX by the range above
        (Some(m), _, _) => FillFilter::Market(MarketId(u32::try_from(m).unwrap_or(u32::MAX))),
        (_, Some(o), _) => FillFilter::Owner(o),
        (_, _, Some(t)) => FillFilter::Take(t),
        _ => FillFilter::All,
    };
    Ok((filter, fill_filters(market, owner, take)))
}

/// The fills page's bound (API.md 1.6, "Reading a page").
fn fill_bound(page: &PageOf, key: Option<Vec<u64>>, floor: i64) -> Result<FillBound, ApiError> {
    Ok(match (page.direction, key) {
        (Direction::Before, Some(k)) => FillBound::Below {
            key: key3(&k)?,
            min_block: floor,
        },
        (Direction::Before, None) => FillBound::Below {
            key: (i64::MAX, i32::MAX, i32::MAX),
            min_block: floor,
        },
        (Direction::After, Some(k)) => FillBound::Above { key: key3(&k)? },
        (Direction::After, None) => FillBound::Above {
            key: (signed(page.from_block.unwrap_or(0)).max(floor), -1, -1),
        },
    })
}

/// Whether the request is the global fill feed's with its flips (API.md 5.2): `flips=true`, which only the feed takes,
/// a request without a filter and with `after` or `fromBlock`.
fn with_flips(params: &Params, filter: FillFilter, page: &PageOf) -> Result<bool, ApiError> {
    let flips = params.flag("flips")?;
    if flips && (filter != FillFilter::All || page.direction != Direction::After) {
        return Err(ApiError::bad_request(
            "flips",
            "flips=true needs after or fromBlock, and no market, owner or take",
        ));
    }
    Ok(flips)
}

/// `GET /v1/{chain}/fills` (API.md 5.2).
pub async fn fills(
    State(state): State<Arc<ApiState>>,
    Path(chain): Path<String>,
    Query(pairs): Query<Vec<(String, String)>>,
) -> Result<Response, ApiError> {
    let served = served(&state, &chain)?;
    let params = Params::new(pairs, FILLS_PARAMS)?;
    let (filter, canonical) = fill_filter(&params)?;
    let page = page_of(&params)?;
    let flips = with_flips(&params, filter, &page)?;
    let min_block = params.min_block()?;
    let request = ((filter, flips), &canonical, &page);
    at_one_view(|attempts| fills_at((&state, &served), request, min_block, attempts)).await
}

/// One attempt at the fills (API.md 5.2), or with `flips` at the fills and the flips, every value from its view (1.3).
async fn fills_at(
    (state, served): (&ApiState, &Served),
    ((filter, flips), canonical, page): ((FillFilter, bool), &Canonical, &PageOf),
    min_block: Option<u64>,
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
        list: if flips {
            List::FillsAndFlips
        } else {
            List::Fills
        },
        direction: page.direction,
        filter: filter_of(canonical),
        generation: generation(&meta),
    };
    let key = page
        .cursor
        .as_deref()
        .map(|c| scope.decode(c, meta.history_from.block))
        .transpose()?;
    let bound = fill_bound(page, key, signed(meta.history_from.block))?;
    let (limit, fetch) = limits(page);
    let dep = served.target.dep;
    let mut rows: Vec<FeedRow> = read_fills::fills(&mut tx, dep, filter, bound, fetch)
        .await
        .map_err(store)?
        .into_iter()
        .map(|(fill, take)| FeedRow::Fill(fill, take))
        .collect();
    if let (true, FillBound::Above { key }) = (flips, bound) {
        // No Take shares a flip's log, so a flip is past the key when its log is.
        let more = read_flips::feed(&mut tx, dep, (key.0, key.1), fetch)
            .await
            .map_err(store)?;
        rows.extend(more.into_iter().map(FeedRow::Flip));
        rows.sort_unstable_by_key(FeedRow::key);
    }
    drop(tx);
    let more = rows.len() > limit;
    rows.truncate(limit);
    let mut json = at_view(&served.publisher, &meta, |s| {
        rows.iter()
            .map(|row| match row {
                FeedRow::Fill(f, of) => fill_json(s, f, of, scope.encode(&row.key())),
                FeedRow::Flip(f) => Ok(flip_json(f, scope.encode(&row.key()))),
            })
            .collect::<Result<Vec<Value>, ApiError>>()
    })??;
    let more = cut(&mut rows, &mut json, 0) || more;
    let last = rows.last().map(|row| scope.encode(&row.key()));
    let (mut of_fills, mut of_flips) = (Vec::new(), Vec::new());
    for (row, value) in rows.iter().zip(json) {
        match row {
            FeedRow::Fill(..) => of_fills.push(value),
            FeedRow::Flip(_) => of_flips.push(value),
        }
    }
    let body = json!({
        "meta": meta,
        "fills": of_fills,
        "flips": flips.then_some(of_flips),
        "next": next(page, last, more),
    });
    Ok(json_response(StatusCode::OK, &body))
}
