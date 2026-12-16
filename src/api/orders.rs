//! `GET /v1/{chain}/accounts/{owner}/orders` (API.md 6.2) and the Order object (3.1, 3.2). Open orders are the
//! owner's live records in the served state at the response's view (the owner index, STATE.md 3; list 5); closed ones
//! are read from `pool_orders` and `batch_orders` by their `*_owner_closed` indexes (SCHEMA.md 3.5, 3.6; list 6).
//! `rebateUnclaimed`, `flipPending` and `savedVsTaking` come from the olobook-core derived layer at the served state
//! (ALGORITHMS.md 6, 7.3, 8.3); `orderId` is OI 1.4's `pos | tag << 206`; `pair` is the live pair whose leg a pool
//! record is (EVENTS.md 5.6, "Pairs and legs"), from the state's pairs and bindings; a closed order's `closed.open` is
//! read from the `order_events` row that ended it (SCHEMA.md 4.3).

use alloy_primitives::{Address, U256};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::Response;
use olobook_core::derived::balances::{flip_pending, pair_leg};
use olobook_core::derived::prices::pair_markets;
use olobook_core::derived::rebates::unclaimed_rebate;
use olobook_core::derived::svt::{SavedVsTaking, saved_vs_taking};
use olobook_core::protocol::ids::{MarketId, Ordinal, Pos};
use olobook_core::state::types::{BatchOrder, BatchStatus, PoolOrder, PoolStatus, Version};
use olobook_core::state::{DeploymentState, OrderKey, PositionKey};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::sync::Arc;

use super::accounts::owner_param;
use super::cursor::{List, Scope, filter_of};
use super::error::ApiError;
use super::list::{
    Canonical, PageOf, cut, generation, hex_address, key_of, limits, next, ordinal, page_before,
    signed, small,
};
use super::meta::{Attempts, Needs, at_one_view, at_view, consistent};
use super::params::Params;
use super::server::json_response;
use super::state::{ApiState, Served};
use super::stream::served;
use crate::store::rows::read_closed::{self, Closed};

/// API.md 6.2: the parameters.
pub const PARAMS: &[&str] = &["status", "market", "base", "quote", "before", "limit"];

/// OI 1.4: an order id holds its version's tag in bits 206 to 255.
const TAG_SHIFT: usize = 206;

/// A pool order's on-chain id (OI 1.4): `pos | tag << 206`, the tag `makerBps | feePpm << 14 | version << 34` (OI 1.1).
pub fn order_id(pos: Pos, version: &Version) -> U256 {
    let tag = U256::from(version.maker_bps)
        | U256::from(version.fee_ppm)
            .checked_shl(14)
            .unwrap_or_default()
        | U256::from(version.version.0)
            .checked_shl(34)
            .unwrap_or_default();
    tag.checked_shl(TAG_SHIFT).unwrap_or_default() | U256::from(pos.0)
}

/// SCHEMA.md 1.3 `pool_orders.status`.
fn pool_status(status: PoolStatus) -> &'static str {
    match status {
        PoolStatus::Open => "open",
        PoolStatus::PartiallyFilled => "partially_filled",
        PoolStatus::Filled => "filled",
        PoolStatus::Claimed => "claimed",
        PoolStatus::Cancelled => "cancelled",
    }
}

/// SCHEMA.md 1.3 `batch_orders.status`.
fn batch_status(status: BatchStatus) -> &'static str {
    match status {
        BatchStatus::Open => "open",
        BatchStatus::PartiallyFilled => "partially_filled",
        BatchStatus::Filled => "filled",
        BatchStatus::Settled => "settled",
        BatchStatus::Cancelled => "cancelled",
    }
}

/// A SavedVsTaking (API.md 3.2).
pub fn svt_json(figure: &SavedVsTaking) -> Value {
    json!({
        "spread": figure.spread.to_string(),
        "slippage": figure.slippage.to_string(),
        "fee": figure.fee.to_string(),
        "total": figure.total.to_string(),
        "throughBest": figure.through_best,
        "excluded": figure.excluded,
    })
}

fn derived(error: olobook_core::derived::error::DerivedError) -> ApiError {
    ApiError::internal(error.to_string())
}

fn queue_json(queue: Option<Ordinal>) -> Value {
    queue.map_or(Value::Null, |q| {
        Value::String(ordinal(q.block, q.log_index, q.sub_index))
    })
}

/// API.md 3.1 `closed`: the ending log, and the order's open amount just before it ended when its row is held.
fn closed_json(closed: Option<(Ordinal, u64)>, open: Option<U256>) -> Value {
    closed.map_or(Value::Null, |(at, time)| {
        json!({
            "block": at.block,
            "logIndex": at.log_index,
            "time": time,
            "open": open.map(|o| o.to_string()),
        })
    })
}

/// The fields a pool record and a batch sub-order share (API.md 3.1); `$open` is `closed.open`.
macro_rules! common_fields {
    ($r:expr, $open:expr) => {
        json!({
            "owner": hex_address($r.owner),
            "side": if $r.is_bid { "bid" } else { "ask" },
            "tick": $r.tick.0,
            "q": $r.q,
            "placedTick": $r.placed_tick.0,
            "placedAmount": $r.placed_amount.to_string(),
            "open": $r.open.to_string(),
            "unclaimed": $r.unclaimed.to_string(),
            "filledTotal": $r.filled_total.to_string(),
            "claimedTotal": $r.claimed_total.to_string(),
            "proceedsTotal": {
                "base": $r.proceeds_base_total.to_string(),
                "quote": $r.proceeds_quote_total.to_string(),
            },
            "refundedTotal": {
                "base": $r.refunded_base_total.to_string(),
                "quote": $r.refunded_quote_total.to_string(),
            },
            "rebatePaid": $r.maker_part_total.to_string(),
            "incarnation": $r.incarnation,
            "modifications": $r.modifications,
            "queue": queue_json($r.queue),
            "crossing": $r.crossing,
            "created": {
                "block": $r.created.block,
                "logIndex": $r.created.log_index,
                "subIndex": $r.created.sub_index,
                "time": $r.created_time,
                "tx": format!("{:#x}", $r.created_tx),
            },
            "closed": closed_json($r.closed, $open),
        })
    };
}

fn merge(mut object: Value, extra: Value) -> Value {
    if let (Some(to), Value::Object(from)) = (object.as_object_mut(), extra) {
        to.extend(from);
    }
    object
}

/// The live pair whose leg the pool record at `key` is (API.md 3.1 `pair`; EVENTS.md 5.6, "Pairs and legs"): the leg
/// the core finds on the record's side of the pair its position is bound to is this record; none for any other.
fn leg_pair(state: &DeploymentState, key: PositionKey, record: &PoolOrder) -> Value {
    let book = state.book();
    let Some(strategy) = book.broker(record.maker).and_then(|b| b.strategy) else {
        return Value::Null;
    };
    let Some(pair) = book
        .binding((strategy, key.0, key.1, key.2))
        .and_then(|id| book.flip_pair((strategy, id)))
    else {
        return Value::Null;
    };
    let pos = if record.is_bid {
        pair.bid_pos
    } else {
        pair.ask_pos
    };
    let is_leg = (pair.market_id, pair.version, pos) == key
        && pair_leg(state, pair, record.maker, record.is_bid)
            .is_some_and(|leg| leg.incarnation == record.incarnation);
    if is_leg {
        json!({
            "strategy": hex_address(strategy),
            "clone": hex_address(record.maker),
            "pairId": pair.pair_id,
        })
    } else {
        Value::Null
    }
}

/// A pool record as an Order (API.md 3.1). `rebateUnclaimed`, `flipPending` and `pair` are the state's for its
/// record at the key when it is this incarnation (an ended one is not live there: 0, false and null).
fn pool_json(
    state: &DeploymentState,
    (key, record): (PositionKey, &PoolOrder),
    open: Option<U256>,
) -> Result<Value, ApiError> {
    let version = state
        .book()
        .version((key.0, key.1))
        .ok_or_else(|| ApiError::internal("an order's version is not in the state"))?;
    let current = state
        .book()
        .position(key)
        .is_some_and(|r| r.incarnation == record.incarnation);
    let rebate = if current {
        unclaimed_rebate(state, OrderKey::Pool(key)).map_err(derived)?
    } else {
        U256::ZERO
    };
    let flip = current && flip_pending(state, key).map_err(derived)?.is_some();
    let pair = if current {
        leg_pair(state, key, record)
    } else {
        Value::Null
    };
    let svt = saved_vs_taking(record, version, record.filled_total).map_err(derived)?;
    Ok(merge(
        common_fields!(record, open),
        json!({
            "kind": "pool",
            "marketId": key.0.0,
            "version": key.1.0,
            "pos": key.2.0,
            "slot": null,
            "index": null,
            "orderId": format!("{:#066x}", order_id(key.2, version)),
            "maker": hex_address(record.maker),
            "rebateUnclaimed": rebate.to_string(),
            "status": pool_status(record.status),
            "flipPending": flip,
            "pair": pair,
            "savedVsTaking": svt.as_ref().map(svt_json),
        }),
    ))
}

/// A batch sub-order as an Order (API.md 3.1): no order id, never flip-pending (ALGORITHMS.md 7.3 is a pool
/// record's), no reference for Saved vs taking (8.3).
fn batch_json(
    state: &DeploymentState,
    (key, record): (olobook_core::state::SlotKey, &BatchOrder),
    open: Option<U256>,
) -> Result<Value, ApiError> {
    let current = state
        .book()
        .slot(key)
        .and_then(|s| s.orders.get(usize::from(record.idx)))
        .and_then(Option::as_ref)
        .is_some_and(|r| r.incarnation == record.incarnation);
    let rebate = if current {
        unclaimed_rebate(state, OrderKey::Batch(key, record.idx)).map_err(derived)?
    } else {
        U256::ZERO
    };
    Ok(merge(
        common_fields!(record, open),
        json!({
            "kind": "batch",
            "marketId": key.0.0,
            "version": key.1.0,
            "pos": null,
            "slot": key.3.0,
            "index": record.idx,
            "orderId": null,
            "maker": hex_address(key.2),
            "rebateUnclaimed": rebate.to_string(),
            "status": batch_status(record.status),
            "flipPending": false,
            "pair": null,
            "savedVsTaking": null,
        }),
    ))
}

/// An Order (API.md 3.1) of a closed order, or of a live one the state holds; `open` is a closed one's `closed.open`.
pub fn order_json(
    state: &DeploymentState,
    order: &Closed,
    open: Option<U256>,
) -> Result<Value, ApiError> {
    match order {
        Closed::Pool(key, record) => pool_json(state, (*key, record), open),
        Closed::Batch(key, record) => batch_json(state, (*key, record), open),
    }
}

/// The owner's live record at `key` in the state, with its key.
fn live(state: &DeploymentState, key: &OrderKey) -> Option<Closed> {
    match *key {
        OrderKey::Pool(position) => state
            .book()
            .position(position)
            .map(|r| Closed::Pool(position, r.clone())),
        OrderKey::Batch(slot, idx) => state
            .book()
            .slot(slot)
            .and_then(|s| s.orders.get(usize::from(idx)))
            .and_then(Option::as_ref)
            .map(|r| Closed::Batch(slot, r.clone())),
    }
}

/// List 5's key: `(createdBlock, createdLogIndex, createdSub)`.
fn open_key(order: &Closed) -> [u64; 3] {
    let created = match order {
        Closed::Pool(_, r) => r.created,
        Closed::Batch(_, r) => r.created,
    };
    [
        created.block,
        u64::from(created.log_index),
        u64::from(created.sub_index),
    ]
}

/// The markets a request names: `market`, and the pair's (`base` and `quote`, both given; ALGORITHMS.md 1.3: the
/// markets of those tokens in that order that are not proprietary), each a filter; none for every market.
pub(super) fn markets_of(
    state: &DeploymentState,
    market: Option<MarketId>,
    pair: Option<(Address, Address)>,
) -> Option<BTreeSet<MarketId>> {
    let of_pair = pair.map(
        |(base, quote)| match (state.token_id(base), state.token_id(quote)) {
            (Some(base), Some(quote)) => pair_markets(state, base, quote, false)
                .into_iter()
                .collect::<BTreeSet<_>>(),
            _ => BTreeSet::new(),
        },
    );
    match (market, of_pair) {
        (Some(m), Some(set)) => Some(set.into_iter().filter(|id| *id == m).collect()),
        (Some(m), None) => Some(BTreeSet::from([m])),
        (None, set) => set,
    }
}

/// The request's filter (API.md 6.2): `status`, `market`, the pair, and its canonical parameters (1.6).
struct Filter {
    closed: bool,
    market: Option<MarketId>,
    pair: Option<(Address, Address)>,
    canonical: Canonical,
}

fn filter(params: &Params, owner: Address) -> Result<Filter, ApiError> {
    let closed = match params.text("status") {
        None | Some("open") => false,
        Some("closed") => true,
        Some(_) => {
            return Err(ApiError::bad_request(
                "status",
                "status must be open or closed",
            ));
        }
    };
    let market = params.number("market", 0, u64::from(u32::MAX))?;
    let pair = match (params.address("base")?, params.address("quote")?) {
        (Some(base), Some(quote)) => Some((base, quote)),
        (None, None) => None,
        (Some(_), None) => return Err(ApiError::bad_request("quote", "base needs quote")),
        (None, Some(_)) => return Err(ApiError::bad_request("base", "quote needs base")),
    };
    let canonical = vec![
        ("status", if closed { "closed" } else { "open" }.to_owned()),
        ("market", market.map(|m| m.to_string()).unwrap_or_default()),
        ("base", pair.map(|p| hex_address(p.0)).unwrap_or_default()),
        ("quote", pair.map(|p| hex_address(p.1)).unwrap_or_default()),
        ("owner", hex_address(owner)),
    ];
    Ok(Filter {
        closed,
        // below u32::MAX by the range above
        market: market.map(|m| MarketId(u32::try_from(m).unwrap_or(u32::MAX))),
        pair,
        canonical,
    })
}

/// One page of open orders (list 5) at the state: the owner's live records in `markets`, newest created first,
/// strictly below `below`; whether more follow.
fn open_page(
    state: &DeploymentState,
    owner: Address,
    markets: Option<&BTreeSet<MarketId>>,
    below: Option<[u64; 3]>,
    limit: usize,
) -> (Vec<Closed>, bool) {
    let mut orders: Vec<Closed> = state
        .owned(owner)
        .filter(|key| markets.is_none_or(|m| m.contains(&key.market())))
        .filter_map(|key| live(state, key))
        .filter(|order| below.is_none_or(|b| open_key(order) < b))
        .collect();
    orders.sort_by_key(|order| std::cmp::Reverse(open_key(order)));
    let more = orders.len() > limit;
    orders.truncate(limit);
    (orders, more)
}

/// List 6's bound: below the cursor's key, or above every row.
fn closed_below(key: Option<&[u64]>) -> Result<read_closed::ClosedKey, ApiError> {
    Ok(match key {
        Some(k) => {
            let [a, b, c, d, e] = key_of::<5>(k)?;
            (signed(a), small(b), signed(c), small(d), small(e))
        }
        None => (i64::MAX, i32::MAX, i64::MAX, i32::MAX, i32::MAX),
    })
}

/// One page of closed orders (list 6); whether more follow.
async fn closed_page(
    tx: &mut sqlx::PgConnection,
    query: &read_closed::ClosedQuery,
    limit: usize,
) -> Result<(Vec<Closed>, bool), ApiError> {
    let mut rows = read_closed::closed_orders(tx, query)
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;
    let more = rows.len() > limit;
    rows.truncate(limit);
    Ok((rows, more))
}

/// `GET /v1/{chain}/accounts/{owner}/orders` (API.md 6.2).
pub async fn orders(
    State(state): State<Arc<ApiState>>,
    Path((chain, owner)): Path<(String, String)>,
    Query(pairs): Query<Vec<(String, String)>>,
) -> Result<Response, ApiError> {
    let served = served(&state, &chain)?;
    let owner = owner_param(&owner)?;
    let params = Params::new(pairs, PARAMS)?;
    let filter = filter(&params, owner)?;
    let page = page_before(&params)?;
    let min_block = params.min_block()?;
    let request = (&filter, &page, min_block);
    at_one_view(|attempts| orders_at((&state, &served), owner, request, attempts)).await
}

/// One attempt at an owner's orders (API.md 6.2), every value from its view (1.3).
async fn orders_at(
    (state, served): (&ApiState, &Served),
    owner: Address,
    (filter, page, min_block): (&Filter, &PageOf, Option<u64>),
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
        list: if filter.closed {
            List::ClosedOrders
        } else {
            List::OpenOrders
        },
        direction: page.direction,
        filter: filter_of(&filter.canonical),
        generation: generation(&meta),
    };
    // lists 5 and 6 read the state's records, not history: no coverage bounds them (API.md 1.6)
    let key = page
        .cursor
        .as_deref()
        .map(|c| scope.decode(c, 0))
        .transpose()?;
    let markets = at_view(&served.publisher, &meta, |s| {
        markets_of(s, filter.market, filter.pair)
    })?;
    let (limit, fetch) = limits(page);
    let (mut rows, more) = if filter.closed {
        let query = read_closed::ClosedQuery {
            dep: served.target.dep,
            owner,
            markets: markets
                .as_ref()
                .map(|m| m.iter().map(|id| i64::from(id.0)).collect()),
            below: closed_below(key.as_deref())?,
            limit: fetch,
        };
        closed_page(&mut tx, &query, limit).await?
    } else {
        let below = key.map(|k| key_of::<3>(&k)).transpose()?;
        at_view(&served.publisher, &meta, |s| {
            open_page(s, owner, markets.as_ref(), below, limit)
        })?
    };
    // a closed order's open amount when it ended, from its ending row (API.md 3.1); an open one has none
    let opens = if filter.closed {
        read_closed::closed_opens(&mut tx, served.target.dep, &rows)
            .await
            .map_err(|e| ApiError::internal(e.to_string()))?
    } else {
        vec![None; rows.len()]
    };
    drop(tx);
    let cursor = |order: &Closed| {
        if filter.closed {
            let (a, b, c, d, e) = read_closed::key_of(order);
            scope.encode(&[a, u64::from(b), c, u64::from(d), u64::from(e)])
        } else {
            scope.encode(&open_key(order))
        }
    };
    let mut orders = at_view(&served.publisher, &meta, |s| {
        rows.iter()
            .zip(opens.iter())
            .map(|(order, open)| order_json(s, order, *open))
            .collect::<Result<Vec<_>, _>>()
    })??;
    let more = cut(&mut rows, &mut orders, 0) || more;
    let last = rows.last().map(cursor);
    let body = json!({ "meta": meta, "orders": orders, "next": next(page, last, more) });
    Ok(json_response(StatusCode::OK, &body))
}

#[cfg(test)]
mod tests {
    use super::*;
    use olobook_core::protocol::ids::VersionNo;
    use olobook_core::state::types::VersionCause;

    fn version(number: u16, fee_ppm: u32, maker_bps: u32) -> Version {
        Version {
            version: VersionNo(number),
            fee_ppm,
            maker_bps,
            cause: VersionCause::Listing,
            made: Ordinal {
                block: 1,
                log_index: 0,
                sub_index: 0,
            },
            made_tx: alloy_primitives::B256::ZERO,
            made_time: 0,
        }
    }

    /// Spec: OI 1.4 (position 7 of market 1's version 1, 200 ppm and share 0, is
    /// `0x0001000c80…07`; of its version 3, 1,200 ppm and share 5,000, `0x0003004b04e2…07`), OI 1.1 (the tag)
    #[test]
    fn an_order_id_is_its_position_under_the_versions_tag() {
        assert_eq!(
            format!("{:#066x}", order_id(Pos(7), &version(1, 200, 0))),
            "0x0001000c80000000000000000000000000000000000000000000000000000007"
        );
        assert_eq!(
            format!("{:#066x}", order_id(Pos(7), &version(3, 1_200, 5_000))),
            "0x0003004b04e20000000000000000000000000000000000000000000000000007"
        );
    }
}
