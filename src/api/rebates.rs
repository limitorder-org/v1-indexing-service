//! `GET /v1/{chain}/accounts/{owner}/rebates` (API.md 6.4; ALGORITHMS.md 6, 8.3, 9): an owner's rebates over a scope
//! (a pair's markets, or one market). The 24-hour numbers (rebate, cells, APR, Saved vs taking), the open orders'
//! value and every row's rebate and Saved vs taking come from the olobook-core derived layer at the served state at
//! the response's view, copied before the rows are read (1.3), over the owner's fills of the last 24 hours read in the
//! response's transaction. Rows fall in two groups: the unclaimed group (the state's records with fills unpaid, newest
//! last fill first, whole, on the first page) and the settled group (claims and batch settles that paid fills, list 8,
//! paged). `lifetime` sums the scope's rebates paid ever (its closed records' read in the response's transaction, its
//! live ones' from the state) and owed now.

use alloy_primitives::{Address, U256};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::Response;
use olobook_core::derived::apr::{APR_PLACES, apr};
use olobook_core::derived::coverage::Coverage;
use olobook_core::derived::rebates::{Scope as Within, cells_15m, unclaimed_rebate};
use olobook_core::derived::svt::{SavedVsTaking, saved_vs_taking, saved_vs_taking_24h};
use olobook_core::protocol::amount::held_add;
use olobook_core::protocol::ids::MarketId;
use olobook_core::state::rows::{FillRow, OrderEventRow, RowOrder};
use olobook_core::state::types::PoolOrder;
use olobook_core::state::{DeploymentState, OrderKey, PositionKey};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use super::accounts::owner_param;
use super::cursor::{List, Scope, filter_of};
use super::error::ApiError;
use super::history::store;
use super::list::{
    Canonical, PageOf, cut, generation, hex_address, key_of, next, page_before, signed, small,
};
use super::meta::{Attempts, Meta, Needs, at_one_view, at_view, consistent};
use super::orders::{markets_of, svt_json};
use super::params::Params;
use super::server::json_response;
use super::state::{ApiState, Served};
use super::stream::served;
use crate::store::rows::read_account::{self, Source};
use crate::store::rows::read_closed::{self, Closed};
use crate::store::rows::read_events::{self, BatchSettle, EventsQuery};

/// API.md 6.4: the parameters.
pub const PARAMS: &[&str] = &["base", "quote", "market", "before", "limit"];

/// API.md 7: the unclaimed group gives at most its first 10,000 rows.
const UNCLAIMED_MAX: usize = 10_000;
/// ALGORITHMS.md 6, 9: the window of the 24-hour numbers.
const DAY_SECS: u64 = 86_400;
/// Rows each settled source reads beyond the page: those at the cursor's own position and one to know whether more
/// follow.
const SOURCE_SLACK: i64 = 3;

fn derived(error: olobook_core::derived::error::DerivedError) -> ApiError {
    ApiError::internal(error.to_string())
}

fn arithmetic(error: olobook_core::protocol::error::ArithmeticError) -> ApiError {
    ApiError::internal(error.to_string())
}

/// The scope a request names (API.md 6.4): exactly one of the pair and `market`, its canonical parameters (1.6).
struct Request {
    market: Option<MarketId>,
    pair: Option<(Address, Address)>,
    canonical: Canonical,
}

fn request(params: &Params, owner: Address) -> Result<Request, ApiError> {
    let market = params.number("market", 0, u64::from(u32::MAX))?;
    let pair = match (params.address("base")?, params.address("quote")?) {
        (Some(base), Some(quote)) => Some((base, quote)),
        (None, None) => None,
        (Some(_), None) => return Err(ApiError::bad_request("quote", "base needs quote")),
        (None, Some(_)) => return Err(ApiError::bad_request("base", "quote needs base")),
    };
    if market.is_some() == pair.is_some() {
        return Err(ApiError::bad_request(
            "market",
            "exactly one of market and the pair",
        ));
    }
    let canonical = vec![
        ("base", pair.map(|p| hex_address(p.0)).unwrap_or_default()),
        ("quote", pair.map(|p| hex_address(p.1)).unwrap_or_default()),
        ("market", market.map(|m| m.to_string()).unwrap_or_default()),
        ("owner", hex_address(owner)),
    ];
    Ok(Request {
        // below u32::MAX by the range above
        market: market.map(|m| MarketId(u32::try_from(m).unwrap_or(u32::MAX))),
        pair,
        canonical,
    })
}

/// A settled row (API.md 6.4): a claim's `order_events` row, or a batch call's settle.
enum Settled {
    Claim(Box<OrderEventRow>),
    Batch(BatchSettle),
}

impl Settled {
    /// List 8's key: a claim's `(block, log_index, sub_index, seq)`, a batch settle's `(block, log_index, 0, 0)`.
    fn key(&self) -> [u64; 4] {
        match self {
            Settled::Claim(e) => [
                e.block_number,
                u64::from(e.log_index),
                u64::from(e.sub_index),
                u64::from(e.seq),
            ],
            Settled::Batch(b) => [b.block, u64::from(b.log_index), 0, 0],
        }
    }
}

/// The page of settled rows strictly below `below`, newest first; whether more follow.
async fn settled_page(
    tx: &mut sqlx::PgConnection,
    query: &EventsQuery,
    below: Option<[u64; 4]>,
    limit: usize,
) -> Result<(Vec<Settled>, bool), ApiError> {
    let claims = read_events::owner_events(tx, query).await.map_err(store)?;
    let batches = read_events::batch_settles(tx, query).await.map_err(store)?;
    let mut rows: Vec<Settled> = claims
        .into_iter()
        .map(|e| Settled::Claim(Box::new(e)))
        .chain(batches.into_iter().map(Settled::Batch))
        .filter(|row| below.is_none_or(|b| row.key() < b))
        .collect();
    rows.sort_by_key(|row| std::cmp::Reverse(row.key()));
    let more = rows.len() > limit;
    rows.truncate(limit);
    Ok((rows, more))
}

/// The pool records the page's numbers need that the state no longer holds at that incarnation: those of the 24-hour
/// fills and of the claims (ALGORITHMS.md 8.3: "the database's for an ended one").
fn ended_keys(
    state: &DeploymentState,
    fills: &[FillRow],
    claims: &[&OrderEventRow],
) -> Vec<(i64, i32, i64, i32)> {
    let named = fills
        .iter()
        .map(|f| (f.market_id, f.version, f.order, f.incarnation))
        .chain(
            claims
                .iter()
                .map(|e| (e.market_id, e.version, e.order, e.incarnation)),
        );
    let mut keys = BTreeSet::new();
    for (market, version, order, incarnation) in named {
        let RowOrder::Pool { pos } = order else {
            continue;
        };
        let current = state
            .book()
            .position((market, version, pos))
            .is_some_and(|r| r.incarnation == incarnation);
        if !current {
            keys.insert((
                i64::from(market.0),
                i32::from(version.0),
                i64::from(pos.0),
                i32::try_from(incarnation).unwrap_or(i32::MAX),
            ));
        }
    }
    keys.into_iter().collect()
}

/// A pool record by its position and incarnation: the state's when it holds that incarnation, else the database's.
fn record<'a>(
    state: &'a DeploymentState,
    ended: &'a BTreeMap<(PositionKey, u32), PoolOrder>,
    key: PositionKey,
    incarnation: u32,
) -> Option<&'a PoolOrder> {
    state
        .book()
        .position(key)
        .filter(|r| r.incarnation == incarnation)
        .or_else(|| ended.get(&(key, incarnation)))
}

fn order_json(order: RowOrder, incarnation: Option<u32>) -> Value {
    let (kind, pos, slot, index) = match order {
        RowOrder::Pool { pos } => ("pool", Some(pos.0), None, None),
        RowOrder::Batch { slot, idx } => ("batch", None, Some(slot.0), Some(idx)),
    };
    json!({ "kind": kind, "pos": pos, "slot": slot, "index": index, "incarnation": incarnation })
}

/// One row's JSON and its figures for the summary.
struct RowOut {
    json: Value,
    rebate: U256,
    orders: u32,
    svt: Option<SavedVsTaking>,
}

/// What rendering the rows reads: the state, the ended records, the cursor scope.
struct Render<'a> {
    state: &'a DeploymentState,
    ended: &'a BTreeMap<(PositionKey, u32), PoolOrder>,
    scope: &'a Scope,
}

impl Render<'_> {
    fn svt(
        &self,
        key: PositionKey,
        incarnation: u32,
        f: U256,
    ) -> Result<Option<SavedVsTaking>, ApiError> {
        let Some(order) = record(self.state, self.ended, key, incarnation) else {
            return Ok(None);
        };
        let version = self
            .state
            .book()
            .version((key.0, key.1))
            .ok_or_else(|| ApiError::internal("an order's version is not in the state"))?;
        saved_vs_taking(order, version, f).map_err(derived)
    }

    /// An unclaimed row: a live record with fills unpaid (API.md 6.4).
    fn unclaimed(&self, order: &Closed) -> Result<RowOut, ApiError> {
        let (key, r_order, incarnation, last, is_bid, tick, unclaimed, market, version) =
            match order {
                Closed::Pool(key, r) => (
                    OrderKey::Pool(*key),
                    RowOrder::Pool { pos: key.2 },
                    r.incarnation,
                    r.last_fill,
                    r.is_bid,
                    r.tick,
                    r.unclaimed,
                    key.0,
                    key.1,
                ),
                Closed::Batch(key, r) => (
                    OrderKey::Batch(*key, r.idx),
                    RowOrder::Batch {
                        slot: key.3,
                        idx: r.idx,
                    },
                    r.incarnation,
                    r.last_fill,
                    r.is_bid,
                    r.tick,
                    r.unclaimed,
                    key.0,
                    key.1,
                ),
            };
        let rebate = unclaimed_rebate(self.state, key).map_err(derived)?;
        let svt = match order {
            Closed::Pool(k, r) => self.svt(*k, r.incarnation, unclaimed)?,
            Closed::Batch(..) => None,
        };
        let json = json!({
            "kind": "unclaimed", "cursor": null,
            "block": last.map(|l| l.ordinal.block), "logIndex": last.map(|l| l.ordinal.log_index),
            "subIndex": last.map(|l| l.ordinal.sub_index), "time": last.map(|l| l.time),
            "tx": last.map(|l| format!("{:#x}", l.tx)),
            "marketId": market.0, "version": version.0, "order": order_json(r_order, Some(incarnation)),
            "side": if is_bid { "bid" } else { "ask" }, "tick": tick.0,
            "filled": unclaimed.to_string(), "orders": 1, "rebate": rebate.to_string(), "call": null,
            "savedVsTaking": svt.as_ref().map(svt_json),
        });
        Ok(RowOut {
            json,
            rebate,
            orders: 1,
            svt,
        })
    }

    /// A settled row (API.md 6.4): a claim, or a batch settle.
    fn settled(&self, row: &Settled) -> Result<RowOut, ApiError> {
        let cursor = self.scope.encode(&row.key());
        match row {
            Settled::Claim(e) => {
                let svt = match e.order {
                    RowOrder::Pool { pos } => {
                        self.svt((e.market_id, e.version, pos), e.incarnation, e.filled_paid)?
                    }
                    RowOrder::Batch { .. } => None,
                };
                let json = json!({
                    "kind": "claim", "cursor": cursor, "block": e.block_number, "logIndex": e.log_index,
                    "subIndex": e.sub_index, "time": e.block_time, "tx": format!("{:#x}", e.tx_hash),
                    "marketId": e.market_id.0, "version": e.version.0,
                    "order": order_json(e.order, Some(e.incarnation)),
                    "side": e.is_bid_before.map(|b| if b { "bid" } else { "ask" }),
                    "tick": e.tick_before.map(|t| t.0), "filled": e.filled_paid.to_string(), "orders": 1,
                    "rebate": e.maker_part.to_string(), "call": null, "savedVsTaking": svt.as_ref().map(svt_json),
                });
                Ok(RowOut {
                    json,
                    rebate: e.maker_part,
                    orders: 1,
                    svt,
                })
            }
            Settled::Batch(b) => {
                let rebate = b.maker_part.unwrap_or_default();
                let json = json!({
                    "kind": "batch_settle", "cursor": cursor, "block": b.block, "logIndex": b.log_index,
                    "subIndex": 0, "time": b.time, "tx": format!("{:#x}", b.tx),
                    "marketId": b.market_id.0, "version": b.version.0,
                    "order": { "kind": "batch", "pos": null, "slot": b.slot.0, "index": null, "incarnation": null },
                    "side": null, "tick": null, "filled": b.filled.to_string(), "orders": b.orders,
                    "rebate": b.maker_part.map(|p| p.to_string()),
                    "call": { "block": b.block, "logIndex": b.log_index }, "savedVsTaking": null,
                });
                Ok(RowOut {
                    json,
                    rebate,
                    orders: b.orders,
                    svt: None,
                })
            }
        }
    }
}

/// The owner's live records in the markets with fills unpaid, newest last fill first (API.md 6.4), at most 10,000;
/// whether that is all of them.
fn unclaimed_group(
    state: &DeploymentState,
    owner: Address,
    markets: &BTreeSet<MarketId>,
) -> (Vec<Closed>, bool) {
    let mut orders: Vec<Closed> = state
        .owned(owner)
        .filter(|key| markets.contains(&key.market()))
        .filter_map(|key| match *key {
            OrderKey::Pool(p) => state.book().position(p).map(|r| Closed::Pool(p, r.clone())),
            OrderKey::Batch(s, i) => state
                .book()
                .slot(s)
                .and_then(|slot| slot.orders.get(usize::from(i)))
                .and_then(Option::as_ref)
                .map(|r| Closed::Batch(s, r.clone())),
        })
        .filter(|order| match order {
            Closed::Pool(_, r) => !r.unclaimed.is_zero(),
            Closed::Batch(_, r) => !r.unclaimed.is_zero(),
        })
        .collect();
    let last = |order: &Closed| {
        let fill = match order {
            Closed::Pool(_, r) => r.last_fill,
            Closed::Batch(_, r) => r.last_fill,
        };
        fill.map(|f| (f.ordinal.block, f.ordinal.log_index, f.ordinal.sub_index))
    };
    orders.sort_by_key(|order| std::cmp::Reverse(last(order)));
    let complete = orders.len() <= UNCLAIMED_MAX;
    orders.truncate(UNCLAIMED_MAX);
    (orders, complete)
}

/// The owner's live book orders in the markets (`openOrders`): records with base open (ALGORITHMS.md 1.3).
fn open_orders(state: &DeploymentState, owner: Address, markets: &BTreeSet<MarketId>) -> usize {
    state
        .owned(owner)
        .filter(|key| markets.contains(&key.market()))
        .filter(|key| match **key {
            OrderKey::Pool(p) => state.book().position(p).is_some_and(|r| !r.open.is_zero()),
            OrderKey::Batch(s, i) => state
                .book()
                .slot(s)
                .and_then(|slot| slot.orders.get(usize::from(i)))
                .and_then(Option::as_ref)
                .is_some_and(|r| !r.open.is_zero()),
        })
        .count()
}

/// The scope's 24-hour numbers over `markets` (API.md 6.4 `apr`, `rebate24h`, `avgLiquidity24h`).
fn figures(
    state: &DeploymentState,
    owner: Address,
    markets: &BTreeSet<MarketId>,
    (fills, coverage): (&[FillRow], &Coverage),
) -> Result<(Value, olobook_core::derived::apr::Apr), ApiError> {
    let within = Within {
        owner,
        markets: markets.clone(),
    };
    let figures = apr(state, &within, fills, coverage).map_err(derived)?;
    let json = json!({
        "apr": figures.apr.as_ref().map(|a| a.floor_decimal(APR_PLACES)).transpose().map_err(arithmetic)?,
        "rebate24h": figures.rebate_24h.map(|r| r.to_string()),
        "avgLiquidity24h": figures.avg_liquidity_24h.floor_decimal(0).map_err(arithmetic)?,
    });
    Ok((json, figures))
}

/// What the page read from the database.
struct Read {
    fills: Vec<FillRow>,
    rows: Vec<Settled>,
    more: bool,
    ended: BTreeMap<(PositionKey, u32), PoolOrder>,
    /// The rebates paid to the owner's closed records in the scope; none for an imported deployment.
    closed_paid: Option<U256>,
}

/// The scope's `lifetime` (API.md 6.4; ALGORITHMS.md 6): `paid`, `Σ maker_part_total` over the owner's records in
/// the markets, the closed ones' `closed_paid` and the live ones' from the state, null when `closed_paid` is (an
/// imported deployment lacks the records that ended before its import); `unclaimed`, the unclaimed part summed over
/// its live records with fills unpaid, all of them (the `unclaimed` group's 10,000 rows do not bound it).
fn lifetime(
    state: &DeploymentState,
    (owner, markets): (Address, &BTreeSet<MarketId>),
    closed_paid: Option<U256>,
) -> Result<Value, ApiError> {
    let mut records = Vec::new();
    for key in state
        .owned(owner)
        .filter(|key| markets.contains(&key.market()))
    {
        let record = match *key {
            OrderKey::Pool(p) => state
                .book()
                .position(p)
                .map(|r| (r.maker_part_total, r.unclaimed)),
            OrderKey::Batch(s, i) => state
                .book()
                .slot(s)
                .and_then(|slot| slot.orders.get(usize::from(i)))
                .and_then(Option::as_ref)
                .map(|r| (r.maker_part_total, r.unclaimed)),
        };
        let Some((part_total, fills)) = record else {
            continue;
        };
        let owed = if fills.is_zero() {
            U256::ZERO
        } else {
            unclaimed_rebate(state, *key).map_err(derived)?
        };
        records.push((part_total, owed));
    }
    let (paid, unclaimed) = lifetime_sums(closed_paid, &records);
    Ok(json!({ "paid": paid.map(|p| p.to_string()), "unclaimed": unclaimed.to_string() }))
}

/// The lifetime sums over the live records' `(maker_part_total, unclaimed rebate)`, `paid` from the closed ones'
/// `closed_paid` (none for an imported deployment), each held at `2^256 − 1` past it (ALGORITHMS.md 6; EVENTS.md 1.5).
fn lifetime_sums(closed_paid: Option<U256>, records: &[(U256, U256)]) -> (Option<U256>, U256) {
    let paid = closed_paid.map(|closed| held_sum(records.iter().map(|r| r.0), closed));
    (paid, held_sum(records.iter().map(|r| r.1), U256::ZERO))
}

/// `from` plus every amount of `amounts`, held at `2^256 − 1` past it (EVENTS.md 1.5).
fn held_sum(amounts: impl Iterator<Item = U256>, from: U256) -> U256 {
    amounts.fold(from, held_add)
}

/// The scope's window numbers at the state (API.md 6.4): APR, 24-hour rebate and `L`, per market, cells, Saved vs
/// taking over the 24-hour fills, coverage, open orders and their value.
fn window(
    state: &DeploymentState,
    (owner, markets): (Address, &BTreeSet<MarketId>),
    read: &Read,
    coverage: &Coverage,
) -> Result<Value, ApiError> {
    let (mut body, all) = figures(state, owner, markets, (&read.fills, coverage))?;
    let per_market = markets
        .iter()
        .map(|m| {
            let one = BTreeSet::from([*m]);
            let (mut figures, _) = figures(state, owner, &one, (&read.fills, coverage))?;
            if let Some(object) = figures.as_object_mut() {
                object.insert("marketId".to_owned(), json!(m.0));
            }
            Ok(figures)
        })
        .collect::<Result<Vec<_>, ApiError>>()?;
    let within = Within {
        owner,
        markets: markets.clone(),
    };
    let cells = cells_15m(state, &within, &read.fills, coverage).map_err(derived)?;
    let with_records: Vec<(&FillRow, Option<&PoolOrder>)> = read
        .fills
        .iter()
        .map(|f| match f.order {
            RowOrder::Pool { pos } => {
                let key = (f.market_id, f.version, pos);
                (f, record(state, &read.ended, key, f.incarnation))
            }
            RowOrder::Batch { .. } => (f, None),
        })
        .collect();
    let svt24h = saved_vs_taking_24h(state, &within, with_records, coverage).map_err(derived)?;
    // a chain younger than a day starts its window at time 0, which every history covers from
    let covered = coverage.covers_from(state.book().cursor().time.saturating_sub(DAY_SECS));
    let cells = cells.map(|c| {
        c.iter()
            .map(|cell| {
                json!({ "rebate": cell.rebate.to_string(), "fills": cell.fills, "volume": cell.volume.to_string() })
            })
            .collect::<Vec<_>>()
    });
    if let Some(object) = body.as_object_mut() {
        object.insert("covered24h".to_owned(), json!(covered));
        let reason = if covered {
            Value::Null
        } else {
            json!("history_incomplete")
        };
        object.insert("uncoveredReason".to_owned(), reason);
        object.insert("markets".to_owned(), json!(per_market));
        object.insert("cells".to_owned(), json!(cells));
        object.insert(
            "savedVsTaking24h".to_owned(),
            json!(svt24h.as_ref().map(svt_json)),
        );
        object.insert(
            "openOrders".to_owned(),
            json!(open_orders(state, owner, markets)),
        );
        object.insert("openValue".to_owned(), json!(all.value_now.to_string()));
        object.insert(
            "lifetime".to_owned(),
            lifetime(state, (owner, markets), read.closed_paid)?,
        );
    }
    Ok(body)
}

/// The rows at the state (API.md 6.4): the unclaimed group on the first page, the settled page, and their summary.
fn rows(
    state: &DeploymentState,
    (owner, markets): (Address, &BTreeSet<MarketId>),
    read: &Read,
    (scope, first_page): (&Scope, bool),
) -> Result<(Value, usize), ApiError> {
    let render = Render {
        state,
        ended: &read.ended,
        scope,
    };
    let (unclaimed, complete) = if first_page {
        let (orders, complete) = unclaimed_group(state, owner, markets);
        let rows = orders
            .iter()
            .map(|o| render.unclaimed(o))
            .collect::<Result<Vec<_>, _>>()?;
        (Some(rows), Some(complete))
    } else {
        (None, None)
    };
    let mut settled = read
        .rows
        .iter()
        .map(|r| render.settled(r))
        .collect::<Result<Vec<_>, _>>()?;
    // API.md 7: the settled page is cut to what fits beside the unclaimed group
    let used = unclaimed
        .iter()
        .flatten()
        .map(|r| r.json.to_string().len())
        .fold(0_usize, usize::saturating_add);
    let mut settled_json: Vec<Value> = settled.iter().map(|r| r.json.clone()).collect();
    cut(&mut settled, &mut settled_json, used);
    let kept = settled.len();
    let summed: Vec<&RowOut> = unclaimed.iter().flatten().chain(settled.iter()).collect();
    let svt = SavedVsTaking::sum(summed.iter().filter_map(|r| r.svt.as_ref())).map_err(derived)?;
    // held at 2^256 − 1 past it, as the lifetime sums are (API.md 6.4)
    let rebate = held_sum(summed.iter().map(|r| r.rebate), U256::ZERO);
    let mut orders: u64 = 0;
    for row in &summed {
        // at most 10,000 + 1,000 rows of at most four sub-orders each
        orders = orders.saturating_add(u64::from(row.orders));
    }
    let body = json!({
        "summary": { "savedVsTaking": svt_json(&svt), "rebate": rebate.to_string(), "orders": orders },
        "unclaimed": unclaimed.map(|rows| rows.into_iter().map(|r| r.json).collect::<Vec<_>>()),
        "unclaimedComplete": complete,
        "rows": settled_json,
    });
    Ok((body, kept))
}

/// The answer's body at the state of its view (API.md 6.4).
fn answer(
    (served, meta, state): (&Served, &Meta, &DeploymentState),
    scope_of: (Address, &BTreeSet<MarketId>),
    read: &Read,
    page: (&Scope, bool),
) -> Result<(Value, usize), ApiError> {
    let coverage = Coverage {
        history_from_block: meta.history_from.block,
        history_from_time: meta.history_from.time,
        start_block: served.target.book_start,
    };
    let mut body = window(state, scope_of, read, &coverage)?;
    let (rows, kept) = rows(state, scope_of, read, page)?;
    if let (Some(object), Value::Object(more)) = (body.as_object_mut(), rows) {
        object.extend(more);
    }
    Ok((body, kept))
}

/// `GET /v1/{chain}/accounts/{owner}/rebates` (API.md 6.4).
pub async fn rebates(
    State(state): State<Arc<ApiState>>,
    Path((chain, owner)): Path<(String, String)>,
    Query(pairs): Query<Vec<(String, String)>>,
) -> Result<Response, ApiError> {
    let served = served(&state, &chain)?;
    let owner = owner_param(&owner)?;
    let params = Params::new(pairs, PARAMS)?;
    let request = request(&params, owner)?;
    let page = page_before(&params)?;
    let min_block = params.min_block()?;
    let asked = (&request, &page, min_block);
    at_one_view(|attempts| rebates_at((&state, &served), owner, asked, attempts)).await
}

/// One attempt at an owner's rebates (API.md 6.4), every value from its view: the state's from a copy taken before the
/// rows are read, so that a block published meanwhile starts nothing again (1.3).
async fn rebates_at(
    (api, served): (&ApiState, &Served),
    owner: Address,
    (request, page, min_block): (&Request, &PageOf, Option<u64>),
    attempts: Attempts,
) -> Result<Response, ApiError> {
    let view = || served.publisher.view();
    let (meta, mut tx) = consistent(
        &api.pool,
        served.target,
        view,
        Needs::Live,
        min_block,
        &attempts,
    )
    .await?;
    let state = at_view(&served.publisher, &meta, DeploymentState::clone)?;
    if (request.market).is_some_and(|m| state.book().market(m).is_none()) {
        return Err(ApiError::not_found("no such market"));
    }
    let markets = markets_of(&state, request.market, request.pair).unwrap_or_default();
    let scope = Scope {
        list: List::Rebates,
        direction: page.direction,
        filter: filter_of(&request.canonical),
        generation: generation(&meta),
    };
    let below = page
        .cursor
        .as_deref()
        .map(|c| {
            scope
                .decode(c, meta.history_from.block)
                .and_then(|k| key_of::<4>(&k))
        })
        .transpose()?;
    let of = (served.target.dep, &meta, &state);
    let read = read_page(&mut tx, of, (owner, &markets), (below, page)).await?;
    drop(tx);
    let (mut body, kept) = answer(
        (served, &meta, &state),
        (owner, &markets),
        &read,
        (&scope, below.is_none()),
    )?;
    let more = read.more || kept < read.rows.len();
    let last = read
        .rows
        .get(..kept)
        .and_then(<[Settled]>::last)
        .map(|r| scope.encode(&r.key()));
    if let Some(object) = body.as_object_mut() {
        object.insert(
            "meta".to_owned(),
            serde_json::to_value(&meta).unwrap_or_default(),
        );
        object.insert("next".to_owned(), next(page, last, more));
    }
    Ok(json_response(StatusCode::OK, &body))
}

/// The page's reads in the response's transaction: the scope's fills of the last 24 hours, the settled rows below the
/// cursor, and the pool records they name that ended before the view's `state`.
async fn read_page(
    tx: &mut sqlx::PgConnection,
    (dep, meta, state): (i16, &Meta, &DeploymentState),
    (owner, markets): (Address, &BTreeSet<MarketId>),
    (below, page): (Option<[u64; 4]>, &super::list::PageOf),
) -> Result<Read, ApiError> {
    let ids: Vec<i64> = markets.iter().map(|m| i64::from(m.0)).collect();
    let scope_ids = ids.clone();
    let floor = signed(meta.history_from.block);
    let source = Source {
        dep,
        owner,
        markets: Some(ids.clone()),
        floor,
        limit: 0,
    };
    // a chain younger than a day reads every fill
    let since = signed(meta.synced_time.saturating_sub(DAY_SECS));
    let fills: Vec<FillRow> = read_account::fills_since(tx, &source, since)
        .await
        .map_err(store)?
        .into_iter()
        .map(|(f, _)| f)
        .collect();
    let [block, log, sub, seq] = below.unwrap_or([
        u64::MAX >> 1,
        u64::from(u32::MAX >> 1),
        u64::from(u32::MAX >> 1),
        1,
    ]);
    let query = EventsQuery {
        dep,
        owner,
        kinds: Vec::new(),
        paid_kinds: vec![0, 1, 2],
        markets: Some(ids),
        at_most: (
            signed(block),
            small(log),
            small(sub),
            i16::try_from(seq).unwrap_or(i16::MAX),
        ),
        floor,
        // at most 1,000 by the parameter's range
        limit: signed(page.limit).saturating_add(SOURCE_SLACK),
    };
    let limit = usize::try_from(page.limit).unwrap_or(usize::MAX);
    let (rows, more) = settled_page(tx, &query, below, limit).await?;
    let claims: Vec<&OrderEventRow> = rows
        .iter()
        .filter_map(|r| match r {
            Settled::Claim(e) => Some(e.as_ref()),
            Settled::Batch(_) => None,
        })
        .collect();
    let keys = ended_keys(state, &fills, &claims);
    let ended = read_closed::pool_records_at(tx, dep, &keys)
        .await
        .map_err(store)?
        .into_iter()
        .filter_map(|c| match c {
            Closed::Pool(key, r) => Some(((key, r.incarnation), r)),
            Closed::Batch(..) => None,
        })
        .collect();
    // ALGORITHMS.md 6: none for an imported deployment, which holds no record that ended before its import; a dropped
    // month of history drops none
    let closed_paid = read_closed::closed_rebates_paid(tx, dep, owner, &scope_ids)
        .await
        .map_err(store)?;
    Ok(Read {
        fills,
        rows,
        more,
        ended,
        closed_paid,
    })
}

#[cfg(test)]
#[path = "rebates_tests.rs"]
mod tests;
