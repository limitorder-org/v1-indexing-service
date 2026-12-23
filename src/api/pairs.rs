//! `GET /v1/{chain}/accounts/{owner}/pairs` (API.md 6.7; ALGORITHMS.md 11.4, 11.5): the live Flip to Make pairs of the
//! owner's strategies and their legs (EVENTS.md 5.6, "Pairs and legs", by olobook-core's `pair_leg`) from the served
//! state at the response's view, each leg an Order (3.1) with its stored amount; the legs' modify rows, the pairs'
//! round trips of the last 24 hours and their hosting and last update (`flip_pair_events`) from the database in the
//! response's transaction.

use alloy_primitives::{Address, U256};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::Response;
use olobook_core::derived::balances::pair_leg;
use olobook_core::derived::coverage::Coverage;
use olobook_core::protocol::ids::MarketId;
use olobook_core::state::DeploymentState;
use olobook_core::state::types::{FlipPair, PoolOrder};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;

use super::accounts::owner_param;
use super::error::ApiError;
use super::list::hex_address;
use super::meta::{Attempts, Meta, Needs, at_one_view, at_view, consistent};
use super::order_pairs::{Pairs, Record};
use super::orders::order_json;
use super::params::Params;
use super::server::json_response;
use super::state::{ApiState, Served};
use super::stream::served;
use crate::store::rows::read_closed::Closed;
use crate::store::rows::read_pairs::{self, Hosted, RecordKey};

/// API.md 6.7: the parameters.
pub const PARAMS: &[&str] = &["market"];

/// ALGORITHMS.md 1.2: the last 24 hours, `(now − 86,400, now]`.
const DAY_SECS: u64 = 86_400;

fn store(error: crate::store::StoreError) -> ApiError {
    ApiError::internal(error.to_string())
}

/// One live pair of the owner's and its legs as the state holds them, bid first.
struct Live {
    clone: Address,
    pair: FlipPair,
    legs: [Option<PoolOrder>; 2],
}

/// The owner's live pairs (EVENTS.md 5.6), in `market` when given, by clone, then pair id.
fn live_pairs(state: &DeploymentState, owner: Address, market: Option<MarketId>) -> Vec<Live> {
    let book = state.book();
    let mut out: Vec<Live> = book
        .flip_pairs()
        .filter_map(|(_, pair)| {
            let strategy = book.strategy(pair.strategy)?;
            let wanted = strategy.owner == owner && market.is_none_or(|m| m == pair.market_id);
            wanted.then(|| Live {
                clone: strategy.broker,
                pair: *pair,
                legs: [true, false]
                    .map(|is_bid| pair_leg(state, pair, strategy.broker, is_bid).cloned()),
            })
        })
        .collect();
    out.sort_by_key(|live| (live.clone, live.pair.pair_id));
    out
}

/// The legs' records, each named by its position and incarnation.
fn legs(pairs: &[Live]) -> impl Iterator<Item = Record> {
    pairs.iter().flat_map(|live| {
        let pos = [live.pair.bid_pos, live.pair.ask_pos];
        live.legs.iter().zip(pos).filter_map(|(leg, pos)| {
            let key = (live.pair.market_id, live.pair.version, pos);
            leg.as_ref().map(|r| Record::at(key, r))
        })
    })
}

/// The legs whose stored amount a modify row holds (ALGORITHMS.md 11.5: `modifications` above 0), by key.
fn modified(pairs: &[Live]) -> Result<Vec<RecordKey>, ApiError> {
    let mut keys = Vec::new();
    for live in pairs {
        let pos = [live.pair.bid_pos, live.pair.ask_pos];
        for (leg, pos) in live.legs.iter().zip(pos) {
            if let Some(r) = leg.as_ref().filter(|r| r.modifications > 0) {
                let incarnation = i32::try_from(r.incarnation)
                    .map_err(|_| ApiError::internal("an incarnation above i32"))?;
                keys.push((
                    i64::from(live.pair.market_id.0),
                    i32::from(live.pair.version.0),
                    i64::from(pos.0),
                    incarnation,
                ));
            }
        }
    }
    Ok(keys)
}

/// A leg as an Order (API.md 3.1) with its stored amount (ALGORITHMS.md 11.5).
fn leg_json(
    state: &DeploymentState,
    (live, pos, leg): (&Live, olobook_core::protocol::ids::Pos, &PoolOrder),
    (stored, orders): (&BTreeMap<RecordKey, U256>, &Pairs),
) -> Result<Value, ApiError> {
    let key = (live.pair.market_id, live.pair.version, pos);
    let mut order = order_json(state, &Closed::Pool(key, leg.clone()), None, orders)?;
    let stored = if leg.modifications == 0 {
        Some(leg.placed_amount)
    } else {
        i32::try_from(leg.incarnation).ok().and_then(|incarnation| {
            let at = (
                i64::from(key.0.0),
                i32::from(key.1.0),
                i64::from(pos.0),
                incarnation,
            );
            stored.get(&at).copied()
        })
    };
    if let Some(object) = order.as_object_mut() {
        object.insert(
            "storedAmount".to_owned(),
            json!(stored.map(|s| s.to_string())),
        );
    }
    Ok(order)
}

/// One Pair (API.md 6.7); `trips` its round trips of the last 24 hours, none unless covered; `hosting` its hosting and
/// the time of its last update (ALGORITHMS.md 11.5), each none when its row is not held.
fn pair_json(
    state: &DeploymentState,
    live: &Live,
    read: (&BTreeMap<RecordKey, U256>, &Pairs),
    trips: Option<u64>,
    hosting: &(Option<Hosted>, Option<u64>),
) -> Result<Value, ApiError> {
    let p = &live.pair;
    let mut legs = Vec::new();
    for (leg, pos) in live.legs.iter().zip([p.bid_pos, p.ask_pos]) {
        legs.push(match leg {
            Some(r) => leg_json(state, (live, pos, r), read)?,
            None => Value::Null,
        });
    }
    let [bid, ask] = <[Value; 2]>::try_from(legs).map_err(|_| ApiError::internal("two legs"))?;
    Ok(json!({
        "strategy": hex_address(p.strategy),
        "clone": hex_address(live.clone),
        "pairId": p.pair_id,
        "marketId": p.market_id.0,
        "version": p.version.0,
        "bidPos": p.bid_pos.0,
        "askPos": p.ask_pos.0,
        "bidTick": p.bid_tick.0,
        "askTick": p.ask_tick.0,
        "bid": bid,
        "ask": ask,
        "flips": { "bid": p.bid_flips, "ask": p.ask_flips },
        "roundTrips": p.bid_flips.min(p.ask_flips),
        "roundTrips24h": trips,
        "hosted": hosting.0.as_ref().map(|h| json!({
            "block": h.block, "time": h.time, "tx": format!("{:#x}", h.tx),
            "bidAmount": h.bid_amount.to_string(), "askAmount": h.ask_amount.to_string(),
        })),
        "updatedTime": hosting.1,
    }))
}

/// `GET /v1/{chain}/accounts/{owner}/pairs` (API.md 6.7).
pub async fn pairs(
    State(state): State<Arc<ApiState>>,
    Path((chain, owner)): Path<(String, String)>,
    Query(query): Query<Vec<(String, String)>>,
) -> Result<Response, ApiError> {
    let served = served(&state, &chain)?;
    let owner = owner_param(&owner)?;
    let params = Params::new(query, PARAMS)?;
    let market = params
        .number("market", 0, u64::from(u32::MAX))?
        // below u32::MAX by the range above
        .map(|m| MarketId(u32::try_from(m).unwrap_or(u32::MAX)));
    let min_block = params.min_block()?;
    at_one_view(|attempts| pairs_at((&state, &served), owner, (market, min_block), attempts)).await
}

/// One attempt at an owner's pairs (API.md 6.7), every value from its view (1.3).
async fn pairs_at(
    (state, served): (&ApiState, &Served),
    owner: Address,
    (market, min_block): (Option<MarketId>, Option<u64>),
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
    let (live, now) = at_view(&served.publisher, &meta, |s| {
        (live_pairs(s, owner, market), s.book().cursor().time)
    })?;
    let keys = modified(&live)?;
    let stored = read_pairs::last_modified(&mut tx, served.target.dep, &keys)
        .await
        .map_err(store)?;
    let stored: BTreeMap<RecordKey, U256> = keys
        .into_iter()
        .zip(stored)
        .filter_map(|(key, amount)| Some((key, amount?)))
        .collect();
    // a chain younger than a day starts its window at time 0, which every history covers from
    let since = now.saturating_sub(DAY_SECS);
    let covered = coverage(served, &meta).covers_from(since);
    let mut strategies: Vec<Address> = live.iter().map(|l| l.pair.strategy).collect();
    strategies.dedup();
    let trips = if covered && !strategies.is_empty() {
        read_pairs::round_trips_since(&mut tx, served.target.dep, &strategies, since)
            .await
            .map_err(store)?
    } else {
        BTreeMap::new()
    };
    let of: Vec<(Address, u32)> = live
        .iter()
        .map(|l| (l.pair.strategy, l.pair.pair_id))
        .collect();
    let hostings = read_pairs::hostings(&mut tx, served.target.dep, &of)
        .await
        .map_err(store)?;
    let orders = Pairs::read(
        &mut tx,
        (&served.publisher, &meta, served.target.dep),
        legs(&live),
    )
    .await?;
    drop(tx);
    let pairs = at_view(&served.publisher, &meta, |s| {
        live.iter()
            .zip(&hostings)
            .map(|(l, hosting)| {
                let of = (l.pair.strategy, l.pair.pair_id);
                let count = covered.then(|| trips.get(&of).copied().unwrap_or_default());
                pair_json(s, l, (&stored, &orders), count, hosting)
            })
            .collect::<Result<Vec<_>, _>>()
    })??;
    let body = json!({ "meta": meta, "pairs": pairs });
    Ok(json_response(StatusCode::OK, &body))
}

/// The deployment's history coverage (ALGORITHMS.md 1.5).
fn coverage(served: &Served, meta: &Meta) -> Coverage {
    Coverage {
        history_from_block: meta.history_from.block,
        history_from_time: meta.history_from.time,
        start_block: served.chain.book.start_block,
    }
}
