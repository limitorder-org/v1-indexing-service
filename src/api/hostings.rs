//! `GET /v1/{chain}/hostings/{clone}` (API.md 6.6; ALGORITHMS.md 11): a registered Broker clone with its
//! FlipStrategies, one or more. Their policies, its home market, totals and unknown transfers come from the served
//! state at the response's view; its `mid` (2), `value` (11.1), `pnl` (11.3) and its flips and round trips, each
//! strategy's and their sums (11.4), from the olobook-core derived layer at that state; whether its money ever failed
//! to add up and its transfers (list 9, from `meta.historyFrom` on) from the database in the response's transaction.

use alloy_primitives::Address;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::Response;
use olobook_core::derived::hosting::{
    flip_counts, hosting_flip_counts, hosting_pnl, hosting_value,
};
use olobook_core::derived::prices::market_prices;
use olobook_core::state::DeploymentState;
use olobook_core::state::types::FlipStrategy;
use serde_json::{Value, json};
use std::sync::Arc;

use super::accounts::strategy_json;
use super::cursor::{List, Scope, filter_of};
use super::error::ApiError;
use super::list::{
    PageOf, cut, generation, hex_address, key_of, limits, next, page_before, signed, small,
};
use super::meta::{Attempts, Meta, Needs, at_one_view, at_view, consistent};
use super::params::Params;
use super::server::json_response;
use super::state::{ApiState, Served};
use super::stream::served;
use crate::store::rows::read_hosting::{self, Transfer};

/// API.md 6.6: the parameters.
pub const PARAMS: &[&str] = &["before", "limit"];

/// API.md 6.6: `mid` is a rational of 36 places.
const MID_PLACES: u8 = 36;

fn derived(error: olobook_core::derived::error::DerivedError) -> ApiError {
    ApiError::internal(error.to_string())
}

fn store(error: crate::store::StoreError) -> ApiError {
    ApiError::internal(error.to_string())
}

/// A strategy of the Hosting: as its clone lists it, with its own flips and round trips (API.md 6.6).
fn hosted_strategy_json(
    state: &DeploymentState,
    strategy: &FlipStrategy,
) -> Result<Value, ApiError> {
    let (flips, round_trips) = flip_counts(state, strategy.strategy)
        .map_err(derived)?
        .ok_or_else(|| ApiError::internal("a Hosting's strategy is not registered"))?;
    let mut out = strategy_json(strategy);
    if let Some(object) = out.as_object_mut() {
        object.insert("flips".to_owned(), json!(flips));
        object.insert("roundTrips".to_owned(), json!(round_trips));
    }
    Ok(out)
}

/// The Hosting's numbers from the state (API.md 6.6), `mismatched` read from the database; none for a clone that is
/// not a registered broker with a strategy.
fn hosting_json(
    state: &DeploymentState,
    clone: Address,
    mismatched: bool,
) -> Result<Option<Value>, ApiError> {
    let book = state.book();
    let Some(broker) = book.broker(clone) else {
        return Ok(None);
    };
    let strategies = (state.strategies_of(clone))
        .map(|strategy| hosted_strategy_json(state, strategy))
        .collect::<Result<Vec<Value>, _>>()?;
    if strategies.is_empty() {
        return Ok(None);
    }
    let mid = broker
        .home_market_id
        .map(|home| market_prices(state, home))
        .transpose()
        .map_err(derived)?
        .and_then(|prices| prices.mid)
        .map(|mid| mid.floor_decimal(MID_PLACES))
        .transpose()
        .map_err(|e| ApiError::internal(e.to_string()))?;
    let value = hosting_value(state, clone).map_err(derived)?;
    let pnl = hosting_pnl(state, clone, value, mismatched).map_err(derived)?;
    let totals = |withdrawn: bool| -> Vec<Value> {
        book.hosting()
            .filter(|((who, _), _)| *who == clone)
            .map(|((_, token), total)| {
                let (amount, valued) = if withdrawn {
                    (total.withdrawn, total.withdrawn_value)
                } else {
                    (total.deposited, total.deposited_value)
                };
                json!({
                    "tokenId": token.0,
                    "amount": amount.to_string(),
                    "valueQuote": valued.map(|v| v.to_string()),
                })
            })
            .collect()
    };
    let (flips, round_trips) = hosting_flip_counts(state, clone).map_err(derived)?;
    Ok(Some(json!({
        "clone": hex_address(clone),
        "owner": hex_address(broker.owner),
        "strategies": strategies,
        "homeMarketId": broker.home_market_id.map(|m| m.0),
        "mid": mid,
        "value": value.map(|v| v.to_string()),
        "pnl": pnl.map(|p| p.to_string()),
        "deposited": totals(false),
        "withdrawn": totals(true),
        "unknownTransfers": broker.unknown_transfers,
        "flips": flips,
        "roundTrips": round_trips,
    })))
}

/// A transfer row (API.md 6.6 `transfers`).
fn transfer_json(transfer: &Transfer, cursor: String) -> Value {
    json!({
        "cursor": cursor,
        "block": transfer.block,
        "logIndex": transfer.log_index,
        "time": transfer.time,
        "tx": format!("{:#x}", transfer.tx),
        "tokenId": transfer.token_id,
        // SCHEMA.md 1.3 `broker_transfers.direction`
        "direction": if transfer.direction == 0 { "deposit" } else { "withdrawal" },
        "amount": transfer.amount.to_string(),
        "attributed": transfer.attributed,
        "valueQuote": transfer.value_quote.map(|v| v.to_string()),
    })
}

/// `404` before any read when the clone is no Hosting: no registered broker with a registered strategy (API.md 6.6).
fn hosting_exists(served: &Served, meta: &Meta, clone: Address) -> Result<(), ApiError> {
    at_view(&served.publisher, meta, |s| {
        s.strategies_of(clone).next().is_some()
    })?
    .then_some(())
    .ok_or_else(|| ApiError::not_found("no Hosting of this clone"))
}

/// `GET /v1/{chain}/hostings/{clone}` (API.md 6.6).
pub async fn hosting(
    State(state): State<Arc<ApiState>>,
    Path((chain, clone)): Path<(String, String)>,
    Query(pairs): Query<Vec<(String, String)>>,
) -> Result<Response, ApiError> {
    let served = served(&state, &chain)?;
    let clone: Address = clone
        .parse()
        .map_err(|_| ApiError::bad_request("clone", "clone must be an address"))?;
    let params = Params::new(pairs, PARAMS)?;
    let page = page_before(&params)?;
    let min_block = params.min_block()?;
    at_one_view(|attempts| hosting_at((&state, &served), clone, (&page, min_block), attempts)).await
}

/// One attempt at a clone's Hosting (API.md 6.6), every value from its view (1.3).
async fn hosting_at(
    (state, served): (&ApiState, &Served),
    clone: Address,
    (page, min_block): (&PageOf, Option<u64>),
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
    hosting_exists(served, &meta, clone)?;
    let scope = Scope {
        list: List::Transfers,
        direction: page.direction,
        filter: filter_of(&[("clone", hex_address(clone))]),
        generation: generation(&meta),
    };
    let below = match page.cursor.as_deref() {
        Some(c) => {
            let [block, log] = key_of::<2>(&scope.decode(c, meta.history_from.block)?)?;
            (signed(block), small(log))
        }
        None => (i64::MAX, i32::MAX),
    };
    let dep = served.target.dep;
    let (limit, fetch) = limits(page);
    let floor = signed(meta.history_from.block);
    let mut transfers = read_hosting::transfers(&mut tx, (dep, clone), below, floor, fetch)
        .await
        .map_err(store)?;
    let mismatched = read_hosting::mismatched(&mut tx, dep, clone)
        .await
        .map_err(store)?;
    drop(tx);
    let more = transfers.len() > limit;
    transfers.truncate(limit);
    let encode = |t: &Transfer| scope.encode(&[t.block, u64::from(t.log_index)]);
    let mut rows: Vec<Value> = transfers
        .iter()
        .map(|t| transfer_json(t, encode(t)))
        .collect();
    let more = cut(&mut transfers, &mut rows, 0) || more;
    let mut hosting = at_view(&served.publisher, &meta, |s| {
        hosting_json(s, clone, mismatched)
    })??
    .ok_or_else(|| ApiError::not_found("no Hosting of this clone"))?;
    if let Some(object) = hosting.as_object_mut() {
        object.insert("transfers".to_owned(), Value::Array(rows));
    }
    let last = transfers.last().map(encode);
    let body = json!({ "meta": meta, "hosting": hosting, "next": next(page, last, more) });
    Ok(json_response(StatusCode::OK, &body))
}
