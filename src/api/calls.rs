//! `GET /v1/{chain}/anomalies` (API.md 2.3, list 1) and `GET /v1/{chain}/batch-updates` (5.3, list 4): newest first
//! by `(block, logIndex)`, read from `anomalies` and from `batch_updates` with each call's `order_events` rows, in the
//! response's transaction (1.3).

use alloy_primitives::Address;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::Response;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;

use super::cursor::{List, Scope, filter_of};
use super::error::ApiError;
use super::history::store;
use super::list::{
    Canonical, cut, generation, hex_address, key_of, limits, next, page_before, signed, small,
};
use super::meta::{Attempts, Meta, Needs, consistent};
use super::params::Params;
use super::server::json_response;
use super::state::ApiState;
use super::stream::served;
use crate::store::rows::read_lists::{self, BatchCall, CallFilter, SubOrder};

/// API.md 2.3: the anomalies' parameters.
pub const ANOMALIES_PARAMS: &[&str] = &["before", "limit"];
/// API.md 5.3: the batch calls' parameters.
pub const BATCH_UPDATES_PARAMS: &[&str] = &["owner", "market", "maker", "slot", "before", "limit"];

/// A newest-first page's bound below the cursor's `(block, logIndex)`, or above every row.
fn below(scope: &Scope, meta: &Meta, cursor: Option<&str>) -> Result<(i64, i32), ApiError> {
    Ok(match cursor {
        Some(c) => {
            let [block, log] = key_of::<2>(&scope.decode(c, meta.history_from.block)?)?;
            (signed(block), small(log))
        }
        None => (i64::MAX, i32::MAX),
    })
}

/// `GET /v1/{chain}/anomalies` (API.md 2.3): answered while not yet live too (1.5).
pub async fn anomalies(
    State(state): State<Arc<ApiState>>,
    Path(chain): Path<String>,
    Query(pairs): Query<Vec<(String, String)>>,
) -> Result<Response, ApiError> {
    let served = served(&state, &chain)?;
    let params = Params::new(pairs, ANOMALIES_PARAMS)?;
    let page = page_before(&params)?;
    let view = || served.publisher.view();
    let (meta, mut tx) = consistent(
        &state.pool,
        served.target,
        view,
        Needs::Any,
        params.min_block()?,
        &Attempts::default(),
    )
    .await?;
    let scope = Scope {
        list: List::Anomalies,
        direction: page.direction,
        filter: filter_of(&[]),
        generation: generation(&meta),
    };
    let bound = below(&scope, &meta, page.cursor.as_deref())?;
    let (limit, fetch) = limits(&page);
    let floor = signed(meta.history_from.block);
    let mut rows = read_lists::anomalies(&mut tx, served.target.dep, bound, floor, fetch)
        .await
        .map_err(store)?;
    drop(tx);
    let more = rows.len() > limit;
    rows.truncate(limit);
    let encode = |a: &read_lists::Anomaly| scope.encode(&[a.block, u64::from(a.log_index)]);
    let mut anomalies: Vec<Value> = rows
        .iter()
        .map(|a| {
            json!({
                "cursor": encode(a), "block": a.block, "logIndex": a.log_index, "time": a.time,
                "tx": format!("{:#x}", a.tx), "emitter": hex_address(a.emitter), "kind": a.kind,
                "detail": a.detail,
            })
        })
        .collect();
    let more = cut(&mut rows, &mut anomalies, 0) || more;
    let last = rows.last().map(encode);
    let body = json!({ "meta": meta, "anomalies": anomalies, "next": next(&page, last, more) });
    Ok(json_response(StatusCode::OK, &body))
}

/// SCHEMA.md 1.3 `batch_updates.kind`.
fn call_kind(kind: i16) -> &'static str {
    match kind {
        0 => "post",
        1 => "replace",
        2 => "modify",
        3 => "cancel",
        _ => "claim",
    }
}

/// A BatchCall (API.md 5.3).
fn call_json(call: &BatchCall, cursor: String, subs: &[&SubOrder]) -> Value {
    let subs: Vec<Value> = subs
        .iter()
        .map(|s| {
            json!({
                "index": s.index, "incarnation": s.incarnation, "seq": s.seq, "fee": s.fee.to_string(),
                "makerPart": s.maker_part.to_string(), "filledPaid": s.filled_paid.to_string(),
                "proceeds": s.proceeds.to_string(), "refund": s.refund.to_string(), "escrow": s.escrow.to_string(),
                "giveBack": s.give_back.to_string(),
            })
        })
        .collect();
    json!({
        "cursor": cursor, "block": call.block, "logIndex": call.log_index, "time": call.time,
        "tx": format!("{:#x}", call.tx), "marketId": call.market_id, "version": call.version,
        "maker": hex_address(call.maker), "owner": hex_address(call.owner), "slot": call.slot,
        "kind": call_kind(call.kind), "acted": call.acted,
        "wordBefore": format!("{:#x}", call.word_before), "setBefore": format!("{:#x}", call.set_before),
        "wordAfter": format!("{:#x}", call.word_after), "setAfter": format!("{:#x}", call.set_after),
        "fee": call.fee.to_string(), "makerPart": call.maker_part.to_string(), "subOrders": subs,
    })
}

/// The request's filter (API.md 5.3): at most one of `owner`, `market` alone, or `market` with `maker` and `slot`.
fn call_filter(params: &Params) -> Result<(CallFilter, Canonical), ApiError> {
    let owner = params.address("owner")?;
    let market = params.number("market", 0, u64::from(u32::MAX))?;
    let maker: Option<Address> = params.address("maker")?;
    let slot = params.number("slot", 0, u64::from(u16::MAX))?;
    // below their types' bounds by the ranges above
    let market32 = market.map(|m| u32::try_from(m).unwrap_or(u32::MAX));
    let slot16 = slot.map(|s| u16::try_from(s).unwrap_or(u16::MAX));
    let filter = match (owner, market32, maker, slot16) {
        (None, None, None, None) => CallFilter::All,
        (Some(o), None, None, None) => CallFilter::Owner(o),
        (None, Some(m), None, None) => CallFilter::Market(m),
        (None, Some(m), Some(k), Some(s)) => CallFilter::Slot(m, k, s),
        (Some(_), Some(_), _, _) => {
            return Err(ApiError::bad_request(
                "market",
                "at most one of owner and market",
            ));
        }
        (_, None, _, _) => {
            return Err(ApiError::bad_request(
                "market",
                "maker and slot need market",
            ));
        }
        (_, Some(_), _, _) => {
            return Err(ApiError::bad_request("slot", "maker and slot go together"));
        }
    };
    let canonical = vec![
        ("owner", owner.map(hex_address).unwrap_or_default()),
        ("market", market.map(|m| m.to_string()).unwrap_or_default()),
        ("maker", maker.map(hex_address).unwrap_or_default()),
        ("slot", slot.map(|s| s.to_string()).unwrap_or_default()),
    ];
    Ok((filter, canonical))
}

/// `GET /v1/{chain}/batch-updates` (API.md 5.3).
pub async fn batch_updates(
    State(state): State<Arc<ApiState>>,
    Path(chain): Path<String>,
    Query(pairs): Query<Vec<(String, String)>>,
) -> Result<Response, ApiError> {
    let served = served(&state, &chain)?;
    let params = Params::new(pairs, BATCH_UPDATES_PARAMS)?;
    let (filter, canonical) = call_filter(&params)?;
    let page = page_before(&params)?;
    let view = || served.publisher.view();
    let (meta, mut tx) = consistent(
        &state.pool,
        served.target,
        view,
        Needs::Live,
        params.min_block()?,
        &Attempts::default(),
    )
    .await?;
    let scope = Scope {
        list: List::BatchUpdates,
        direction: page.direction,
        filter: filter_of(&canonical),
        generation: generation(&meta),
    };
    let bound = below(&scope, &meta, page.cursor.as_deref())?;
    let (limit, fetch) = limits(&page);
    let dep = served.target.dep;
    let floor = signed(meta.history_from.block);
    let mut calls = read_lists::batch_calls(&mut tx, (dep, filter), bound, floor, fetch)
        .await
        .map_err(store)?;
    let more = calls.len() > limit;
    calls.truncate(limit);
    let positions: Vec<(u64, u32)> = calls.iter().map(|c| (c.block, c.log_index)).collect();
    let subs = read_lists::sub_orders(&mut tx, dep, &positions)
        .await
        .map_err(store)?;
    drop(tx);
    let mut by_call: BTreeMap<(u64, u32), Vec<&SubOrder>> = BTreeMap::new();
    for sub in &subs {
        by_call
            .entry((sub.block, sub.log_index))
            .or_default()
            .push(sub);
    }
    let encode = |c: &BatchCall| scope.encode(&[c.block, u64::from(c.log_index)]);
    let mut rows: Vec<Value> = calls
        .iter()
        .map(|c| {
            let mine = by_call
                .get(&(c.block, c.log_index))
                .map_or(&[][..], Vec::as_slice);
            call_json(c, encode(c), mine)
        })
        .collect();
    let more = cut(&mut calls, &mut rows, 0) || more;
    let last = calls.last().map(encode);
    let body = json!({ "meta": meta, "calls": rows, "next": next(&page, last, more) });
    Ok(json_response(StatusCode::OK, &body))
}
