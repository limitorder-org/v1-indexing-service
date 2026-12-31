//! `brokers`, `broker_delegates`, `hosting_totals` and `flip_strategies` (SCHEMA.md 3.9). A delegate's market
//! permissions and inflow caps are `jsonb` maps of the current generation: `{"<marketId>": bool}` and
//! `{"0x<token>": {"remaining": "<decimal>", "set": bool}}`.

use alloy_primitives::Address;
use olobook_core::protocol::ids::TokenId;
use olobook_core::state::tables::rows::{DelegateRow, HostingRow};
use olobook_core::state::types::{Broker, FlipStrategy};
use serde_json::{Map, Value, json};
use sqlx::PgConnection;

use crate::store::StoreError;
use crate::store::columns::{address, amount, big, int};

/// Upserts `brokers` rows.
pub async fn upsert_brokers(
    conn: &mut PgConnection,
    dep: i16,
    rows: &[Broker],
) -> Result<(), StoreError> {
    if rows.is_empty() {
        return Ok(());
    }
    let clone: Vec<Vec<u8>> = rows.iter().map(|r| address(r.clone)).collect();
    let owner: Vec<Vec<u8>> = rows.iter().map(|r| address(r.owner)).collect();
    let paused: Vec<bool> = rows.iter().map(|r| r.paused).collect();
    let home: Vec<Option<i64>> = rows
        .iter()
        .map(|r| r.home_market_id.map(|m| i64::from(m.0)))
        .collect();
    let tick = (rows.iter())
        .map(|r| r.home_tick.map(|t| int(t.0, "home_tick")).transpose())
        .collect::<Result<Vec<_>, _>>()?;
    let unknown = rows
        .iter()
        .map(|r| int(r.unknown_transfers, "unknown_transfers"))
        .collect::<Result<Vec<_>, _>>()?;
    let block = rows
        .iter()
        .map(|r| big(r.created_block, "created_block"))
        .collect::<Result<Vec<_>, _>>()?;
    let time = rows
        .iter()
        .map(|r| big(r.created_time, "created_time"))
        .collect::<Result<Vec<_>, _>>()?;
    let factory: Vec<Vec<u8>> = rows.iter().map(|r| address(r.factory)).collect();
    sqlx::query!(
        "INSERT INTO brokers (dep, clone, owner, paused, home_market_id, home_tick, unknown_transfers, created_block,
                              created_time, factory)
         SELECT $1, u.c, u.o, u.p, u.h, u.t, u.u, u.b, to_timestamp(u.ti), u.f
           FROM UNNEST($2::bytea[], $3::bytea[], $4::boolean[], $5::bigint[], $6::integer[], $7::integer[],
                       $8::bigint[], $9::bigint[], $10::bytea[]) AS u(c, o, p, h, t, u, b, ti, f)
         ON CONFLICT (dep, clone) DO UPDATE SET
           (owner, paused, home_market_id, home_tick, unknown_transfers, created_block, created_time, factory) =
           (EXCLUDED.owner, EXCLUDED.paused, EXCLUDED.home_market_id, EXCLUDED.home_tick, EXCLUDED.unknown_transfers,
            EXCLUDED.created_block, EXCLUDED.created_time, EXCLUDED.factory)",
        dep, &clone, &owner, &paused, &home as &[Option<i64>], &tick as &[Option<i32>], &unknown, &block, &time,
        &factory,
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Deletes `brokers` rows (only a rollback of a clone's creation removes one: STATE.md 6.3).
pub async fn delete_brokers(
    conn: &mut PgConnection,
    dep: i16,
    keys: &[Address],
) -> Result<(), StoreError> {
    if keys.is_empty() {
        return Ok(());
    }
    let clone: Vec<Vec<u8>> = keys.iter().map(|k| address(*k)).collect();
    sqlx::query!(
        "DELETE FROM brokers WHERE dep = $1 AND clone = ANY($2::bytea[])",
        dep,
        &clone
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// A delegate's `market_permissions` as `jsonb`.
fn permissions(row: &DelegateRow) -> Value {
    let map: Map<String, Value> = (row.market_permissions.iter())
        .map(|(market, allowed)| (market.0.to_string(), Value::Bool(*allowed)))
        .collect();
    Value::Object(map)
}

/// A delegate's `inflow` as `jsonb`.
fn inflow(row: &DelegateRow) -> Value {
    let map: Map<String, Value> = (row.inflow.iter())
        .map(|(token, cap)| {
            (
                format!("{token:#x}"),
                json!({ "remaining": amount(cap.remaining), "set": cap.set }),
            )
        })
        .collect();
    Value::Object(map)
}

/// Upserts `broker_delegates` rows.
pub async fn upsert_delegates(
    conn: &mut PgConnection,
    dep: i16,
    rows: &[DelegateRow],
) -> Result<(), StoreError> {
    if rows.is_empty() {
        return Ok(());
    }
    let clone: Vec<Vec<u8>> = rows.iter().map(|r| address(r.clone)).collect();
    let who: Vec<Vec<u8>> = rows.iter().map(|r| address(r.who)).collect();
    let generation: Vec<String> = rows.iter().map(|r| r.generation.to_string()).collect();
    let expiry: Vec<String> = rows.iter().map(|r| r.expiry.to_string()).collect();
    let actions: Vec<i32> = rows.iter().map(|r| i32::from(r.actions)).collect();
    let all: Vec<bool> = rows.iter().map(|r| r.all_markets).collect();
    let retired: Vec<bool> = rows.iter().map(|r| r.retired).collect();
    let markets: Vec<Value> = rows.iter().map(permissions).collect();
    let caps: Vec<Value> = rows.iter().map(inflow).collect();
    sqlx::query!(
        "INSERT INTO broker_delegates (dep, clone, who, generation, expiry, actions, all_markets, retired,
                                       market_permissions, inflow)
         SELECT $1, u.c, u.w, u.g::numeric, u.e::numeric, u.a, u.al, u.r, u.mp, u.inf
           FROM UNNEST($2::bytea[], $3::bytea[], $4::text[], $5::text[], $6::integer[], $7::boolean[], $8::boolean[],
                       $9::jsonb[], $10::jsonb[]) AS u(c, w, g, e, a, al, r, mp, inf)
         ON CONFLICT (dep, clone, who) DO UPDATE SET
           (generation, expiry, actions, all_markets, retired, market_permissions, inflow) =
           (EXCLUDED.generation, EXCLUDED.expiry, EXCLUDED.actions, EXCLUDED.all_markets, EXCLUDED.retired,
            EXCLUDED.market_permissions, EXCLUDED.inflow)",
        dep, &clone, &who, &generation, &expiry, &actions, &all, &retired, &markets, &caps,
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Deletes `broker_delegates` rows.
pub async fn delete_delegates(
    conn: &mut PgConnection,
    dep: i16,
    keys: &[(Address, Address)],
) -> Result<(), StoreError> {
    if keys.is_empty() {
        return Ok(());
    }
    let clone: Vec<Vec<u8>> = keys.iter().map(|k| address(k.0)).collect();
    let who: Vec<Vec<u8>> = keys.iter().map(|k| address(k.1)).collect();
    sqlx::query!(
        "DELETE FROM broker_delegates d USING UNNEST($2::bytea[], $3::bytea[]) AS u(c, w)
          WHERE d.dep = $1 AND d.clone = u.c AND d.who = u.w",
        dep,
        &clone,
        &who,
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Upserts `hosting_totals` rows.
pub async fn upsert_hosting(
    conn: &mut PgConnection,
    dep: i16,
    rows: &[HostingRow],
) -> Result<(), StoreError> {
    if rows.is_empty() {
        return Ok(());
    }
    let clone: Vec<Vec<u8>> = rows.iter().map(|r| address(r.clone)).collect();
    let token: Vec<i64> = rows.iter().map(|r| i64::from(r.token_id.0)).collect();
    let deposited: Vec<String> = rows.iter().map(|r| amount(r.deposited)).collect();
    let withdrawn: Vec<String> = rows.iter().map(|r| amount(r.withdrawn)).collect();
    let deposited_value: Vec<Option<String>> =
        rows.iter().map(|r| r.deposited_value.map(amount)).collect();
    let withdrawn_value: Vec<Option<String>> =
        rows.iter().map(|r| r.withdrawn_value.map(amount)).collect();
    sqlx::query!(
        "INSERT INTO hosting_totals (dep, clone, token_id, deposited, withdrawn, deposited_value, withdrawn_value)
         SELECT $1, u.c, u.t, u.d::numeric, u.w::numeric, u.dv::numeric, u.wv::numeric
           FROM UNNEST($2::bytea[], $3::bigint[], $4::text[], $5::text[], $6::text[], $7::text[]) AS u(c, t, d, w, dv, wv)
         ON CONFLICT (dep, clone, token_id) DO UPDATE SET (deposited, withdrawn, deposited_value, withdrawn_value) =
           (EXCLUDED.deposited, EXCLUDED.withdrawn, EXCLUDED.deposited_value, EXCLUDED.withdrawn_value)",
        dep,
        &clone,
        &token,
        &deposited,
        &withdrawn,
        &deposited_value as &[Option<String>],
        &withdrawn_value as &[Option<String>],
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Deletes `hosting_totals` rows.
pub async fn delete_hosting(
    conn: &mut PgConnection,
    dep: i16,
    keys: &[(Address, TokenId)],
) -> Result<(), StoreError> {
    if keys.is_empty() {
        return Ok(());
    }
    let clone: Vec<Vec<u8>> = keys.iter().map(|k| address(k.0)).collect();
    let token: Vec<i64> = keys.iter().map(|k| i64::from(k.1.0)).collect();
    sqlx::query!(
        "DELETE FROM hosting_totals h USING UNNEST($2::bytea[], $3::bigint[]) AS u(c, t)
          WHERE h.dep = $1 AND h.clone = u.c AND h.token_id = u.t",
        dep,
        &clone,
        &token,
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Upserts `flip_strategies` rows.
pub async fn upsert_strategies(
    conn: &mut PgConnection,
    dep: i16,
    rows: &[FlipStrategy],
) -> Result<(), StoreError> {
    if rows.is_empty() {
        return Ok(());
    }
    let strategy: Vec<Vec<u8>> = rows.iter().map(|r| address(r.strategy)).collect();
    let broker: Vec<Vec<u8>> = rows.iter().map(|r| address(r.broker)).collect();
    let owner: Vec<Vec<u8>> = rows.iter().map(|r| address(r.owner)).collect();
    let enabled: Vec<bool> = rows.iter().map(|r| r.enabled).collect();
    let min_filled: Vec<String> = rows.iter().map(|r| amount(r.min_eligible_filled)).collect();
    let flips = rows
        .iter()
        .map(|r| big(r.retired_flips, "retired_flips"))
        .collect::<Result<Vec<_>, _>>()?;
    let round_trips = rows
        .iter()
        .map(|r| big(r.retired_round_trips, "retired_round_trips"))
        .collect::<Result<Vec<_>, _>>()?;
    let block = rows
        .iter()
        .map(|r| big(r.created_block, "created_block"))
        .collect::<Result<Vec<_>, _>>()?;
    let factory: Vec<Vec<u8>> = rows.iter().map(|r| address(r.factory)).collect();
    sqlx::query!(
        "INSERT INTO flip_strategies (dep, strategy, broker, owner, enabled, min_eligible_filled, retired_flips,
                                      retired_round_trips, created_block, factory)
         SELECT $1, u.s, u.b, u.o, u.e, u.mf::numeric, u.rf, u.rr, u.cb, u.f
           FROM UNNEST($2::bytea[], $3::bytea[], $4::bytea[], $5::boolean[], $6::text[], $7::bigint[],
                       $8::bigint[], $9::bigint[], $10::bytea[])
             AS u(s, b, o, e, mf, rf, rr, cb, f)
         ON CONFLICT (dep, strategy) DO UPDATE SET
           (broker, owner, enabled, min_eligible_filled, retired_flips, retired_round_trips, created_block, factory) =
           (EXCLUDED.broker, EXCLUDED.owner, EXCLUDED.enabled, EXCLUDED.min_eligible_filled, EXCLUDED.retired_flips,
            EXCLUDED.retired_round_trips, EXCLUDED.created_block, EXCLUDED.factory)",
        dep, &strategy, &broker, &owner, &enabled, &min_filled, &flips, &round_trips, &block, &factory,
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Deletes `flip_strategies` rows.
pub async fn delete_strategies(
    conn: &mut PgConnection,
    dep: i16,
    keys: &[Address],
) -> Result<(), StoreError> {
    if keys.is_empty() {
        return Ok(());
    }
    let strategy: Vec<Vec<u8>> = keys.iter().map(|k| address(*k)).collect();
    sqlx::query!(
        "DELETE FROM flip_strategies WHERE dep = $1 AND strategy = ANY($2::bytea[])",
        dep,
        &strategy
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}
