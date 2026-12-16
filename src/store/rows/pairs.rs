//! `flip_pairs` and `flip_leg_bindings` (SCHEMA.md 3.9): a strategy's live pairs with their flip counts, and the pair
//! whose leg it last rested in each position (EVENTS.md 5.6; ALGORITHMS.md 11.4). A pair's row is deleted at its
//! `PairCancelled` or by a rollback; a binding's only by a rollback.

use olobook_core::state::tables::rows::BindingRow;
use olobook_core::state::types::{BindingKey, FlipPair, FlipPairKey};
use sqlx::PgConnection;

use crate::store::StoreError;
use crate::store::columns::{address, big, int};

/// Upserts `flip_pairs` rows.
pub async fn upsert_pairs(
    conn: &mut PgConnection,
    dep: i16,
    rows: &[FlipPair],
) -> Result<(), StoreError> {
    if rows.is_empty() {
        return Ok(());
    }
    let strategy: Vec<Vec<u8>> = rows.iter().map(|r| address(r.strategy)).collect();
    let pair: Vec<i64> = rows.iter().map(|r| i64::from(r.pair_id)).collect();
    let market: Vec<i64> = rows.iter().map(|r| i64::from(r.market_id.0)).collect();
    let version: Vec<i32> = rows.iter().map(|r| i32::from(r.version.0)).collect();
    let bid_pos: Vec<i64> = rows.iter().map(|r| i64::from(r.bid_pos.0)).collect();
    let ask_pos: Vec<i64> = rows.iter().map(|r| i64::from(r.ask_pos.0)).collect();
    let bid_tick = rows
        .iter()
        .map(|r| int(r.bid_tick.0, "bid_tick"))
        .collect::<Result<Vec<_>, _>>()?;
    let ask_tick = rows
        .iter()
        .map(|r| int(r.ask_tick.0, "ask_tick"))
        .collect::<Result<Vec<_>, _>>()?;
    let bid_flips = rows
        .iter()
        .map(|r| big(r.bid_flips, "bid_flips"))
        .collect::<Result<Vec<_>, _>>()?;
    let ask_flips = rows
        .iter()
        .map(|r| big(r.ask_flips, "ask_flips"))
        .collect::<Result<Vec<_>, _>>()?;
    sqlx::query!(
        "INSERT INTO flip_pairs (dep, strategy, pair_id, market_id, version, bid_pos, ask_pos, bid_tick, ask_tick,
                                 bid_flips, ask_flips)
         SELECT $1, u.* FROM UNNEST($2::bytea[], $3::bigint[], $4::bigint[], $5::integer[], $6::bigint[],
                                    $7::bigint[], $8::integer[], $9::integer[], $10::bigint[], $11::bigint[])
           AS u(strategy, pair_id, market_id, version, bid_pos, ask_pos, bid_tick, ask_tick, bid_flips, ask_flips)
         ON CONFLICT (dep, strategy, pair_id) DO UPDATE SET
           (market_id, version, bid_pos, ask_pos, bid_tick, ask_tick, bid_flips, ask_flips) =
           (EXCLUDED.market_id, EXCLUDED.version, EXCLUDED.bid_pos, EXCLUDED.ask_pos, EXCLUDED.bid_tick,
            EXCLUDED.ask_tick, EXCLUDED.bid_flips, EXCLUDED.ask_flips)",
        dep, &strategy, &pair, &market, &version, &bid_pos, &ask_pos, &bid_tick, &ask_tick, &bid_flips,
        &ask_flips,
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Deletes `flip_pairs` rows.
pub async fn delete_pairs(
    conn: &mut PgConnection,
    dep: i16,
    keys: &[FlipPairKey],
) -> Result<(), StoreError> {
    if keys.is_empty() {
        return Ok(());
    }
    let strategy: Vec<Vec<u8>> = keys.iter().map(|k| address(k.0)).collect();
    let pair: Vec<i64> = keys.iter().map(|k| i64::from(k.1)).collect();
    sqlx::query!(
        "DELETE FROM flip_pairs p USING UNNEST($2::bytea[], $3::bigint[]) AS u(s, i)
          WHERE p.dep = $1 AND p.strategy = u.s AND p.pair_id = u.i",
        dep,
        &strategy,
        &pair,
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Upserts `flip_leg_bindings` rows.
pub async fn upsert_bindings(
    conn: &mut PgConnection,
    dep: i16,
    rows: &[BindingRow],
) -> Result<(), StoreError> {
    if rows.is_empty() {
        return Ok(());
    }
    let strategy: Vec<Vec<u8>> = rows.iter().map(|r| address(r.strategy)).collect();
    let market: Vec<i64> = rows.iter().map(|r| i64::from(r.market_id.0)).collect();
    let version: Vec<i32> = rows.iter().map(|r| i32::from(r.version.0)).collect();
    let pos: Vec<i64> = rows.iter().map(|r| i64::from(r.pos.0)).collect();
    let pair: Vec<i64> = rows.iter().map(|r| i64::from(r.pair_id)).collect();
    sqlx::query!(
        "INSERT INTO flip_leg_bindings (dep, strategy, market_id, version, pos, pair_id)
         SELECT $1, u.* FROM UNNEST($2::bytea[], $3::bigint[], $4::integer[], $5::bigint[], $6::bigint[])
           AS u(strategy, market_id, version, pos, pair_id)
         ON CONFLICT (dep, strategy, market_id, version, pos) DO UPDATE SET pair_id = EXCLUDED.pair_id",
        dep,
        &strategy,
        &market,
        &version,
        &pos,
        &pair,
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Deletes `flip_leg_bindings` rows.
pub async fn delete_bindings(
    conn: &mut PgConnection,
    dep: i16,
    keys: &[BindingKey],
) -> Result<(), StoreError> {
    if keys.is_empty() {
        return Ok(());
    }
    let strategy: Vec<Vec<u8>> = keys.iter().map(|k| address(k.0)).collect();
    let market: Vec<i64> = keys.iter().map(|k| i64::from(k.1.0)).collect();
    let version: Vec<i32> = keys.iter().map(|k| i32::from(k.2.0)).collect();
    let pos: Vec<i64> = keys.iter().map(|k| i64::from(k.3.0)).collect();
    sqlx::query!(
        "DELETE FROM flip_leg_bindings b USING UNNEST($2::bytea[], $3::bigint[], $4::integer[], $5::bigint[])
           AS u(s, m, v, p)
          WHERE b.dep = $1 AND b.strategy = u.s AND b.market_id = u.m AND b.version = u.v AND b.pos = u.p",
        dep,
        &strategy,
        &market,
        &version,
        &pos,
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}
