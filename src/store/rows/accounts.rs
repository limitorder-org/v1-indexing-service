//! `book_accounts` (SCHEMA.md 3.7) and `wallet_hourly` (SCHEMA.md 4.5): upserts of changed rows and deletes of removed
//! ones. The hourly trim of SCHEMA.md 6 step 5 is the core's: the block prologue removes the hours before `H − 23h`
//! (EVENTS.md 8), and those removals are deletes here, of this deployment's rows only.

use alloy_primitives::Address;
use olobook_core::protocol::ids::{MarketId, TokenId};
use olobook_core::state::tables::rows::{AccountRow, HourlyRow};
use sqlx::PgConnection;

use crate::store::StoreError;
use crate::store::columns::{address, amount, big};

/// Upserts `book_accounts` rows.
pub async fn upsert_accounts(
    conn: &mut PgConnection,
    dep: i16,
    rows: &[AccountRow],
) -> Result<(), StoreError> {
    if rows.is_empty() {
        return Ok(());
    }
    let owner: Vec<Vec<u8>> = rows.iter().map(|r| address(r.owner)).collect();
    let token: Vec<i64> = rows.iter().map(|r| i64::from(r.token_id.0)).collect();
    let balance: Vec<Option<String>> = rows.iter().map(|r| r.balance.map(amount)).collect();
    let read = (rows.iter())
        .map(|r| r.read_block.map(|b| big(b, "read_block")).transpose())
        .collect::<Result<Vec<_>, _>>()?;
    let touched = rows
        .iter()
        .map(|r| big(r.touched_block, "touched_block"))
        .collect::<Result<Vec<_>, _>>()?;
    sqlx::query!(
        "INSERT INTO book_accounts (dep, owner, token_id, balance, read_block, touched_block)
         SELECT $1, u.owner, u.token_id, u.balance::numeric, u.read_block, u.touched_block
           FROM UNNEST($2::bytea[], $3::bigint[], $4::text[], $5::bigint[], $6::bigint[])
             AS u(owner, token_id, balance, read_block, touched_block)
         ON CONFLICT (dep, owner, token_id) DO UPDATE SET (balance, read_block, touched_block) =
           (EXCLUDED.balance, EXCLUDED.read_block, EXCLUDED.touched_block)",
        dep,
        &owner,
        &token,
        &balance as &[Option<String>],
        &read as &[Option<i64>],
        &touched,
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Deletes `book_accounts` rows (a rollback of the block that touched a pair first: STATE.md 6.3).
pub async fn delete_accounts(
    conn: &mut PgConnection,
    dep: i16,
    keys: &[(Address, TokenId)],
) -> Result<(), StoreError> {
    if keys.is_empty() {
        return Ok(());
    }
    let owner: Vec<Vec<u8>> = keys.iter().map(|k| address(k.0)).collect();
    let token: Vec<i64> = keys.iter().map(|k| i64::from(k.1.0)).collect();
    sqlx::query!(
        "DELETE FROM book_accounts a USING UNNEST($2::bytea[], $3::bigint[]) AS u(owner, token_id)
          WHERE a.dep = $1 AND a.owner = u.owner AND a.token_id = u.token_id",
        dep,
        &owner,
        &token,
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Upserts `wallet_hourly` rows.
pub async fn upsert_hourly(
    conn: &mut PgConnection,
    dep: i16,
    rows: &[HourlyRow],
) -> Result<(), StoreError> {
    if rows.is_empty() {
        return Ok(());
    }
    let owner: Vec<Vec<u8>> = rows.iter().map(|r| address(r.owner)).collect();
    let market: Vec<i64> = rows.iter().map(|r| i64::from(r.market_id.0)).collect();
    let hour = rows
        .iter()
        .map(|r| big(r.hour, "hour"))
        .collect::<Result<Vec<_>, _>>()?;
    let value: Vec<String> = rows.iter().map(|r| amount(r.value)).collect();
    sqlx::query!(
        "INSERT INTO wallet_hourly (dep, owner, market_id, hour, value)
         SELECT $1, u.owner, u.market_id, to_timestamp(u.hour), u.value::numeric
           FROM UNNEST($2::bytea[], $3::bigint[], $4::bigint[], $5::text[]) AS u(owner, market_id, hour, value)
         ON CONFLICT (dep, owner, market_id, hour) DO UPDATE SET value = EXCLUDED.value",
        dep,
        &owner,
        &market,
        &hour,
        &value,
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Deletes `wallet_hourly` rows of this deployment.
pub async fn delete_hourly(
    conn: &mut PgConnection,
    dep: i16,
    keys: &[(Address, MarketId, u64)],
) -> Result<(), StoreError> {
    if keys.is_empty() {
        return Ok(());
    }
    let owner: Vec<Vec<u8>> = keys.iter().map(|k| address(k.0)).collect();
    let market: Vec<i64> = keys.iter().map(|k| i64::from(k.1.0)).collect();
    let hour = keys
        .iter()
        .map(|k| big(k.2, "hour"))
        .collect::<Result<Vec<_>, _>>()?;
    sqlx::query!(
        "DELETE FROM wallet_hourly h USING UNNEST($2::bytea[], $3::bigint[], $4::bigint[]) AS u(owner, market_id, hour)
          WHERE h.dep = $1 AND h.owner = u.owner AND h.market_id = u.market_id AND h.hour = to_timestamp(u.hour)",
        dep,
        &owner,
        &market,
        &hour,
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}
