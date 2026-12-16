//! `book_settings`, `pair_defaults`, `tokens` and `fee_pots` (SCHEMA.md 3.1 to 3.3, 3.8): upserts of changed rows and
//! deletes of removed ones (SCHEMA.md 6 step 3), one statement per table.

use alloy_primitives::Address;
use olobook_core::protocol::ids::TokenId;
use olobook_core::state::tables::rows::{FeePotRow, PairDefaultRow, TokenRow};
use olobook_core::state::types::BookSettings;
use sqlx::PgConnection;

use crate::store::StoreError;
use crate::store::columns::{address, amount, big, int};

/// Upserts the one `book_settings` row (it is never deleted: SYNC.md 7.1).
pub async fn upsert_settings(
    conn: &mut PgConnection,
    dep: i16,
    row: &BookSettings,
) -> Result<(), StoreError> {
    sqlx::query!(
        "INSERT INTO book_settings (dep, owner, pending_owner, fee_recipient, listing_fee, global_fee_floor_ppm,
                                    global_maker_bps, native_fees)
         VALUES ($1, $2, $3, $4, $5::text::numeric, $6, $7, $8::text::numeric)
         ON CONFLICT (dep) DO UPDATE SET
           (owner, pending_owner, fee_recipient, listing_fee, global_fee_floor_ppm, global_maker_bps, native_fees) =
           (EXCLUDED.owner, EXCLUDED.pending_owner, EXCLUDED.fee_recipient, EXCLUDED.listing_fee,
            EXCLUDED.global_fee_floor_ppm, EXCLUDED.global_maker_bps, EXCLUDED.native_fees)",
        dep,
        address(row.owner),
        row.pending_owner.map(address),
        address(row.fee_recipient),
        amount(row.listing_fee),
        int(row.global_fee_floor_ppm, "global_fee_floor_ppm")?,
        int(row.global_maker_bps, "global_maker_bps")?,
        amount(row.native_fees),
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Upserts `pair_defaults` rows.
pub async fn upsert_pairs(
    conn: &mut PgConnection,
    dep: i16,
    rows: &[PairDefaultRow],
) -> Result<(), StoreError> {
    if rows.is_empty() {
        return Ok(());
    }
    let token0: Vec<Vec<u8>> = rows.iter().map(|r| address(r.token0)).collect();
    let token1: Vec<Vec<u8>> = rows.iter().map(|r| address(r.token1)).collect();
    let floor_ppm = rows
        .iter()
        .map(|r| int(r.floor_ppm, "floor_ppm"))
        .collect::<Result<Vec<_>, _>>()?;
    let floor_set: Vec<bool> = rows.iter().map(|r| r.floor_set).collect();
    let maker_bps = rows
        .iter()
        .map(|r| int(r.maker_bps, "maker_bps"))
        .collect::<Result<Vec<_>, _>>()?;
    let share_set: Vec<bool> = rows.iter().map(|r| r.share_set).collect();
    sqlx::query!(
        "INSERT INTO pair_defaults (dep, token0, token1, floor_ppm, floor_set, maker_bps, share_set)
         SELECT $1, u.* FROM UNNEST($2::bytea[], $3::bytea[], $4::integer[], $5::boolean[], $6::integer[],
                                    $7::boolean[])
                          AS u(token0, token1, floor_ppm, floor_set, maker_bps, share_set)
         ON CONFLICT (dep, token0, token1) DO UPDATE SET (floor_ppm, floor_set, maker_bps, share_set) =
           (EXCLUDED.floor_ppm, EXCLUDED.floor_set, EXCLUDED.maker_bps, EXCLUDED.share_set)",
        dep,
        &token0,
        &token1,
        &floor_ppm,
        &floor_set,
        &maker_bps,
        &share_set,
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Deletes `pair_defaults` rows by their keys (EVENTS.md 4.16: neither part set).
pub async fn delete_pairs(
    conn: &mut PgConnection,
    dep: i16,
    keys: &[(Address, Address)],
) -> Result<(), StoreError> {
    if keys.is_empty() {
        return Ok(());
    }
    let token0: Vec<Vec<u8>> = keys.iter().map(|k| address(k.0)).collect();
    let token1: Vec<Vec<u8>> = keys.iter().map(|k| address(k.1)).collect();
    sqlx::query!(
        "DELETE FROM pair_defaults p USING UNNEST($2::bytea[], $3::bytea[]) AS u(token0, token1)
          WHERE p.dep = $1 AND p.token0 = u.token0 AND p.token1 = u.token1",
        dep,
        &token0,
        &token1,
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Upserts `tokens` rows.
pub async fn upsert_tokens(
    conn: &mut PgConnection,
    dep: i16,
    rows: &[TokenRow],
) -> Result<(), StoreError> {
    if rows.is_empty() {
        return Ok(());
    }
    let token_id: Vec<i64> = rows.iter().map(|r| i64::from(r.token_id.0)).collect();
    let token_address: Vec<Vec<u8>> = rows.iter().map(|r| address(r.address)).collect();
    let symbol: Vec<Option<String>> = rows.iter().map(|r| r.symbol.clone()).collect();
    let name: Vec<Option<String>> = rows.iter().map(|r| r.name.clone()).collect();
    let decimals: Vec<Option<i16>> = rows.iter().map(|r| r.decimals.map(i16::from)).collect();
    let registered = rows
        .iter()
        .map(|r| big(r.registered_block, "registered_block"))
        .collect::<Result<Vec<_>, _>>()?;
    let metadata = rows
        .iter()
        .map(|r| big(r.metadata_block, "metadata_block"))
        .collect::<Result<Vec<_>, _>>()?;
    sqlx::query!(
        "INSERT INTO tokens (dep, token_id, address, symbol, name, decimals, registered_block, metadata_block)
         SELECT $1, u.* FROM UNNEST($2::bigint[], $3::bytea[], $4::text[], $5::text[], $6::smallint[], $7::bigint[],
                                    $8::bigint[])
                          AS u(token_id, address, symbol, name, decimals, registered_block, metadata_block)
         ON CONFLICT (dep, token_id) DO UPDATE SET
           (address, symbol, name, decimals, registered_block, metadata_block) =
           (EXCLUDED.address, EXCLUDED.symbol, EXCLUDED.name, EXCLUDED.decimals, EXCLUDED.registered_block,
            EXCLUDED.metadata_block)",
        dep,
        &token_id,
        &token_address,
        &symbol as &[Option<String>],
        &name as &[Option<String>],
        &decimals as &[Option<i16>],
        &registered,
        &metadata,
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Deletes `tokens` rows (only a rollback removes a token: STATE.md 6.3).
pub async fn delete_tokens(
    conn: &mut PgConnection,
    dep: i16,
    keys: &[TokenId],
) -> Result<(), StoreError> {
    if keys.is_empty() {
        return Ok(());
    }
    let token_id: Vec<i64> = keys.iter().map(|k| i64::from(k.0)).collect();
    sqlx::query!(
        "DELETE FROM tokens WHERE dep = $1 AND token_id = ANY($2::bigint[])",
        dep,
        &token_id
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Upserts `fee_pots` rows.
pub async fn upsert_pots(
    conn: &mut PgConnection,
    dep: i16,
    rows: &[FeePotRow],
) -> Result<(), StoreError> {
    if rows.is_empty() {
        return Ok(());
    }
    let token_id: Vec<i64> = rows.iter().map(|r| i64::from(r.token_id.0)).collect();
    let pot: Vec<String> = rows.iter().map(|r| amount(r.amount)).collect();
    sqlx::query!(
        "INSERT INTO fee_pots (dep, token_id, amount)
         SELECT $1, u.token_id, u.amount::numeric FROM UNNEST($2::bigint[], $3::text[]) AS u(token_id, amount)
         ON CONFLICT (dep, token_id) DO UPDATE SET amount = EXCLUDED.amount",
        dep,
        &token_id,
        &pot,
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Deletes `fee_pots` rows (EVENTS.md 4.15: a pot of 0 has no row).
pub async fn delete_pots(
    conn: &mut PgConnection,
    dep: i16,
    keys: &[TokenId],
) -> Result<(), StoreError> {
    if keys.is_empty() {
        return Ok(());
    }
    let token_id: Vec<i64> = keys.iter().map(|k| i64::from(k.0)).collect();
    sqlx::query!(
        "DELETE FROM fee_pots WHERE dep = $1 AND token_id = ANY($2::bigint[])",
        dep,
        &token_id
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}
