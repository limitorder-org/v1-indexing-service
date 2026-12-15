//! `markets`, `market_versions` and `warm_ranges` (SCHEMA.md 3.4): upserts of changed rows and deletes of removed ones
//! (SCHEMA.md 6 step 3; only a rollback removes them, STATE.md 6.3).

use olobook_core::protocol::ids::{MarketId, VersionNo};
use olobook_core::state::tables::rows::{MarketRow, VersionRow, WarmRangeRow};
use sqlx::PgConnection;

use crate::store::StoreError;
use crate::store::columns::{address, amount, big, code, int, word, word_of};

/// The primary key of a `warm_ranges` row, without `dep`.
pub type WarmKey = (MarketId, VersionNo, u32, u64, u32);

/// Upserts `markets` rows.
pub async fn upsert_markets(
    conn: &mut PgConnection,
    dep: i16,
    rows: &[MarketRow],
) -> Result<(), StoreError> {
    if rows.is_empty() {
        return Ok(());
    }
    let id: Vec<i64> = rows.iter().map(|r| i64::from(r.market_id.0)).collect();
    let key: Vec<Vec<u8>> = rows.iter().map(|r| word_of(r.key)).collect();
    let base: Vec<i64> = rows.iter().map(|r| i64::from(r.base_id.0)).collect();
    let quote: Vec<i64> = rows.iter().map(|r| i64::from(r.quote_id.0)).collect();
    let spacing = rows
        .iter()
        .map(|r| int(r.spacing, "spacing"))
        .collect::<Result<Vec<_>, _>>()?;
    let min_quote: Vec<String> = rows.iter().map(|r| amount(r.min_quote)).collect();
    let proprietary: Vec<bool> = rows.iter().map(|r| r.proprietary).collect();
    let lister: Vec<Option<Vec<u8>>> = rows
        .iter()
        .map(|r| r.proprietary_lister.map(address))
        .collect();
    let policy: Vec<Option<Vec<u8>>> = rows
        .iter()
        .map(|r| r.proprietary_policy.map(address))
        .collect();
    let current: Vec<i32> = rows
        .iter()
        .map(|r| i32::from(r.current_version.0))
        .collect();
    let fee_paid: Vec<String> = rows.iter().map(|r| amount(r.listing_fee_paid)).collect();
    let block = rows
        .iter()
        .map(|r| big(r.listed_block, "listed_block"))
        .collect::<Result<Vec<_>, _>>()?;
    let log = rows
        .iter()
        .map(|r| int(r.listed_log_index, "listed_log_index"))
        .collect::<Result<Vec<_>, _>>()?;
    let tx: Vec<Vec<u8>> = rows.iter().map(|r| word(r.listed_tx)).collect();
    let time = rows
        .iter()
        .map(|r| big(r.listed_time, "listed_time"))
        .collect::<Result<Vec<_>, _>>()?;
    sqlx::query!(
        "INSERT INTO markets (dep, market_id, key, base_id, quote_id, spacing, min_quote, proprietary, proprietary_lister,
                              proprietary_policy, current_version, listing_fee_paid, listed_block, listed_log_index,
                              listed_tx, listed_time)
         SELECT $1, u.market_id, u.key, u.base_id, u.quote_id, u.spacing, u.min_quote::numeric, u.proprietary,
                u.lister, u.policy, u.current_version, u.fee_paid::numeric, u.block, u.log, u.tx, to_timestamp(u.time)
           FROM UNNEST($2::bigint[], $3::bytea[], $4::bigint[], $5::bigint[], $6::integer[], $7::text[],
                       $8::boolean[], $9::bytea[], $10::bytea[], $11::integer[], $12::text[], $13::bigint[],
                       $14::integer[], $15::bytea[], $16::bigint[])
             AS u(market_id, key, base_id, quote_id, spacing, min_quote, proprietary, lister, policy, current_version,
                  fee_paid, block, log, tx, time)
         ON CONFLICT (dep, market_id) DO UPDATE SET
           (key, base_id, quote_id, spacing, min_quote, proprietary, proprietary_lister, proprietary_policy,
            current_version, listing_fee_paid, listed_block, listed_log_index, listed_tx, listed_time) =
           (EXCLUDED.key, EXCLUDED.base_id, EXCLUDED.quote_id, EXCLUDED.spacing, EXCLUDED.min_quote,
            EXCLUDED.proprietary, EXCLUDED.proprietary_lister, EXCLUDED.proprietary_policy, EXCLUDED.current_version,
            EXCLUDED.listing_fee_paid, EXCLUDED.listed_block, EXCLUDED.listed_log_index, EXCLUDED.listed_tx,
            EXCLUDED.listed_time)",
        dep, &id, &key, &base, &quote, &spacing, &min_quote, &proprietary, &lister as &[Option<Vec<u8>>],
        &policy as &[Option<Vec<u8>>], &current, &fee_paid, &block, &log, &tx, &time,
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Deletes `markets` rows.
pub async fn delete_markets(
    conn: &mut PgConnection,
    dep: i16,
    keys: &[MarketId],
) -> Result<(), StoreError> {
    if keys.is_empty() {
        return Ok(());
    }
    let id: Vec<i64> = keys.iter().map(|k| i64::from(k.0)).collect();
    sqlx::query!(
        "DELETE FROM markets WHERE dep = $1 AND market_id = ANY($2::bigint[])",
        dep,
        &id
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Upserts `market_versions` rows.
pub async fn upsert_versions(
    conn: &mut PgConnection,
    dep: i16,
    rows: &[VersionRow],
) -> Result<(), StoreError> {
    if rows.is_empty() {
        return Ok(());
    }
    let market: Vec<i64> = rows.iter().map(|r| i64::from(r.market_id.0)).collect();
    let version: Vec<i32> = rows.iter().map(|r| i32::from(r.version.0)).collect();
    let fee = rows
        .iter()
        .map(|r| int(r.fee_ppm, "fee_ppm"))
        .collect::<Result<Vec<_>, _>>()?;
    let share = rows
        .iter()
        .map(|r| int(r.maker_bps, "maker_bps"))
        .collect::<Result<Vec<_>, _>>()?;
    let cause = rows
        .iter()
        .map(|r| code(&r.cause))
        .collect::<Result<Vec<_>, _>>()?;
    let block = rows
        .iter()
        .map(|r| big(r.block_number, "block_number"))
        .collect::<Result<Vec<_>, _>>()?;
    let log = rows
        .iter()
        .map(|r| int(r.log_index, "log_index"))
        .collect::<Result<Vec<_>, _>>()?;
    let tx: Vec<Vec<u8>> = rows.iter().map(|r| word(r.tx_hash)).collect();
    let time = rows
        .iter()
        .map(|r| big(r.block_time, "block_time"))
        .collect::<Result<Vec<_>, _>>()?;
    sqlx::query!(
        "INSERT INTO market_versions (dep, market_id, version, fee_ppm, maker_bps, cause, block_number, log_index,
                                      tx_hash, block_time)
         SELECT $1, u.market_id, u.version, u.fee, u.share, u.cause, u.block, u.log, u.tx, to_timestamp(u.time)
           FROM UNNEST($2::bigint[], $3::integer[], $4::integer[], $5::integer[], $6::smallint[], $7::bigint[],
                       $8::integer[], $9::bytea[], $10::bigint[])
             AS u(market_id, version, fee, share, cause, block, log, tx, time)
         ON CONFLICT (dep, market_id, version) DO UPDATE SET
           (fee_ppm, maker_bps, cause, block_number, log_index, tx_hash, block_time) =
           (EXCLUDED.fee_ppm, EXCLUDED.maker_bps, EXCLUDED.cause, EXCLUDED.block_number, EXCLUDED.log_index,
            EXCLUDED.tx_hash, EXCLUDED.block_time)",
        dep, &market, &version, &fee, &share, &cause, &block, &log, &tx, &time,
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Deletes `market_versions` rows.
pub async fn delete_versions(
    conn: &mut PgConnection,
    dep: i16,
    keys: &[(MarketId, VersionNo)],
) -> Result<(), StoreError> {
    if keys.is_empty() {
        return Ok(());
    }
    let market: Vec<i64> = keys.iter().map(|k| i64::from(k.0.0)).collect();
    let version: Vec<i32> = keys.iter().map(|k| i32::from(k.1.0)).collect();
    sqlx::query!(
        "DELETE FROM market_versions v USING UNNEST($2::bigint[], $3::integer[]) AS u(market_id, version)
          WHERE v.dep = $1 AND v.market_id = u.market_id AND v.version = u.version",
        dep,
        &market,
        &version,
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Upserts `warm_ranges` rows (every column is in the key: an insert that may meet its own row).
pub async fn upsert_warm(
    conn: &mut PgConnection,
    dep: i16,
    rows: &[WarmRangeRow],
) -> Result<(), StoreError> {
    if rows.is_empty() {
        return Ok(());
    }
    let market: Vec<i64> = rows.iter().map(|r| i64::from(r.market_id.0)).collect();
    let version: Vec<i32> = rows.iter().map(|r| i32::from(r.version.0)).collect();
    let from: Vec<i64> = rows.iter().map(|r| i64::from(r.from_pos)).collect();
    let n = rows
        .iter()
        .map(|r| big(r.n, "n"))
        .collect::<Result<Vec<_>, _>>()?;
    let block = rows
        .iter()
        .map(|r| big(r.block_number, "block_number"))
        .collect::<Result<Vec<_>, _>>()?;
    let log = rows
        .iter()
        .map(|r| int(r.log_index, "log_index"))
        .collect::<Result<Vec<_>, _>>()?;
    sqlx::query!(
        "INSERT INTO warm_ranges (dep, market_id, version, from_pos, n, block_number, log_index)
         SELECT $1, u.* FROM UNNEST($2::bigint[], $3::integer[], $4::bigint[], $5::bigint[], $6::bigint[],
                                    $7::integer[]) AS u(market_id, version, from_pos, n, block_number, log_index)
         ON CONFLICT (dep, market_id, version, from_pos, block_number, log_index) DO UPDATE SET n = EXCLUDED.n",
        dep, &market, &version, &from, &n, &block, &log,
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Deletes `warm_ranges` rows.
pub async fn delete_warm(
    conn: &mut PgConnection,
    dep: i16,
    keys: &[WarmKey],
) -> Result<(), StoreError> {
    if keys.is_empty() {
        return Ok(());
    }
    let market: Vec<i64> = keys.iter().map(|k| i64::from(k.0.0)).collect();
    let version: Vec<i32> = keys.iter().map(|k| i32::from(k.1.0)).collect();
    let from: Vec<i64> = keys.iter().map(|k| i64::from(k.2)).collect();
    let block = keys
        .iter()
        .map(|k| big(k.3, "block_number"))
        .collect::<Result<Vec<_>, _>>()?;
    let log = keys
        .iter()
        .map(|k| int(k.4, "log_index"))
        .collect::<Result<Vec<_>, _>>()?;
    sqlx::query!(
        "DELETE FROM warm_ranges w
          USING UNNEST($2::bigint[], $3::integer[], $4::bigint[], $5::bigint[], $6::integer[])
             AS u(market_id, version, from_pos, block_number, log_index)
          WHERE w.dep = $1 AND w.market_id = u.market_id AND w.version = u.version AND w.from_pos = u.from_pos
            AND w.block_number = u.block_number AND w.log_index = u.log_index",
        dep, &market, &version, &from, &block, &log,
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}
