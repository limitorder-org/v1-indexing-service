//! `markets`, `market_versions` and `warm_ranges` read back (STATE.md 7 step 1; SCHEMA.md 3.4): each version's warm
//! ranges in `(block_number, log_index, from_pos)` order, the order of the version's list (STATE.md 2).

use olobook_core::state::tables::rows::{MarketRow, VersionRow, WarmRangeRow};
use sqlx::PgConnection;

use super::read::{market, option_address, version};
use crate::store::StoreError;
use crate::store::columns::{
    narrow, parse_amount, parse_code, parse_word, parse_word_of, unsigned,
};

/// Every `markets` row of `dep`.
pub(super) async fn markets(
    conn: &mut PgConnection,
    dep: i16,
) -> Result<Vec<MarketRow>, StoreError> {
    let rows = sqlx::query!(
        r#"SELECT market_id, key, base_id, quote_id, spacing, min_quote::text AS "min_quote!", proprietary,
                  proprietary_lister, proprietary_policy, current_version, listing_fee_paid::text AS "listing_fee_paid!",
                  listed_block, listed_log_index, listed_tx, extract(epoch FROM listed_time)::bigint AS "listed_time!"
             FROM markets WHERE dep = $1 ORDER BY market_id"#,
        dep
    )
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter()
        .map(|r| {
            Ok(MarketRow {
                market_id: market(r.market_id)?,
                key: parse_word_of(&r.key, "key")?,
                base_id: olobook_core::protocol::ids::TokenId(narrow(r.base_id, "base_id")?),
                quote_id: olobook_core::protocol::ids::TokenId(narrow(r.quote_id, "quote_id")?),
                spacing: narrow(r.spacing, "spacing")?,
                min_quote: parse_amount(&r.min_quote, "min_quote")?,
                proprietary: r.proprietary,
                proprietary_lister: option_address(r.proprietary_lister, "proprietary_lister")?,
                proprietary_policy: option_address(r.proprietary_policy, "proprietary_policy")?,
                current_version: version(r.current_version)?,
                listing_fee_paid: parse_amount(&r.listing_fee_paid, "listing_fee_paid")?,
                listed_block: unsigned(r.listed_block, "listed_block")?,
                listed_log_index: narrow(r.listed_log_index, "listed_log_index")?,
                listed_tx: parse_word(&r.listed_tx, "listed_tx")?,
                listed_time: unsigned(r.listed_time, "listed_time")?,
            })
        })
        .collect()
}

/// Every `market_versions` row of `dep`.
pub(super) async fn versions(
    conn: &mut PgConnection,
    dep: i16,
) -> Result<Vec<VersionRow>, StoreError> {
    let rows = sqlx::query!(
        r#"SELECT market_id, version, fee_ppm, maker_bps, cause, block_number, log_index, tx_hash,
                  extract(epoch FROM block_time)::bigint AS "block_time!"
             FROM market_versions WHERE dep = $1 ORDER BY market_id, version"#,
        dep
    )
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter()
        .map(|r| {
            Ok(VersionRow {
                market_id: market(r.market_id)?,
                version: version(r.version)?,
                fee_ppm: narrow(r.fee_ppm, "fee_ppm")?,
                maker_bps: narrow(r.maker_bps, "maker_bps")?,
                cause: parse_code(r.cause, "cause")?,
                block_number: unsigned(r.block_number, "block_number")?,
                log_index: narrow(r.log_index, "log_index")?,
                tx_hash: parse_word(&r.tx_hash, "tx_hash")?,
                block_time: unsigned(r.block_time, "block_time")?,
            })
        })
        .collect()
}

/// Every `warm_ranges` row of `dep`, each version's in its list's order.
pub(super) async fn warm_ranges(
    conn: &mut PgConnection,
    dep: i16,
) -> Result<Vec<WarmRangeRow>, StoreError> {
    let rows = sqlx::query!(
        "SELECT market_id, version, from_pos, n, block_number, log_index FROM warm_ranges WHERE dep = $1
          ORDER BY market_id, version, block_number, log_index, from_pos",
        dep
    )
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter()
        .map(|r| {
            Ok(WarmRangeRow {
                market_id: market(r.market_id)?,
                version: version(r.version)?,
                from_pos: narrow(r.from_pos, "from_pos")?,
                n: unsigned(r.n, "n")?,
                block_number: unsigned(r.block_number, "block_number")?,
                log_index: narrow(r.log_index, "log_index")?,
            })
        })
        .collect()
}
