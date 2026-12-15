//! Loading a deployment's state at a start (STATE.md 7): the cursor, every current-state row (steps 1 to 3), the take
//! windows from `takes` and `take_window_seeds` (step 4), the state the core builds from them, its derived views
//! rebuilt (step 5), and the journal from `tail_blocks`, oldest first (step 6). The loaded state's full hash is logged.

use olobook_core::protocol::ids::{MarketId, Ordinal};
use olobook_core::state::types::{Cursor, TakeWindow, WindowTake};
use olobook_core::state::{DeploymentConfig, DeploymentState};
use sqlx::PgConnection;
use std::collections::BTreeMap;

use super::StoreError;
use super::columns::{big, narrow, parse_amount, parse_word, unsigned};
use super::rows::read;
use super::undo;
use olobook_core::state::undo::UndoRecord;

/// STATE.md 4.1: a take window holds the takes of the last 24 hours.
const WINDOW_SECS: u64 = 86_400;

/// The deployment's cursor (STATE.md 7 step 1), none before its first start wrote it.
pub async fn cursor(conn: &mut PgConnection, dep: i16) -> Result<Option<Cursor>, StoreError> {
    let row = sqlx::query!(
        r#"SELECT block_number, block_hash, extract(epoch FROM block_time)::bigint AS "block_time!",
                  finalized_number, finalized_hash
             FROM chain_cursor WHERE dep = $1"#,
        dep
    )
    .fetch_optional(&mut *conn)
    .await?;
    row.map(|r| {
        Ok(Cursor {
            block: unsigned(r.block_number, "block_number")?,
            hash: parse_word(&r.block_hash, "block_hash")?,
            time: unsigned(r.block_time, "block_time")?,
            finalized_block: unsigned(r.finalized_number, "finalized_number")?,
            finalized_hash: parse_word(&r.finalized_hash, "finalized_hash")?,
        })
    })
    .transpose()
}

/// A take or seed of a window as the queries read it.
struct TakeRecord {
    market_id: i64,
    block_number: i64,
    log_index: i32,
    time: i64,
    version: i32,
    is_buy: bool,
    base: String,
    quote: String,
    fee: String,
    first_tick: i32,
    last_tick: i32,
}

/// A window's take as the core holds it.
fn window_take(r: &TakeRecord) -> Result<WindowTake, StoreError> {
    Ok(WindowTake {
        ordinal: Ordinal {
            block: unsigned(r.block_number, "block_number")?,
            log_index: narrow(r.log_index, "log_index")?,
            sub_index: 0,
        },
        time: unsigned(r.time, "block_time")?,
        version: read::version(r.version)?,
        is_buy: r.is_buy,
        base: parse_amount(&r.base, "base")?,
        quote: parse_amount(&r.quote, "quote")?,
        fee: parse_amount(&r.fee, "fee")?,
        first_tick: read::tick(r.first_tick, "first_tick")?,
        last_tick: read::tick(r.last_tick, "last_tick")?,
    })
}

/// The take windows at a cursor of time `now` (STATE.md 7 step 4): per market, the takes and seeds of the last 24
/// hours in position order, and the latest of either before them as `before`.
pub async fn windows(
    conn: &mut PgConnection,
    dep: i16,
    now: u64,
) -> Result<BTreeMap<MarketId, TakeWindow>, StoreError> {
    let since = big(now.saturating_sub(WINDOW_SECS), "block_time")? as f64; // a time below 1 day: the epoch's start
    let recent = sqlx::query_as!(
        TakeRecord,
        r#"SELECT market_id AS "market_id!", block_number AS "block_number!", log_index AS "log_index!",
                  extract(epoch FROM block_time)::bigint AS "time!", version AS "version!", is_buy AS "is_buy!",
                  base::text AS "base!", quote::text AS "quote!", fee::text AS "fee!", first_tick AS "first_tick!",
                  last_tick AS "last_tick!"
             FROM (SELECT market_id, block_number, log_index, block_time, version, is_buy, base, quote, fee,
                          first_tick, last_tick FROM takes WHERE dep = $1 AND block_time > to_timestamp($2)
                   UNION ALL
                   SELECT market_id, block_number, log_index, block_time, version, is_buy, base, quote, fee,
                          first_tick, last_tick FROM take_window_seeds WHERE dep = $1 AND block_time > to_timestamp($2))
                  AS window_takes
            ORDER BY market_id, block_number, log_index"#,
        dep,
        since,
    )
    .fetch_all(&mut *conn)
    .await?;
    let mut windows: BTreeMap<MarketId, TakeWindow> = BTreeMap::new();
    for r in &recent {
        windows
            .entry(read::market(r.market_id)?)
            .or_default()
            .takes
            .push_back(window_take(r)?);
    }
    let before = sqlx::query_as!(
        TakeRecord,
        r#"SELECT DISTINCT ON (market_id)
                  market_id AS "market_id!", block_number AS "block_number!", log_index AS "log_index!",
                  extract(epoch FROM block_time)::bigint AS "time!", version AS "version!", is_buy AS "is_buy!",
                  base::text AS "base!", quote::text AS "quote!", fee::text AS "fee!", first_tick AS "first_tick!",
                  last_tick AS "last_tick!"
             FROM (SELECT market_id, block_number, log_index, block_time, version, is_buy, base, quote, fee,
                          first_tick, last_tick FROM takes WHERE dep = $1 AND block_time <= to_timestamp($2)
                   UNION ALL
                   SELECT market_id, block_number, log_index, block_time, version, is_buy, base, quote, fee,
                          first_tick, last_tick FROM take_window_seeds WHERE dep = $1 AND block_time <= to_timestamp($2))
                  AS older
            ORDER BY market_id, block_number DESC, log_index DESC"#,
        dep,
        since,
    )
    .fetch_all(&mut *conn)
    .await?;
    for r in &before {
        windows
            .entry(read::market(r.market_id)?)
            .or_default()
            .before = Some(window_take(r)?);
    }
    Ok(windows)
}

/// The journal's records (STATE.md 7 step 6): every `tail_blocks` row's undo record, oldest first.
pub async fn journal(
    conn: &mut PgConnection,
    dep: i16,
) -> Result<Vec<(u64, UndoRecord)>, StoreError> {
    let rows = sqlx::query!(
        "SELECT block_number, undo FROM tail_blocks WHERE dep = $1 ORDER BY block_number",
        dep
    )
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter()
        .map(|r| {
            Ok((
                unsigned(r.block_number, "block_number")?,
                undo::decompress(&r.undo)?,
            ))
        })
        .collect()
}

/// The deployment's state at its cursor (STATE.md 7, steps 1 to 6). None before its first start.
pub async fn state(
    conn: &mut PgConnection,
    dep: i16,
    config: DeploymentConfig,
) -> Result<Option<DeploymentState>, StoreError> {
    let Some(cursor) = cursor(conn, dep).await? else {
        return Ok(None);
    };
    let rows = read::state_rows(conn, dep).await?;
    let windows = windows(conn, dep, cursor.time).await?;
    let refused = |table: olobook_core::state::tables::Table, error: String| StoreError::Row {
        table,
        message: error,
    };
    let mut state =
        DeploymentState::from_rows(config, cursor, &rows, windows).map_err(|error| {
            refused(
                olobook_core::state::tables::Table::BookSettings,
                error.to_string(),
            )
        })?;
    let records = journal(conn, dep).await?;
    state
        .load_journal(&records)
        .map_err(|error| StoreError::Column("tail_blocks", error.to_string()))?;
    tracing::info!(dep, block = cursor.block, tail = records.len(), full_hash = %state.hashes().full, "state loaded");
    Ok(Some(state))
}
