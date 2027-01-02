//! The sources of an owner's History rows (API.md 6.3; ALGORITHMS.md 10), each read newest first at or below a key by
//! its owner index, its market filter applied, never below the history coverage: the owner's fills (`fills_owner`, the
//! take's transaction by `takes_pos`), its takes that went through no router (`takes_owner`), its batch calls that
//! settled fills (their sub-orders' `order_events` rows by `order_events_owner_batch_settles`, each call's by
//! `batch_updates_owner`) and its pairs' `flip_pair_events` rows (`flip_pair_events_owner`). Its trades through a router
//! are `read_swaps`', and its strategies' flips `read_flips`'.

use alloy_primitives::{Address, B256};
use olobook_core::protocol::ids::{MarketId, Slot, VersionNo};
use olobook_core::state::rows::{FillRow, FlipPairEventRow, PairEventKind, TakeRow};
use sqlx::PgConnection;

use super::read::{market, position, slot, tick, version};
use super::read_fills::{FillRecord, TakeOf};
use super::read_takes::TakeRecord;
use crate::store::StoreError;
use crate::store::columns::{narrow, parse_address, parse_amount, parse_word, unsigned};

/// What every source of one page reads: the deployment, the owner, its markets (none: every market), the history
/// coverage's first block, and how many rows.
#[derive(Clone, Debug)]
pub struct Source {
    /// The deployment.
    pub dep: i16,
    /// The owner.
    pub owner: Address,
    /// The markets, none for every market.
    pub markets: Option<Vec<i64>>,
    /// Not below this block.
    pub floor: i64,
    /// At most this many rows.
    pub limit: i64,
}

/// The owner's fills at or below `(block, log_index, sub_index)`, each with its take.
pub async fn fills(
    conn: &mut PgConnection,
    source: &Source,
    at_most: (i64, i32, i32),
) -> Result<Vec<(FillRow, TakeOf)>, StoreError> {
    let records = sqlx::query_as!(
        FillRecord,
        r#"SELECT f.block_number, f.log_index, f.sub_index, extract(epoch FROM f.block_time)::bigint AS "block_time!",
                  f.market_id, f.version, f.pos, f.slot, f.idx, f.incarnation, f.maker, f.owner, f.is_bid, f.tick, f.q,
                  f.units, f.open_after::text AS "open_after!", f.unclaimed_after::text AS "unclaimed_after!",
                  f.self_trade, t.tx_hash, t.taker, t.owner AS take_owner
             FROM fills f JOIN takes t ON t.dep = f.dep AND t.block_number = f.block_number AND t.log_index = f.log_index
            WHERE f.dep = $1 AND f.owner = $2 AND ($3::bigint[] IS NULL OR f.market_id = ANY($3))
              AND (f.block_number, f.log_index, f.sub_index) <= ($4, $5, $6) AND f.block_number >= $7
            ORDER BY f.block_number DESC, f.log_index DESC, f.sub_index DESC LIMIT $8"#,
        source.dep,
        source.owner.as_slice(),
        source.markets.as_deref(),
        at_most.0,
        at_most.1,
        at_most.2,
        source.floor,
        source.limit,
    )
    .fetch_all(&mut *conn)
    .await?;
    records.into_iter().map(FillRecord::row).collect()
}

/// The owner's takes at or below `(block, log_index)` that are no router's (SCHEMA.md 4.1): its market orders.
pub async fn market_takes(
    conn: &mut PgConnection,
    source: &Source,
    at_most: (i64, i32),
) -> Result<Vec<TakeRow>, StoreError> {
    let records = sqlx::query_as!(
        TakeRecord,
        r#"SELECT block_number, log_index, extract(epoch FROM block_time)::bigint AS "block_time!", tx_hash, market_id,
                  version, taker, owner, is_buy, base::text AS "base!", quote::text AS "quote!", fee::text AS "fee!",
                  fill_count, first_tick, last_tick, in_from, out_to, flows_known,
                  swap_log_index
             FROM takes
            WHERE dep = $1 AND owner = $2 AND flows_known IS NULL AND ($3::bigint[] IS NULL OR market_id = ANY($3))
              AND (block_number, log_index) <= ($4, $5) AND block_number >= $6
            ORDER BY block_number DESC, log_index DESC LIMIT $7"#,
        source.dep,
        source.owner.as_slice(),
        source.markets.as_deref(),
        at_most.0,
        at_most.1,
        source.floor,
        source.limit,
    )
    .fetch_all(&mut *conn)
    .await?;
    records.into_iter().map(TakeRecord::row).collect()
}

/// The owner's fills in its markets with `block_time` after `since` (unix seconds), newest first: a 24-hour window's
/// (ALGORITHMS.md 6, 8.3), each with its take.
pub async fn fills_since(
    conn: &mut PgConnection,
    source: &Source,
    since: i64,
) -> Result<Vec<(FillRow, TakeOf)>, StoreError> {
    let records = sqlx::query_as!(
        FillRecord,
        r#"SELECT f.block_number, f.log_index, f.sub_index, extract(epoch FROM f.block_time)::bigint AS "block_time!",
                  f.market_id, f.version, f.pos, f.slot, f.idx, f.incarnation, f.maker, f.owner, f.is_bid, f.tick, f.q,
                  f.units, f.open_after::text AS "open_after!", f.unclaimed_after::text AS "unclaimed_after!",
                  f.self_trade, t.tx_hash, t.taker, t.owner AS take_owner
             FROM fills f JOIN takes t ON t.dep = f.dep AND t.block_number = f.block_number AND t.log_index = f.log_index
            WHERE f.dep = $1 AND f.owner = $2 AND ($3::bigint[] IS NULL OR f.market_id = ANY($3))
              AND f.block_time > to_timestamp($4::bigint) AND f.block_number >= $5
            ORDER BY f.block_number DESC, f.log_index DESC, f.sub_index DESC"#,
        source.dep,
        source.owner.as_slice(),
        source.markets.as_deref(),
        since,
        source.floor,
    )
    .fetch_all(&mut *conn)
    .await?;
    records.into_iter().map(FillRecord::row).collect()
}

/// A batch call of the owner that settled fills (ALGORITHMS.md 10, Batch settle): its `BatchUpdated`, its slot, its
/// sub-orders with fills settled, what they received (base by its bids, quote by its asks, by their side before the
/// call) and the call's fee and maker part.
#[derive(Clone, Debug)]
pub struct BatchSettleRow {
    /// The block.
    pub block_number: u64,
    /// The `BatchUpdated`'s log index.
    pub log_index: u32,
    /// The block's time, unix seconds.
    pub block_time: u64,
    /// The transaction.
    pub tx_hash: B256,
    /// The market.
    pub market_id: MarketId,
    /// The version.
    pub version: VersionNo,
    /// The slot.
    pub slot: Slot,
    /// Its sub-orders with `filled_paid > 0`.
    pub orders: u32,
    /// Σ `proceeds` of its rows whose side before is a bid: base wei.
    pub base: alloy_primitives::U256,
    /// Σ `proceeds` of its rows whose side before is an ask: quote wei.
    pub quote: alloy_primitives::U256,
    /// The call's settled fees, quote wei.
    pub fee: alloy_primitives::U256,
    /// The call's maker part, quote wei.
    pub maker_part: alloy_primitives::U256,
}

/// The owner's batch calls at or below `(block, log_index)` with an `order_events` row of `filled_paid > 0`, newest
/// first.
pub async fn batch_settles(
    conn: &mut PgConnection,
    source: &Source,
    at_most: (i64, i32),
) -> Result<Vec<BatchSettleRow>, StoreError> {
    let rows = sqlx::query!(
        r#"SELECT b.block_number, b.log_index, extract(epoch FROM b.block_time)::bigint AS "block_time!", b.tx_hash,
                  b.market_id, b.version, b.slot, b.fee::text AS "fee!", b.maker_part::text AS "maker_part!",
                  e.orders AS "orders!", e.base::text AS "base!", e.quote::text AS "quote!"
             FROM (SELECT o.block_number, o.log_index, o.block_time, count(*) AS orders,
                          coalesce(sum(o.proceeds) FILTER (WHERE o.is_bid_before), 0) AS base,
                          coalesce(sum(o.proceeds) FILTER (WHERE NOT o.is_bid_before), 0) AS quote
                     FROM order_events o
                    WHERE o.dep = $1 AND o.owner = $2 AND o.kind >= 10 AND o.filled_paid > 0
                      AND ($3::bigint[] IS NULL OR o.market_id = ANY($3))
                      AND (o.block_number, o.log_index) <= ($4, $5) AND o.block_number >= $6
                    GROUP BY o.block_number, o.log_index, o.block_time
                    ORDER BY o.block_number DESC, o.log_index DESC LIMIT $7) e
             JOIN batch_updates b ON b.dep = $1 AND b.owner = $2 AND b.block_number = e.block_number
                                 AND b.log_index = e.log_index AND b.block_time = e.block_time
            ORDER BY b.block_number DESC, b.log_index DESC"#,
        source.dep,
        source.owner.as_slice(),
        source.markets.as_deref(),
        at_most.0,
        at_most.1,
        source.floor,
        source.limit,
    )
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter()
        .map(|r| {
            Ok(BatchSettleRow {
                block_number: unsigned(r.block_number, "block_number")?,
                log_index: narrow(r.log_index, "log_index")?,
                block_time: unsigned(r.block_time, "block_time")?,
                tx_hash: parse_word(&r.tx_hash, "tx_hash")?,
                market_id: market(r.market_id)?,
                version: version(r.version)?,
                slot: slot(r.slot)?,
                orders: narrow(r.orders, "orders")?,
                base: parse_amount(&r.base, "proceeds")?,
                quote: parse_amount(&r.quote, "proceeds")?,
                fee: parse_amount(&r.fee, "fee")?,
                maker_part: parse_amount(&r.maker_part, "maker_part")?,
            })
        })
        .collect()
}

/// `flip_pair_events.kind` read back (SCHEMA.md 4.9).
fn pair_event_kind(code: i16) -> Result<PairEventKind, StoreError> {
    match code {
        0 => Ok(PairEventKind::Hosted),
        1 => Ok(PairEventKind::Updated),
        2 => Ok(PairEventKind::Moved),
        3 => Ok(PairEventKind::Cancelled),
        other => Err(StoreError::Column("kind", other.to_string())),
    }
}

/// The owner's `flip_pair_events` rows of `kinds` (their codes) at or below `(block, log_index)`, newest first.
pub async fn pair_events(
    conn: &mut PgConnection,
    source: &Source,
    kinds: &[i16],
    at_most: (i64, i32),
) -> Result<Vec<FlipPairEventRow>, StoreError> {
    let rows = sqlx::query!(
        r#"SELECT block_number, log_index, extract(epoch FROM block_time)::bigint AS "block_time!", tx_hash, strategy,
                  clone, owner, pair_id, kind, market_id, version, bid_pos, ask_pos, bid_tick, ask_tick,
                  bid_amount::text AS "bid_amount!", ask_amount::text AS "ask_amount!"
             FROM flip_pair_events
            WHERE dep = $1 AND owner = $2 AND kind = ANY($3) AND ($4::bigint[] IS NULL OR market_id = ANY($4))
              AND (block_number, log_index) <= ($5, $6) AND block_number >= $7
            ORDER BY block_number DESC, log_index DESC LIMIT $8"#,
        source.dep,
        source.owner.as_slice(),
        kinds,
        source.markets.as_deref(),
        at_most.0,
        at_most.1,
        source.floor,
        source.limit,
    )
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter()
        .map(|r| {
            Ok(FlipPairEventRow {
                block_number: unsigned(r.block_number, "block_number")?,
                log_index: narrow(r.log_index, "log_index")?,
                block_time: unsigned(r.block_time, "block_time")?,
                tx_hash: parse_word(&r.tx_hash, "tx_hash")?,
                strategy: parse_address(&r.strategy, "strategy")?,
                clone: parse_address(&r.clone, "clone")?,
                owner: parse_address(&r.owner, "owner")?,
                pair_id: narrow(r.pair_id, "pair_id")?,
                kind: pair_event_kind(r.kind)?,
                market_id: market(r.market_id)?,
                version: version(r.version)?,
                bid_pos: position(r.bid_pos)?,
                ask_pos: position(r.ask_pos)?,
                bid_tick: tick(r.bid_tick, "bid_tick")?,
                ask_tick: tick(r.ask_tick, "ask_tick")?,
                bid_amount: parse_amount(&r.bid_amount, "bid_amount")?,
                ask_amount: parse_amount(&r.ask_amount, "ask_amount")?,
            })
        })
        .collect()
}
