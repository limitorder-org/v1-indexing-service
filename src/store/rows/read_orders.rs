//! `pool_orders`, `batch_slots` and `batch_orders` read back (STATE.md 7 steps 2 and 3; SCHEMA.md 3.5, 3.6): each
//! position's row of the highest incarnation, each slot, and each slot index's row of the highest incarnation.

use olobook_core::state::encoding::decode;
use olobook_core::state::tables::rows::{BatchOrderRow, BatchSlotRow, PoolOrderRow};
use sqlx::PgConnection;

use super::read::{market, option_address, position, slot, tick, version};
use crate::store::StoreError;
use crate::store::columns::{
    narrow, parse_address, parse_amount, parse_code, parse_word, parse_word_of, unsigned,
};

/// A `pool_orders` row as the query reads it.
pub(super) struct PoolRecord {
    pub(super) market_id: i64,
    pub(super) version: i32,
    pub(super) pos: i64,
    pub(super) incarnation: i32,
    pub(super) maker: Vec<u8>,
    pub(super) owner: Vec<u8>,
    pub(super) is_bid: bool,
    pub(super) tick: i32,
    pub(super) q: i16,
    pub(super) placed_tick: i32,
    pub(super) placed_amount: String,
    pub(super) open: String,
    pub(super) unclaimed: String,
    pub(super) filled_total: String,
    pub(super) claimed_total: String,
    pub(super) proceeds_base_total: String,
    pub(super) proceeds_quote_total: String,
    pub(super) refunded_base_total: String,
    pub(super) refunded_quote_total: String,
    pub(super) maker_part_total: String,
    pub(super) status: i16,
    pub(super) modifications: i32,
    pub(super) queue_block: Option<i64>,
    pub(super) queue_log_index: Option<i32>,
    pub(super) queue_sub_index: Option<i32>,
    pub(super) crossing: Option<bool>,
    pub(super) svt_best_tick: Option<i32>,
    pub(super) svt_walk_base: Option<String>,
    pub(super) svt_walk_quote_num: Option<String>,
    pub(super) svt_walk_quote_exp: Option<i16>,
    pub(super) created_block: i64,
    pub(super) created_log_index: i32,
    pub(super) created_sub_index: i32,
    pub(super) created_tx: Vec<u8>,
    pub(super) created_time: i64,
    pub(super) closed_block: Option<i64>,
    pub(super) closed_log_index: Option<i32>,
    pub(super) closed_time: Option<i64>,
    pub(super) last_fill_block: Option<i64>,
    pub(super) last_fill_log_index: Option<i32>,
    pub(super) last_fill_sub_index: Option<i32>,
    pub(super) last_fill_time: Option<i64>,
    pub(super) last_fill_tx: Option<Vec<u8>>,
    pub(super) pair_strategy: Option<Vec<u8>>,
    pub(super) pair_id: Option<i64>,
}

/// A `batch_orders` row as the query reads it.
pub(super) struct BatchRecord {
    pub(super) market_id: i64,
    pub(super) version: i32,
    pub(super) maker: Vec<u8>,
    pub(super) slot: i32,
    pub(super) idx: i16,
    pub(super) incarnation: i32,
    pub(super) owner: Vec<u8>,
    pub(super) is_bid: bool,
    pub(super) tick: i32,
    pub(super) q: i16,
    pub(super) placed_tick: i32,
    pub(super) placed_amount: String,
    pub(super) open: String,
    pub(super) unclaimed: String,
    pub(super) filled_total: String,
    pub(super) claimed_total: String,
    pub(super) proceeds_base_total: String,
    pub(super) proceeds_quote_total: String,
    pub(super) refunded_base_total: String,
    pub(super) refunded_quote_total: String,
    pub(super) maker_part_total: String,
    pub(super) status: i16,
    pub(super) modifications: i32,
    pub(super) queue_block: Option<i64>,
    pub(super) queue_log_index: Option<i32>,
    pub(super) queue_sub_index: Option<i32>,
    pub(super) crossing: Option<bool>,
    pub(super) created_block: i64,
    pub(super) created_log_index: i32,
    pub(super) created_tx: Vec<u8>,
    pub(super) created_time: i64,
    pub(super) closed_block: Option<i64>,
    pub(super) closed_log_index: Option<i32>,
    pub(super) closed_time: Option<i64>,
    pub(super) last_fill_block: Option<i64>,
    pub(super) last_fill_log_index: Option<i32>,
    pub(super) last_fill_sub_index: Option<i32>,
    pub(super) last_fill_time: Option<i64>,
    pub(super) last_fill_tx: Option<Vec<u8>>,
}

/// Each position's `pool_orders` row of the highest incarnation (STATE.md 7 step 2).
pub(super) async fn pool_orders(
    conn: &mut PgConnection,
    dep: i16,
) -> Result<Vec<PoolOrderRow>, StoreError> {
    let rows = sqlx::query_as!(
        PoolRecord,
        r#"SELECT DISTINCT ON (market_id, version, pos)
                  market_id, version, pos, incarnation, maker, owner, is_bid, tick, q, placed_tick,
                  placed_amount::text AS "placed_amount!", open::text AS "open!", unclaimed::text AS "unclaimed!",
                  filled_total::text AS "filled_total!", claimed_total::text AS "claimed_total!",
                  proceeds_base_total::text AS "proceeds_base_total!",
                  proceeds_quote_total::text AS "proceeds_quote_total!",
                  refunded_base_total::text AS "refunded_base_total!",
                  refunded_quote_total::text AS "refunded_quote_total!", maker_part_total::text AS "maker_part_total!",
                  status, modifications, queue_block, queue_log_index, queue_sub_index, crossing,
                  svt_best_tick, svt_walk_base::text AS svt_walk_base, svt_walk_quote_num::text AS svt_walk_quote_num,
                  svt_walk_quote_exp, created_block, created_log_index, created_sub_index, created_tx,
                  extract(epoch FROM created_time)::bigint AS "created_time!", closed_block, closed_log_index,
                  extract(epoch FROM closed_time)::bigint AS closed_time, last_fill_block, last_fill_log_index,
                  last_fill_sub_index, extract(epoch FROM last_fill_time)::bigint AS last_fill_time, last_fill_tx,
                  pair_strategy, pair_id
             FROM pool_orders WHERE dep = $1 ORDER BY market_id, version, pos, incarnation DESC"#,
        dep
    )
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter().map(pool_orders_of).collect()
}

/// A `pool_orders` row as the core holds it.
pub(super) fn pool_orders_of(r: PoolRecord) -> Result<PoolOrderRow, StoreError> {
    Ok(PoolOrderRow {
        market_id: market(r.market_id)?,
        version: version(r.version)?,
        pos: position(r.pos)?,
        incarnation: narrow(r.incarnation, "incarnation")?,
        maker: parse_address(&r.maker, "maker")?,
        owner: parse_address(&r.owner, "owner")?,
        is_bid: r.is_bid,
        tick: tick(r.tick, "tick")?,
        q: narrow(r.q, "q")?,
        placed_tick: tick(r.placed_tick, "placed_tick")?,
        placed_amount: parse_amount(&r.placed_amount, "placed_amount")?,
        open: parse_amount(&r.open, "open")?,
        unclaimed: parse_amount(&r.unclaimed, "unclaimed")?,
        filled_total: parse_amount(&r.filled_total, "filled_total")?,
        claimed_total: parse_amount(&r.claimed_total, "claimed_total")?,
        proceeds_base_total: parse_amount(&r.proceeds_base_total, "proceeds_base_total")?,
        proceeds_quote_total: parse_amount(&r.proceeds_quote_total, "proceeds_quote_total")?,
        refunded_base_total: parse_amount(&r.refunded_base_total, "refunded_base_total")?,
        refunded_quote_total: parse_amount(&r.refunded_quote_total, "refunded_quote_total")?,
        maker_part_total: parse_amount(&r.maker_part_total, "maker_part_total")?,
        status: parse_code(r.status, "status")?,
        modifications: narrow(r.modifications, "modifications")?,
        queue_block: opt_u64(r.queue_block, "queue_block")?,
        queue_log_index: opt_narrow(r.queue_log_index, "queue_log_index")?,
        queue_sub_index: opt_narrow(r.queue_sub_index, "queue_sub_index")?,
        crossing: r.crossing,
        svt_best_tick: r
            .svt_best_tick
            .map(|t| tick(t, "svt_best_tick"))
            .transpose()?,
        svt_walk_base: r
            .svt_walk_base
            .map(|a| parse_amount(&a, "svt_walk_base"))
            .transpose()?,
        svt_walk_quote_num: r.svt_walk_quote_num.map(|n| big_number(&n)).transpose()?,
        svt_walk_quote_exp: opt_narrow(r.svt_walk_quote_exp, "svt_walk_quote_exp")?,
        created_block: unsigned(r.created_block, "created_block")?,
        created_log_index: narrow(r.created_log_index, "created_log_index")?,
        created_sub_index: narrow(r.created_sub_index, "created_sub_index")?,
        created_tx: parse_word(&r.created_tx, "created_tx")?,
        created_time: unsigned(r.created_time, "created_time")?,
        closed_block: opt_u64(r.closed_block, "closed_block")?,
        closed_log_index: opt_narrow(r.closed_log_index, "closed_log_index")?,
        closed_time: opt_u64(r.closed_time, "closed_time")?,
        last_fill_block: opt_u64(r.last_fill_block, "last_fill_block")?,
        last_fill_log_index: opt_narrow(r.last_fill_log_index, "last_fill_log_index")?,
        last_fill_sub_index: opt_narrow(r.last_fill_sub_index, "last_fill_sub_index")?,
        last_fill_time: opt_u64(r.last_fill_time, "last_fill_time")?,
        last_fill_tx: r
            .last_fill_tx
            .map(|h| parse_word(&h, "last_fill_tx"))
            .transpose()?,
        pair_strategy: option_address(r.pair_strategy, "pair_strategy")?,
        pair_id: r.pair_id.map(|p| narrow(p, "pair_id")).transpose()?,
    })
}

/// An unbounded decimal (`svt_walk_quote_num`, ALGORITHMS.md 8.2) as the core's big unsigned integer: its decimal
/// digits turned into minimal big-endian bytes, decoded from the canonical encoding (STATE.md 8.1: `u32` length,
/// then the bytes).
fn big_number<T: olobook_core::state::encoding::Decode>(text: &str) -> Result<T, StoreError> {
    let bad = || {
        StoreError::Column(
            "svt_walk_quote_num",
            format!("{text} is no unsigned integer"),
        )
    };
    let mut bytes: Vec<u8> = Vec::new(); // big-endian, minimal
    for digit in text.chars() {
        let digit = digit.to_digit(10).ok_or_else(bad)?;
        let mut carry = digit;
        for byte in bytes.iter_mut().rev() {
            // byte × 10 + carry stays below 2,560 + 10: no u32 bound is near
            let value = u32::from(*byte).saturating_mul(10).saturating_add(carry);
            *byte = u8::try_from(value & 0xff).map_err(|_| bad())?;
            carry = value >> 8;
        }
        while carry > 0 {
            bytes.insert(0, u8::try_from(carry & 0xff).map_err(|_| bad())?);
            carry >>= 8;
        }
    }
    while bytes.first() == Some(&0) {
        bytes.remove(0);
    }
    let mut canonical = u32::try_from(bytes.len())
        .map_err(|_| bad())?
        .to_be_bytes()
        .to_vec();
    canonical.extend_from_slice(&bytes);
    decode(&canonical).map_err(|_| bad())
}

/// Every `batch_slots` row of `dep`.
pub(super) async fn batch_slots(
    conn: &mut PgConnection,
    dep: i16,
) -> Result<Vec<BatchSlotRow>, StoreError> {
    let rows = sqlx::query!(
        r#"SELECT market_id, version, maker, slot, word, set, update_count FROM batch_slots WHERE dep = $1
            ORDER BY market_id, version, maker, slot"#,
        dep
    )
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter()
        .map(|r| {
            Ok(BatchSlotRow {
                market_id: market(r.market_id)?,
                version: version(r.version)?,
                maker: parse_address(&r.maker, "maker")?,
                slot: slot(r.slot)?,
                word: parse_word_of(&r.word, "word")?,
                set: parse_word_of(&r.set, "set")?,
                update_count: narrow(r.update_count, "update_count")?,
            })
        })
        .collect()
}

/// Each slot index's `batch_orders` row of the highest incarnation (STATE.md 7 step 3).
pub(super) async fn batch_orders(
    conn: &mut PgConnection,
    dep: i16,
) -> Result<Vec<BatchOrderRow>, StoreError> {
    let rows = sqlx::query_as!(
        BatchRecord,
        r#"SELECT DISTINCT ON (market_id, version, maker, slot, idx)
                  market_id, version, maker, slot, idx, incarnation, owner, is_bid, tick, q, placed_tick,
                  placed_amount::text AS "placed_amount!", open::text AS "open!", unclaimed::text AS "unclaimed!",
                  filled_total::text AS "filled_total!", claimed_total::text AS "claimed_total!",
                  proceeds_base_total::text AS "proceeds_base_total!",
                  proceeds_quote_total::text AS "proceeds_quote_total!",
                  refunded_base_total::text AS "refunded_base_total!",
                  refunded_quote_total::text AS "refunded_quote_total!", maker_part_total::text AS "maker_part_total!",
                  status, modifications, queue_block, queue_log_index, queue_sub_index, crossing, created_block,
                  created_log_index, created_tx, extract(epoch FROM created_time)::bigint AS "created_time!",
                  closed_block, closed_log_index, extract(epoch FROM closed_time)::bigint AS closed_time,
                  last_fill_block, last_fill_log_index, last_fill_sub_index,
                  extract(epoch FROM last_fill_time)::bigint AS last_fill_time, last_fill_tx
             FROM batch_orders WHERE dep = $1 ORDER BY market_id, version, maker, slot, idx, incarnation DESC"#,
        dep
    )
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter().map(batch_orders_of).collect()
}

/// A `batch_orders` row as the core holds it.
pub(super) fn batch_orders_of(r: BatchRecord) -> Result<BatchOrderRow, StoreError> {
    Ok(BatchOrderRow {
        market_id: market(r.market_id)?,
        version: version(r.version)?,
        maker: parse_address(&r.maker, "maker")?,
        slot: slot(r.slot)?,
        idx: narrow(r.idx, "idx")?,
        incarnation: narrow(r.incarnation, "incarnation")?,
        owner: parse_address(&r.owner, "owner")?,
        is_bid: r.is_bid,
        tick: tick(r.tick, "tick")?,
        q: narrow(r.q, "q")?,
        placed_tick: tick(r.placed_tick, "placed_tick")?,
        placed_amount: parse_amount(&r.placed_amount, "placed_amount")?,
        open: parse_amount(&r.open, "open")?,
        unclaimed: parse_amount(&r.unclaimed, "unclaimed")?,
        filled_total: parse_amount(&r.filled_total, "filled_total")?,
        claimed_total: parse_amount(&r.claimed_total, "claimed_total")?,
        proceeds_base_total: parse_amount(&r.proceeds_base_total, "proceeds_base_total")?,
        proceeds_quote_total: parse_amount(&r.proceeds_quote_total, "proceeds_quote_total")?,
        refunded_base_total: parse_amount(&r.refunded_base_total, "refunded_base_total")?,
        refunded_quote_total: parse_amount(&r.refunded_quote_total, "refunded_quote_total")?,
        maker_part_total: parse_amount(&r.maker_part_total, "maker_part_total")?,
        status: parse_code(r.status, "status")?,
        modifications: narrow(r.modifications, "modifications")?,
        queue_block: opt_u64(r.queue_block, "queue_block")?,
        queue_log_index: opt_narrow(r.queue_log_index, "queue_log_index")?,
        queue_sub_index: opt_narrow(r.queue_sub_index, "queue_sub_index")?,
        crossing: r.crossing,
        created_block: unsigned(r.created_block, "created_block")?,
        created_log_index: narrow(r.created_log_index, "created_log_index")?,
        created_tx: parse_word(&r.created_tx, "created_tx")?,
        created_time: unsigned(r.created_time, "created_time")?,
        closed_block: opt_u64(r.closed_block, "closed_block")?,
        closed_log_index: opt_narrow(r.closed_log_index, "closed_log_index")?,
        closed_time: opt_u64(r.closed_time, "closed_time")?,
        last_fill_block: opt_u64(r.last_fill_block, "last_fill_block")?,
        last_fill_log_index: opt_narrow(r.last_fill_log_index, "last_fill_log_index")?,
        last_fill_sub_index: opt_narrow(r.last_fill_sub_index, "last_fill_sub_index")?,
        last_fill_time: opt_u64(r.last_fill_time, "last_fill_time")?,
        last_fill_tx: r
            .last_fill_tx
            .map(|h| parse_word(&h, "last_fill_tx"))
            .transpose()?,
    })
}

/// A nullable `bigint` read back as `u64`.
fn opt_u64(value: Option<i64>, column: &'static str) -> Result<Option<u64>, StoreError> {
    value.map(|value| unsigned(value, column)).transpose()
}

/// A nullable integer read back as the narrower unsigned type the core holds.
fn opt_narrow<T: TryFrom<i64>>(
    value: Option<impl Into<i64>>,
    column: &'static str,
) -> Result<Option<T>, StoreError> {
    value.map(|value| narrow(value, column)).transpose()
}
