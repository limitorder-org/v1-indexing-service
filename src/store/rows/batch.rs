//! `batch_slots` and `batch_orders` (SCHEMA.md 3.6): a slot's two words as the chain holds them, and one row per
//! sub-order incarnation. Like `pool_orders`, a newer incarnation is a new row; a row is deleted only by a rollback, by
//! its full primary key (SCHEMA.md 6).

use alloy_primitives::Address;
use olobook_core::protocol::ids::{MarketId, Slot, VersionNo};
use olobook_core::state::tables::rows::{BatchOrderRow, BatchSlotRow};
use sqlx::PgConnection;

use crate::store::StoreError;
use crate::store::columns::{address, amount, big, code, int, word, word_of};

/// The primary key of a `batch_slots` row, without `dep`.
pub type SlotKey = (MarketId, VersionNo, Address, Slot);
/// The primary key of a `batch_orders` row, without `dep`.
pub type BatchKey = (MarketId, VersionNo, Address, Slot, u8, u32);

/// Upserts `batch_slots` rows.
pub async fn upsert_slots(
    conn: &mut PgConnection,
    dep: i16,
    rows: &[BatchSlotRow],
) -> Result<(), StoreError> {
    if rows.is_empty() {
        return Ok(());
    }
    let market: Vec<i64> = rows.iter().map(|r| i64::from(r.market_id.0)).collect();
    let version: Vec<i32> = rows.iter().map(|r| i32::from(r.version.0)).collect();
    let maker: Vec<Vec<u8>> = rows.iter().map(|r| address(r.maker)).collect();
    let slot: Vec<i32> = rows.iter().map(|r| i32::from(r.slot.0)).collect();
    let main: Vec<Vec<u8>> = rows.iter().map(|r| word_of(r.word)).collect();
    let set: Vec<Vec<u8>> = rows.iter().map(|r| word_of(r.set)).collect();
    let count = rows
        .iter()
        .map(|r| int(r.update_count, "update_count"))
        .collect::<Result<Vec<_>, _>>()?;
    sqlx::query!(
        "INSERT INTO batch_slots (dep, market_id, version, maker, slot, word, set, update_count)
         SELECT $1, u.* FROM UNNEST($2::bigint[], $3::integer[], $4::bytea[], $5::integer[], $6::bytea[], $7::bytea[],
                                    $8::integer[]) AS u(market_id, version, maker, slot, word, set, update_count)
         ON CONFLICT (dep, market_id, version, maker, slot) DO UPDATE SET (word, set, update_count) =
           (EXCLUDED.word, EXCLUDED.set, EXCLUDED.update_count)",
        dep, &market, &version, &maker, &slot, &main, &set, &count,
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Deletes `batch_slots` rows.
pub async fn delete_slots(
    conn: &mut PgConnection,
    dep: i16,
    keys: &[SlotKey],
) -> Result<(), StoreError> {
    if keys.is_empty() {
        return Ok(());
    }
    let market: Vec<i64> = keys.iter().map(|k| i64::from(k.0.0)).collect();
    let version: Vec<i32> = keys.iter().map(|k| i32::from(k.1.0)).collect();
    let maker: Vec<Vec<u8>> = keys.iter().map(|k| address(k.2)).collect();
    let slot: Vec<i32> = keys.iter().map(|k| i32::from(k.3.0)).collect();
    sqlx::query!(
        "DELETE FROM batch_slots s USING UNNEST($2::bigint[], $3::integer[], $4::bytea[], $5::integer[]) AS u(m, v, k, s)
          WHERE s.dep = $1 AND s.market_id = u.m AND s.version = u.v AND s.maker = u.k AND s.slot = u.s",
        dep, &market, &version, &maker, &slot,
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// The rows as columns, in DDL order.
#[derive(Default)]
struct Columns {
    market: Vec<i64>,
    version: Vec<i32>,
    maker: Vec<Vec<u8>>,
    slot: Vec<i32>,
    idx: Vec<i16>,
    incarnation: Vec<i32>,
    owner: Vec<Vec<u8>>,
    is_bid: Vec<bool>,
    tick: Vec<i32>,
    q: Vec<i16>,
    placed_tick: Vec<i32>,
    amounts: [Vec<String>; 10],
    status: Vec<i16>,
    modifications: Vec<i32>,
    queue_block: Vec<Option<i64>>,
    queue_log: Vec<Option<i32>>,
    queue_sub: Vec<Option<i32>>,
    crossing: Vec<Option<bool>>,
    created_block: Vec<i64>,
    created_log: Vec<i32>,
    created_tx: Vec<Vec<u8>>,
    created_time: Vec<i64>,
    closed_block: Vec<Option<i64>>,
    closed_log: Vec<Option<i32>>,
    closed_time: Vec<Option<i64>>,
    fill_block: Vec<Option<i64>>,
    fill_log: Vec<Option<i32>>,
    fill_sub: Vec<Option<i32>>,
    fill_time: Vec<Option<i64>>,
    fill_tx: Vec<Option<Vec<u8>>>,
}

fn opt_big(value: Option<u64>, column: &'static str) -> Result<Option<i64>, StoreError> {
    value.map(|v| big(v, column)).transpose()
}

fn opt_int(value: Option<u32>, column: &'static str) -> Result<Option<i32>, StoreError> {
    value.map(|v| int(v, column)).transpose()
}

impl Columns {
    fn push(&mut self, r: &BatchOrderRow) -> Result<(), StoreError> {
        self.market.push(i64::from(r.market_id.0));
        self.version.push(i32::from(r.version.0));
        self.maker.push(address(r.maker));
        self.slot.push(i32::from(r.slot.0));
        self.idx.push(i16::from(r.idx));
        self.incarnation.push(int(r.incarnation, "incarnation")?);
        self.owner.push(address(r.owner));
        self.is_bid.push(r.is_bid);
        self.tick.push(int(r.tick.0, "tick")?);
        self.q.push(i16::from(r.q));
        self.placed_tick.push(int(r.placed_tick.0, "placed_tick")?);
        let values = [
            r.placed_amount,
            r.open,
            r.unclaimed,
            r.filled_total,
            r.claimed_total,
            r.proceeds_base_total,
            r.proceeds_quote_total,
            r.refunded_base_total,
            r.refunded_quote_total,
            r.maker_part_total,
        ];
        for (column, value) in self.amounts.iter_mut().zip(values) {
            column.push(amount(value));
        }
        self.status.push(code(&r.status)?);
        self.modifications
            .push(int(r.modifications, "modifications")?);
        self.queue_block
            .push(opt_big(r.queue_block, "queue_block")?);
        self.queue_log
            .push(opt_int(r.queue_log_index, "queue_log_index")?);
        self.queue_sub
            .push(opt_int(r.queue_sub_index, "queue_sub_index")?);
        self.crossing.push(r.crossing);
        self.created_block
            .push(big(r.created_block, "created_block")?);
        self.created_log
            .push(int(r.created_log_index, "created_log_index")?);
        self.created_tx.push(word(r.created_tx));
        self.created_time.push(big(r.created_time, "created_time")?);
        self.closed_block
            .push(opt_big(r.closed_block, "closed_block")?);
        self.closed_log
            .push(opt_int(r.closed_log_index, "closed_log_index")?);
        self.closed_time
            .push(opt_big(r.closed_time, "closed_time")?);
        self.fill_block
            .push(opt_big(r.last_fill_block, "last_fill_block")?);
        self.fill_log
            .push(opt_int(r.last_fill_log_index, "last_fill_log_index")?);
        self.fill_sub
            .push(opt_int(r.last_fill_sub_index, "last_fill_sub_index")?);
        self.fill_time
            .push(opt_big(r.last_fill_time, "last_fill_time")?);
        self.fill_tx.push(r.last_fill_tx.map(word));
        Ok(())
    }
}

/// Upserts `batch_orders` rows.
pub async fn upsert_orders(
    conn: &mut PgConnection,
    dep: i16,
    rows: &[BatchOrderRow],
) -> Result<(), StoreError> {
    if rows.is_empty() {
        return Ok(());
    }
    let mut c = Columns::default();
    for row in rows {
        c.push(row)?;
    }
    let [
        placed,
        open,
        unclaimed,
        filled,
        claimed,
        pb,
        pq,
        rb,
        rq,
        part,
    ] = &c.amounts;
    sqlx::query!(
        "INSERT INTO batch_orders (dep, market_id, version, maker, slot, idx, incarnation, owner, is_bid, tick, q,
             placed_tick, placed_amount, open, unclaimed, filled_total, claimed_total, proceeds_base_total,
             proceeds_quote_total, refunded_base_total, refunded_quote_total, maker_part_total, status, modifications,
             queue_block, queue_log_index, queue_sub_index, crossing, created_block, created_log_index, created_tx,
             created_time, closed_block, closed_log_index, closed_time, last_fill_block, last_fill_log_index,
             last_fill_sub_index, last_fill_time, last_fill_tx)
         SELECT $1, u.m, u.v, u.k, u.s, u.x, u.i, u.ow, u.b, u.t, u.q, u.pt, u.a1::numeric, u.a2::numeric,
                u.a3::numeric, u.a4::numeric, u.a5::numeric, u.a6::numeric, u.a7::numeric, u.a8::numeric,
                u.a9::numeric, u.a10::numeric, u.st, u.mo, u.qb, u.ql, u.qs, u.cr, u.cb, u.cl, u.ctx,
                to_timestamp(u.ct), u.xb, u.xl, to_timestamp(u.xt), u.fb, u.fl, u.fs, to_timestamp(u.ft), u.ftx
           FROM UNNEST($2::bigint[], $3::integer[], $4::bytea[], $5::integer[], $6::smallint[], $7::integer[],
                       $8::bytea[], $9::boolean[], $10::integer[], $11::smallint[], $12::integer[], $13::text[],
                       $14::text[], $15::text[], $16::text[], $17::text[], $18::text[], $19::text[], $20::text[],
                       $21::text[], $22::text[], $23::smallint[], $24::integer[], $25::bigint[], $26::integer[],
                       $27::integer[], $28::boolean[], $29::bigint[], $30::integer[], $31::bytea[], $32::bigint[],
                       $33::bigint[], $34::integer[], $35::bigint[], $36::bigint[], $37::integer[], $38::integer[],
                       $39::bigint[], $40::bytea[])
             AS u(m, v, k, s, x, i, ow, b, t, q, pt, a1, a2, a3, a4, a5, a6, a7, a8, a9, a10, st, mo, qb, ql, qs, cr,
                  cb, cl, ctx, ct, xb, xl, xt, fb, fl, fs, ft, ftx)
         ON CONFLICT (dep, market_id, version, maker, slot, idx, incarnation) DO UPDATE SET
           (owner, is_bid, tick, q, placed_tick, placed_amount, open, unclaimed, filled_total, claimed_total,
            proceeds_base_total, proceeds_quote_total, refunded_base_total, refunded_quote_total, maker_part_total,
            status, modifications, queue_block, queue_log_index, queue_sub_index, crossing, created_block,
            created_log_index, created_tx, created_time, closed_block, closed_log_index, closed_time,
            last_fill_block, last_fill_log_index, last_fill_sub_index, last_fill_time, last_fill_tx) =
           (EXCLUDED.owner, EXCLUDED.is_bid, EXCLUDED.tick, EXCLUDED.q, EXCLUDED.placed_tick, EXCLUDED.placed_amount,
            EXCLUDED.open, EXCLUDED.unclaimed, EXCLUDED.filled_total, EXCLUDED.claimed_total,
            EXCLUDED.proceeds_base_total, EXCLUDED.proceeds_quote_total, EXCLUDED.refunded_base_total,
            EXCLUDED.refunded_quote_total, EXCLUDED.maker_part_total, EXCLUDED.status, EXCLUDED.modifications,
            EXCLUDED.queue_block, EXCLUDED.queue_log_index, EXCLUDED.queue_sub_index, EXCLUDED.crossing,
            EXCLUDED.created_block, EXCLUDED.created_log_index, EXCLUDED.created_tx, EXCLUDED.created_time,
            EXCLUDED.closed_block, EXCLUDED.closed_log_index, EXCLUDED.closed_time, EXCLUDED.last_fill_block,
            EXCLUDED.last_fill_log_index, EXCLUDED.last_fill_sub_index, EXCLUDED.last_fill_time,
            EXCLUDED.last_fill_tx)",
        dep, &c.market, &c.version, &c.maker, &c.slot, &c.idx, &c.incarnation, &c.owner, &c.is_bid, &c.tick, &c.q,
        &c.placed_tick, placed, open, unclaimed, filled, claimed, pb, pq, rb, rq, part, &c.status, &c.modifications,
        &c.queue_block as &[Option<i64>], &c.queue_log as &[Option<i32>], &c.queue_sub as &[Option<i32>],
        &c.crossing as &[Option<bool>], &c.created_block, &c.created_log, &c.created_tx, &c.created_time,
        &c.closed_block as &[Option<i64>], &c.closed_log as &[Option<i32>], &c.closed_time as &[Option<i64>],
        &c.fill_block as &[Option<i64>], &c.fill_log as &[Option<i32>], &c.fill_sub as &[Option<i32>],
        &c.fill_time as &[Option<i64>], &c.fill_tx as &[Option<Vec<u8>>],
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Deletes `batch_orders` rows by their full primary key, incarnation included.
pub async fn delete_orders(
    conn: &mut PgConnection,
    dep: i16,
    keys: &[BatchKey],
) -> Result<(), StoreError> {
    if keys.is_empty() {
        return Ok(());
    }
    let market: Vec<i64> = keys.iter().map(|k| i64::from(k.0.0)).collect();
    let version: Vec<i32> = keys.iter().map(|k| i32::from(k.1.0)).collect();
    let maker: Vec<Vec<u8>> = keys.iter().map(|k| address(k.2)).collect();
    let slot: Vec<i32> = keys.iter().map(|k| i32::from(k.3.0)).collect();
    let idx: Vec<i16> = keys.iter().map(|k| i16::from(k.4)).collect();
    let incarnation = keys
        .iter()
        .map(|k| int(k.5, "incarnation"))
        .collect::<Result<Vec<_>, _>>()?;
    sqlx::query!(
        "DELETE FROM batch_orders o
          USING UNNEST($2::bigint[], $3::integer[], $4::bytea[], $5::integer[], $6::smallint[], $7::integer[])
             AS u(m, v, k, s, x, i)
          WHERE o.dep = $1 AND o.market_id = u.m AND o.version = u.v AND o.maker = u.k AND o.slot = u.s
            AND o.idx = u.x AND o.incarnation = u.i",
        dep, &market, &version, &maker, &slot, &idx, &incarnation,
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}
