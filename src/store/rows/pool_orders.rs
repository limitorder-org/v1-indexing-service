//! `pool_orders` (SCHEMA.md 3.5): one row per incarnation. A newer incarnation is a new row beside the older ones; a
//! row is deleted only by a rollback, by its full primary key, incarnation included (SCHEMA.md 6).

use olobook_core::protocol::ids::{MarketId, Pos, VersionNo};
use olobook_core::state::tables::rows::PoolOrderRow;
use sqlx::PgConnection;

use crate::store::StoreError;
use crate::store::columns::{address, amount, big, code, int, word};

/// The primary key of a `pool_orders` row, without `dep`.
pub type PoolKey = (MarketId, VersionNo, Pos, u32);

/// The rows as columns, in DDL order.
#[derive(Default)]
struct Columns {
    market: Vec<i64>,
    version: Vec<i32>,
    pos: Vec<i64>,
    incarnation: Vec<i32>,
    maker: Vec<Vec<u8>>,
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
    svt_best_tick: Vec<Option<i32>>,
    svt_walk_base: Vec<Option<String>>,
    svt_num: Vec<Option<String>>,
    svt_exp: Vec<Option<i16>>,
    created_block: Vec<i64>,
    created_time: Vec<i64>,
    created_log: Vec<i32>,
    created_sub: Vec<i32>,
    created_tx: Vec<Vec<u8>>,
    closed_block: Vec<Option<i64>>,
    closed_log: Vec<Option<i32>>,
    closed_time: Vec<Option<i64>>,
    fill_block: Vec<Option<i64>>,
    fill_log: Vec<Option<i32>>,
    fill_sub: Vec<Option<i32>>,
    fill_time: Vec<Option<i64>>,
    fill_tx: Vec<Option<Vec<u8>>>,
    pair_strategy: Vec<Option<Vec<u8>>>,
    pair_id: Vec<Option<i64>>,
}

fn opt_big(value: Option<u64>, column: &'static str) -> Result<Option<i64>, StoreError> {
    value.map(|v| big(v, column)).transpose()
}

fn opt_int(value: Option<u32>, column: &'static str) -> Result<Option<i32>, StoreError> {
    value.map(|v| int(v, column)).transpose()
}

impl Columns {
    fn push(&mut self, r: &PoolOrderRow) -> Result<(), StoreError> {
        self.market.push(i64::from(r.market_id.0));
        self.version.push(i32::from(r.version.0));
        self.pos.push(i64::from(r.pos.0));
        self.incarnation.push(int(r.incarnation, "incarnation")?);
        self.maker.push(address(r.maker));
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
        self.svt_best_tick
            .push(opt_int(r.svt_best_tick.map(|t| t.0), "svt_best_tick")?);
        self.svt_walk_base.push(r.svt_walk_base.map(amount));
        self.svt_num
            .push(r.svt_walk_quote_num.as_ref().map(ToString::to_string));
        let exp = r.svt_walk_quote_exp.map(i16::try_from).transpose();
        self.svt_exp.push(exp.map_err(|_| {
            StoreError::Column("svt_walk_quote_exp", "exceeds smallint".to_owned())
        })?);
        self.created_block
            .push(big(r.created_block, "created_block")?);
        self.created_time.push(big(r.created_time, "created_time")?);
        self.created_log
            .push(int(r.created_log_index, "created_log_index")?);
        self.created_sub
            .push(int(r.created_sub_index, "created_sub_index")?);
        self.created_tx.push(word(r.created_tx));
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
        self.pair_strategy.push(r.pair_strategy.map(address));
        self.pair_id.push(r.pair_id.map(i64::from));
        Ok(())
    }
}

/// Upserts `pool_orders` rows.
pub async fn upsert(
    conn: &mut PgConnection,
    dep: i16,
    rows: &[PoolOrderRow],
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
        "INSERT INTO pool_orders (dep, market_id, version, pos, incarnation, maker, owner, is_bid, tick, q, placed_tick,
             placed_amount, open, unclaimed, filled_total, claimed_total, proceeds_base_total, proceeds_quote_total,
             refunded_base_total, refunded_quote_total, maker_part_total, status, modifications, queue_block,
             queue_log_index, queue_sub_index, crossing, svt_best_tick, svt_walk_base, svt_walk_quote_num,
             svt_walk_quote_exp, created_block, created_log_index, created_sub_index, created_tx, created_time,
             closed_block, closed_log_index, closed_time, last_fill_block, last_fill_log_index, last_fill_sub_index,
             last_fill_time, last_fill_tx, pair_strategy, pair_id)
         SELECT $1, u.m, u.v, u.p, u.i, u.mk, u.ow, u.b, u.t, u.q, u.pt, u.a1::numeric, u.a2::numeric, u.a3::numeric,
                u.a4::numeric, u.a5::numeric, u.a6::numeric, u.a7::numeric, u.a8::numeric, u.a9::numeric,
                u.a10::numeric, u.st, u.mo, u.qb, u.ql, u.qs, u.cr, u.sb, u.sw::numeric, u.sn::numeric, u.se,
                u.cb, u.cl, u.cs, u.ctx, to_timestamp(u.ct), u.xb, u.xl, to_timestamp(u.xt), u.fb, u.fl, u.fs,
                to_timestamp(u.ft), u.ftx, u.ps, u.pi
           FROM UNNEST($2::bigint[], $3::integer[], $4::bigint[], $5::integer[], $6::bytea[], $7::bytea[],
                       $8::boolean[], $9::integer[], $10::smallint[], $11::integer[], $12::text[], $13::text[],
                       $14::text[], $15::text[], $16::text[], $17::text[], $18::text[], $19::text[], $20::text[],
                       $21::text[], $22::smallint[], $23::integer[], $24::bigint[], $25::integer[], $26::integer[],
                       $27::boolean[], $28::integer[], $29::text[], $30::text[], $31::smallint[],
                       $32::bigint[], $33::integer[], $34::integer[], $35::bytea[], $36::bigint[], $37::bigint[],
                       $38::integer[], $39::bigint[], $40::bigint[], $41::integer[], $42::integer[], $43::bigint[],
                       $44::bytea[], $45::bytea[], $46::bigint[])
             AS u(m, v, p, i, mk, ow, b, t, q, pt, a1, a2, a3, a4, a5, a6, a7, a8, a9, a10, st, mo, qb, ql, qs, cr,
                  sb, sw, sn, se, cb, cl, cs, ctx, ct, xb, xl, xt, fb, fl, fs, ft, ftx, ps, pi)
         ON CONFLICT (dep, market_id, version, pos, incarnation) DO UPDATE SET
           (maker, owner, is_bid, tick, q, placed_tick, placed_amount, open, unclaimed, filled_total, claimed_total,
            proceeds_base_total, proceeds_quote_total, refunded_base_total, refunded_quote_total, maker_part_total,
            status, modifications, queue_block, queue_log_index, queue_sub_index, crossing, svt_best_tick,
            svt_walk_base, svt_walk_quote_num, svt_walk_quote_exp, created_block, created_log_index,
            created_sub_index, created_tx, created_time, closed_block, closed_log_index, closed_time,
            last_fill_block, last_fill_log_index, last_fill_sub_index, last_fill_time, last_fill_tx, pair_strategy,
            pair_id) =
           (EXCLUDED.maker, EXCLUDED.owner, EXCLUDED.is_bid, EXCLUDED.tick, EXCLUDED.q, EXCLUDED.placed_tick,
            EXCLUDED.placed_amount, EXCLUDED.open, EXCLUDED.unclaimed, EXCLUDED.filled_total, EXCLUDED.claimed_total,
            EXCLUDED.proceeds_base_total, EXCLUDED.proceeds_quote_total, EXCLUDED.refunded_base_total,
            EXCLUDED.refunded_quote_total, EXCLUDED.maker_part_total, EXCLUDED.status, EXCLUDED.modifications,
            EXCLUDED.queue_block, EXCLUDED.queue_log_index, EXCLUDED.queue_sub_index, EXCLUDED.crossing,
            EXCLUDED.svt_best_tick, EXCLUDED.svt_walk_base, EXCLUDED.svt_walk_quote_num,
            EXCLUDED.svt_walk_quote_exp, EXCLUDED.created_block, EXCLUDED.created_log_index,
            EXCLUDED.created_sub_index, EXCLUDED.created_tx, EXCLUDED.created_time, EXCLUDED.closed_block,
            EXCLUDED.closed_log_index, EXCLUDED.closed_time, EXCLUDED.last_fill_block, EXCLUDED.last_fill_log_index,
            EXCLUDED.last_fill_sub_index, EXCLUDED.last_fill_time, EXCLUDED.last_fill_tx, EXCLUDED.pair_strategy,
            EXCLUDED.pair_id)",
        dep, &c.market, &c.version, &c.pos, &c.incarnation, &c.maker, &c.owner, &c.is_bid, &c.tick, &c.q,
        &c.placed_tick, placed, open, unclaimed, filled, claimed, pb, pq, rb, rq, part, &c.status, &c.modifications,
        &c.queue_block as &[Option<i64>], &c.queue_log as &[Option<i32>], &c.queue_sub as &[Option<i32>],
        &c.crossing as &[Option<bool>], &c.svt_best_tick as &[Option<i32>],
        &c.svt_walk_base as &[Option<String>], &c.svt_num as &[Option<String>], &c.svt_exp as &[Option<i16>],
        &c.created_block, &c.created_log, &c.created_sub, &c.created_tx, &c.created_time,
        &c.closed_block as &[Option<i64>], &c.closed_log as &[Option<i32>], &c.closed_time as &[Option<i64>],
        &c.fill_block as &[Option<i64>], &c.fill_log as &[Option<i32>], &c.fill_sub as &[Option<i32>],
        &c.fill_time as &[Option<i64>], &c.fill_tx as &[Option<Vec<u8>>],
        &c.pair_strategy as &[Option<Vec<u8>>], &c.pair_id as &[Option<i64>],
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Deletes `pool_orders` rows by their full primary key, incarnation included.
pub async fn delete(conn: &mut PgConnection, dep: i16, keys: &[PoolKey]) -> Result<(), StoreError> {
    if keys.is_empty() {
        return Ok(());
    }
    let market: Vec<i64> = keys.iter().map(|k| i64::from(k.0.0)).collect();
    let version: Vec<i32> = keys.iter().map(|k| i32::from(k.1.0)).collect();
    let pos: Vec<i64> = keys.iter().map(|k| i64::from(k.2.0)).collect();
    let incarnation = keys
        .iter()
        .map(|k| int(k.3, "incarnation"))
        .collect::<Result<Vec<_>, _>>()?;
    sqlx::query!(
        "DELETE FROM pool_orders o
          USING UNNEST($2::bigint[], $3::integer[], $4::bigint[], $5::integer[]) AS u(m, v, p, i)
          WHERE o.dep = $1 AND o.market_id = u.m AND o.version = u.v AND o.pos = u.p AND o.incarnation = u.i",
        dep, &market, &version, &pos, &incarnation,
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}
