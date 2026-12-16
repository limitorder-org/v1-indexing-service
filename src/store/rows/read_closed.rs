//! An owner's closed orders (API.md 6.2, list 6; SCHEMA.md 3.5, 3.6): the `pool_orders` and `batch_orders` rows of the
//! owner with status claimed, settled or cancelled, read by their `*_owner_closed` indexes below a key `(closedBlock,
//! closedLogIndex, createdBlock, createdLogIndex, createdSub)`, newest closed first, and turned into the core's records
//! (the fields of STATE.md 2 each row holds) so the derived layer reads them as it reads the state's; and the rebates
//! those rows were paid in some markets, summed (API.md 6.4 `lifetime.paid`), unless the deployment was imported.

use olobook_core::protocol::ids::{Ordinal, Slot};
use olobook_core::state::tables::rows::{BatchOrderRow, PoolOrderRow};
use olobook_core::state::types::{BatchOrder, Decimal, FillRef, PoolOrder, SvtReference};
use olobook_core::state::{PositionKey, SlotKey};
use sqlx::PgConnection;

use super::read_orders::{BatchRecord, PoolRecord, batch_orders_of, pool_orders_of};
use crate::store::StoreError;
use crate::store::columns::{big, int, parse_amount};

/// A closed order: a pool record or a batch sub-order, with its key.
#[derive(Clone, Debug)]
pub enum Closed {
    /// A pool record at its position.
    Pool(PositionKey, PoolOrder),
    /// A batch sub-order of its slot.
    Batch(SlotKey, BatchOrder),
}

/// List 6's key of a closed order: `(closedBlock, closedLogIndex, createdBlock, createdLogIndex, createdSub)`.
pub type ClosedKey = (i64, i32, i64, i32, i32);

/// What a page of closed orders reads: the deployment, the owner, its markets (none: every market), the key the page
/// lies below, and how many rows of each table.
pub struct ClosedQuery {
    /// The deployment.
    pub dep: i16,
    /// The owner.
    pub owner: alloy_primitives::Address,
    /// The markets, none for every market.
    pub markets: Option<Vec<i64>>,
    /// The page lies strictly below this key.
    pub below: ClosedKey,
    /// At most this many rows.
    pub limit: i64,
}

/// The owner's closed orders strictly below the query's key, in its markets, newest closed first: at most `limit` of
/// each table merged into one list of at most `limit`.
pub async fn closed_orders(
    conn: &mut PgConnection,
    query: &ClosedQuery,
) -> Result<Vec<Closed>, StoreError> {
    let mut merged = closed_pool(conn, query).await?;
    merged.extend(closed_batch(conn, query).await?);
    merged.sort_by_key(|closed| std::cmp::Reverse(key_of(closed)));
    merged.truncate(usize::try_from(query.limit).unwrap_or(usize::MAX));
    Ok(merged)
}

async fn closed_pool(
    conn: &mut PgConnection,
    query: &ClosedQuery,
) -> Result<Vec<Closed>, StoreError> {
    let owner = query.owner.to_vec();
    let (closed_block, closed_log, created_block, created_log, created_sub) = query.below;
    let rows = sqlx::query_as!(
        PoolRecord,
        r#"SELECT market_id, version, pos, incarnation, maker, owner, is_bid, tick, q, placed_tick,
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
                  last_fill_sub_index, extract(epoch FROM last_fill_time)::bigint AS last_fill_time, last_fill_tx
             FROM pool_orders
            WHERE dep = $1 AND owner = $2 AND status IN (3, 4)
              AND ($3::bigint[] IS NULL OR market_id = ANY($3))
              AND (closed_block, closed_log_index, created_block, created_log_index, created_sub_index)
                  < ($4, $5, $6, $7, $8)
            ORDER BY closed_block DESC, closed_log_index DESC, created_block DESC, created_log_index DESC,
                     created_sub_index DESC
            LIMIT $9"#,
        query.dep,
        &owner,
        query.markets.as_deref(),
        closed_block,
        closed_log,
        created_block,
        created_log,
        created_sub,
        query.limit,
    )
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter()
        .map(|r| pool_orders_of(r).and_then(|row| pool_record(&row)))
        .collect()
}

async fn closed_batch(
    conn: &mut PgConnection,
    query: &ClosedQuery,
) -> Result<Vec<Closed>, StoreError> {
    let owner = query.owner.to_vec();
    let (closed_block, closed_log, created_block, created_log, created_sub) = query.below;
    let rows = sqlx::query_as!(
        BatchRecord,
        r#"SELECT market_id, version, maker, slot, idx, incarnation, owner, is_bid, tick, q, placed_tick,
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
             FROM batch_orders
            WHERE dep = $1 AND owner = $2 AND status IN (3, 4)
              AND ($3::bigint[] IS NULL OR market_id = ANY($3))
              AND (closed_block, closed_log_index, created_block, created_log_index, idx::integer)
                  < ($4, $5, $6, $7, $8)
            ORDER BY closed_block DESC, closed_log_index DESC, created_block DESC, created_log_index DESC, idx DESC
            LIMIT $9"#,
        query.dep,
        &owner,
        query.markets.as_deref(),
        closed_block,
        closed_log,
        created_block,
        created_log,
        created_sub,
        query.limit,
    )
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter()
        .map(|r| batch_orders_of(r).and_then(|row| batch_record(&row)))
        .collect()
}

/// The rebates paid to the owner's closed orders in `markets` (API.md 6.4 `lifetime.paid`): `Σ maker_part_total` over
/// its `pool_orders` and `batch_orders` rows with status claimed, settled or cancelled, by the `*_owner_closed` indexes;
/// none for a deployment imported from a snapshot (`deployments.imported_block` set), whose tables hold no record that
/// ended before the import (STATE.md 8.6). Its live records' are the state's.
pub async fn closed_rebates_paid(
    conn: &mut PgConnection,
    dep: i16,
    owner: alloy_primitives::Address,
    markets: &[i64],
) -> Result<Option<alloy_primitives::U256>, StoreError> {
    let paid = sqlx::query_scalar!(
        r#"SELECT CASE WHEN d.imported_block IS NULL THEN
                    ((SELECT COALESCE(sum(maker_part_total), 0) FROM pool_orders
                       WHERE dep = $1 AND owner = $2 AND status IN (3, 4) AND market_id = ANY($3))
                   + (SELECT COALESCE(sum(maker_part_total), 0) FROM batch_orders
                       WHERE dep = $1 AND owner = $2 AND status IN (3, 4) AND market_id = ANY($3)))::text
                  END AS paid
             FROM deployments d WHERE d.dep = $1"#,
        dep,
        owner.as_slice(),
        markets,
    )
    .fetch_one(&mut *conn)
    .await?;
    paid.map(|p| parse_amount(&p, "maker_part_total"))
        .transpose()
}

/// A closed order's list 6 key.
pub fn key_of(closed: &Closed) -> (u64, u32, u64, u32, u32) {
    let (created, ended) = match closed {
        Closed::Pool(_, r) => (r.created, r.closed),
        Closed::Batch(_, r) => (r.created, r.closed),
    };
    // every row the query reads is closed (`status IN (3, 4)` holds `closed_block`, SCHEMA.md 3.5)
    let (block, log_index) = ended.map_or((0, 0), |(at, _)| (at.block, at.log_index));
    (
        block,
        log_index,
        created.block,
        created.log_index,
        created.sub_index,
    )
}

fn ordinal(block: Option<u64>, log: Option<u32>, sub: Option<u32>) -> Option<Ordinal> {
    Some(Ordinal {
        block: block?,
        log_index: log?,
        sub_index: sub?,
    })
}

fn closed_at(
    row_block: Option<u64>,
    row_log: Option<u32>,
    time: Option<u64>,
) -> Option<(Ordinal, u64)> {
    Some((
        Ordinal {
            block: row_block?,
            log_index: row_log?,
            sub_index: 0,
        },
        time?,
    ))
}

fn last_fill(
    (block, log, sub): (Option<u64>, Option<u32>, Option<u32>),
    time: Option<u64>,
    tx: Option<alloy_primitives::B256>,
) -> Option<FillRef> {
    Some(FillRef {
        ordinal: ordinal(block, log, sub)?,
        time: time?,
        tx: tx?,
    })
}

/// A `pool_orders` row as its record (STATE.md 2), its nullable column groups whole or null by the table's checks.
fn pool_record(row: &PoolOrderRow) -> Result<Closed, StoreError> {
    let svt = match (
        row.svt_best_tick,
        row.svt_walk_base,
        &row.svt_walk_quote_num,
        row.svt_walk_quote_exp,
    ) {
        (Some(best_tick), Some(walk_base), Some(num), Some(exp)) => Some(SvtReference {
            best_tick,
            walk_base,
            walk_quote: Decimal {
                num: num.clone(),
                exp,
            },
        }),
        (None, None, None, None) => None,
        _ => return Err(StoreError::Column("svt_*", "half null".to_owned())),
    };
    let record = PoolOrder {
        pos: row.pos,
        incarnation: row.incarnation,
        maker: row.maker,
        owner: row.owner,
        is_bid: row.is_bid,
        tick: row.tick,
        q: row.q,
        placed_tick: row.placed_tick,
        placed_amount: row.placed_amount,
        open: row.open,
        unclaimed: row.unclaimed,
        filled_total: row.filled_total,
        claimed_total: row.claimed_total,
        proceeds_base_total: row.proceeds_base_total,
        proceeds_quote_total: row.proceeds_quote_total,
        refunded_base_total: row.refunded_base_total,
        refunded_quote_total: row.refunded_quote_total,
        maker_part_total: row.maker_part_total,
        status: row.status,
        modifications: row.modifications,
        queue: ordinal(row.queue_block, row.queue_log_index, row.queue_sub_index),
        crossing: row.crossing,
        svt,
        last_fill: last_fill(
            (
                row.last_fill_block,
                row.last_fill_log_index,
                row.last_fill_sub_index,
            ),
            row.last_fill_time,
            row.last_fill_tx,
        ),
        created: Ordinal {
            block: row.created_block,
            log_index: row.created_log_index,
            sub_index: row.created_sub_index,
        },
        created_tx: row.created_tx,
        created_time: row.created_time,
        closed: closed_at(row.closed_block, row.closed_log_index, row.closed_time),
    };
    Ok(Closed::Pool((row.market_id, row.version, row.pos), record))
}

/// A `batch_orders` row as its sub-order (STATE.md 2): its created position's sub-index is its slot index.
fn batch_record(row: &BatchOrderRow) -> Result<Closed, StoreError> {
    let record = BatchOrder {
        idx: row.idx,
        incarnation: row.incarnation,
        owner: row.owner,
        is_bid: row.is_bid,
        tick: row.tick,
        q: row.q,
        placed_tick: row.placed_tick,
        placed_amount: row.placed_amount,
        open: row.open,
        unclaimed: row.unclaimed,
        filled_total: row.filled_total,
        claimed_total: row.claimed_total,
        proceeds_base_total: row.proceeds_base_total,
        proceeds_quote_total: row.proceeds_quote_total,
        refunded_base_total: row.refunded_base_total,
        refunded_quote_total: row.refunded_quote_total,
        maker_part_total: row.maker_part_total,
        status: row.status,
        modifications: row.modifications,
        queue: ordinal(row.queue_block, row.queue_log_index, row.queue_sub_index),
        crossing: row.crossing,
        last_fill: last_fill(
            (
                row.last_fill_block,
                row.last_fill_log_index,
                row.last_fill_sub_index,
            ),
            row.last_fill_time,
            row.last_fill_tx,
        ),
        created: Ordinal {
            block: row.created_block,
            log_index: row.created_log_index,
            sub_index: u32::from(row.idx),
        },
        created_tx: row.created_tx,
        created_time: row.created_time,
        closed: closed_at(row.closed_block, row.closed_log_index, row.closed_time),
    };
    let slot: Slot = row.slot;
    Ok(Closed::Batch(
        (row.market_id, row.version, row.maker, slot),
        record,
    ))
}

/// The `pool_orders` records of `keys` (`(market, version, pos, incarnation)`): the orders a fill or a settle names,
/// read when the state no longer holds that incarnation (ALGORITHMS.md 8.3: "the database's for an ended one").
pub async fn pool_records_at(
    conn: &mut PgConnection,
    dep: i16,
    keys: &[(i64, i32, i64, i32)],
) -> Result<Vec<Closed>, StoreError> {
    let markets: Vec<i64> = keys.iter().map(|k| k.0).collect();
    let versions: Vec<i32> = keys.iter().map(|k| k.1).collect();
    let positions: Vec<i64> = keys.iter().map(|k| k.2).collect();
    let incarnations: Vec<i32> = keys.iter().map(|k| k.3).collect();
    let rows = sqlx::query_as!(
        PoolRecord,
        r#"SELECT o.market_id, o.version, o.pos, o.incarnation, o.maker, o.owner, o.is_bid, o.tick, o.q, o.placed_tick,
                  o.placed_amount::text AS "placed_amount!", o.open::text AS "open!",
                  o.unclaimed::text AS "unclaimed!", o.filled_total::text AS "filled_total!",
                  o.claimed_total::text AS "claimed_total!", o.proceeds_base_total::text AS "proceeds_base_total!",
                  o.proceeds_quote_total::text AS "proceeds_quote_total!",
                  o.refunded_base_total::text AS "refunded_base_total!",
                  o.refunded_quote_total::text AS "refunded_quote_total!",
                  o.maker_part_total::text AS "maker_part_total!", o.status, o.modifications, o.queue_block,
                  o.queue_log_index, o.queue_sub_index, o.crossing, o.svt_best_tick,
                  o.svt_walk_base::text AS svt_walk_base, o.svt_walk_quote_num::text AS svt_walk_quote_num,
                  o.svt_walk_quote_exp, o.created_block, o.created_log_index, o.created_sub_index, o.created_tx,
                  extract(epoch FROM o.created_time)::bigint AS "created_time!", o.closed_block, o.closed_log_index,
                  extract(epoch FROM o.closed_time)::bigint AS closed_time, o.last_fill_block, o.last_fill_log_index,
                  o.last_fill_sub_index, extract(epoch FROM o.last_fill_time)::bigint AS last_fill_time,
                  o.last_fill_tx
             FROM pool_orders o
             JOIN unnest($2::bigint[], $3::integer[], $4::bigint[], $5::integer[]) AS k(market_id, version, pos, incarnation)
               ON o.market_id = k.market_id AND o.version = k.version AND o.pos = k.pos
              AND o.incarnation = k.incarnation
            WHERE o.dep = $1"#,
        dep,
        &markets,
        &versions,
        &positions,
        &incarnations,
    )
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter()
        .map(|r| pool_orders_of(r).and_then(|row| pool_record(&row)))
        .collect()
}

/// Each closed order's open amount just before it ended (API.md 3.1 `closed.open`): `open_before` of the record's
/// last `order_events` row at the log that ended it, the latest by `(sub_index, seq)` (SCHEMA.md 4.3; the ending log's
/// time bounds the partition), in `orders`' order; none for an order not closed or whose row is not held (before the
/// history coverage, or in a dropped month).
pub async fn closed_opens(
    conn: &mut PgConnection,
    dep: i16,
    orders: &[Closed],
) -> Result<Vec<Option<alloy_primitives::U256>>, StoreError> {
    let mut opens = vec![None; orders.len()];
    let (mut pool, mut batch) = (Ends::default(), Ends::default());
    for (i, order) in orders.iter().enumerate() {
        let ((market, version), ended) = match order {
            Closed::Pool(key, r) => ((key.0, key.1), r.closed),
            Closed::Batch(key, r) => ((key.0, key.1), r.closed),
        };
        let Some((at, time)) = ended else { continue };
        let ends = match order {
            Closed::Pool(key, r) => {
                let incarnation = int(r.incarnation, "incarnation")?;
                pool.record
                    .push((i64::from(key.2.0), incarnation, Vec::new(), 0, 0));
                &mut pool
            }
            Closed::Batch(key, r) => {
                let incarnation = int(r.incarnation, "incarnation")?;
                batch.record.push((
                    0,
                    incarnation,
                    key.2.to_vec(),
                    i32::from(key.3.0),
                    i16::from(r.idx),
                ));
                &mut batch
            }
        };
        ends.index
            .push(i64::try_from(i).map_err(|_| StoreError::Column("index", i.to_string()))?);
        ends.market.push(i64::from(market.0));
        ends.version.push(i32::from(version.0));
        ends.block.push(big(at.block, "closed_block")?);
        ends.log.push(int(at.log_index, "closed_log_index")?);
        ends.time.push(big(time, "closed_time")?);
    }
    let mut ended = pool_ends(conn, dep, &pool).await?;
    ended.extend(batch_ends(conn, dep, &batch).await?);
    for (index, open) in ended {
        let bad = || StoreError::Column("index", index.to_string());
        let at = usize::try_from(index).map_err(|_| bad())?;
        *opens.get_mut(at).ok_or_else(bad)? = Some(parse_amount(&open, "open_before")?);
    }
    Ok(opens)
}

/// The closed records of one table whose ending rows a read looks up, column by column; `record` is `(pos,
/// incarnation, maker, slot, idx)`: a pool record's position, a batch sub-order's slot and index.
#[derive(Default)]
struct Ends {
    index: Vec<i64>,
    market: Vec<i64>,
    version: Vec<i32>,
    record: Vec<(i64, i32, Vec<u8>, i32, i16)>,
    block: Vec<i64>,
    log: Vec<i32>,
    time: Vec<i64>,
}

async fn pool_ends(
    conn: &mut PgConnection,
    dep: i16,
    ends: &Ends,
) -> Result<Vec<(i64, String)>, StoreError> {
    let positions: Vec<i64> = ends.record.iter().map(|r| r.0).collect();
    let incarnations: Vec<i32> = ends.record.iter().map(|r| r.1).collect();
    let rows = sqlx::query!(
        r#"SELECT k.i AS "i!", e.open_before::text AS "open_before!"
             FROM unnest($2::bigint[], $3::bigint[], $4::integer[], $5::bigint[], $6::integer[], $7::bigint[],
                         $8::integer[], $9::bigint[])
                  AS k(i, market_id, version, pos, incarnation, block_number, log_index, time)
             CROSS JOIN LATERAL (
                   SELECT o.open_before FROM order_events o
                    WHERE o.dep = $1 AND o.market_id = k.market_id AND o.version = k.version AND o.pos = k.pos
                      AND o.incarnation = k.incarnation AND o.block_number = k.block_number
                      AND o.log_index = k.log_index AND o.block_time = to_timestamp(k.time)
                    ORDER BY o.sub_index DESC, o.seq DESC LIMIT 1) e"#,
        dep,
        &ends.index,
        &ends.market,
        &ends.version,
        &positions,
        &incarnations,
        &ends.block,
        &ends.log,
        &ends.time,
    )
    .fetch_all(&mut *conn)
    .await?;
    Ok(rows.into_iter().map(|r| (r.i, r.open_before)).collect())
}

async fn batch_ends(
    conn: &mut PgConnection,
    dep: i16,
    ends: &Ends,
) -> Result<Vec<(i64, String)>, StoreError> {
    let incarnations: Vec<i32> = ends.record.iter().map(|r| r.1).collect();
    let makers: Vec<Vec<u8>> = ends.record.iter().map(|r| r.2.clone()).collect();
    let slots: Vec<i32> = ends.record.iter().map(|r| r.3).collect();
    let indices: Vec<i16> = ends.record.iter().map(|r| r.4).collect();
    let rows = sqlx::query!(
        r#"SELECT k.i AS "i!", e.open_before::text AS "open_before!"
             FROM unnest($2::bigint[], $3::bigint[], $4::integer[], $5::bytea[], $6::integer[], $7::smallint[],
                         $8::integer[], $9::bigint[], $10::integer[], $11::bigint[])
                  AS k(i, market_id, version, maker, slot, idx, incarnation, block_number, log_index, time)
             CROSS JOIN LATERAL (
                   SELECT o.open_before FROM order_events o
                    WHERE o.dep = $1 AND o.market_id = k.market_id AND o.version = k.version AND o.maker = k.maker
                      AND o.slot = k.slot AND o.idx = k.idx AND o.incarnation = k.incarnation
                      AND o.block_number = k.block_number AND o.log_index = k.log_index
                      AND o.block_time = to_timestamp(k.time)
                    ORDER BY o.sub_index DESC, o.seq DESC LIMIT 1) e"#,
        dep,
        &ends.index,
        &ends.market,
        &ends.version,
        &makers,
        &slots,
        &indices,
        &incarnations,
        &ends.block,
        &ends.log,
        &ends.time,
    )
    .fetch_all(&mut *conn)
    .await?;
    Ok(rows.into_iter().map(|r| (r.i, r.open_before)).collect())
}
