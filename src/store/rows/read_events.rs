//! `order_events` read back as the core's rows (SCHEMA.md 4.3) for an owner's History and Rebates rows (API.md 6.3,
//! 6.4): the owner's rows in some markets, newest first by `(block, log_index, sub_index, seq)` at or below a key (the
//! caller keeps the rows strictly below its full key). Its pool settles are read by `order_events_owner_settles` and its
//! batch calls' by `order_events_owner_batch_settles`, which hold those rows alone: a query states its index's condition
//! in the index's own words, since its parameters tell the planner nothing.

use alloy_primitives::Address;
use olobook_core::protocol::batch_word::BatchKind;
use olobook_core::state::rows::{OrderEventKind, OrderEventRow, RowOrder};
use sqlx::PgConnection;

use super::read::{market, position, slot, tick, version};
use crate::store::StoreError;
use crate::store::columns::{narrow, parse_address, parse_amount, parse_word, unsigned};

/// `order_events.kind` (SCHEMA.md 1.3) by its code.
fn event_kind(code: i16) -> Result<OrderEventKind, StoreError> {
    Ok(match code {
        0 => OrderEventKind::Claim,
        1 => OrderEventKind::Cancel,
        2 => OrderEventKind::Modify,
        10 => OrderEventKind::Batch(BatchKind::Post),
        11 => OrderEventKind::Batch(BatchKind::Replace),
        12 => OrderEventKind::Batch(BatchKind::Modify),
        13 => OrderEventKind::Batch(BatchKind::Cancel),
        14 => OrderEventKind::Batch(BatchKind::Claim),
        other => return Err(StoreError::Column("kind", format!("{other} is no kind"))),
    })
}

/// What a read of an owner's pool settles selects: of the kinds 0 to 2, a modify (2) only among `paid_kinds`.
#[derive(Clone, Debug)]
pub struct EventsQuery {
    /// The deployment.
    pub dep: i16,
    /// The owner (the attribution).
    pub owner: Address,
    /// The kinds' codes of the rows read whatever they paid.
    pub kinds: Vec<i16>,
    /// The kinds' codes of the rows read only when they paid fills (`filled_paid > 0`).
    pub paid_kinds: Vec<i16>,
    /// The markets, none for every market.
    pub markets: Option<Vec<i64>>,
    /// The rows at or below this `(block, log_index, sub_index, seq)`.
    pub at_most: (i64, i32, i32, i16),
    /// Not below this block (the history coverage).
    pub floor: i64,
    /// At most this many rows.
    pub limit: i64,
}

/// The owner's pool settles the query selects, newest first.
pub async fn owner_events(
    conn: &mut PgConnection,
    query: &EventsQuery,
) -> Result<Vec<OrderEventRow>, StoreError> {
    let (block, log, sub, seq) = query.at_most;
    let rows = sqlx::query!(
        r#"SELECT block_number, log_index, sub_index, seq, extract(epoch FROM block_time)::bigint AS "time!", tx_hash,
                  call_log_index, kind, market_id, version, pos, slot, idx, incarnation, maker, owner, is_bid_before,
                  is_bid_after, tick_before, tick_after, open_before::text AS "open_before!",
                  open_after::text AS "open_after!", filled_paid::text AS "filled_paid!", proceeds::text AS "proceeds!",
                  fee::text AS "fee!", maker_part::text AS "maker_part!", refund::text AS "refund!",
                  escrow::text AS "escrow!", give_back::text AS "give_back!"
             FROM order_events
            WHERE dep = $1 AND owner = $2 AND kind < 10 AND (kind < 2 OR filled_paid > 0)
              AND (kind = ANY($3) OR (kind = ANY($5) AND filled_paid > 0))
              AND ($4::bigint[] IS NULL OR market_id = ANY($4))
              AND (block_number, log_index, sub_index, seq) <= ($6, $7, $8, $9) AND block_number >= $10
            ORDER BY block_number DESC, log_index DESC, sub_index DESC, seq DESC
            LIMIT $11"#,
        query.dep,
        query.owner.as_slice(),
        &query.kinds,
        query.markets.as_deref(),
        &query.paid_kinds,
        block,
        log,
        sub,
        seq,
        query.floor,
        query.limit,
    )
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter()
        .map(|r| {
            let order = match (r.pos, r.slot, r.idx) {
                (Some(pos), None, None) => RowOrder::Pool {
                    pos: position(pos)?,
                },
                (None, Some(index), Some(idx)) => RowOrder::Batch {
                    slot: slot(index)?,
                    idx: narrow(idx, "idx")?,
                },
                _ => {
                    return Err(StoreError::Column(
                        "order_events",
                        "an order neither pool nor batch".to_owned(),
                    ));
                }
            };
            Ok(OrderEventRow {
                block_number: unsigned(r.block_number, "block_number")?,
                log_index: narrow(r.log_index, "log_index")?,
                sub_index: narrow(r.sub_index, "sub_index")?,
                seq: narrow(r.seq, "seq")?,
                block_time: unsigned(r.time, "block_time")?,
                tx_hash: parse_word(&r.tx_hash, "tx_hash")?,
                call_log_index: narrow(r.call_log_index, "call_log_index")?,
                kind: event_kind(r.kind)?,
                market_id: market(r.market_id)?,
                version: version(r.version)?,
                order,
                incarnation: narrow(r.incarnation, "incarnation")?,
                maker: parse_address(&r.maker, "maker")?,
                owner: parse_address(&r.owner, "owner")?,
                is_bid_before: r.is_bid_before,
                is_bid_after: r.is_bid_after,
                tick_before: r.tick_before.map(|t| tick(t, "tick_before")).transpose()?,
                tick_after: r.tick_after.map(|t| tick(t, "tick_after")).transpose()?,
                open_before: parse_amount(&r.open_before, "open_before")?,
                open_after: parse_amount(&r.open_after, "open_after")?,
                filled_paid: parse_amount(&r.filled_paid, "filled_paid")?,
                proceeds: parse_amount(&r.proceeds, "proceeds")?,
                fee: parse_amount(&r.fee, "fee")?,
                maker_part: parse_amount(&r.maker_part, "maker_part")?,
                refund: parse_amount(&r.refund, "refund")?,
                escrow: parse_amount(&r.escrow, "escrow")?,
                give_back: parse_amount(&r.give_back, "give_back")?,
            })
        })
        .collect()
}

/// One batch call's settle of an owner (API.md 6.4 `batch_settle`): its `BatchUpdated`'s position, the sum of its
/// rows' paid fills and their count, and the call's whole maker part (`batch_updates.maker_part`, ALGORITHMS.md 6).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchSettle {
    /// The `BatchUpdated`'s block.
    pub block: u64,
    /// Its log index.
    pub log_index: u32,
    /// The block's time, unix seconds.
    pub time: u64,
    /// The transaction.
    pub tx: alloy_primitives::B256,
    /// The market.
    pub market_id: olobook_core::protocol::ids::MarketId,
    /// The version.
    pub version: olobook_core::protocol::ids::VersionNo,
    /// The slot's maker.
    pub maker: Address,
    /// The slot.
    pub slot: olobook_core::protocol::ids::Slot,
    /// `Σ filled_paid` over the call's rows of the owner.
    pub filled: alloy_primitives::U256,
    /// How many sub-orders.
    pub orders: u32,
    /// The call's maker part; none when its `batch_updates` row is not there.
    pub maker_part: Option<alloy_primitives::U256>,
}

/// The owner's batch settles that paid fills (kinds 10 to 14, `filled_paid > 0`), one per `BatchUpdated`, at or
/// below `(block, log_index)` of the query's key, newest first.
pub async fn batch_settles(
    conn: &mut PgConnection,
    query: &EventsQuery,
) -> Result<Vec<BatchSettle>, StoreError> {
    let (block, log, _, _) = query.at_most;
    let rows = sqlx::query!(
        r#"SELECT e.block_number, e.log_index, extract(epoch FROM e.block_time)::bigint AS "time!",
                  e.tx_hash AS "tx!", e.market_id, e.version, e.maker, e.slot AS "slot!",
                  sum(e.filled_paid)::text AS "filled!", count(*) AS "orders!",
                  (SELECT b.maker_part::text FROM batch_updates b
                    WHERE b.dep = e.dep AND b.owner = $2 AND b.block_number = e.block_number
                      AND b.log_index = e.log_index AND b.block_time = e.block_time) AS maker_part
             FROM order_events e
            WHERE e.dep = $1 AND e.owner = $2 AND e.kind BETWEEN 10 AND 14 AND e.filled_paid > 0
              AND ($3::bigint[] IS NULL OR e.market_id = ANY($3))
              AND (e.block_number, e.log_index) <= ($4, $5) AND e.block_number >= $6
            GROUP BY e.dep, e.block_number, e.log_index, e.block_time, e.tx_hash, e.market_id, e.version, e.maker,
                     e.slot
            ORDER BY e.block_number DESC, e.log_index DESC LIMIT $7"#,
        query.dep,
        query.owner.as_slice(),
        query.markets.as_deref(),
        block,
        log,
        query.floor,
        query.limit,
    )
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter()
        .map(|r| {
            Ok(BatchSettle {
                block: unsigned(r.block_number, "block_number")?,
                log_index: narrow(r.log_index, "log_index")?,
                time: unsigned(r.time, "block_time")?,
                tx: parse_word(&r.tx, "tx_hash")?,
                market_id: market(r.market_id)?,
                version: version(r.version)?,
                maker: parse_address(&r.maker, "maker")?,
                slot: slot(r.slot)?,
                filled: parse_amount(&r.filled, "filled_paid")?,
                orders: narrow(r.orders, "orders")?,
                maker_part: r
                    .maker_part
                    .map(|p| parse_amount(&p, "maker_part"))
                    .transpose()?,
            })
        })
        .collect()
}
