//! A batch's history rows (SCHEMA.md 4; 6 step 2), written by binary `COPY` in position order. The rows are the core's
//! typed records (`HistoryRows`); the service writes `account_mismatches` itself (SCHEMA.md 4.8). The periphery's and
//! the batch calls' tables are in `super::periphery`. Each table's column
//! list is a constant, held to the schema by a Postgres test (CONTRIBUTING.md R32).

use olobook_core::protocol::batch_word::BatchKind;
use olobook_core::state::rows::{
    FillRow, HistoryRows, OrderEventKind, OrderEventRow, RowOrder, TakeRow,
};
use sqlx::PgConnection;

use crate::store::StoreError;
use crate::store::columns::{address, big, int, word};
use crate::store::copy::CopyBuffer;

use super::periphery;

/// `COPY` of `takes` (SCHEMA.md 4.1).
pub const TAKES: &str = "COPY takes (dep, block_number, log_index, block_time, tx_hash, market_id, version, taker, \
     owner, is_buy, base, quote, fee, fill_count, first_tick, last_tick, in_from, out_to, flows_known, \
     swap_log_index) FROM STDIN (FORMAT binary)";

/// `COPY` of `fills` (SCHEMA.md 4.2).
pub const FILLS: &str = "COPY fills (dep, block_number, log_index, sub_index, block_time, market_id, version, kind, \
     pos, slot, idx, incarnation, maker, owner, is_bid, tick, q, units, open_after, unclaimed_after, self_trade) \
     FROM STDIN (FORMAT binary)";

/// `COPY` of `order_events` (SCHEMA.md 4.3).
pub const ORDER_EVENTS: &str = "COPY order_events (dep, block_number, log_index, sub_index, seq, block_time, tx_hash, \
     call_log_index, kind, market_id, version, pos, slot, idx, incarnation, maker, owner, is_bid_before, \
     is_bid_after, tick_before, tick_after, open_before, open_after, filled_paid, proceeds, fee, maker_part, refund, \
     escrow, give_back) FROM STDIN (FORMAT binary)";

/// `COPY` of `account_mismatches` (SCHEMA.md 4.8).
pub const ACCOUNT_MISMATCHES: &str = "COPY account_mismatches (dep, block_number, block_time, batch_from, account, \
     token_id, read_before, balance_before, balance_after, gross, external) FROM STDIN (FORMAT binary)";

/// One `account_mismatches` row (SCHEMA.md 4.8; SYNC.md 5.4): the outcome of a balance check, which no client makes,
/// so the service's own row rather than the core's.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MismatchRow {
    /// The batch's last block: its balance read.
    pub block_number: u64,
    /// Its time.
    pub block_time: u64,
    /// The batch's first block.
    pub batch_from: u64,
    /// A registered clone or a listed router.
    pub account: alloy_primitives::Address,
    /// The token.
    pub token_id: u32,
    /// The block of the previous read.
    pub read_before: u64,
    /// A0.
    pub balance_before: alloy_primitives::U256,
    /// A1.
    pub balance_after: alloy_primitives::U256,
    /// G, as a magnitude and a sign.
    pub gross: (alloy_primitives::U256, bool),
    /// X, as a magnitude and a sign.
    pub external: (alloy_primitives::U256, bool),
}

/// Writes the batch's `account_mismatches` rows by one `COPY` (SCHEMA.md 6 step 2).
pub async fn write_mismatches(
    conn: &mut PgConnection,
    dep: i16,
    rows: &[MismatchRow],
) -> Result<(), StoreError> {
    let mut buffer = CopyBuffer::new();
    for r in rows {
        buffer.row(11);
        buffer
            .i16(dep)?
            .i64(big(r.block_number, "block_number")?)?
            .time(r.block_time)?
            .i64(big(r.batch_from, "batch_from")?)?
            .bytes(&address(r.account))?
            .i64(i64::from(r.token_id))?
            .i64(big(r.read_before, "read_before")?)?
            .numeric(r.balance_before)?
            .numeric(r.balance_after)?
            .signed_numeric(r.gross.0, r.gross.1)?
            .signed_numeric(r.external.0, r.external.1)?;
    }
    copy(conn, ACCOUNT_MISMATCHES, buffer).await
}

/// Writes the batch's history rows, each table by one `COPY`.
pub async fn write(
    conn: &mut PgConnection,
    dep: i16,
    rows: &HistoryRows,
) -> Result<(), StoreError> {
    let mut takes = CopyBuffer::new();
    for row in &rows.takes {
        take(&mut takes, dep, row)?;
    }
    copy(conn, TAKES, takes).await?;
    let mut fills = CopyBuffer::new();
    for row in &rows.fills {
        fill(&mut fills, dep, row)?;
    }
    copy(conn, FILLS, fills).await?;
    let mut events = CopyBuffer::new();
    for row in &rows.order_events {
        order_event(&mut events, dep, row)?;
    }
    copy(conn, ORDER_EVENTS, events).await?;
    let mut buffer = CopyBuffer::new();
    for row in &rows.batch_updates {
        periphery::batch_update(&mut buffer, dep, row)?;
    }
    copy(conn, periphery::BATCH_UPDATES, buffer).await?;
    let mut buffer = CopyBuffer::new();
    for row in &rows.broker_transfers {
        periphery::broker_transfer(&mut buffer, dep, row)?;
    }
    copy(conn, periphery::BROKER_TRANSFERS, buffer).await?;
    let mut buffer = CopyBuffer::new();
    for row in &rows.flips {
        periphery::flip(&mut buffer, dep, row)?;
    }
    copy(conn, periphery::FLIPS, buffer).await?;
    let mut buffer = CopyBuffer::new();
    for row in &rows.flip_pair_events {
        periphery::flip_pair_event(&mut buffer, dep, row)?;
    }
    copy(conn, periphery::FLIP_PAIR_EVENTS, buffer).await?;
    let mut buffer = CopyBuffer::new();
    for row in &rows.swaps {
        periphery::swap(&mut buffer, dep, row)?;
    }
    copy(conn, periphery::SWAPS, buffer).await?;
    let mut buffer = CopyBuffer::new();
    for row in &rows.anomalies {
        periphery::anomaly(&mut buffer, dep, row)?;
    }
    copy(conn, periphery::ANOMALIES, buffer).await
}

/// Sends one table's stream, when it has rows.
async fn copy(
    conn: &mut PgConnection,
    statement: &str,
    buffer: CopyBuffer,
) -> Result<(), StoreError> {
    if buffer.rows() == 0 {
        return Ok(());
    }
    let mut sink = conn.copy_in_raw(statement).await?;
    sink.send(buffer.finish()).await?;
    sink.finish().await?;
    Ok(())
}

fn take(out: &mut CopyBuffer, dep: i16, r: &TakeRow) -> Result<(), StoreError> {
    out.row(20)
        .i16(dep)?
        .i64(big(r.block_number, "block_number")?)?;
    out.i32(int(r.log_index, "log_index")?)?
        .time(r.block_time)?
        .bytes(word(r.tx_hash).as_slice())?;
    out.i64(i64::from(r.market_id.0))?
        .i32(i32::from(r.version.0))?;
    out.bytes(address(r.taker).as_slice())?
        .bytes(address(r.owner).as_slice())?
        .bool(r.is_buy)?;
    out.numeric(r.base)?.numeric(r.quote)?.numeric(r.fee)?;
    out.i32(int(r.fill_count, "fill_count")?)?;
    out.i32(int(r.first_tick.0, "first_tick")?)?
        .i32(int(r.last_tick.0, "last_tick")?)?;
    match r.in_from {
        Some(from) => out.bytes(address(from).as_slice())?,
        None => out.null(),
    };
    match r.out_to {
        Some(to) => out.bytes(address(to).as_slice())?,
        None => out.null(),
    };
    match r.flows_known {
        Some(known) => out.bool(known)?,
        None => out.null(),
    };
    match r.swap_log_index {
        Some(swap) => out.i32(int(swap, "swap_log_index")?)?,
        None => out.null(),
    };
    Ok(())
}

/// The `pos`, `slot` and `idx` columns of an order (SCHEMA.md 4.2, 4.3).
fn order_columns(out: &mut CopyBuffer, order: RowOrder) -> Result<(), StoreError> {
    match order {
        RowOrder::Pool { pos } => {
            out.i64(i64::from(pos.0))?.null().null();
        }
        RowOrder::Batch { slot, idx } => {
            out.null().i32(i32::from(slot.0))?.i16(i16::from(idx))?;
        }
    }
    Ok(())
}

fn fill(out: &mut CopyBuffer, dep: i16, r: &FillRow) -> Result<(), StoreError> {
    out.row(21)
        .i16(dep)?
        .i64(big(r.block_number, "block_number")?)?;
    out.i32(int(r.log_index, "log_index")?)?
        .i32(int(r.sub_index, "sub_index")?)?
        .time(r.block_time)?;
    out.i64(i64::from(r.market_id.0))?
        .i32(i32::from(r.version.0))?;
    let kind = match r.order {
        RowOrder::Pool { .. } => 0,
        RowOrder::Batch { .. } => 1,
    };
    out.i16(kind)?;
    order_columns(out, r.order)?;
    out.i32(int(r.incarnation, "incarnation")?)?;
    out.bytes(address(r.maker).as_slice())?
        .bytes(address(r.owner).as_slice())?
        .bool(r.is_bid)?;
    out.i32(int(r.tick.0, "tick")?)?
        .i16(i16::from(r.q))?
        .i64(i64::from(r.units))?;
    out.numeric(r.open_after)?
        .numeric(r.unclaimed_after)?
        .bool(r.self_trade)?;
    Ok(())
}

/// `order_events.kind` (SCHEMA.md 1.3).
fn event_code(kind: OrderEventKind) -> i16 {
    match kind {
        OrderEventKind::Claim => 0,
        OrderEventKind::Cancel => 1,
        OrderEventKind::Modify => 2,
        OrderEventKind::Batch(BatchKind::Post) => 10,
        OrderEventKind::Batch(BatchKind::Replace) => 11,
        OrderEventKind::Batch(BatchKind::Modify) => 12,
        OrderEventKind::Batch(BatchKind::Cancel) => 13,
        OrderEventKind::Batch(BatchKind::Claim) => 14,
    }
}

fn order_event(out: &mut CopyBuffer, dep: i16, r: &OrderEventRow) -> Result<(), StoreError> {
    out.row(30)
        .i16(dep)?
        .i64(big(r.block_number, "block_number")?)?;
    out.i32(int(r.log_index, "log_index")?)?
        .i32(int(r.sub_index, "sub_index")?)?
        .i16(i16::from(r.seq))?;
    out.time(r.block_time)?
        .bytes(word(r.tx_hash).as_slice())?
        .i32(int(r.call_log_index, "call_log_index")?)?;
    out.i16(event_code(r.kind))?
        .i64(i64::from(r.market_id.0))?
        .i32(i32::from(r.version.0))?;
    order_columns(out, r.order)?;
    out.i32(int(r.incarnation, "incarnation")?)?;
    out.bytes(address(r.maker).as_slice())?
        .bytes(address(r.owner).as_slice())?;
    for side in [r.is_bid_before, r.is_bid_after] {
        match side {
            Some(bid) => out.bool(bid)?,
            None => out.null(),
        };
    }
    for tick in [r.tick_before, r.tick_after] {
        match tick {
            Some(tick) => out.i32(int(tick.0, "tick")?)?,
            None => out.null(),
        };
    }
    for value in [
        r.open_before,
        r.open_after,
        r.filled_paid,
        r.proceeds,
        r.fee,
        r.maker_part,
        r.refund,
        r.escrow,
        r.give_back,
    ] {
        out.numeric(value)?;
    }
    Ok(())
}
