//! The history rows of the periphery and of batch calls (SCHEMA.md 4.4, 4.6, 4.7, 4.9, 4.10): `batch_updates`,
//! `broker_transfers`, `flips`, `flip_pair_events`, `swaps` and `anomalies`, each by binary `COPY` (CONTRIBUTING.md
//! R32).

use olobook_core::protocol::batch_word::BatchKind;
use olobook_core::state::rows::{
    AnomalyRow, BatchUpdateRow, BrokerTransferRow, FlipPairEventRow, FlipRow, PairEventKind,
    SwapRow, SwapSide, TransferDirection,
};

use crate::store::StoreError;
use crate::store::columns::{address, big, int, word, word_of};
use crate::store::copy::CopyBuffer;

/// `COPY` of `batch_updates` (SCHEMA.md 4.7).
pub const BATCH_UPDATES: &str = "COPY batch_updates (dep, block_number, log_index, block_time, tx_hash, market_id, \
     version, maker, owner, slot, kind, acted, word_before, set_before, word_after, set_after, fee, maker_part) \
     FROM STDIN (FORMAT binary)";

/// `COPY` of `broker_transfers` (SCHEMA.md 4.4).
pub const BROKER_TRANSFERS: &str = "COPY broker_transfers (dep, block_number, log_index, block_time, tx_hash, clone, \
     owner, token_id, direction, amount, attributed, value_quote) FROM STDIN (FORMAT binary)";

/// `COPY` of `flips` (SCHEMA.md 4.4).
pub const FLIPS: &str = "COPY flips (dep, block_number, log_index, block_time, tx_hash, strategy, caller, pair_id, \
     market_id, version, from_version, leg_pos, leg_incarnation, leg_tick, leg_is_bid, leg_amount, grown_by, \
     round_trip) FROM STDIN (FORMAT binary)";

/// `COPY` of `flip_pair_events` (SCHEMA.md 4.9).
pub const FLIP_PAIR_EVENTS: &str = "COPY flip_pair_events (dep, block_number, log_index, block_time, tx_hash, \
     strategy, clone, owner, pair_id, kind, market_id, version, bid_pos, ask_pos, bid_tick, ask_tick, bid_amount, \
     ask_amount) FROM STDIN (FORMAT binary)";

/// `COPY` of `swaps` (SCHEMA.md 4.10).
pub const SWAPS: &str = "COPY swaps (dep, block_number, log_index, sub_index, block_time, tx_hash, sender, owner, \
     flows_known, token_in, amount_in, native_in, payer, token_out, amount_out, native_out, recipient, kept, \
     channel, executor, fills_length, fills, markets) FROM STDIN (FORMAT binary)";

/// `COPY` of `anomalies` (SCHEMA.md 4.6).
pub const ANOMALIES: &str = "COPY anomalies (dep, block_number, log_index, block_time, tx_hash, emitter, kind, detail) \
     FROM STDIN (FORMAT binary)";

/// `batch_updates.kind` (SCHEMA.md 1.3): the event's kind.
fn batch_code(kind: BatchKind) -> i16 {
    match kind {
        BatchKind::Post => 0,
        BatchKind::Replace => 1,
        BatchKind::Modify => 2,
        BatchKind::Cancel => 3,
        BatchKind::Claim => 4,
    }
}

/// The position columns every history row starts with: `dep, block_number, log_index, block_time, tx_hash`.
fn position(
    out: &mut CopyBuffer,
    dep: i16,
    block: u64,
    log_index: u32,
    time: u64,
    tx: alloy_primitives::B256,
) -> Result<(), StoreError> {
    out.i16(dep)?
        .i64(big(block, "block_number")?)?
        .i32(int(log_index, "log_index")?)?;
    out.time(time)?.bytes(&word(tx))?;
    Ok(())
}

/// One `batch_updates` row.
pub fn batch_update(out: &mut CopyBuffer, dep: i16, r: &BatchUpdateRow) -> Result<(), StoreError> {
    out.row(18);
    position(
        out,
        dep,
        r.block_number,
        r.log_index,
        r.block_time,
        r.tx_hash,
    )?;
    out.i64(i64::from(r.market_id.0))?
        .i32(i32::from(r.version.0))?;
    out.bytes(&address(r.maker))?
        .bytes(&address(r.owner))?
        .i32(i32::from(r.slot.0))?;
    out.i16(batch_code(r.kind))?.i16(i16::from(r.acted))?;
    for value in [r.word_before, r.set_before, r.word_after, r.set_after] {
        out.bytes(&word_of(value))?;
    }
    out.numeric(r.fee)?.numeric(r.maker_part)?;
    Ok(())
}

/// One `broker_transfers` row.
pub fn broker_transfer(
    out: &mut CopyBuffer,
    dep: i16,
    r: &BrokerTransferRow,
) -> Result<(), StoreError> {
    out.row(12);
    position(
        out,
        dep,
        r.block_number,
        r.log_index,
        r.block_time,
        r.tx_hash,
    )?;
    out.bytes(&address(r.clone))?
        .bytes(&address(r.owner))?
        .i64(i64::from(r.token_id.0))?;
    let direction = match r.direction {
        TransferDirection::Deposit => 0,
        TransferDirection::Withdrawal => 1,
    };
    out.i16(direction)?.numeric(r.amount)?.bool(r.attributed)?;
    match r.value_quote {
        Some(value) => out.numeric(value)?,
        None => out.null(),
    };
    Ok(())
}

/// One `flips` row (SCHEMA.md 4.4): the leg a `Flipped` grew, by how much, and whether it raised its pair's round trips.
pub fn flip(out: &mut CopyBuffer, dep: i16, r: &FlipRow) -> Result<(), StoreError> {
    out.row(18);
    position(
        out,
        dep,
        r.block_number,
        r.log_index,
        r.block_time,
        r.tx_hash,
    )?;
    out.bytes(&address(r.strategy))?
        .bytes(&address(r.caller))?
        .i64(i64::from(r.pair_id))?;
    out.i64(i64::from(r.market_id.0))?
        .i32(i32::from(r.version.0))?
        .i32(i32::from(r.from_version.0))?;
    out.i64(i64::from(r.leg_pos.0))?
        .i32(int(r.leg_incarnation, "leg_incarnation")?)?
        .i32(int(r.leg_tick.0, "leg_tick")?)?
        .bool(r.leg_is_bid)?;
    out.numeric(r.leg_amount)?
        .numeric(r.grown_by)?
        .bool(r.round_trip)?;
    Ok(())
}

/// `flip_pair_events.kind` (SCHEMA.md 4.9; EVENTS.md 5.6, "Pair rows").
pub fn pair_event_code(kind: PairEventKind) -> i16 {
    match kind {
        PairEventKind::Hosted => 0,
        PairEventKind::Updated => 1,
        PairEventKind::Moved => 2,
        PairEventKind::Cancelled => 3,
    }
}

/// One `flip_pair_events` row (SCHEMA.md 4.9): a `PairSet` or `PairCancelled`, its kind, its word and its legs' amounts.
pub fn flip_pair_event(
    out: &mut CopyBuffer,
    dep: i16,
    r: &FlipPairEventRow,
) -> Result<(), StoreError> {
    out.row(18);
    position(
        out,
        dep,
        r.block_number,
        r.log_index,
        r.block_time,
        r.tx_hash,
    )?;
    out.bytes(&address(r.strategy))?
        .bytes(&address(r.clone))?
        .bytes(&address(r.owner))?;
    out.i64(i64::from(r.pair_id))?
        .i16(pair_event_code(r.kind))?
        .i64(i64::from(r.market_id.0))?
        .i32(i32::from(r.version.0))?;
    out.i64(i64::from(r.bid_pos.0))?
        .i64(i64::from(r.ask_pos.0))?
        .i32(int(r.bid_tick.0, "bid_tick")?)?
        .i32(int(r.ask_tick.0, "ask_tick")?)?;
    out.numeric(r.bid_amount)?.numeric(r.ask_amount)?;
    Ok(())
}

/// One `swaps` row (SCHEMA.md 4.10): a trade through a router.
pub fn swap(out: &mut CopyBuffer, dep: i16, r: &SwapRow) -> Result<(), StoreError> {
    out.row(23)
        .i16(dep)?
        .i64(big(r.block_number, "block_number")?)?;
    out.i32(int(r.log_index, "log_index")?)?
        .i32(int(r.sub_index, "sub_index")?)?
        .time(r.block_time)?
        .bytes(&word(r.tx_hash))?;
    out.bytes(&address(r.sender))?
        .bytes(&address(r.owner))?
        .bool(r.flows_known)?;
    swap_side(out, r.pay.as_ref())?;
    swap_side(out, r.receive.as_ref())?;
    match r.kept {
        Some(kept) => out.numeric(kept)?,
        None => out.null(),
    };
    out.i32(int(r.channel, "channel")?)?;
    match &r.executor {
        Some(executor) => {
            let length = i64::try_from(executor.fills_length).map_err(|_| {
                StoreError::Column("fills_length", executor.fills_length.to_string())
            })?;
            out.bytes(&address(executor.address))?
                .i64(length)?
                .bytes(&executor.fills)?;
        }
        None => {
            out.null().null().null();
        }
    }
    let markets: Vec<i64> = r.markets.iter().map(|market| i64::from(market.0)).collect();
    out.i64s(&markets)?;
    Ok(())
}

/// One side of a swap: its token, amount, whether it was native ETH, and its payer or recipient; all null when it is not
/// determined.
fn swap_side(out: &mut CopyBuffer, side: Option<&SwapSide>) -> Result<(), StoreError> {
    let Some(side) = side else {
        out.null().null().null().null();
        return Ok(());
    };
    out.bytes(&address(side.token))?
        .numeric(side.amount)?
        .bool(side.native)?;
    match side.party {
        Some(party) => out.bytes(&address(party))?,
        None => out.null(),
    };
    Ok(())
}

/// One `anomalies` row: its `detail` the decoded fields and what was expected, as a JSON object.
pub fn anomaly(out: &mut CopyBuffer, dep: i16, r: &AnomalyRow) -> Result<(), StoreError> {
    out.row(8);
    position(
        out,
        dep,
        r.block_number,
        r.log_index,
        r.block_time,
        r.tx_hash,
    )?;
    out.bytes(&address(r.emitter))?.text(r.kind.as_str())?;
    let detail: serde_json::Map<String, serde_json::Value> = (r.detail.iter())
        .map(|(key, value)| ((*key).to_owned(), serde_json::Value::String(value.clone())))
        .collect();
    out.jsonb(&serde_json::Value::Object(detail))?;
    Ok(())
}
