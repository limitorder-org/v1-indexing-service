//! The pairs a response's orders are of (API.md 3.1 `pair`, 3.3, 6.3; EVENTS.md 5.6, "An order's pair"): read for the
//! response's pool records in its transaction, those of a maker with a strategy, then named in its Orders, Fills and
//! History rows. A record created up to a deployment's import has the live pair whose leg it is (STATE.md 8.6), from
//! the served state.

use alloy_primitives::Address;
use olobook_core::derived::balances::pair_leg;
use olobook_core::state::rows::{FillRow, OrderEventRow, RowOrder};
use olobook_core::state::types::PoolOrder;
use olobook_core::state::{DeploymentState, PositionKey};
use serde_json::{Value, json};
use sqlx::PgConnection;
use std::collections::BTreeMap;

use super::error::ApiError;
use super::list::hex_address;
use super::meta::{Meta, at_view};
use crate::store::rows::read_pairs::{self, OrderPair, RecordKey};
use crate::view::Publisher;

/// A pool record as a row names its order: its position, incarnation and maker.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Record {
    /// `(market, version, pos)`.
    pub key: PositionKey,
    /// The incarnation.
    pub incarnation: u32,
    /// The position's maker.
    pub maker: Address,
}

impl Record {
    /// The record at `key`.
    pub fn at(key: PositionKey, record: &PoolOrder) -> Record {
        Record {
            key,
            incarnation: record.incarnation,
            maker: record.maker,
        }
    }

    /// The record a fill filled; none for a batch sub-order's.
    pub fn filled(fill: &FillRow) -> Option<Record> {
        match fill.order {
            RowOrder::Pool { pos } => Some(Record {
                key: (fill.market_id, fill.version, pos),
                incarnation: fill.incarnation,
                maker: fill.maker,
            }),
            RowOrder::Batch { .. } => None,
        }
    }

    /// The record of an `order_events` row; none for a batch sub-order's.
    pub fn changed(event: &OrderEventRow) -> Option<Record> {
        match event.order {
            RowOrder::Pool { pos } => Some(Record {
                key: (event.market_id, event.version, pos),
                incarnation: event.incarnation,
                maker: event.maker,
            }),
            RowOrder::Batch { .. } => None,
        }
    }

    /// The record's key in `pool_orders`; none when its incarnation is past the column's range, which no record's is.
    fn stored(&self) -> Option<RecordKey> {
        Some((
            i64::from(self.key.0.0),
            i32::from(self.key.1.0),
            i64::from(self.key.2.0),
            i32::try_from(self.incarnation).ok()?,
        ))
    }
}

/// A Flip to Make pair as a row names it: `{ strategy, clone, pairId }`.
pub fn pair_json(strategy: Address, clone: Address, pair_id: u32) -> Value {
    json!({ "strategy": hex_address(strategy), "clone": hex_address(clone), "pairId": pair_id })
}

/// The pairs of a response's records.
#[derive(Debug, Default)]
pub struct Pairs(BTreeMap<RecordKey, OrderPair>);

impl Pairs {
    /// Reads the pairs of `records` in the response's transaction. A record of a maker without a strategy is of no
    /// pair, and is not read.
    pub async fn read(
        tx: &mut PgConnection,
        (publisher, meta, dep): (&Publisher, &Meta, i16),
        records: impl IntoIterator<Item = Record>,
    ) -> Result<Pairs, ApiError> {
        let records: Vec<Record> = records.into_iter().collect();
        if records.is_empty() {
            return Ok(Pairs::default());
        }
        let mut keys: Vec<RecordKey> = at_view(publisher, meta, |state| {
            let book = state.book();
            records
                .iter()
                .filter(|r| book.broker(r.maker).is_some_and(|b| b.strategy.is_some()))
                .filter_map(Record::stored)
                .collect()
        })?;
        keys.sort_unstable();
        keys.dedup();
        if keys.is_empty() {
            return Ok(Pairs::default());
        }
        let found = read_pairs::order_pairs(tx, dep, &keys)
            .await
            .map_err(|e| ApiError::internal(e.to_string()))?;
        Ok(Pairs(keys.into_iter().zip(found).collect()))
    }

    /// The `pair` of the record at the served state: null for one of no pair.
    pub fn of(&self, state: &DeploymentState, record: Record) -> Value {
        match record.stored().and_then(|key| self.0.get(&key)) {
            Some(OrderPair::Bound { strategy, pair_id }) => {
                pair_json(*strategy, record.maker, *pair_id)
            }
            Some(OrderPair::Imported) => live_leg(state, record),
            Some(OrderPair::Unbound) | None => Value::Null,
        }
    }
}

/// The live pair whose leg the record is (EVENTS.md 5.6, "Pairs and legs"): the leg the core finds on the record's
/// side of the pair its position is bound to is this record; null for any other.
fn live_leg(state: &DeploymentState, at: Record) -> Value {
    let book = state.book();
    let Some(record) = book
        .position(at.key)
        .filter(|r| r.incarnation == at.incarnation)
    else {
        return Value::Null;
    };
    let Some(strategy) = book.broker(record.maker).and_then(|b| b.strategy) else {
        return Value::Null;
    };
    let Some(pair) = book
        .binding((strategy, at.key.0, at.key.1, at.key.2))
        .and_then(|id| book.flip_pair((strategy, id)))
    else {
        return Value::Null;
    };
    let pos = if record.is_bid {
        pair.bid_pos
    } else {
        pair.ask_pos
    };
    let is_leg = (pair.market_id, pair.version, pos) == at.key
        && pair_leg(state, pair, record.maker, record.is_bid)
            .is_some_and(|leg| leg.incarnation == record.incarnation);
    if is_leg {
        pair_json(strategy, record.maker, pair.pair_id)
    } else {
        Value::Null
    }
}
