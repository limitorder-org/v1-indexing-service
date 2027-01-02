//! The `pair` of an order that a row names by its key alone, a Fill's and a History row's (API.md 3.3, 6.3; EVENTS.md
//! 5.6, "An order's pair"): read from the orders' `pool_orders` rows in the response's transaction, those of a maker with
//! a strategy. An Order (3.1) has its pair on its record.

use alloy_primitives::Address;
use olobook_core::state::rows::{FillRow, OrderEventRow, RowOrder};
use olobook_core::state::{DeploymentState, PositionKey};
use serde_json::{Value, json};
use sqlx::PgConnection;
use std::collections::BTreeMap;

use super::error::ApiError;
use super::list::hex_address;
use super::meta::{Meta, at_view};
use crate::store::rows::read_pairs::{self, RecordKey};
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

/// The keys of the records that may be of a pair: one of a maker without a strategy is of none, and is not read.
fn keys(state: &DeploymentState, records: impl IntoIterator<Item = Record>) -> Vec<RecordKey> {
    records
        .into_iter()
        .filter(|r| state.strategies_of(r.maker).next().is_some())
        .filter_map(|r| r.stored())
        .collect()
}

/// The pairs of a response's records.
#[derive(Debug, Default)]
pub struct Pairs(BTreeMap<RecordKey, (Address, u32)>);

impl Pairs {
    /// Reads the pairs of `records` in the response's transaction, the served state still at its view.
    pub async fn read(
        tx: &mut PgConnection,
        (publisher, meta, dep): (&Publisher, &Meta, i16),
        records: impl IntoIterator<Item = Record>,
    ) -> Result<Pairs, ApiError> {
        let records: Vec<Record> = records.into_iter().collect();
        if records.is_empty() {
            return Ok(Pairs::default());
        }
        let keys = at_view(publisher, meta, |state| keys(state, records))?;
        Pairs::of_keys(tx, dep, keys).await
    }

    /// Reads the pairs of `records` in the response's transaction, by the response's copy of the served state.
    pub async fn read_by(
        tx: &mut PgConnection,
        (state, dep): (&DeploymentState, i16),
        records: impl IntoIterator<Item = Record>,
    ) -> Result<Pairs, ApiError> {
        Pairs::of_keys(tx, dep, keys(state, records)).await
    }

    async fn of_keys(
        tx: &mut PgConnection,
        dep: i16,
        mut keys: Vec<RecordKey>,
    ) -> Result<Pairs, ApiError> {
        keys.sort_unstable();
        keys.dedup();
        if keys.is_empty() {
            return Ok(Pairs::default());
        }
        let found = read_pairs::order_pairs(tx, dep, &keys)
            .await
            .map_err(|e| ApiError::internal(e.to_string()))?;
        Ok(Pairs(found))
    }

    /// The record's `pair`: null for one of no pair.
    pub fn of(&self, record: Record) -> Value {
        match record.stored().and_then(|key| self.0.get(&key)) {
            Some((strategy, pair_id)) => pair_json(*strategy, record.maker, *pair_id),
            None => Value::Null,
        }
    }
}
