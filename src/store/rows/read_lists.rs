//! The service lists read back (API.md 2.3, 5.3; SCHEMA.md 4.6, 4.7): `anomalies` newest first by `(block,
//! log_index)` (list 1) and `batch_updates` newest first by the same key (list 4) with each call's `order_events`
//! rows, by the index of the filter.

use alloy_primitives::{Address, B256, U256};
use serde_json::Value;
use sqlx::PgConnection;

use crate::store::StoreError;
use crate::store::columns::{narrow, parse_address, parse_amount, parse_word, unsigned};

/// An `anomalies` row (SCHEMA.md 4.6).
#[derive(Clone, Debug, PartialEq)]
pub struct Anomaly {
    /// The log's block.
    pub block: u64,
    /// Its index.
    pub log_index: u32,
    /// The block's time, unix seconds.
    pub time: u64,
    /// The transaction.
    pub tx: B256,
    /// The log's emitter.
    pub emitter: Address,
    /// The failed check.
    pub kind: String,
    /// The decoded fields and what was expected.
    pub detail: Value,
}

/// The anomalies strictly below `(block, log_index)` and not below `floor`, newest first, at most `limit`.
pub async fn anomalies(
    conn: &mut PgConnection,
    dep: i16,
    below: (i64, i32),
    floor: i64,
    limit: i64,
) -> Result<Vec<Anomaly>, StoreError> {
    let rows = sqlx::query!(
        r#"SELECT block_number, log_index, extract(epoch FROM block_time)::bigint AS "time!", tx_hash, emitter, kind,
                  detail
             FROM anomalies
            WHERE dep = $1 AND (block_number, log_index) < ($2, $3) AND block_number >= $4
            ORDER BY block_number DESC, log_index DESC LIMIT $5"#,
        dep,
        below.0,
        below.1,
        floor,
        limit,
    )
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter()
        .map(|r| {
            Ok(Anomaly {
                block: unsigned(r.block_number, "block_number")?,
                log_index: narrow(r.log_index, "log_index")?,
                time: unsigned(r.time, "block_time")?,
                tx: parse_word(&r.tx_hash, "tx_hash")?,
                emitter: parse_address(&r.emitter, "emitter")?,
                kind: r.kind,
                detail: r.detail,
            })
        })
        .collect()
}

/// A `batch_updates` row (SCHEMA.md 4.7).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchCall {
    /// The `BatchUpdated`'s block.
    pub block: u64,
    /// Its log index.
    pub log_index: u32,
    /// The block's time, unix seconds.
    pub time: u64,
    /// The transaction.
    pub tx: B256,
    /// The market.
    pub market_id: u32,
    /// The version.
    pub version: u16,
    /// The slot's maker.
    pub maker: Address,
    /// Its attribution.
    pub owner: Address,
    /// The slot.
    pub slot: u16,
    /// The event's kind (SCHEMA.md 1.3 `batch_updates.kind`).
    pub kind: i16,
    /// The event's mask.
    pub acted: i16,
    /// The slot's main word before.
    pub word_before: B256,
    /// Its settlement word before.
    pub set_before: B256,
    /// The main word after.
    pub word_after: B256,
    /// The settlement word after.
    pub set_after: B256,
    /// The call's settled fees.
    pub fee: U256,
    /// The call's maker part.
    pub maker_part: U256,
}

/// Which calls a page reads (API.md 5.3): at most one filter.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CallFilter {
    /// Every call.
    All,
    /// One owner's (the maker's attribution).
    Owner(Address),
    /// One market's.
    Market(u32),
    /// One slot's, every version of it.
    Slot(u32, Address, u16),
}

/// A `batch_updates` row as the queries read it.
struct CallRecord {
    block_number: i64,
    log_index: i32,
    time: i64,
    tx_hash: Vec<u8>,
    market_id: i64,
    version: i32,
    maker: Vec<u8>,
    owner: Vec<u8>,
    slot: i32,
    kind: i16,
    acted: i16,
    word_before: Vec<u8>,
    set_before: Vec<u8>,
    word_after: Vec<u8>,
    set_after: Vec<u8>,
    fee: String,
    maker_part: String,
}

impl CallRecord {
    fn call(self) -> Result<BatchCall, StoreError> {
        Ok(BatchCall {
            block: unsigned(self.block_number, "block_number")?,
            log_index: narrow(self.log_index, "log_index")?,
            time: unsigned(self.time, "block_time")?,
            tx: parse_word(&self.tx_hash, "tx_hash")?,
            market_id: narrow(self.market_id, "market_id")?,
            version: narrow(self.version, "version")?,
            maker: parse_address(&self.maker, "maker")?,
            owner: parse_address(&self.owner, "owner")?,
            slot: narrow(self.slot, "slot")?,
            kind: self.kind,
            acted: self.acted,
            word_before: parse_word(&self.word_before, "word_before")?,
            set_before: parse_word(&self.set_before, "set_before")?,
            word_after: parse_word(&self.word_after, "word_after")?,
            set_after: parse_word(&self.set_after, "set_after")?,
            fee: parse_amount(&self.fee, "fee")?,
            maker_part: parse_amount(&self.maker_part, "maker_part")?,
        })
    }
}

/// A filter as the query binds it: owner, market, maker, slot.
type Columns = (Option<Vec<u8>>, Option<i64>, Option<Vec<u8>>, Option<i32>);

/// The calls of `filter` strictly below `(block, log_index)` and not below `floor`, newest first, at most `limit`.
pub async fn batch_calls(
    conn: &mut PgConnection,
    (dep, filter): (i16, CallFilter),
    below: (i64, i32),
    floor: i64,
    limit: i64,
) -> Result<Vec<BatchCall>, StoreError> {
    let (owner, market, maker, slot): Columns = match filter {
        CallFilter::All => (None, None, None, None),
        CallFilter::Owner(o) => (Some(o.to_vec()), None, None, None),
        CallFilter::Market(m) => (None, Some(i64::from(m)), None, None),
        CallFilter::Slot(m, k, s) => (
            None,
            Some(i64::from(m)),
            Some(k.to_vec()),
            Some(i32::from(s)),
        ),
    };
    let records = sqlx::query_as!(
        CallRecord,
        r#"SELECT block_number, log_index, extract(epoch FROM block_time)::bigint AS "time!", tx_hash, market_id,
                  version, maker, owner, slot, kind, acted, word_before, set_before, word_after, set_after,
                  fee::text AS "fee!", maker_part::text AS "maker_part!"
             FROM batch_updates
            WHERE dep = $1 AND ($2::bytea IS NULL OR owner = $2) AND ($3::bigint IS NULL OR market_id = $3)
              AND ($4::bytea IS NULL OR maker = $4) AND ($5::integer IS NULL OR slot = $5)
              AND (block_number, log_index) < ($6, $7) AND block_number >= $8
            ORDER BY block_number DESC, log_index DESC LIMIT $9"#,
        dep,
        owner,
        market,
        maker,
        slot,
        below.0,
        below.1,
        floor,
        limit,
    )
    .fetch_all(&mut *conn)
    .await?;
    records.into_iter().map(CallRecord::call).collect()
}

/// A call's `order_events` row as API.md 5.3 `subOrders` lists it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SubOrder {
    /// The call's `BatchUpdated` block.
    pub block: u64,
    /// Its log index.
    pub log_index: u32,
    /// The sub-order's index.
    pub index: u32,
    /// The record's incarnation.
    pub incarnation: u32,
    /// The row's seq (EVENTS.md 4.12).
    pub seq: i16,
    /// `fee`.
    pub fee: U256,
    /// `maker_part`: the split (ALGORITHMS.md 6.1).
    pub maker_part: U256,
    /// `filled_paid`.
    pub filled_paid: U256,
    /// `proceeds`.
    pub proceeds: U256,
    /// `refund`.
    pub refund: U256,
    /// `escrow`.
    pub escrow: U256,
    /// `give_back`.
    pub give_back: U256,
}

/// The `order_events` rows of the calls at `positions` (`(block, log_index)`), in sub-order and seq order.
pub async fn sub_orders(
    conn: &mut PgConnection,
    dep: i16,
    positions: &[(u64, u32)],
) -> Result<Vec<SubOrder>, StoreError> {
    let blocks: Vec<i64> = positions
        .iter()
        .map(|(b, _)| i64::try_from(*b).unwrap_or(i64::MAX))
        .collect();
    let logs: Vec<i32> = positions
        .iter()
        .map(|(_, l)| i32::try_from(*l).unwrap_or(i32::MAX))
        .collect();
    let rows = sqlx::query!(
        r#"SELECT e.block_number, e.log_index, e.sub_index, e.incarnation, e.seq, e.fee::text AS "fee!",
                  e.maker_part::text AS "maker_part!", e.filled_paid::text AS "filled_paid!",
                  e.proceeds::text AS "proceeds!", e.refund::text AS "refund!", e.escrow::text AS "escrow!",
                  e.give_back::text AS "give_back!"
             FROM order_events e JOIN unnest($2::bigint[], $3::integer[]) AS p(block_number, log_index)
                  ON e.block_number = p.block_number AND e.log_index = p.log_index
            WHERE e.dep = $1 AND e.kind BETWEEN 10 AND 14
            ORDER BY e.block_number, e.log_index, e.sub_index, e.seq"#,
        dep,
        &blocks,
        &logs,
    )
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter()
        .map(|r| {
            Ok(SubOrder {
                block: unsigned(r.block_number, "block_number")?,
                log_index: narrow(r.log_index, "log_index")?,
                index: narrow(r.sub_index, "sub_index")?,
                incarnation: narrow(r.incarnation, "incarnation")?,
                seq: r.seq,
                fee: parse_amount(&r.fee, "fee")?,
                maker_part: parse_amount(&r.maker_part, "maker_part")?,
                filled_paid: parse_amount(&r.filled_paid, "filled_paid")?,
                proceeds: parse_amount(&r.proceeds, "proceeds")?,
                refund: parse_amount(&r.refund, "refund")?,
                escrow: parse_amount(&r.escrow, "escrow")?,
                give_back: parse_amount(&r.give_back, "give_back")?,
            })
        })
        .collect()
}
