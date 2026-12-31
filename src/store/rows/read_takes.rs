//! `takes` and their first fills read back for the API's lists (API.md 5.1, 1.6; SCHEMA.md 4.1, 4.2): a page in the
//! order of the full key `(block, logIndex)`, newest first below a bound or oldest first above one, by the index of its
//! filter (one static query per filter and order, so each uses its index); then the first `n` fills of each take by
//! `fills_feed`. Rows come back as the core's typed rows.

use alloy_primitives::{Address, B256};
use olobook_core::protocol::ids::MarketId;
use olobook_core::state::rows::{FillRow, TakeRow};
use sqlx::PgConnection;
use std::collections::BTreeMap;

use super::read::{market, option_address, tick, version};
use super::read_fills::FillRecord;
use crate::store::StoreError;
use crate::store::columns::{
    address, big, narrow, parse_address, parse_amount, parse_word, unsigned, word,
};

/// A take's full key (API.md 1.6, list 2).
pub type TakeKey = (u64, u32);

/// The takes a list reads (API.md 5.1): at most one filter.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TakeFilter {
    /// Every take.
    All,
    /// One market's.
    Market(MarketId),
    /// One owner's (EVENTS.md 7.2).
    Owner(Address),
    /// One transaction's.
    Tx(B256),
}

/// A page's position in key order: newest first strictly below `(block, log_index)` and not below `min_block`, or
/// oldest first strictly above it. A bound of `log_index` −1 stands before every log of its block.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Bound {
    /// Newest first.
    Below {
        /// The key's block and log index.
        key: (i64, i32),
        /// The history coverage (API.md 1.6: never a row below `historyFrom.block`).
        min_block: i64,
    },
    /// Oldest first.
    Above {
        /// The key's block and log index.
        key: (i64, i32),
    },
}

pub(super) struct TakeRecord {
    pub(super) block_number: i64,
    pub(super) log_index: i32,
    pub(super) block_time: i64,
    pub(super) tx_hash: Vec<u8>,
    pub(super) market_id: i64,
    pub(super) version: i32,
    pub(super) taker: Vec<u8>,
    pub(super) owner: Vec<u8>,
    pub(super) is_buy: bool,
    pub(super) base: String,
    pub(super) quote: String,
    pub(super) fee: String,
    pub(super) fill_count: i32,
    pub(super) first_tick: i32,
    pub(super) last_tick: i32,
    pub(super) in_from: Option<Vec<u8>>,
    pub(super) out_to: Option<Vec<u8>>,
    pub(super) flows_known: Option<bool>,
    pub(super) swap_log_index: Option<i32>,
}

impl TakeRecord {
    pub(super) fn row(self) -> Result<TakeRow, StoreError> {
        Ok(TakeRow {
            block_number: unsigned(self.block_number, "block_number")?,
            log_index: narrow(self.log_index, "log_index")?,
            block_time: unsigned(self.block_time, "block_time")?,
            tx_hash: parse_word(&self.tx_hash, "tx_hash")?,
            market_id: market(self.market_id)?,
            version: version(self.version)?,
            taker: parse_address(&self.taker, "taker")?,
            owner: parse_address(&self.owner, "owner")?,
            is_buy: self.is_buy,
            base: parse_amount(&self.base, "base")?,
            quote: parse_amount(&self.quote, "quote")?,
            fee: parse_amount(&self.fee, "fee")?,
            fill_count: narrow(self.fill_count, "fill_count")?,
            first_tick: tick(self.first_tick, "first_tick")?,
            last_tick: tick(self.last_tick, "last_tick")?,
            in_from: option_address(self.in_from, "in_from")?,
            out_to: option_address(self.out_to, "out_to")?,
            flows_known: self.flows_known,
            swap_log_index: (self.swap_log_index)
                .map(|log_index| narrow(log_index, "swap_log_index"))
                .transpose()?,
        })
    }
}

/// Selects a takes query by its filter and bound; each arm one static, compile-time checked query.
macro_rules! takes_query {
    ($sql:literal, $($arg:expr),*) => {
        sqlx::query_as!(TakeRecord, $sql, $($arg),*)
    };
}

/// A page of takes.
pub async fn takes(
    conn: &mut PgConnection,
    dep: i16,
    filter: TakeFilter,
    bound: Bound,
    limit: i64,
) -> Result<Vec<TakeRow>, StoreError> {
    let records = match (filter, bound) {
        (TakeFilter::All, Bound::Below { key, min_block }) => {
            takes_query!(
                r#"SELECT block_number, log_index, extract(epoch FROM block_time)::bigint AS "block_time!", tx_hash,
                          market_id, version, taker, owner, is_buy, base::text AS "base!", quote::text AS "quote!",
                          fee::text AS "fee!", fill_count, first_tick, last_tick, in_from, out_to, flows_known,
                          swap_log_index
                     FROM takes WHERE dep = $1 AND (block_number, log_index) < ($2, $3) AND block_number >= $4
                    ORDER BY block_number DESC, log_index DESC LIMIT $5"#,
                dep, key.0, key.1, min_block, limit
            )
            .fetch_all(&mut *conn)
            .await?
        }
        (TakeFilter::All, Bound::Above { key }) => {
            takes_query!(
                r#"SELECT block_number, log_index, extract(epoch FROM block_time)::bigint AS "block_time!", tx_hash,
                          market_id, version, taker, owner, is_buy, base::text AS "base!", quote::text AS "quote!",
                          fee::text AS "fee!", fill_count, first_tick, last_tick, in_from, out_to, flows_known,
                          swap_log_index
                     FROM takes WHERE dep = $1 AND (block_number, log_index) > ($2, $3)
                    ORDER BY block_number, log_index LIMIT $4"#,
                dep, key.0, key.1, limit
            )
            .fetch_all(&mut *conn)
            .await?
        }
        (TakeFilter::Market(id), bound) => market_takes(conn, dep, i64::from(id.0), bound, limit).await?,
        (TakeFilter::Owner(owner), bound) => owner_takes(conn, dep, address(owner), bound, limit).await?,
        (TakeFilter::Tx(tx), bound) => tx_takes(conn, dep, word(tx), bound, limit).await?,
    };
    records.into_iter().map(TakeRecord::row).collect()
}

async fn market_takes(
    conn: &mut PgConnection,
    dep: i16,
    market_id: i64,
    bound: Bound,
    limit: i64,
) -> Result<Vec<TakeRecord>, StoreError> {
    Ok(match bound {
        Bound::Below { key, min_block } => {
            takes_query!(
                r#"SELECT block_number, log_index, extract(epoch FROM block_time)::bigint AS "block_time!", tx_hash,
                          market_id, version, taker, owner, is_buy, base::text AS "base!", quote::text AS "quote!",
                          fee::text AS "fee!", fill_count, first_tick, last_tick, in_from, out_to, flows_known,
                          swap_log_index
                     FROM takes WHERE dep = $1 AND market_id = $2 AND (block_number, log_index) < ($3, $4)
                      AND block_number >= $5
                    ORDER BY block_number DESC, log_index DESC LIMIT $6"#,
                dep, market_id, key.0, key.1, min_block, limit
            )
            .fetch_all(&mut *conn)
            .await?
        }
        Bound::Above { key } => {
            takes_query!(
                r#"SELECT block_number, log_index, extract(epoch FROM block_time)::bigint AS "block_time!", tx_hash,
                          market_id, version, taker, owner, is_buy, base::text AS "base!", quote::text AS "quote!",
                          fee::text AS "fee!", fill_count, first_tick, last_tick, in_from, out_to, flows_known,
                          swap_log_index
                     FROM takes WHERE dep = $1 AND market_id = $2 AND (block_number, log_index) > ($3, $4)
                    ORDER BY block_number, log_index LIMIT $5"#,
                dep, market_id, key.0, key.1, limit
            )
            .fetch_all(&mut *conn)
            .await?
        }
    })
}

async fn owner_takes(
    conn: &mut PgConnection,
    dep: i16,
    owner: Vec<u8>,
    bound: Bound,
    limit: i64,
) -> Result<Vec<TakeRecord>, StoreError> {
    Ok(match bound {
        Bound::Below { key, min_block } => {
            takes_query!(
                r#"SELECT block_number, log_index, extract(epoch FROM block_time)::bigint AS "block_time!", tx_hash,
                          market_id, version, taker, owner, is_buy, base::text AS "base!", quote::text AS "quote!",
                          fee::text AS "fee!", fill_count, first_tick, last_tick, in_from, out_to, flows_known,
                          swap_log_index
                     FROM takes WHERE dep = $1 AND owner = $2 AND (block_number, log_index) < ($3, $4)
                      AND block_number >= $5
                    ORDER BY block_number DESC, log_index DESC LIMIT $6"#,
                dep, owner, key.0, key.1, min_block, limit
            )
            .fetch_all(&mut *conn)
            .await?
        }
        Bound::Above { key } => {
            takes_query!(
                r#"SELECT block_number, log_index, extract(epoch FROM block_time)::bigint AS "block_time!", tx_hash,
                          market_id, version, taker, owner, is_buy, base::text AS "base!", quote::text AS "quote!",
                          fee::text AS "fee!", fill_count, first_tick, last_tick, in_from, out_to, flows_known,
                          swap_log_index
                     FROM takes WHERE dep = $1 AND owner = $2 AND (block_number, log_index) > ($3, $4)
                    ORDER BY block_number, log_index LIMIT $5"#,
                dep, owner, key.0, key.1, limit
            )
            .fetch_all(&mut *conn)
            .await?
        }
    })
}

async fn tx_takes(
    conn: &mut PgConnection,
    dep: i16,
    tx: Vec<u8>,
    bound: Bound,
    limit: i64,
) -> Result<Vec<TakeRecord>, StoreError> {
    Ok(match bound {
        Bound::Below { key, min_block } => {
            takes_query!(
                r#"SELECT block_number, log_index, extract(epoch FROM block_time)::bigint AS "block_time!", tx_hash,
                          market_id, version, taker, owner, is_buy, base::text AS "base!", quote::text AS "quote!",
                          fee::text AS "fee!", fill_count, first_tick, last_tick, in_from, out_to, flows_known,
                          swap_log_index
                     FROM takes WHERE dep = $1 AND tx_hash = $2 AND (block_number, log_index) < ($3, $4)
                      AND block_number >= $5
                    ORDER BY block_number DESC, log_index DESC LIMIT $6"#,
                dep, tx, key.0, key.1, min_block, limit
            )
            .fetch_all(&mut *conn)
            .await?
        }
        Bound::Above { key } => {
            takes_query!(
                r#"SELECT block_number, log_index, extract(epoch FROM block_time)::bigint AS "block_time!", tx_hash,
                          market_id, version, taker, owner, is_buy, base::text AS "base!", quote::text AS "quote!",
                          fee::text AS "fee!", fill_count, first_tick, last_tick, in_from, out_to, flows_known,
                          swap_log_index
                     FROM takes WHERE dep = $1 AND tx_hash = $2 AND (block_number, log_index) > ($3, $4)
                    ORDER BY block_number, log_index LIMIT $5"#,
                dep, tx, key.0, key.1, limit
            )
            .fetch_all(&mut *conn)
            .await?
        }
    })
}

/// The first `n` fills of each take of `keys`, in record order (API.md 5.1: `fills_feed` on `sub_index < fills`).
pub async fn first_fills(
    conn: &mut PgConnection,
    dep: i16,
    keys: &[TakeKey],
    n: u32,
) -> Result<BTreeMap<TakeKey, Vec<FillRow>>, StoreError> {
    let blocks = keys
        .iter()
        .map(|key| big(key.0, "block_number"))
        .collect::<Result<Vec<_>, _>>()?;
    let logs = keys
        .iter()
        .map(|key| {
            i32::try_from(key.1).map_err(|_| StoreError::Column("log_index", key.1.to_string()))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let rows = sqlx::query_as!(
        FillRecord,
        r#"SELECT f.block_number, f.log_index, f.sub_index, extract(epoch FROM f.block_time)::bigint AS "block_time!",
                  f.market_id, f.version, f.pos, f.slot, f.idx, f.incarnation, f.maker, f.owner, f.is_bid, f.tick, f.q,
                  f.units, f.open_after::text AS "open_after!", f.unclaimed_after::text AS "unclaimed_after!",
                  f.self_trade, t.tx_hash, t.taker, t.owner AS take_owner
             FROM fills f JOIN UNNEST($2::bigint[], $3::integer[]) AS k(block_number, log_index)
                  ON f.block_number = k.block_number AND f.log_index = k.log_index
                  JOIN takes t ON t.dep = f.dep AND t.block_number = f.block_number AND t.log_index = f.log_index
            WHERE f.dep = $1 AND f.sub_index < $4
            ORDER BY f.block_number, f.log_index, f.sub_index"#,
        dep,
        &blocks,
        &logs,
        i32::try_from(n).map_err(|_| StoreError::Column("sub_index", n.to_string()))?,
    )
    .fetch_all(&mut *conn)
    .await?;
    let mut fills: BTreeMap<TakeKey, Vec<FillRow>> = BTreeMap::new();
    for record in rows {
        let (row, _) = record.row()?;
        fills
            .entry((row.block_number, row.log_index))
            .or_default()
            .push(row);
    }
    Ok(fills)
}
