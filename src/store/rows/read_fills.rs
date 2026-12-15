//! `fills` read back for the API's lists (API.md 5.2, 1.6, list 3; SCHEMA.md 4.2): a page in the order of the full key
//! `(block, logIndex, subIndex)`, newest first below a bound or oldest first above one, by the index of its filter (one
//! static query per filter and order); without a filter and oldest first, the global fill feed. Rows come back as the
//! core's typed rows, each with its take's transaction, taker and owner (by `takes_pos`).

use alloy_primitives::Address;
use olobook_core::protocol::ids::MarketId;
use olobook_core::state::rows::{FillRow, RowOrder};
use sqlx::PgConnection;

use super::read::{market, position, slot, tick, version};
use super::read_takes::TakeKey;
use crate::store::StoreError;
use crate::store::columns::{address, big, narrow, parse_address, parse_amount, unsigned};

/// The fills a list reads (API.md 5.2): at most one filter.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FillFilter {
    /// Every fill: the global fill feed oldest first.
    All,
    /// One market's.
    Market(MarketId),
    /// One owner's (the maker's attribution).
    Owner(Address),
    /// One take's, in record order.
    Take(TakeKey),
}

/// A page's position in key order: newest first strictly below `(block, log_index, sub_index)` and not below
/// `min_block`, or oldest first strictly above it. A bound's −1 stands before every value of its field.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FillBound {
    /// Newest first.
    Below {
        /// The key.
        key: (i64, i32, i32),
        /// The history coverage.
        min_block: i64,
    },
    /// Oldest first.
    Above {
        /// The key.
        key: (i64, i32, i32),
    },
}

/// A `fills` row as the queries read it.
pub(super) struct FillRecord {
    pub(super) block_number: i64,
    pub(super) log_index: i32,
    pub(super) sub_index: i32,
    pub(super) block_time: i64,
    pub(super) market_id: i64,
    pub(super) version: i32,
    pub(super) pos: Option<i64>,
    pub(super) slot: Option<i32>,
    pub(super) idx: Option<i16>,
    pub(super) incarnation: i32,
    pub(super) maker: Vec<u8>,
    pub(super) owner: Vec<u8>,
    pub(super) is_bid: bool,
    pub(super) tick: i32,
    pub(super) q: i16,
    pub(super) units: i64,
    pub(super) open_after: String,
    pub(super) unclaimed_after: String,
    pub(super) self_trade: bool,
    pub(super) tx_hash: Vec<u8>,
    pub(super) taker: Vec<u8>,
    pub(super) take_owner: Vec<u8>,
}

/// The take a fill belongs to, as its Fill object shows it (API.md 3.3: `tx`, `taker`, `takerOwner`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TakeOf {
    /// The take's transaction.
    pub tx: alloy_primitives::B256,
    /// The take's taker as logged.
    pub taker: Address,
    /// The take's owner (EVENTS.md 7.2).
    pub owner: Address,
}

impl FillRecord {
    /// The core's row and its take.
    pub(super) fn row(self) -> Result<(FillRow, TakeOf), StoreError> {
        let take = TakeOf {
            tx: crate::store::columns::parse_word(&self.tx_hash, "tx_hash")?,
            taker: parse_address(&self.taker, "taker")?,
            owner: parse_address(&self.take_owner, "owner")?,
        };
        let order = match (self.pos, self.slot, self.idx) {
            (Some(pos), None, None) => RowOrder::Pool {
                pos: position(pos)?,
            },
            (None, Some(index), Some(idx)) => RowOrder::Batch {
                slot: slot(index)?,
                idx: narrow(idx, "idx")?,
            },
            _ => {
                return Err(StoreError::Column(
                    "fills",
                    "an order neither pool nor batch".to_owned(),
                ));
            }
        };
        let row = FillRow {
            block_number: unsigned(self.block_number, "block_number")?,
            log_index: narrow(self.log_index, "log_index")?,
            sub_index: narrow(self.sub_index, "sub_index")?,
            block_time: unsigned(self.block_time, "block_time")?,
            market_id: market(self.market_id)?,
            version: version(self.version)?,
            order,
            incarnation: narrow(self.incarnation, "incarnation")?,
            maker: parse_address(&self.maker, "maker")?,
            owner: parse_address(&self.owner, "owner")?,
            is_bid: self.is_bid,
            tick: tick(self.tick, "tick")?,
            q: narrow(self.q, "q")?,
            units: narrow(self.units, "units")?,
            open_after: parse_amount(&self.open_after, "open_after")?,
            unclaimed_after: parse_amount(&self.unclaimed_after, "unclaimed_after")?,
            self_trade: self.self_trade,
        };
        Ok((row, take))
    }
}

macro_rules! fills_query {
    ($sql:literal, $($arg:expr),*) => {
        sqlx::query_as!(FillRecord, $sql, $($arg),*)
    };
}

/// A page of fills.
pub async fn fills(
    conn: &mut PgConnection,
    dep: i16,
    filter: FillFilter,
    bound: FillBound,
    limit: i64,
) -> Result<Vec<(FillRow, TakeOf)>, StoreError> {
    let records = match (filter, bound) {
        (FillFilter::All, FillBound::Below { key, min_block }) => fills_query!(
            r#"SELECT f.block_number, f.log_index, f.sub_index, extract(epoch FROM f.block_time)::bigint AS "block_time!",
                      f.market_id, f.version, f.pos, f.slot, f.idx, f.incarnation, f.maker, f.owner, f.is_bid, f.tick, f.q,
                      f.units, f.open_after::text AS "open_after!", f.unclaimed_after::text AS "unclaimed_after!",
                      f.self_trade, t.tx_hash, t.taker, t.owner AS take_owner
                 FROM fills f JOIN takes t ON t.dep = f.dep AND t.block_number = f.block_number AND t.log_index = f.log_index
                WHERE f.dep = $1 AND (f.block_number, f.log_index, f.sub_index) < ($2, $3, $4) AND f.block_number >= $5
                ORDER BY f.block_number DESC, f.log_index DESC, f.sub_index DESC LIMIT $6"#,
            dep, key.0, key.1, key.2, min_block, limit
        )
        .fetch_all(&mut *conn)
        .await?,
        (FillFilter::All, FillBound::Above { key }) => fills_query!(
            r#"SELECT f.block_number, f.log_index, f.sub_index, extract(epoch FROM f.block_time)::bigint AS "block_time!",
                      f.market_id, f.version, f.pos, f.slot, f.idx, f.incarnation, f.maker, f.owner, f.is_bid, f.tick, f.q,
                      f.units, f.open_after::text AS "open_after!", f.unclaimed_after::text AS "unclaimed_after!",
                      f.self_trade, t.tx_hash, t.taker, t.owner AS take_owner
                 FROM fills f JOIN takes t ON t.dep = f.dep AND t.block_number = f.block_number AND t.log_index = f.log_index
                WHERE f.dep = $1 AND (f.block_number, f.log_index, f.sub_index) > ($2, $3, $4)
                ORDER BY f.block_number, f.log_index, f.sub_index LIMIT $5"#,
            dep, key.0, key.1, key.2, limit
        )
        .fetch_all(&mut *conn)
        .await?,
        (FillFilter::Market(id), bound) => market_fills(conn, dep, i64::from(id.0), bound, limit).await?,
        (FillFilter::Owner(owner), bound) => owner_fills(conn, dep, address(owner), bound, limit).await?,
        (FillFilter::Take(take), bound) => take_fills(conn, dep, take, bound, limit).await?,
    };
    records.into_iter().map(FillRecord::row).collect()
}

async fn market_fills(
    conn: &mut PgConnection,
    dep: i16,
    market_id: i64,
    bound: FillBound,
    limit: i64,
) -> Result<Vec<FillRecord>, StoreError> {
    Ok(match bound {
        FillBound::Below { key, min_block } => fills_query!(
            r#"SELECT f.block_number, f.log_index, f.sub_index, extract(epoch FROM f.block_time)::bigint AS "block_time!",
                      f.market_id, f.version, f.pos, f.slot, f.idx, f.incarnation, f.maker, f.owner, f.is_bid, f.tick, f.q,
                      f.units, f.open_after::text AS "open_after!", f.unclaimed_after::text AS "unclaimed_after!",
                      f.self_trade, t.tx_hash, t.taker, t.owner AS take_owner
                 FROM fills f JOIN takes t ON t.dep = f.dep AND t.block_number = f.block_number AND t.log_index = f.log_index
                WHERE f.dep = $1 AND f.market_id = $2 AND (f.block_number, f.log_index, f.sub_index) < ($3, $4, $5)
                  AND f.block_number >= $6
                ORDER BY f.block_number DESC, f.log_index DESC, f.sub_index DESC LIMIT $7"#,
            dep, market_id, key.0, key.1, key.2, min_block, limit
        )
        .fetch_all(&mut *conn)
        .await?,
        FillBound::Above { key } => fills_query!(
            r#"SELECT f.block_number, f.log_index, f.sub_index, extract(epoch FROM f.block_time)::bigint AS "block_time!",
                      f.market_id, f.version, f.pos, f.slot, f.idx, f.incarnation, f.maker, f.owner, f.is_bid, f.tick, f.q,
                      f.units, f.open_after::text AS "open_after!", f.unclaimed_after::text AS "unclaimed_after!",
                      f.self_trade, t.tx_hash, t.taker, t.owner AS take_owner
                 FROM fills f JOIN takes t ON t.dep = f.dep AND t.block_number = f.block_number AND t.log_index = f.log_index
                WHERE f.dep = $1 AND f.market_id = $2 AND (f.block_number, f.log_index, f.sub_index) > ($3, $4, $5)
                ORDER BY f.block_number, f.log_index, f.sub_index LIMIT $6"#,
            dep, market_id, key.0, key.1, key.2, limit
        )
        .fetch_all(&mut *conn)
        .await?,
    })
}

async fn owner_fills(
    conn: &mut PgConnection,
    dep: i16,
    owner: Vec<u8>,
    bound: FillBound,
    limit: i64,
) -> Result<Vec<FillRecord>, StoreError> {
    Ok(match bound {
        FillBound::Below { key, min_block } => fills_query!(
            r#"SELECT f.block_number, f.log_index, f.sub_index, extract(epoch FROM f.block_time)::bigint AS "block_time!",
                      f.market_id, f.version, f.pos, f.slot, f.idx, f.incarnation, f.maker, f.owner, f.is_bid, f.tick, f.q,
                      f.units, f.open_after::text AS "open_after!", f.unclaimed_after::text AS "unclaimed_after!",
                      f.self_trade, t.tx_hash, t.taker, t.owner AS take_owner
                 FROM fills f JOIN takes t ON t.dep = f.dep AND t.block_number = f.block_number AND t.log_index = f.log_index
                WHERE f.dep = $1 AND f.owner = $2 AND (f.block_number, f.log_index, f.sub_index) < ($3, $4, $5)
                  AND f.block_number >= $6
                ORDER BY f.block_number DESC, f.log_index DESC, f.sub_index DESC LIMIT $7"#,
            dep, owner, key.0, key.1, key.2, min_block, limit
        )
        .fetch_all(&mut *conn)
        .await?,
        FillBound::Above { key } => fills_query!(
            r#"SELECT f.block_number, f.log_index, f.sub_index, extract(epoch FROM f.block_time)::bigint AS "block_time!",
                      f.market_id, f.version, f.pos, f.slot, f.idx, f.incarnation, f.maker, f.owner, f.is_bid, f.tick, f.q,
                      f.units, f.open_after::text AS "open_after!", f.unclaimed_after::text AS "unclaimed_after!",
                      f.self_trade, t.tx_hash, t.taker, t.owner AS take_owner
                 FROM fills f JOIN takes t ON t.dep = f.dep AND t.block_number = f.block_number AND t.log_index = f.log_index
                WHERE f.dep = $1 AND f.owner = $2 AND (f.block_number, f.log_index, f.sub_index) > ($3, $4, $5)
                ORDER BY f.block_number, f.log_index, f.sub_index LIMIT $6"#,
            dep, owner, key.0, key.1, key.2, limit
        )
        .fetch_all(&mut *conn)
        .await?,
    })
}

async fn take_fills(
    conn: &mut PgConnection,
    dep: i16,
    take: TakeKey,
    bound: FillBound,
    limit: i64,
) -> Result<Vec<FillRecord>, StoreError> {
    let block = big(take.0, "block_number")?;
    let log =
        i32::try_from(take.1).map_err(|_| StoreError::Column("log_index", take.1.to_string()))?;
    Ok(match bound {
        FillBound::Below { key, min_block } => fills_query!(
            r#"SELECT f.block_number, f.log_index, f.sub_index, extract(epoch FROM f.block_time)::bigint AS "block_time!",
                      f.market_id, f.version, f.pos, f.slot, f.idx, f.incarnation, f.maker, f.owner, f.is_bid, f.tick, f.q,
                      f.units, f.open_after::text AS "open_after!", f.unclaimed_after::text AS "unclaimed_after!",
                      f.self_trade, t.tx_hash, t.taker, t.owner AS take_owner
                 FROM fills f JOIN takes t ON t.dep = f.dep AND t.block_number = f.block_number AND t.log_index = f.log_index
                WHERE f.dep = $1 AND f.block_number = $2 AND f.log_index = $3
                  AND (f.block_number, f.log_index, f.sub_index) < ($4, $5, $6) AND f.block_number >= $7
                ORDER BY f.sub_index DESC LIMIT $8"#,
            dep, block, log, key.0, key.1, key.2, min_block, limit
        )
        .fetch_all(&mut *conn)
        .await?,
        FillBound::Above { key } => fills_query!(
            r#"SELECT f.block_number, f.log_index, f.sub_index, extract(epoch FROM f.block_time)::bigint AS "block_time!",
                      f.market_id, f.version, f.pos, f.slot, f.idx, f.incarnation, f.maker, f.owner, f.is_bid, f.tick, f.q,
                      f.units, f.open_after::text AS "open_after!", f.unclaimed_after::text AS "unclaimed_after!",
                      f.self_trade, t.tx_hash, t.taker, t.owner AS take_owner
                 FROM fills f JOIN takes t ON t.dep = f.dep AND t.block_number = f.block_number AND t.log_index = f.log_index
                WHERE f.dep = $1 AND f.block_number = $2 AND f.log_index = $3
                  AND (f.block_number, f.log_index, f.sub_index) > ($4, $5, $6)
                ORDER BY f.sub_index LIMIT $7"#,
            dep, block, log, key.0, key.1, key.2, limit
        )
        .fetch_all(&mut *conn)
        .await?,
    })
}
