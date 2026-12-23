//! What an owner's live pairs read from history (API.md 6.7; ALGORITHMS.md 11.4, 11.5): each leg's stored amount, the
//! `open_after` of its record's newest `modify` row in `order_events` (SCHEMA.md 4.3, by `order_events_pool`), each
//! pair's round trips since a time, its `flips` rows with `round_trip` (SCHEMA.md 4.4, by `flips_strategy`), and each
//! pair's hosting and last update, its `flip_pair_events` rows of kinds `hosted` and `updated` (SCHEMA.md 4.9, by
//! `flip_pair_events_pair`). And the pairs of orders (EVENTS.md 5.6, "An order's pair"; API.md 3.1), each read by its
//! record's creating log from `pool_orders` (SCHEMA.md 3.5), its maker's strategy from `flip_strategies` (3.9), and
//! the `flip_pair_events` and `flips` of that transaction.

use alloy_primitives::{Address, B256, U256};
use sqlx::PgConnection;
use std::collections::BTreeMap;

use crate::store::StoreError;
use crate::store::columns::{big, narrow, parse_address, parse_amount, parse_word, unsigned};

/// A pool record's key: `(market_id, version, pos, incarnation)`.
pub type RecordKey = (i64, i32, i64, i32);

/// Each record's newest `modify` row's `open_after`, in `records`' order: what its latest modify stored; none when no
/// such row is held (no modify since the history coverage, or none in a month still held).
pub async fn last_modified(
    conn: &mut PgConnection,
    dep: i16,
    records: &[RecordKey],
) -> Result<Vec<Option<U256>>, StoreError> {
    let index: Vec<i64> = (0..records.len())
        .map(|i| i64::try_from(i).map_err(|_| StoreError::Column("index", i.to_string())))
        .collect::<Result<_, _>>()?;
    let markets: Vec<i64> = records.iter().map(|k| k.0).collect();
    let versions: Vec<i32> = records.iter().map(|k| k.1).collect();
    let positions: Vec<i64> = records.iter().map(|k| k.2).collect();
    let incarnations: Vec<i32> = records.iter().map(|k| k.3).collect();
    let rows = sqlx::query!(
        r#"SELECT k.i AS "i!", e.open_after::text AS "open_after!"
             FROM unnest($2::bigint[], $3::bigint[], $4::integer[], $5::bigint[], $6::integer[])
                  AS k(i, market_id, version, pos, incarnation)
             CROSS JOIN LATERAL (
                   SELECT o.open_after FROM order_events o
                    WHERE o.dep = $1 AND o.market_id = k.market_id AND o.version = k.version AND o.pos = k.pos
                      AND o.incarnation = k.incarnation AND o.kind = 2
                    ORDER BY o.block_number DESC, o.log_index DESC, o.sub_index DESC, o.seq DESC LIMIT 1) e"#,
        dep,
        &index,
        &markets,
        &versions,
        &positions,
        &incarnations,
    )
    .fetch_all(&mut *conn)
    .await?;
    let mut out = vec![None; records.len()];
    for row in rows {
        let bad = || StoreError::Column("index", row.i.to_string());
        let at = usize::try_from(row.i).map_err(|_| bad())?;
        *out.get_mut(at).ok_or_else(bad)? = Some(parse_amount(&row.open_after, "open_after")?);
    }
    Ok(out)
}

/// The round trips of each pair of `strategies` with `block_time` after `since` (unix seconds): its `flips` rows with
/// `round_trip`, by strategy and pair id; a pair without one is absent.
pub async fn round_trips_since(
    conn: &mut PgConnection,
    dep: i16,
    strategies: &[Address],
    since: u64,
) -> Result<BTreeMap<(Address, u32), u64>, StoreError> {
    let strategies: Vec<Vec<u8>> = strategies.iter().map(|a| a.to_vec()).collect();
    let rows = sqlx::query!(
        r#"SELECT strategy, pair_id, count(*) AS "trips!"
             FROM flips
            WHERE dep = $1 AND strategy = ANY($2) AND round_trip AND block_time > to_timestamp($3::bigint)
            GROUP BY strategy, pair_id"#,
        dep,
        &strategies,
        big(since, "since")?,
    )
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter()
        .map(|r| {
            Ok((
                (
                    parse_address(&r.strategy, "strategy")?,
                    narrow(r.pair_id, "pair_id")?,
                ),
                unsigned(r.trips, "round trips")?,
            ))
        })
        .collect()
}

/// A pair's hosting (ALGORITHMS.md 11.5): its `hosted` row's log and its legs' amounts then.
#[derive(Clone, Debug)]
pub struct Hosted {
    /// The block.
    pub block: u64,
    /// The block's time, unix seconds.
    pub time: u64,
    /// The transaction.
    pub tx: B256,
    /// The bid leg's amount after the `PairSet`, base wei.
    pub bid_amount: U256,
    /// The ask leg's.
    pub ask_amount: U256,
}

/// Each pair's hosting and the time of its newest `updated` row, in `pairs`' order (strategy, pair id): none for a row
/// not held (a pair hosted, or last updated, before the history coverage of an import).
pub async fn hostings(
    conn: &mut PgConnection,
    dep: i16,
    pairs: &[(Address, u32)],
) -> Result<Vec<(Option<Hosted>, Option<u64>)>, StoreError> {
    let index: Vec<i64> = (0..pairs.len())
        .map(|i| i64::try_from(i).map_err(|_| StoreError::Column("index", i.to_string())))
        .collect::<Result<_, _>>()?;
    let strategies: Vec<Vec<u8>> = pairs.iter().map(|p| p.0.to_vec()).collect();
    let ids: Vec<i64> = pairs.iter().map(|p| i64::from(p.1)).collect();
    let rows = sqlx::query!(
        r#"SELECT k.i AS "i!", h.block_number AS "block?", extract(epoch FROM h.block_time)::bigint AS "time?",
                  h.tx_hash AS "tx?", h.bid_amount::text AS "bid_amount?", h.ask_amount::text AS "ask_amount?",
                  extract(epoch FROM u.block_time)::bigint AS "updated?"
             FROM unnest($2::bigint[], $3::bytea[], $4::bigint[]) AS k(i, strategy, pair_id)
             LEFT JOIN LATERAL (
                   SELECT f.block_number, f.block_time, f.tx_hash, f.bid_amount, f.ask_amount FROM flip_pair_events f
                    WHERE f.dep = $1 AND f.strategy = k.strategy AND f.pair_id = k.pair_id AND f.kind = 0
                    ORDER BY f.block_number DESC, f.log_index DESC LIMIT 1) h ON true
             LEFT JOIN LATERAL (
                   SELECT f.block_time FROM flip_pair_events f
                    WHERE f.dep = $1 AND f.strategy = k.strategy AND f.pair_id = k.pair_id AND f.kind = 1
                    ORDER BY f.block_number DESC, f.log_index DESC LIMIT 1) u ON true"#,
        dep,
        &index,
        &strategies,
        &ids,
    )
    .fetch_all(&mut *conn)
    .await?;
    let mut out = vec![(None, None); pairs.len()];
    for row in rows {
        let bad = || StoreError::Column("index", row.i.to_string());
        let at = usize::try_from(row.i).map_err(|_| bad())?;
        let hosted = match (
            row.block,
            row.time,
            &row.tx,
            &row.bid_amount,
            &row.ask_amount,
        ) {
            (Some(block), Some(time), Some(tx), Some(bid), Some(ask)) => Some(Hosted {
                block: unsigned(block, "block_number")?,
                time: unsigned(time, "block_time")?,
                tx: parse_word(tx, "tx_hash")?,
                bid_amount: parse_amount(bid, "bid_amount")?,
                ask_amount: parse_amount(ask, "ask_amount")?,
            }),
            _ => None,
        };
        let updated = row.updated.map(|t| unsigned(t, "block_time")).transpose()?;
        *out.get_mut(at).ok_or_else(bad)? = (hosted, updated);
    }
    Ok(out)
}

/// An order's pair (EVENTS.md 5.6, "An order's pair") as the tables give it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OrderPair {
    /// The pair whose log bound the record's position in the transaction that created it.
    Bound {
        /// The maker's strategy.
        strategy: Address,
        /// The pair.
        pair_id: u32,
    },
    /// No pair log did: the order is of no pair.
    Unbound,
    /// The record was created up to the deployment's import, whose pair logs are not held (STATE.md 8.6).
    Imported,
}

/// The pairs of these orders, in `records`' order: each pool record's, by the first of a `PairSet` of its maker's
/// strategy naming its position on its side at its placed tick, and a `Flipped` of it naming its position and
/// incarnation, both after the log that created it and in its transaction. A `PairSet` names no incarnation, so one
/// logged after the position's next incarnation was created is not this record's. A record `pool_orders` does not
/// hold is of no pair.
pub async fn order_pairs(
    conn: &mut PgConnection,
    dep: i16,
    records: &[RecordKey],
) -> Result<Vec<OrderPair>, StoreError> {
    let index: Vec<i64> = (0..records.len())
        .map(|i| i64::try_from(i).map_err(|_| StoreError::Column("index", i.to_string())))
        .collect::<Result<_, _>>()?;
    let markets: Vec<i64> = records.iter().map(|k| k.0).collect();
    let versions: Vec<i32> = records.iter().map(|k| k.1).collect();
    let positions: Vec<i64> = records.iter().map(|k| k.2).collect();
    let incarnations: Vec<i32> = records.iter().map(|k| k.3).collect();
    let rows = sqlx::query!(
        r#"SELECT k.i AS "i!", s.strategy AS "strategy?", b.pair_id AS "pair_id?",
                  coalesce(o.created_block <= d.imported_block, false) AS "imported!"
             FROM unnest($2::bigint[], $3::bigint[], $4::integer[], $5::bigint[], $6::integer[])
                  AS k(i, market_id, version, pos, incarnation)
             JOIN pool_orders o ON o.dep = $1 AND o.market_id = k.market_id AND o.version = k.version
                  AND o.pos = k.pos AND o.incarnation = k.incarnation
             JOIN deployments d ON d.dep = $1
             LEFT JOIN flip_strategies s ON s.dep = $1 AND s.broker = o.maker
             LEFT JOIN LATERAL (
                   SELECT l.pair_id FROM (
                          SELECT e.pair_id, e.log_index FROM flip_pair_events e
                           WHERE e.dep = $1 AND e.owner = s.owner AND e.block_number = o.created_block
                             AND e.log_index > o.created_log_index AND e.strategy = s.strategy
                             AND e.tx_hash = o.created_tx AND e.kind <> 3
                             AND e.market_id = o.market_id AND e.version = o.version
                             AND CASE WHEN o.is_bid THEN e.bid_pos = o.pos AND e.bid_tick = o.placed_tick
                                      ELSE e.ask_pos = o.pos AND e.ask_tick = o.placed_tick END
                             AND NOT EXISTS (
                                 SELECT 1 FROM pool_orders n
                                  WHERE n.dep = $1 AND n.market_id = o.market_id AND n.version = o.version
                                    AND n.pos = o.pos AND n.incarnation = o.incarnation + 1
                                    AND n.created_block = o.created_block AND n.created_log_index < e.log_index)
                          UNION ALL
                          SELECT f.pair_id, f.log_index FROM flips f
                           WHERE f.dep = $1 AND f.strategy = s.strategy AND f.block_number = o.created_block
                             AND f.tx_hash = o.created_tx
                             AND f.market_id = o.market_id AND f.version = o.version
                             AND f.leg_pos = o.pos AND f.leg_incarnation = o.incarnation
                   ) l
                    ORDER BY l.log_index LIMIT 1) b ON true"#,
        dep,
        &index,
        &markets,
        &versions,
        &positions,
        &incarnations,
    )
    .fetch_all(&mut *conn)
    .await?;
    let mut out = vec![OrderPair::Unbound; records.len()];
    for row in rows {
        let bad = || StoreError::Column("index", row.i.to_string());
        let at = usize::try_from(row.i).map_err(|_| bad())?;
        let found = match (&row.strategy, row.pair_id) {
            _ if row.imported => OrderPair::Imported,
            (Some(strategy), Some(pair_id)) => OrderPair::Bound {
                strategy: parse_address(strategy, "strategy")?,
                pair_id: narrow(pair_id, "pair_id")?,
            },
            _ => OrderPair::Unbound,
        };
        *out.get_mut(at).ok_or_else(bad)? = found;
    }
    Ok(out)
}
