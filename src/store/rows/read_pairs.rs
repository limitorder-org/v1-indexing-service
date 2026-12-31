//! What an owner's live pairs read from history (API.md 6.7; ALGORITHMS.md 11.4, 11.5): each leg's stored amount, the
//! `open_after` of its record's newest `modify` row in `order_events` (SCHEMA.md 4.3, by `order_events_pool`), each
//! pair's round trips since a time, its `flips` rows with `round_trip` (SCHEMA.md 4.4, by `flips_strategy`), and each
//! pair's hosting and last update, its `flip_pair_events` rows of kinds `hosted` and `updated` (SCHEMA.md 4.9, by
//! `flip_pair_events_pair`). And the pairs that orders were placed for (EVENTS.md 5.6, "An order's pair"; API.md 3.1),
//! from their own rows (SCHEMA.md 3.5), for the rows that name an order by its key alone.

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

/// The pairs these pool records were placed for (EVENTS.md 5.6, "An order's pair"): each record's own columns, by its
/// primary key; a record placed for none is absent.
pub async fn order_pairs(
    conn: &mut PgConnection,
    dep: i16,
    records: &[RecordKey],
) -> Result<BTreeMap<RecordKey, (Address, u32)>, StoreError> {
    let markets: Vec<i64> = records.iter().map(|k| k.0).collect();
    let versions: Vec<i32> = records.iter().map(|k| k.1).collect();
    let positions: Vec<i64> = records.iter().map(|k| k.2).collect();
    let incarnations: Vec<i32> = records.iter().map(|k| k.3).collect();
    let rows = sqlx::query!(
        r#"SELECT o.market_id, o.version, o.pos, o.incarnation, o.pair_strategy AS "strategy!", o.pair_id AS "pair_id!"
             FROM pool_orders o
             JOIN unnest($2::bigint[], $3::integer[], $4::bigint[], $5::integer[]) AS k(market_id, version, pos, incarnation)
               ON (o.market_id, o.version, o.pos, o.incarnation) = (k.market_id, k.version, k.pos, k.incarnation)
            WHERE o.dep = $1 AND o.pair_id IS NOT NULL"#,
        dep,
        &markets,
        &versions,
        &positions,
        &incarnations,
    )
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter()
        .map(|r| {
            Ok((
                (r.market_id, r.version, r.pos, r.incarnation),
                (
                    parse_address(&r.strategy, "pair_strategy")?,
                    narrow(r.pair_id, "pair_id")?,
                ),
            ))
        })
        .collect()
}
