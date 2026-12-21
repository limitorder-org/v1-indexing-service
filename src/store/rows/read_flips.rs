//! `flips` read back (SCHEMA.md 4.4): the global feed's, oldest first above a key (API.md 5.2, `flips=true`; 1.6, list
//! 10), by `flips_feed`, each with its strategy's clone and owner and the fills it grew its leg by (API.md 3.5 `paid`),
//! by `order_events_owner`; and an owner's strategies', newest first at or below one (API.md 6.3), by `flips_strategy`.

use alloy_primitives::{Address, U256};
use olobook_core::protocol::ids::Tick;
use olobook_core::state::rows::FlipRow;
use sqlx::PgConnection;

use super::read::{market, position, tick, version};
use super::read_account::Source;
use crate::store::StoreError;
use crate::store::columns::{narrow, parse_address, parse_amount, parse_word, unsigned};

/// A `flips` row as the queries read it.
struct FlipRecord {
    block_number: i64,
    log_index: i32,
    block_time: i64,
    tx_hash: Vec<u8>,
    strategy: Vec<u8>,
    caller: Vec<u8>,
    pair_id: i64,
    market_id: i64,
    version: i32,
    from_version: i32,
    leg_pos: i64,
    leg_incarnation: i32,
    leg_tick: i32,
    leg_is_bid: bool,
    leg_amount: String,
    grown_by: String,
    round_trip: bool,
}

impl FlipRecord {
    fn row(self) -> Result<FlipRow, StoreError> {
        Ok(FlipRow {
            block_number: unsigned(self.block_number, "block_number")?,
            log_index: narrow(self.log_index, "log_index")?,
            block_time: unsigned(self.block_time, "block_time")?,
            tx_hash: parse_word(&self.tx_hash, "tx_hash")?,
            strategy: parse_address(&self.strategy, "strategy")?,
            caller: parse_address(&self.caller, "caller")?,
            pair_id: narrow(self.pair_id, "pair_id")?,
            market_id: market(self.market_id)?,
            version: version(self.version)?,
            from_version: version(self.from_version)?,
            leg_pos: position(self.leg_pos)?,
            leg_incarnation: narrow(self.leg_incarnation, "leg_incarnation")?,
            leg_tick: tick(self.leg_tick, "leg_tick")?,
            leg_is_bid: self.leg_is_bid,
            leg_amount: parse_amount(&self.leg_amount, "leg_amount")?,
            grown_by: parse_amount(&self.grown_by, "grown_by")?,
            round_trip: self.round_trip,
        })
    }
}

/// The fills a flip paid out of the pair's other leg and grew its leg by (API.md 3.5 `paid`): on the side the leg grown
/// is not.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Paid {
    /// The other leg's tick when they were paid.
    pub tick: Tick,
    /// The fills, base wei.
    pub base: U256,
}

/// A flip of the global feed (API.md 3.5).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FeedFlip {
    /// Its `flips` row.
    pub row: FlipRow,
    /// The strategy's clone.
    pub clone: Address,
    /// The clone's owner.
    pub owner: Address,
    /// What it grew the leg by.
    pub paid: Paid,
}

/// The flips strictly above `(block, log_index)`, oldest first. Each one's `paid` is the last `order_events` row before
/// its log, in its transaction, of the clone's orders in `from_version` of the market, on the other side, that settled
/// fills (API.md 3.5): a flip always has one, so a row without it is an error.
pub async fn feed(
    conn: &mut PgConnection,
    dep: i16,
    above: (i64, i32),
    limit: i64,
) -> Result<Vec<FeedFlip>, StoreError> {
    let rows = sqlx::query!(
        r#"SELECT f.block_number, f.log_index, extract(epoch FROM f.block_time)::bigint AS "block_time!", f.tx_hash,
                  f.strategy, f.caller, f.pair_id, f.market_id, f.version, f.from_version, f.leg_pos, f.leg_incarnation,
                  f.leg_tick, f.leg_is_bid, f.leg_amount::text AS "leg_amount!", f.grown_by::text AS "grown_by!",
                  f.round_trip, s.broker, s.owner, p.tick_before AS "paid_tick?", p.filled_paid::text AS "paid_base?"
             FROM flips f
             JOIN flip_strategies s ON s.dep = f.dep AND s.strategy = f.strategy
             LEFT JOIN LATERAL (
                   SELECT e.tick_before, e.filled_paid FROM order_events e
                    WHERE e.dep = f.dep AND e.owner = s.owner AND e.block_number = f.block_number
                      AND e.block_time = f.block_time AND e.log_index < f.log_index AND e.tx_hash = f.tx_hash
                      AND e.maker = s.broker AND e.market_id = f.market_id AND e.version = f.from_version
                      AND e.is_bid_before = NOT f.leg_is_bid AND e.filled_paid > 0
                    ORDER BY e.log_index DESC, e.sub_index DESC, e.seq DESC LIMIT 1) p ON true
            WHERE f.dep = $1 AND (f.block_number, f.log_index) > ($2, $3)
            ORDER BY f.block_number, f.log_index LIMIT $4"#,
        dep,
        above.0,
        above.1,
        limit,
    )
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter()
        .map(|r| {
            let (Some(paid_tick), Some(paid_base)) = (r.paid_tick, r.paid_base) else {
                return Err(StoreError::Column(
                    "filled_paid",
                    format!(
                        "no fills paid before the flip at block {}, log {}",
                        r.block_number, r.log_index
                    ),
                ));
            };
            let paid = Paid {
                tick: tick(paid_tick, "tick_before")?,
                base: parse_amount(&paid_base, "filled_paid")?,
            };
            let row = FlipRecord {
                block_number: r.block_number,
                log_index: r.log_index,
                block_time: r.block_time,
                tx_hash: r.tx_hash,
                strategy: r.strategy,
                caller: r.caller,
                pair_id: r.pair_id,
                market_id: r.market_id,
                version: r.version,
                from_version: r.from_version,
                leg_pos: r.leg_pos,
                leg_incarnation: r.leg_incarnation,
                leg_tick: r.leg_tick,
                leg_is_bid: r.leg_is_bid,
                leg_amount: r.leg_amount,
                grown_by: r.grown_by,
                round_trip: r.round_trip,
            }
            .row()?;
            Ok(FeedFlip {
                row,
                clone: parse_address(&r.broker, "broker")?,
                owner: parse_address(&r.owner, "owner")?,
                paid,
            })
        })
        .collect()
}

/// The `flips` rows of `strategies` (the owner's) at or below `(block, log_index)`, newest first.
pub async fn of_strategies(
    conn: &mut PgConnection,
    source: &Source,
    strategies: &[Address],
    at_most: (i64, i32),
) -> Result<Vec<FlipRow>, StoreError> {
    let strategies: Vec<Vec<u8>> = strategies.iter().map(|a| a.to_vec()).collect();
    let records = sqlx::query_as!(
        FlipRecord,
        r#"SELECT block_number, log_index, extract(epoch FROM block_time)::bigint AS "block_time!", tx_hash, strategy,
                  caller, pair_id, market_id, version, from_version, leg_pos, leg_incarnation, leg_tick, leg_is_bid,
                  leg_amount::text AS "leg_amount!", grown_by::text AS "grown_by!", round_trip
             FROM flips
            WHERE dep = $1 AND strategy = ANY($2) AND ($3::bigint[] IS NULL OR market_id = ANY($3))
              AND (block_number, log_index) <= ($4, $5) AND block_number >= $6
            ORDER BY block_number DESC, log_index DESC LIMIT $7"#,
        source.dep,
        &strategies,
        source.markets.as_deref(),
        at_most.0,
        at_most.1,
        source.floor,
        source.limit,
    )
    .fetch_all(&mut *conn)
    .await?;
    records.into_iter().map(FlipRecord::row).collect()
}
