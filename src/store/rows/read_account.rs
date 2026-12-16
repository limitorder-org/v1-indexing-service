//! The sources of an owner's History rows (API.md 6.3; ALGORITHMS.md 10), each read newest first at or below a key by
//! its owner index, its market filter applied, never below the history coverage: the owner's fills (`fills_owner`, the
//! take's transaction by `takes_pos`), its takes that did not go through the router, the last router take of each of
//! its transactions (`takes_owner`) and a transaction's router takes (`takes_tx`), the flips of its strategies
//! (`flips_strategy`), its batch calls that settled fills (`batch_updates_owner`, their sub-orders' `order_events`
//! rows by `order_events_owner`) and its pairs' `flip_pair_events` rows (`flip_pair_events_owner`); and the router's
//! `account_mismatches` windows (10.1).

use alloy_primitives::{Address, B256};
use olobook_core::derived::history::MismatchWindow;
use olobook_core::protocol::ids::TokenId;
use olobook_core::protocol::ids::{MarketId, Slot, VersionNo};
use olobook_core::state::rows::{FillRow, FlipPairEventRow, FlipRow, PairEventKind, TakeRow};
use sqlx::PgConnection;

use super::read::{market, position, slot, tick, version};
use super::read_fills::{FillRecord, TakeOf};
use super::read_takes::TakeRecord;
use crate::store::StoreError;
use crate::store::columns::{narrow, parse_address, parse_amount, parse_word, unsigned};

/// What every source of one page reads: the deployment, the owner, its markets (none: every market), the history
/// coverage's first block, and how many rows.
#[derive(Clone, Debug)]
pub struct Source {
    /// The deployment.
    pub dep: i16,
    /// The owner.
    pub owner: Address,
    /// The markets, none for every market.
    pub markets: Option<Vec<i64>>,
    /// Not below this block.
    pub floor: i64,
    /// At most this many rows.
    pub limit: i64,
}

/// The owner's fills at or below `(block, log_index, sub_index)`, each with its take.
pub async fn fills(
    conn: &mut PgConnection,
    source: &Source,
    at_most: (i64, i32, i32),
) -> Result<Vec<(FillRow, TakeOf)>, StoreError> {
    let records = sqlx::query_as!(
        FillRecord,
        r#"SELECT f.block_number, f.log_index, f.sub_index, extract(epoch FROM f.block_time)::bigint AS "block_time!",
                  f.market_id, f.version, f.pos, f.slot, f.idx, f.incarnation, f.maker, f.owner, f.is_bid, f.tick, f.q,
                  f.units, f.open_after::text AS "open_after!", f.unclaimed_after::text AS "unclaimed_after!",
                  f.self_trade, t.tx_hash, t.taker, t.owner AS take_owner
             FROM fills f JOIN takes t ON t.dep = f.dep AND t.block_number = f.block_number AND t.log_index = f.log_index
            WHERE f.dep = $1 AND f.owner = $2 AND ($3::bigint[] IS NULL OR f.market_id = ANY($3))
              AND (f.block_number, f.log_index, f.sub_index) <= ($4, $5, $6) AND f.block_number >= $7
            ORDER BY f.block_number DESC, f.log_index DESC, f.sub_index DESC LIMIT $8"#,
        source.dep,
        source.owner.as_slice(),
        source.markets.as_deref(),
        at_most.0,
        at_most.1,
        at_most.2,
        source.floor,
        source.limit,
    )
    .fetch_all(&mut *conn)
    .await?;
    records.into_iter().map(FillRecord::row).collect()
}

/// The owner's takes at or below `(block, log_index)` whose taker is none of `routed` (the router): its market orders.
pub async fn market_takes(
    conn: &mut PgConnection,
    source: &Source,
    routed: &[Address],
    at_most: (i64, i32),
) -> Result<Vec<TakeRow>, StoreError> {
    let routed: Vec<Vec<u8>> = routed.iter().map(|a| a.to_vec()).collect();
    let records = sqlx::query_as!(
        TakeRecord,
        r#"SELECT block_number, log_index, extract(epoch FROM block_time)::bigint AS "block_time!", tx_hash, market_id,
                  version, taker, owner, is_buy, base::text AS "base!", quote::text AS "quote!", fee::text AS "fee!",
                  fill_count, first_tick, last_tick, in_from, out_to, flows_known
             FROM takes
            WHERE dep = $1 AND owner = $2 AND taker <> ALL($3) AND ($4::bigint[] IS NULL OR market_id = ANY($4))
              AND (block_number, log_index) <= ($5, $6) AND block_number >= $7
            ORDER BY block_number DESC, log_index DESC LIMIT $8"#,
        source.dep,
        source.owner.as_slice(),
        &routed,
        source.markets.as_deref(),
        at_most.0,
        at_most.1,
        source.floor,
        source.limit,
    )
    .fetch_all(&mut *conn)
    .await?;
    records.into_iter().map(TakeRecord::row).collect()
}

/// The last router take of each of the owner's transactions at or below `(block, log_index)`: where its swap row
/// stands (API.md 6.3). With markets, only the transactions with a router take of the owner in one of them.
pub async fn swap_anchors(
    conn: &mut PgConnection,
    source: &Source,
    router: Address,
    at_most: (i64, i32),
) -> Result<Vec<TakeRow>, StoreError> {
    let records = sqlx::query_as!(
        TakeRecord,
        r#"SELECT t.block_number, t.log_index, extract(epoch FROM t.block_time)::bigint AS "block_time!", t.tx_hash,
                  t.market_id, t.version, t.taker, t.owner, t.is_buy, t.base::text AS "base!",
                  t.quote::text AS "quote!", t.fee::text AS "fee!", t.fill_count, t.first_tick, t.last_tick, t.in_from,
                  t.out_to, t.flows_known
             FROM takes t
            WHERE t.dep = $1 AND t.owner = $2 AND t.taker = $3
              AND (t.block_number, t.log_index) <= ($4, $5) AND t.block_number >= $6
              AND NOT EXISTS (SELECT 1 FROM takes later
                               WHERE later.dep = t.dep AND later.tx_hash = t.tx_hash AND later.taker = t.taker
                                 AND later.owner = t.owner
                                 AND (later.block_number, later.log_index) > (t.block_number, t.log_index))
              AND ($7::bigint[] IS NULL OR EXISTS (SELECT 1 FROM takes part
                               WHERE part.dep = t.dep AND part.tx_hash = t.tx_hash AND part.taker = t.taker
                                 AND part.owner = t.owner AND part.market_id = ANY($7)))
            ORDER BY t.block_number DESC, t.log_index DESC LIMIT $8"#,
        source.dep,
        source.owner.as_slice(),
        router.as_slice(),
        at_most.0,
        at_most.1,
        source.floor,
        source.markets.as_deref(),
        source.limit,
    )
    .fetch_all(&mut *conn)
    .await?;
    records.into_iter().map(TakeRecord::row).collect()
}

/// The owner's router takes of the transactions `txs`, in log order: each swap's parts (ALGORITHMS.md 10.1).
pub async fn swap_takes(
    conn: &mut PgConnection,
    (dep, owner, router): (i16, Address, Address),
    txs: &[B256],
) -> Result<Vec<TakeRow>, StoreError> {
    let txs: Vec<Vec<u8>> = txs.iter().map(|t| t.to_vec()).collect();
    let records = sqlx::query_as!(
        TakeRecord,
        r#"SELECT block_number, log_index, extract(epoch FROM block_time)::bigint AS "block_time!", tx_hash, market_id,
                  version, taker, owner, is_buy, base::text AS "base!", quote::text AS "quote!", fee::text AS "fee!",
                  fill_count, first_tick, last_tick, in_from, out_to, flows_known
             FROM takes
            WHERE dep = $1 AND tx_hash = ANY($2) AND owner = $3 AND taker = $4
            ORDER BY block_number, log_index"#,
        dep,
        &txs,
        owner.as_slice(),
        router.as_slice(),
    )
    .fetch_all(&mut *conn)
    .await?;
    records.into_iter().map(TakeRecord::row).collect()
}

/// `account`'s `account_mismatches` windows that end at or after `from_block` (SCHEMA.md 4.8; ALGORITHMS.md 10.1).
pub async fn mismatch_windows(
    conn: &mut PgConnection,
    dep: i16,
    account: Address,
    from_block: i64,
) -> Result<Vec<MismatchWindow>, StoreError> {
    let rows = sqlx::query!(
        r#"SELECT account, token_id, batch_from, block_number FROM account_mismatches
            WHERE dep = $1 AND account = $2 AND block_number >= $3"#,
        dep,
        account.as_slice(),
        from_block,
    )
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter()
        .map(|r| {
            Ok(MismatchWindow {
                account: parse_address(&r.account, "account")?,
                token: TokenId(narrow(r.token_id, "token_id")?),
                batch_from: unsigned(r.batch_from, "batch_from")?,
                block: unsigned(r.block_number, "block_number")?,
            })
        })
        .collect()
}

/// The owner's fills in its markets with `block_time` after `since` (unix seconds), newest first: a 24-hour window's
/// (ALGORITHMS.md 6, 8.3), each with its take.
pub async fn fills_since(
    conn: &mut PgConnection,
    source: &Source,
    since: i64,
) -> Result<Vec<(FillRow, TakeOf)>, StoreError> {
    let records = sqlx::query_as!(
        FillRecord,
        r#"SELECT f.block_number, f.log_index, f.sub_index, extract(epoch FROM f.block_time)::bigint AS "block_time!",
                  f.market_id, f.version, f.pos, f.slot, f.idx, f.incarnation, f.maker, f.owner, f.is_bid, f.tick, f.q,
                  f.units, f.open_after::text AS "open_after!", f.unclaimed_after::text AS "unclaimed_after!",
                  f.self_trade, t.tx_hash, t.taker, t.owner AS take_owner
             FROM fills f JOIN takes t ON t.dep = f.dep AND t.block_number = f.block_number AND t.log_index = f.log_index
            WHERE f.dep = $1 AND f.owner = $2 AND ($3::bigint[] IS NULL OR f.market_id = ANY($3))
              AND f.block_time > to_timestamp($4::bigint) AND f.block_number >= $5
            ORDER BY f.block_number DESC, f.log_index DESC, f.sub_index DESC"#,
        source.dep,
        source.owner.as_slice(),
        source.markets.as_deref(),
        since,
        source.floor,
    )
    .fetch_all(&mut *conn)
    .await?;
    records.into_iter().map(FillRecord::row).collect()
}

/// The `flips` rows of `strategies` (the owner's) at or below `(block, log_index)`, newest first.
pub async fn flips(
    conn: &mut PgConnection,
    source: &Source,
    strategies: &[Address],
    at_most: (i64, i32),
) -> Result<Vec<FlipRow>, StoreError> {
    let strategies: Vec<Vec<u8>> = strategies.iter().map(|a| a.to_vec()).collect();
    let rows = sqlx::query!(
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
    rows.into_iter()
        .map(|r| {
            Ok(FlipRow {
                block_number: unsigned(r.block_number, "block_number")?,
                log_index: narrow(r.log_index, "log_index")?,
                block_time: unsigned(r.block_time, "block_time")?,
                tx_hash: parse_word(&r.tx_hash, "tx_hash")?,
                strategy: parse_address(&r.strategy, "strategy")?,
                caller: parse_address(&r.caller, "caller")?,
                pair_id: narrow(r.pair_id, "pair_id")?,
                market_id: market(r.market_id)?,
                version: version(r.version)?,
                from_version: version(r.from_version)?,
                leg_pos: position(r.leg_pos)?,
                leg_incarnation: narrow(r.leg_incarnation, "leg_incarnation")?,
                leg_tick: tick(r.leg_tick, "leg_tick")?,
                leg_is_bid: r.leg_is_bid,
                leg_amount: parse_amount(&r.leg_amount, "leg_amount")?,
                grown_by: parse_amount(&r.grown_by, "grown_by")?,
                round_trip: r.round_trip,
            })
        })
        .collect()
}

/// A batch call of the owner that settled fills (ALGORITHMS.md 10, Batch settle): its `BatchUpdated`, its slot, its
/// sub-orders with fills settled, what they received (base by its bids, quote by its asks, by their side before the
/// call) and the call's fee and maker part.
#[derive(Clone, Debug)]
pub struct BatchSettleRow {
    /// The block.
    pub block_number: u64,
    /// The `BatchUpdated`'s log index.
    pub log_index: u32,
    /// The block's time, unix seconds.
    pub block_time: u64,
    /// The transaction.
    pub tx_hash: B256,
    /// The market.
    pub market_id: MarketId,
    /// The version.
    pub version: VersionNo,
    /// The slot.
    pub slot: Slot,
    /// Its sub-orders with `filled_paid > 0`.
    pub orders: u32,
    /// Σ `proceeds` of its rows whose side before is a bid: base wei.
    pub base: alloy_primitives::U256,
    /// Σ `proceeds` of its rows whose side before is an ask: quote wei.
    pub quote: alloy_primitives::U256,
    /// The call's settled fees, quote wei.
    pub fee: alloy_primitives::U256,
    /// The call's maker part, quote wei.
    pub maker_part: alloy_primitives::U256,
}

/// The owner's batch calls at or below `(block, log_index)` with an `order_events` row of `filled_paid > 0`, newest
/// first.
pub async fn batch_settles(
    conn: &mut PgConnection,
    source: &Source,
    at_most: (i64, i32),
) -> Result<Vec<BatchSettleRow>, StoreError> {
    let rows = sqlx::query!(
        r#"SELECT b.block_number, b.log_index, extract(epoch FROM b.block_time)::bigint AS "block_time!", b.tx_hash,
                  b.market_id, b.version, b.slot, b.fee::text AS "fee!", b.maker_part::text AS "maker_part!",
                  e.orders AS "orders!", e.base::text AS "base!", e.quote::text AS "quote!"
             FROM batch_updates b
             CROSS JOIN LATERAL (
                   SELECT count(*) FILTER (WHERE o.filled_paid > 0) AS orders,
                          coalesce(sum(o.proceeds) FILTER (WHERE o.is_bid_before), 0) AS base,
                          coalesce(sum(o.proceeds) FILTER (WHERE NOT o.is_bid_before), 0) AS quote
                     FROM order_events o
                    WHERE o.dep = b.dep AND o.owner = b.owner AND o.block_number = b.block_number
                      AND o.log_index = b.log_index AND o.block_time = b.block_time
                      AND o.kind BETWEEN 10 AND 14) e
            WHERE b.dep = $1 AND b.owner = $2 AND ($3::bigint[] IS NULL OR b.market_id = ANY($3))
              AND (b.block_number, b.log_index) <= ($4, $5) AND b.block_number >= $6 AND e.orders > 0
            ORDER BY b.block_number DESC, b.log_index DESC LIMIT $7"#,
        source.dep,
        source.owner.as_slice(),
        source.markets.as_deref(),
        at_most.0,
        at_most.1,
        source.floor,
        source.limit,
    )
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter()
        .map(|r| {
            Ok(BatchSettleRow {
                block_number: unsigned(r.block_number, "block_number")?,
                log_index: narrow(r.log_index, "log_index")?,
                block_time: unsigned(r.block_time, "block_time")?,
                tx_hash: parse_word(&r.tx_hash, "tx_hash")?,
                market_id: market(r.market_id)?,
                version: version(r.version)?,
                slot: slot(r.slot)?,
                orders: narrow(r.orders, "orders")?,
                base: parse_amount(&r.base, "proceeds")?,
                quote: parse_amount(&r.quote, "proceeds")?,
                fee: parse_amount(&r.fee, "fee")?,
                maker_part: parse_amount(&r.maker_part, "maker_part")?,
            })
        })
        .collect()
}

/// `flip_pair_events.kind` read back (SCHEMA.md 4.9).
fn pair_event_kind(code: i16) -> Result<PairEventKind, StoreError> {
    match code {
        0 => Ok(PairEventKind::Hosted),
        1 => Ok(PairEventKind::Updated),
        2 => Ok(PairEventKind::Moved),
        3 => Ok(PairEventKind::Cancelled),
        other => Err(StoreError::Column("kind", other.to_string())),
    }
}

/// The owner's `flip_pair_events` rows of `kinds` (their codes) at or below `(block, log_index)`, newest first.
pub async fn pair_events(
    conn: &mut PgConnection,
    source: &Source,
    kinds: &[i16],
    at_most: (i64, i32),
) -> Result<Vec<FlipPairEventRow>, StoreError> {
    let rows = sqlx::query!(
        r#"SELECT block_number, log_index, extract(epoch FROM block_time)::bigint AS "block_time!", tx_hash, strategy,
                  clone, owner, pair_id, kind, market_id, version, bid_pos, ask_pos, bid_tick, ask_tick,
                  bid_amount::text AS "bid_amount!", ask_amount::text AS "ask_amount!"
             FROM flip_pair_events
            WHERE dep = $1 AND owner = $2 AND kind = ANY($3) AND ($4::bigint[] IS NULL OR market_id = ANY($4))
              AND (block_number, log_index) <= ($5, $6) AND block_number >= $7
            ORDER BY block_number DESC, log_index DESC LIMIT $8"#,
        source.dep,
        source.owner.as_slice(),
        kinds,
        source.markets.as_deref(),
        at_most.0,
        at_most.1,
        source.floor,
        source.limit,
    )
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter()
        .map(|r| {
            Ok(FlipPairEventRow {
                block_number: unsigned(r.block_number, "block_number")?,
                log_index: narrow(r.log_index, "log_index")?,
                block_time: unsigned(r.block_time, "block_time")?,
                tx_hash: parse_word(&r.tx_hash, "tx_hash")?,
                strategy: parse_address(&r.strategy, "strategy")?,
                clone: parse_address(&r.clone, "clone")?,
                owner: parse_address(&r.owner, "owner")?,
                pair_id: narrow(r.pair_id, "pair_id")?,
                kind: pair_event_kind(r.kind)?,
                market_id: market(r.market_id)?,
                version: version(r.version)?,
                bid_pos: position(r.bid_pos)?,
                ask_pos: position(r.ask_pos)?,
                bid_tick: tick(r.bid_tick, "bid_tick")?,
                ask_tick: tick(r.ask_tick, "ask_tick")?,
                bid_amount: parse_amount(&r.bid_amount, "bid_amount")?,
                ask_amount: parse_amount(&r.ask_amount, "ask_amount")?,
            })
        })
        .collect()
}
