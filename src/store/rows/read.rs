//! The current-state tables read back (STATE.md 7, steps 1 to 3; SCHEMA.md 3): every row of one deployment as the
//! core's typed rows, `pool_orders` and `batch_orders` at each position's and slot index's highest incarnation, each
//! version's warm ranges in `(block_number, log_index, from_pos)` order.

use alloy_primitives::{Address, U256};
use olobook_core::protocol::ids::{MarketId, Pos, Slot, Tick, TokenId, VersionNo};
use olobook_core::state::tables::StateRows;
use olobook_core::state::tables::rows::{
    AccountRow, BindingRow, DelegateRow, FeePotRow, HostingRow, HourlyRow, PairDefaultRow, TokenRow,
};
use olobook_core::state::types::{BookSettings, Broker, FlipPair, FlipStrategy, Inflow};
use serde_json::Value;
use sqlx::PgConnection;
use std::collections::BTreeMap;

use crate::store::StoreError;
use crate::store::columns::{narrow, parse_address, parse_amount, unsigned};

/// Every current-state row of deployment `dep` (SCHEMA.md 3; `wallet_hourly`, 4.5).
pub async fn state_rows(conn: &mut PgConnection, dep: i16) -> Result<StateRows, StoreError> {
    Ok(StateRows {
        settings: settings(conn, dep).await?,
        pair_defaults: pairs(conn, dep).await?,
        tokens: tokens(conn, dep).await?,
        markets: super::read_markets::markets(conn, dep).await?,
        versions: super::read_markets::versions(conn, dep).await?,
        warm_ranges: super::read_markets::warm_ranges(conn, dep).await?,
        pool_orders: super::read_orders::pool_orders(conn, dep).await?,
        batch_slots: super::read_orders::batch_slots(conn, dep).await?,
        batch_orders: super::read_orders::batch_orders(conn, dep).await?,
        accounts: accounts(conn, dep).await?,
        fee_pots: fee_pots(conn, dep).await?,
        brokers: brokers(conn, dep).await?,
        delegates: delegates(conn, dep).await?,
        strategies: strategies(conn, dep).await?,
        hourly: hourly(conn, dep).await?,
        hosting: hosting(conn, dep).await?,
        flip_pairs: flip_pairs(conn, dep).await?,
        bindings: bindings(conn, dep).await?,
        sources: super::sources::read(conn, dep).await?,
    })
}

/// An address column that may be null.
pub(super) fn option_address(
    bytes: Option<Vec<u8>>,
    column: &'static str,
) -> Result<Option<Address>, StoreError> {
    bytes.map(|bytes| parse_address(&bytes, column)).transpose()
}

/// An amount column that may be null.
pub(super) fn option_amount(
    text: Option<String>,
    column: &'static str,
) -> Result<Option<U256>, StoreError> {
    text.map(|text| parse_amount(&text, column)).transpose()
}

async fn settings(conn: &mut PgConnection, dep: i16) -> Result<Option<BookSettings>, StoreError> {
    let row = sqlx::query!(
        r#"SELECT owner, pending_owner, fee_recipient, listing_fee::text AS "listing_fee!", global_fee_floor_ppm,
                  global_maker_bps, native_fees::text AS "native_fees!"
             FROM book_settings WHERE dep = $1"#,
        dep
    )
    .fetch_optional(&mut *conn)
    .await?;
    row.map(|r| {
        Ok(BookSettings {
            owner: parse_address(&r.owner, "owner")?,
            pending_owner: option_address(r.pending_owner, "pending_owner")?,
            fee_recipient: parse_address(&r.fee_recipient, "fee_recipient")?,
            listing_fee: parse_amount(&r.listing_fee, "listing_fee")?,
            global_fee_floor_ppm: narrow(r.global_fee_floor_ppm, "global_fee_floor_ppm")?,
            global_maker_bps: narrow(r.global_maker_bps, "global_maker_bps")?,
            native_fees: parse_amount(&r.native_fees, "native_fees")?,
        })
    })
    .transpose()
}

async fn pairs(conn: &mut PgConnection, dep: i16) -> Result<Vec<PairDefaultRow>, StoreError> {
    let rows = sqlx::query!(
        "SELECT token0, token1, floor_ppm, floor_set, maker_bps, share_set FROM pair_defaults WHERE dep = $1
          ORDER BY token0, token1",
        dep
    )
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter()
        .map(|r| {
            Ok(PairDefaultRow {
                token0: parse_address(&r.token0, "token0")?,
                token1: parse_address(&r.token1, "token1")?,
                floor_ppm: narrow(r.floor_ppm, "floor_ppm")?,
                floor_set: r.floor_set,
                maker_bps: narrow(r.maker_bps, "maker_bps")?,
                share_set: r.share_set,
            })
        })
        .collect()
}

async fn tokens(conn: &mut PgConnection, dep: i16) -> Result<Vec<TokenRow>, StoreError> {
    let rows = sqlx::query!(
        "SELECT token_id, address, symbol, name, decimals, registered_block, metadata_block FROM tokens
          WHERE dep = $1 ORDER BY token_id",
        dep
    )
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter()
        .map(|r| {
            Ok(TokenRow {
                token_id: TokenId(narrow(r.token_id, "token_id")?),
                address: parse_address(&r.address, "address")?,
                symbol: r.symbol,
                name: r.name,
                decimals: r.decimals.map(|d| narrow(d, "decimals")).transpose()?,
                registered_block: unsigned(r.registered_block, "registered_block")?,
                metadata_block: unsigned(r.metadata_block, "metadata_block")?,
            })
        })
        .collect()
}

pub(crate) async fn accounts(
    conn: &mut PgConnection,
    dep: i16,
) -> Result<Vec<AccountRow>, StoreError> {
    let rows = sqlx::query!(
        "SELECT owner, token_id, balance::text AS balance, read_block, touched_block FROM book_accounts
          WHERE dep = $1 ORDER BY owner, token_id",
        dep
    )
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter()
        .map(|r| {
            Ok(AccountRow {
                owner: parse_address(&r.owner, "owner")?,
                token_id: TokenId(narrow(r.token_id, "token_id")?),
                balance: option_amount(r.balance, "balance")?,
                read_block: r
                    .read_block
                    .map(|b| unsigned(b, "read_block"))
                    .transpose()?,
                touched_block: unsigned(r.touched_block, "touched_block")?,
            })
        })
        .collect()
}

async fn fee_pots(conn: &mut PgConnection, dep: i16) -> Result<Vec<FeePotRow>, StoreError> {
    let rows = sqlx::query!(
        r#"SELECT token_id, amount::text AS "amount!" FROM fee_pots WHERE dep = $1 ORDER BY token_id"#,
        dep
    )
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter()
        .map(|r| {
            Ok(FeePotRow {
                token_id: TokenId(narrow(r.token_id, "token_id")?),
                amount: parse_amount(&r.amount, "amount")?,
            })
        })
        .collect()
}

async fn brokers(conn: &mut PgConnection, dep: i16) -> Result<Vec<Broker>, StoreError> {
    let rows = sqlx::query!(
        r#"SELECT clone, owner, paused, home_market_id, home_tick, unknown_transfers, created_block,
                  extract(epoch FROM created_time)::bigint AS "created_time!", factory
             FROM brokers WHERE dep = $1 ORDER BY clone"#,
        dep
    )
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter()
        .map(|r| {
            Ok(Broker {
                clone: parse_address(&r.clone, "clone")?,
                owner: parse_address(&r.owner, "owner")?,
                paused: r.paused,
                home_market_id: r
                    .home_market_id
                    .map(|m| narrow(m, "home_market_id").map(MarketId))
                    .transpose()?,
                home_tick: r
                    .home_tick
                    .map(|t| narrow(t, "home_tick").map(Tick))
                    .transpose()?,
                unknown_transfers: narrow(r.unknown_transfers, "unknown_transfers")?,
                created_block: unsigned(r.created_block, "created_block")?,
                created_time: unsigned(r.created_time, "created_time")?,
                factory: parse_address(&r.factory, "factory")?,
            })
        })
        .collect()
}

async fn delegates(conn: &mut PgConnection, dep: i16) -> Result<Vec<DelegateRow>, StoreError> {
    let rows = sqlx::query!(
        r#"SELECT clone, who, generation::text AS "generation!", expiry::text AS "expiry!", actions, all_markets,
                  retired, market_permissions, inflow
             FROM broker_delegates WHERE dep = $1 ORDER BY clone, who"#,
        dep
    )
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter()
        .map(|r| {
            Ok(DelegateRow {
                clone: parse_address(&r.clone, "clone")?,
                who: parse_address(&r.who, "who")?,
                generation: small_numeric(&r.generation, "generation")?,
                expiry: small_numeric(&r.expiry, "expiry")?,
                actions: narrow(r.actions, "actions")?,
                all_markets: r.all_markets,
                retired: r.retired,
                market_permissions: permissions(&r.market_permissions)?,
                inflow: inflows(&r.inflow)?,
            })
        })
        .collect()
}

/// A `numeric(20,0)` column (a `u64`) read back from its text.
fn small_numeric(text: &str, column: &'static str) -> Result<u64, StoreError> {
    text.parse()
        .map_err(|_| StoreError::Column(column, format!("{text} is no u64")))
}

/// `market_permissions`: `{"<marketId>": bool}` (brokers.rs).
fn permissions(value: &Value) -> Result<BTreeMap<MarketId, bool>, StoreError> {
    let bad = || StoreError::Column("market_permissions", value.to_string());
    let object = value.as_object().ok_or_else(bad)?;
    object
        .iter()
        .map(|(market, allowed)| {
            let market: u32 = market.parse().map_err(|_| bad())?;
            Ok((MarketId(market), allowed.as_bool().ok_or_else(bad)?))
        })
        .collect()
}

/// `inflow`: `{"0x<token>": {"remaining": "<decimal>", "set": bool}}` (brokers.rs).
fn inflows(value: &Value) -> Result<BTreeMap<Address, Inflow>, StoreError> {
    let bad = || StoreError::Column("inflow", value.to_string());
    let object = value.as_object().ok_or_else(bad)?;
    object
        .iter()
        .map(|(token, cap)| {
            let token: Address = token.parse().map_err(|_| bad())?;
            let remaining = cap
                .get("remaining")
                .and_then(Value::as_str)
                .ok_or_else(bad)?;
            Ok((
                token,
                Inflow {
                    remaining: parse_amount(remaining, "inflow")?,
                    set: cap.get("set").and_then(Value::as_bool).ok_or_else(bad)?,
                },
            ))
        })
        .collect()
}

async fn strategies(conn: &mut PgConnection, dep: i16) -> Result<Vec<FlipStrategy>, StoreError> {
    let rows = sqlx::query!(
        r#"SELECT strategy, broker, owner, enabled, min_eligible_filled::text AS "min_eligible_filled!",
                  retired_flips, retired_round_trips, created_block, factory
             FROM flip_strategies WHERE dep = $1 ORDER BY strategy"#,
        dep
    )
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter()
        .map(|r| {
            Ok(FlipStrategy {
                strategy: parse_address(&r.strategy, "strategy")?,
                broker: parse_address(&r.broker, "broker")?,
                owner: parse_address(&r.owner, "owner")?,
                enabled: r.enabled,
                min_eligible_filled: parse_amount(&r.min_eligible_filled, "min_eligible_filled")?,
                retired_flips: unsigned(r.retired_flips, "retired_flips")?,
                retired_round_trips: unsigned(r.retired_round_trips, "retired_round_trips")?,
                created_block: unsigned(r.created_block, "created_block")?,
                factory: parse_address(&r.factory, "factory")?,
            })
        })
        .collect()
}

async fn flip_pairs(conn: &mut PgConnection, dep: i16) -> Result<Vec<FlipPair>, StoreError> {
    let rows = sqlx::query!(
        "SELECT strategy, pair_id, market_id, version, bid_pos, ask_pos, bid_tick, ask_tick, bid_flips, ask_flips
           FROM flip_pairs WHERE dep = $1 ORDER BY strategy, pair_id",
        dep
    )
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter()
        .map(|r| {
            Ok(FlipPair {
                strategy: parse_address(&r.strategy, "strategy")?,
                pair_id: narrow(r.pair_id, "pair_id")?,
                market_id: market(r.market_id)?,
                version: version(r.version)?,
                bid_pos: position(r.bid_pos)?,
                ask_pos: position(r.ask_pos)?,
                bid_tick: tick(r.bid_tick, "bid_tick")?,
                ask_tick: tick(r.ask_tick, "ask_tick")?,
                bid_flips: unsigned(r.bid_flips, "bid_flips")?,
                ask_flips: unsigned(r.ask_flips, "ask_flips")?,
            })
        })
        .collect()
}

async fn bindings(conn: &mut PgConnection, dep: i16) -> Result<Vec<BindingRow>, StoreError> {
    let rows = sqlx::query!(
        "SELECT strategy, market_id, version, pos, pair_id
           FROM flip_leg_bindings WHERE dep = $1 ORDER BY strategy, market_id, version, pos",
        dep
    )
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter()
        .map(|r| {
            Ok(BindingRow {
                strategy: parse_address(&r.strategy, "strategy")?,
                market_id: market(r.market_id)?,
                version: version(r.version)?,
                pos: position(r.pos)?,
                pair_id: narrow(r.pair_id, "pair_id")?,
            })
        })
        .collect()
}

pub(crate) async fn hourly(
    conn: &mut PgConnection,
    dep: i16,
) -> Result<Vec<HourlyRow>, StoreError> {
    let rows = sqlx::query!(
        r#"SELECT owner, market_id, extract(epoch FROM hour)::bigint AS "hour!", value::text AS "value!"
             FROM wallet_hourly WHERE dep = $1 ORDER BY owner, market_id, hour"#,
        dep
    )
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter()
        .map(|r| {
            Ok(HourlyRow {
                owner: parse_address(&r.owner, "owner")?,
                market_id: MarketId(narrow(r.market_id, "market_id")?),
                hour: unsigned(r.hour, "hour")?,
                value: parse_amount(&r.value, "value")?,
            })
        })
        .collect()
}

async fn hosting(conn: &mut PgConnection, dep: i16) -> Result<Vec<HostingRow>, StoreError> {
    let rows = sqlx::query!(
        r#"SELECT clone, token_id, deposited::text AS "deposited!", withdrawn::text AS "withdrawn!",
                  deposited_value::text AS deposited_value, withdrawn_value::text AS withdrawn_value
             FROM hosting_totals WHERE dep = $1 ORDER BY clone, token_id"#,
        dep
    )
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter()
        .map(|r| {
            Ok(HostingRow {
                clone: parse_address(&r.clone, "clone")?,
                token_id: TokenId(narrow(r.token_id, "token_id")?),
                deposited: parse_amount(&r.deposited, "deposited")?,
                withdrawn: parse_amount(&r.withdrawn, "withdrawn")?,
                deposited_value: option_amount(r.deposited_value, "deposited_value")?,
                withdrawn_value: option_amount(r.withdrawn_value, "withdrawn_value")?,
            })
        })
        .collect()
}

/// A version number column.
pub(crate) fn version(value: i32) -> Result<VersionNo, StoreError> {
    narrow(value, "version").map(VersionNo)
}

/// A market id column.
pub(crate) fn market(value: i64) -> Result<MarketId, StoreError> {
    narrow(value, "market_id").map(MarketId)
}

/// A position column.
pub(super) fn position(value: i64) -> Result<Pos, StoreError> {
    narrow(value, "pos").map(Pos)
}

/// A slot column.
pub(super) fn slot(value: i32) -> Result<Slot, StoreError> {
    narrow(value, "slot").map(Slot)
}

/// A tick column.
pub(crate) fn tick(value: i32, column: &'static str) -> Result<Tick, StoreError> {
    narrow(value, column).map(Tick)
}
