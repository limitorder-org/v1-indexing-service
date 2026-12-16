//! `take_window_seeds` written (SCHEMA.md 3.10): the takes a start rebuilds a market's window from when `takes` does
//! not hold them, an import's every window take and its `before` (STATE.md 8.3 step 5), or a dropped month's latest
//! take before the cut (SYNC.md 7.4).

use olobook_core::protocol::ids::MarketId;
use olobook_core::state::types::WindowTake;
use sqlx::PgConnection;

use crate::store::StoreError;
use crate::store::columns::{amount, big, int};

/// Writes `takes` of their markets as seeds; a seed already there is kept.
pub async fn write(
    conn: &mut PgConnection,
    dep: i16,
    takes: &[(MarketId, WindowTake)],
) -> Result<(), StoreError> {
    let mut columns = Columns::default();
    for (market, take) in takes {
        columns.push(*market, take)?;
    }
    sqlx::query!(
        "INSERT INTO take_window_seeds (dep, market_id, block_number, log_index, block_time, version, is_buy, base,
                                        quote, fee, first_tick, last_tick)
         SELECT $1, m, b, l, to_timestamp(t), v, s, x::numeric, y::numeric, z::numeric, f, k
           FROM UNNEST($2::bigint[], $3::bigint[], $4::integer[], $5::bigint[], $6::integer[], $7::boolean[],
                       $8::text[], $9::text[], $10::text[], $11::integer[], $12::integer[])
                AS u(m, b, l, t, v, s, x, y, z, f, k)
         ON CONFLICT DO NOTHING",
        dep,
        &columns.market,
        &columns.block,
        &columns.log,
        &columns.time,
        &columns.version,
        &columns.is_buy,
        &columns.base,
        &columns.quote,
        &columns.fee,
        &columns.first_tick,
        &columns.last_tick,
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// The seeds as columns.
#[derive(Default)]
struct Columns {
    market: Vec<i64>,
    block: Vec<i64>,
    log: Vec<i32>,
    time: Vec<i64>,
    version: Vec<i32>,
    is_buy: Vec<bool>,
    base: Vec<String>,
    quote: Vec<String>,
    fee: Vec<String>,
    first_tick: Vec<i32>,
    last_tick: Vec<i32>,
}

impl Columns {
    fn push(&mut self, market: MarketId, take: &WindowTake) -> Result<(), StoreError> {
        self.market.push(i64::from(market.0));
        self.block.push(big(take.ordinal.block, "block_number")?);
        self.log.push(int(take.ordinal.log_index, "log_index")?);
        self.time.push(big(take.time, "block_time")?);
        self.version.push(i32::from(take.version.0));
        self.is_buy.push(take.is_buy);
        self.base.push(amount(take.base));
        self.quote.push(amount(take.quote));
        self.fee.push(amount(take.fee));
        self.first_tick.push(int(take.first_tick.0, "first_tick")?);
        self.last_tick.push(int(take.last_tick.0, "last_tick")?);
        Ok(())
    }
}
