//! `swaps` read back (SCHEMA.md 4.10): an owner's trades through a router, newest first at or below a key (API.md 6.3) by
//! `swaps_owner`, filtered by the row alone; and what a read shows them with (ALGORITHMS.md 10.1): their takes, by
//! `takes_tx`, and the `account_mismatches` windows of the routers that made those.

use alloy_primitives::{Address, B256};
use olobook_core::derived::history::MismatchWindow;
use olobook_core::state::rows::{SwapExecutor, SwapRow, SwapSide, TakeRow};
use sqlx::PgConnection;
use std::collections::BTreeMap;

use super::read::{market, option_address};
use super::read_account::Source;
use super::read_takes::TakeRecord;
use crate::store::StoreError;
use crate::store::columns::{narrow, parse_address, parse_amount, parse_word, unsigned};

/// A `swaps` row as the query reads it.
struct SwapRecord {
    block_number: i64,
    log_index: i32,
    sub_index: i32,
    block_time: i64,
    tx_hash: Vec<u8>,
    sender: Vec<u8>,
    owner: Vec<u8>,
    flows_known: bool,
    token_in: Option<Vec<u8>>,
    amount_in: Option<String>,
    native_in: Option<bool>,
    payer: Option<Vec<u8>>,
    token_out: Option<Vec<u8>>,
    amount_out: Option<String>,
    native_out: Option<bool>,
    recipient: Option<Vec<u8>>,
    kept: Option<String>,
    channel: i32,
    executor: Option<Vec<u8>>,
    fills_length: Option<i64>,
    fills: Option<Vec<u8>>,
    markets: Vec<i64>,
}

impl SwapRecord {
    fn row(self) -> Result<SwapRow, StoreError> {
        let pay = (self.token_in, self.amount_in, self.native_in);
        let receive = (self.token_out, self.amount_out, self.native_out);
        let executor = match (self.executor, self.fills_length, self.fills) {
            (Some(address), Some(length), Some(fills)) => Some(SwapExecutor {
                address: parse_address(&address, "executor")?,
                fills_length: narrow(length, "fills_length")?,
                fills,
            }),
            _ => None,
        };
        Ok(SwapRow {
            block_number: unsigned(self.block_number, "block_number")?,
            log_index: narrow(self.log_index, "log_index")?,
            sub_index: narrow(self.sub_index, "sub_index")?,
            block_time: unsigned(self.block_time, "block_time")?,
            tx_hash: parse_word(&self.tx_hash, "tx_hash")?,
            sender: parse_address(&self.sender, "sender")?,
            owner: parse_address(&self.owner, "owner")?,
            flows_known: self.flows_known,
            pay: side(pay, self.payer)?,
            receive: side(receive, self.recipient)?,
            kept: (self.kept.as_deref())
                .map(|kept| parse_amount(kept, "kept"))
                .transpose()?,
            channel: narrow(self.channel, "channel")?,
            executor,
            markets: (self.markets.into_iter())
                .map(market)
                .collect::<Result<_, _>>()?,
        })
    }
}

/// One side of a swap from its columns, which are null together when it is not determined (SCHEMA.md 4.10).
fn side(
    columns: (Option<Vec<u8>>, Option<String>, Option<bool>),
    party: Option<Vec<u8>>,
) -> Result<Option<SwapSide>, StoreError> {
    let (Some(token), Some(amount), Some(native)) = columns else {
        return Ok(None);
    };
    Ok(Some(SwapSide {
        token: parse_address(&token, "token")?,
        amount: parse_amount(&amount, "amount")?,
        native,
        party: option_address(party, "party")?,
    }))
}

/// The owner's swaps at or below `(block, log_index, sub_index)`. With markets, those with a take in one of them, and
/// with `pair` also those whose two tokens are its own, either way round (API.md 6.3, "Filters").
pub async fn of_owner(
    conn: &mut PgConnection,
    source: &Source,
    pair: Option<(Address, Address)>,
    at_most: (i64, i32, i32),
) -> Result<Vec<SwapRow>, StoreError> {
    let (base, quote) = pair.unzip();
    let records = sqlx::query_as!(
        SwapRecord,
        r#"SELECT s.block_number, s.log_index, s.sub_index, extract(epoch FROM s.block_time)::bigint AS "block_time!",
                  s.tx_hash, s.sender, s.owner, s.flows_known, s.token_in, s.amount_in::text, s.native_in, s.payer,
                  s.token_out, s.amount_out::text, s.native_out, s.recipient, s.kept::text, s.channel, s.executor,
                  s.fills_length, s.fills, s.markets
             FROM swaps s
            WHERE s.dep = $1 AND s.owner = $2
              AND ($3::bigint[] IS NULL
                   OR (s.token_in, s.token_out) IN (($4::bytea, $5::bytea), ($5, $4))
                   OR s.markets && $3)
              AND (s.block_number, s.log_index, s.sub_index) <= ($6, $7, $8) AND s.block_number >= $9
            ORDER BY s.block_number DESC, s.log_index DESC, s.sub_index DESC LIMIT $10"#,
        source.dep,
        source.owner.as_slice(),
        source.markets.as_deref(),
        base.as_ref().map(|token| token.as_slice()),
        quote.as_ref().map(|token| token.as_slice()),
        at_most.0,
        at_most.1,
        at_most.2,
        source.floor,
        source.limit,
    )
    .fetch_all(&mut *conn)
    .await?;
    records.into_iter().map(SwapRecord::row).collect()
}

/// Each swap's takes, in log order, by its transaction and log index.
pub async fn takes_of(
    conn: &mut PgConnection,
    dep: i16,
    swaps: &[SwapRow],
) -> Result<BTreeMap<(B256, u32), Vec<TakeRow>>, StoreError> {
    let txs: Vec<Vec<u8>> = swaps.iter().map(|swap| swap.tx_hash.to_vec()).collect();
    let records = sqlx::query_as!(
        TakeRecord,
        r#"SELECT block_number, log_index, extract(epoch FROM block_time)::bigint AS "block_time!", tx_hash, market_id,
                  version, taker, owner, is_buy, base::text AS "base!", quote::text AS "quote!", fee::text AS "fee!",
                  fill_count, first_tick, last_tick, in_from, out_to, flows_known, swap_log_index
             FROM takes
            WHERE dep = $1 AND tx_hash = ANY($2)
            ORDER BY block_number, log_index"#,
        dep,
        &txs,
    )
    .fetch_all(&mut *conn)
    .await?;
    let mut takes: BTreeMap<(B256, u32), Vec<TakeRow>> = BTreeMap::new();
    for record in records {
        let take = record.row()?;
        if let Some(swap) = take.swap_log_index {
            takes.entry((take.tx_hash, swap)).or_default().push(take);
        }
    }
    Ok(takes)
}

/// The `account_mismatches` windows of `accounts` that meet the blocks `from..=to` (SCHEMA.md 4.8; ALGORITHMS.md 10.1).
pub async fn mismatch_windows(
    conn: &mut PgConnection,
    dep: i16,
    accounts: &[Address],
    (from, to): (i64, i64),
) -> Result<Vec<MismatchWindow>, StoreError> {
    let accounts: Vec<Vec<u8>> = accounts.iter().map(|a| a.to_vec()).collect();
    let rows = sqlx::query!(
        "SELECT account, batch_from, block_number FROM account_mismatches
          WHERE dep = $1 AND account = ANY($2) AND block_number >= $3 AND batch_from <= $4",
        dep,
        &accounts,
        from,
        to,
    )
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter()
        .map(|r| {
            Ok(MismatchWindow {
                account: parse_address(&r.account, "account")?,
                batch_from: unsigned(r.batch_from, "batch_from")?,
                block: unsigned(r.block_number, "block_number")?,
            })
        })
        .collect()
}
