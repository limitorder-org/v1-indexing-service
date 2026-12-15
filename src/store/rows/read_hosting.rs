//! What a Hosting reads from the database (API.md 6.6; ALGORITHMS.md 11): its `broker_transfers` rows newest first
//! below a key (list 9), and whether its money ever failed to add up (an `account_mismatches` row or a
//! `mismatch_carry` row, 11.3).

use alloy_primitives::{Address, B256, U256};
use sqlx::PgConnection;

use crate::store::StoreError;
use crate::store::columns::{narrow, parse_amount, parse_word, unsigned};

/// A `broker_transfers` row as a Hosting lists it (SCHEMA.md 4.6).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Transfer {
    /// The Transfer's block.
    pub block: u64,
    /// Its log index.
    pub log_index: u32,
    /// The block's time, unix seconds.
    pub time: u64,
    /// The transaction.
    pub tx: B256,
    /// The token's registry id.
    pub token_id: u32,
    /// 0 a deposit, 1 a withdrawal (SCHEMA.md 1.3).
    pub direction: i16,
    /// The amount.
    pub amount: U256,
    /// Whether it is the clone's for certain (EVENTS.md 7.4).
    pub attributed: bool,
    /// Its value in the home market's quote (ALGORITHMS.md 11.2).
    pub value_quote: Option<U256>,
}

/// The clone's transfers strictly below `(block, log_index)` and at or above `min_block`, newest first, at most
/// `limit`.
pub async fn transfers(
    conn: &mut PgConnection,
    (dep, clone): (i16, Address),
    below: (i64, i32),
    min_block: i64,
    limit: i64,
) -> Result<Vec<Transfer>, StoreError> {
    let rows = sqlx::query!(
        r#"SELECT block_number, log_index, extract(epoch FROM block_time)::bigint AS "time!", tx_hash, token_id,
                  direction, amount::text AS "amount!", attributed, value_quote::text AS value_quote
             FROM broker_transfers
            WHERE dep = $1 AND clone = $2 AND (block_number, log_index) < ($3, $4) AND block_number >= $5
            ORDER BY block_number DESC, log_index DESC
            LIMIT $6"#,
        dep,
        clone.as_slice(),
        below.0,
        below.1,
        min_block,
        limit,
    )
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter()
        .map(|r| {
            Ok(Transfer {
                block: unsigned(r.block_number, "block_number")?,
                log_index: narrow(r.log_index, "log_index")?,
                time: unsigned(r.time, "block_time")?,
                tx: parse_word(&r.tx_hash, "tx_hash")?,
                token_id: narrow(r.token_id, "token_id")?,
                direction: r.direction,
                amount: parse_amount(&r.amount, "amount")?,
                attributed: r.attributed,
                value_quote: r
                    .value_quote
                    .map(|v| parse_amount(&v, "value_quote"))
                    .transpose()?,
            })
        })
        .collect()
}

/// Whether the clone has an `account_mismatches` row (SCHEMA.md 4.8) or a `mismatch_carry` row (3.10).
pub async fn mismatched(
    conn: &mut PgConnection,
    dep: i16,
    clone: Address,
) -> Result<bool, StoreError> {
    let found = sqlx::query_scalar!(
        r#"SELECT (EXISTS (SELECT 1 FROM account_mismatches WHERE dep = $1 AND account = $2)
                OR EXISTS (SELECT 1 FROM mismatch_carry WHERE dep = $1 AND clone = $2)) AS "found!""#,
        dep,
        clone.as_slice(),
    )
    .fetch_one(&mut *conn)
    .await?;
    Ok(found)
}
