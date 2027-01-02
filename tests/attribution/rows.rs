//! The service's rows the properties check (VERIFICATION.md 2, "Properties"): from its database, the
//! `broker_transfers` rows (SCHEMA.md 4.4) and the `account_mismatches` rows (SCHEMA.md 4.8), each with its token's
//! address (SCHEMA.md 3.3), the router takes' `takes` rows (SCHEMA.md 4.1) and the `flips` rows (SCHEMA.md 4.4); from its
//! API, the swap rows (API.md 6.3).

use alloy_primitives::{Address, U256};
use sqlx::PgPool;
use std::collections::{BTreeMap, BTreeSet};

use crate::support::service::read;

/// One `broker_transfers` row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct BrokerTransfer {
    pub(crate) block: u64,
    pub(crate) log_index: u64,
    pub(crate) clone: Address,
    pub(crate) owner: Address,
    pub(crate) token: Address,
    /// Into the book (direction 0, a deposit), or out of it (1, a withdrawal).
    pub(crate) inbound: bool,
    pub(crate) amount: U256,
    pub(crate) attributed: bool,
}

/// Every `broker_transfers` row of the database's one deployment, in position order.
pub(crate) async fn broker_transfers(pool: &PgPool) -> Vec<BrokerTransfer> {
    type Row = (i64, i32, Vec<u8>, Vec<u8>, Vec<u8>, i16, String, bool);
    let rows: Vec<Row> = sqlx::query_as(
        "SELECT b.block_number, b.log_index, b.clone, b.owner, t.address, b.direction, b.amount::text, b.attributed
           FROM broker_transfers b JOIN tokens t ON t.dep = b.dep AND t.token_id = b.token_id
          ORDER BY b.block_number, b.log_index, b.clone",
    )
    .fetch_all(pool)
    .await
    .unwrap();
    rows.into_iter()
        .map(
            |(block, log_index, clone, owner, token, direction, amount, attributed)| {
                BrokerTransfer {
                    block: u64::try_from(block).unwrap(),
                    log_index: u64::try_from(log_index).unwrap(),
                    clone: Address::from_slice(&clone),
                    owner: Address::from_slice(&owner),
                    token: Address::from_slice(&token),
                    inbound: direction == 0,
                    amount: amount.parse().unwrap(),
                    attributed,
                }
            },
        )
        .collect()
}

/// One `account_mismatches` row (SCHEMA.md 4.8): a pair whose reconciliation failed in a batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Mismatch {
    /// The batch's first and last blocks.
    pub(crate) from: u64,
    pub(crate) to: u64,
    pub(crate) account: Address,
    pub(crate) token: Address,
    /// A0, A1, G and X (SYNC.md 5.4), as decimal strings.
    pub(crate) sums: [String; 4],
}

/// Every `account_mismatches` row of the database's one deployment, in block order.
pub(crate) async fn mismatches(pool: &PgPool) -> Vec<Mismatch> {
    type Row = (i64, i64, Vec<u8>, Vec<u8>, String, String, String, String);
    let rows: Vec<Row> = sqlx::query_as(
        "SELECT m.batch_from, m.block_number, m.account, t.address, m.balance_before::text, m.balance_after::text,
                m.gross::text, m.external::text
           FROM account_mismatches m JOIN tokens t ON t.dep = m.dep AND t.token_id = m.token_id
          ORDER BY m.block_number, m.account, t.address",
    )
    .fetch_all(pool)
    .await
    .unwrap();
    (rows.into_iter())
        .map(|(from, to, account, token, a0, a1, g, x)| Mismatch {
            from: u64::try_from(from).unwrap(),
            to: u64::try_from(to).unwrap(),
            account: Address::from_slice(&account),
            token: Address::from_slice(&token),
            sums: [a0, a1, g, x],
        })
        .collect()
}

/// One `takes` row of a router take (SCHEMA.md 4.1): its flows as the epilogue read them (EVENTS.md 7.3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RouterTakeRow {
    pub(crate) block: u64,
    pub(crate) log_index: u64,
    pub(crate) in_from: Option<Address>,
    pub(crate) out_to: Option<Address>,
    pub(crate) flows_known: bool,
}

/// Every `takes` row whose taker is one of `routers`, in position order.
pub(crate) async fn router_takes(pool: &PgPool, routers: &[Address]) -> Vec<RouterTakeRow> {
    type Row = (i64, i32, Option<Vec<u8>>, Option<Vec<u8>>, Option<bool>);
    let rows: Vec<Row> = sqlx::query_as(
        "SELECT block_number, log_index, in_from, out_to, flows_known FROM takes WHERE taker = ANY($1)
          ORDER BY block_number, log_index",
    )
    .bind(routers.iter().map(|r| r.to_vec()).collect::<Vec<_>>())
    .fetch_all(pool)
    .await
    .unwrap();
    (rows.into_iter())
        .map(|(block, log_index, in_from, out_to, known)| RouterTakeRow {
            block: u64::try_from(block).unwrap(),
            log_index: u64::try_from(log_index).unwrap(),
            in_from: in_from.map(|a| Address::from_slice(&a)),
            out_to: out_to.map(|a| Address::from_slice(&a)),
            flows_known: known.unwrap(),
        })
        .collect()
}

/// Each `flips` row's `grown_by`, by the block and log index of its `Flipped`.
pub(crate) async fn flips(pool: &PgPool) -> BTreeMap<(u64, u64), U256> {
    let rows: Vec<(i64, i32, String)> =
        sqlx::query_as("SELECT block_number, log_index, grown_by::text FROM flips")
            .fetch_all(pool)
            .await
            .unwrap();
    (rows.into_iter())
        .map(|(block, log, grown_by)| {
            let at = (u64::try_from(block).unwrap(), u64::try_from(log).unwrap());
            (at, grown_by.parse().unwrap())
        })
        .collect()
}

/// A swap row of the API (API.md 6.3; ALGORITHMS.md 10.1): where it stands, whose it is, what made it, and each side's
/// fields, `None` where the row has null.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SwapRow {
    pub(crate) tx: String,
    pub(crate) log_index: u64,
    pub(crate) sender: Address,
    pub(crate) channel: u64,
    /// The routers of its takes.
    pub(crate) routers: BTreeSet<Address>,
    pub(crate) by_executor: bool,
    pub(crate) flows_known: bool,
    /// Whether every take's own flows are known, whatever its event states.
    pub(crate) takes_known: bool,
    pub(crate) amount_in: Option<U256>,
    pub(crate) payer: Option<Address>,
    pub(crate) native_in: Option<bool>,
    pub(crate) token_out: Option<Address>,
    pub(crate) amount_out: Option<U256>,
    pub(crate) recipient: Option<Address>,
    pub(crate) native_out: Option<bool>,
    pub(crate) kept: Option<U256>,
}

/// Every swap row in the history of each of `owners`, read page by page from the service at `base`.
pub(crate) async fn swap_rows(base: &str, chain: u64, owners: &[Address]) -> Vec<SwapRow> {
    let mut out = Vec::new();
    for owner in owners {
        let mut before: Option<String> = None;
        loop {
            let mut url =
                format!("{base}/v1/{chain}/accounts/{owner:#x}/history?kinds=swap&limit=1000");
            if let Some(cursor) = &before {
                url.push_str(&format!("&before={cursor}"));
            }
            let page: serde_json::Value = read(&url).await.unwrap_or_else(|why| panic!("{why}"));
            for row in page["rows"].as_array().unwrap() {
                let swap = &row["swap"];
                let amount = |field: &str| swap[field].as_str().map(|v| v.parse::<U256>().unwrap());
                let address =
                    |field: &str| swap[field].as_str().map(|v| v.parse::<Address>().unwrap());
                let takes = swap["takes"].as_array().unwrap();
                assert_eq!(address("sender"), Some(*owner), "{row}");
                out.push(SwapRow {
                    tx: row["tx"].as_str().unwrap().to_owned(),
                    log_index: row["logIndex"].as_u64().unwrap(),
                    sender: *owner,
                    channel: swap["channel"].as_u64().unwrap(),
                    routers: (takes.iter())
                        .map(|take| take["taker"].as_str().unwrap().parse().unwrap())
                        .collect(),
                    by_executor: !swap["executor"].is_null(),
                    flows_known: swap["flowsKnown"].as_bool().unwrap(),
                    takes_known: takes.iter().all(|take| take["flowsKnown"] == true),
                    amount_in: amount("amountIn"),
                    payer: address("payer"),
                    native_in: swap["nativeIn"].as_bool(),
                    token_out: address("tokenOut"),
                    amount_out: amount("amountOut"),
                    recipient: address("recipient"),
                    native_out: swap["nativeOut"].as_bool(),
                    kept: amount("kept"),
                });
            }
            match page["next"].as_str() {
                Some(next) => before = Some(next.to_owned()),
                None => break,
            }
        }
    }
    out
}
