//! A batch's state rows (SCHEMA.md 6 steps 3 to 5): the core's `RowWrite`s, by table code then key, each the row's
//! image after the batch's last write or none for a deleted row. Each table's rows are decoded from the encoding of
//! STATE.md 6.2 into the core's typed rows (keys into the table's primary key tuple), then written by one upsert and
//! one delete per table: upserts parents before children (the table codes' order, SCHEMA.md 3), deletes children
//! before parents.

use olobook_core::state::encoding::{Decode, decode};
use olobook_core::state::tables::{RowWrite, Table};
use sqlx::PgConnection;

use super::{accounts, batch, book, brokers, markets, pairs, pool_orders, sources};
use crate::store::StoreError;

/// Writes the batch's state rows: every table's upserts, parents first, then every table's deletes, children first,
/// so that no foreign key is ever without its row (a rollback deletes a market a reorged block listed, after its
/// versions and orders).
pub async fn write(
    conn: &mut PgConnection,
    dep: i16,
    writes: &[RowWrite],
) -> Result<(), StoreError> {
    let groups: Vec<&[RowWrite]> = writes.chunk_by(|a, b| a.table == b.table).collect();
    for group in &groups {
        let Some(first) = group.first() else {
            continue;
        };
        let rows: Vec<&[u8]> = group
            .iter()
            .filter_map(|write| write.row.as_deref())
            .collect();
        write_table(conn, dep, first.table, &rows, &[]).await?;
    }
    for group in groups.iter().rev() {
        let Some(first) = group.first() else {
            continue;
        };
        let keys: Vec<&[u8]> = (group.iter())
            .filter(|write| write.row.is_none())
            .map(|write| write.key.as_slice())
            .collect();
        if !keys.is_empty() {
            write_table(conn, dep, first.table, &[], &keys).await?;
        }
    }
    Ok(())
}

/// One table's upserts and deletes.
async fn write_table(
    conn: &mut PgConnection,
    dep: i16,
    table: Table,
    rows: &[&[u8]],
    keys: &[&[u8]],
) -> Result<(), StoreError> {
    match table {
        Table::BookSettings => write_settings(conn, dep, rows, keys).await,
        Table::PairDefaults => {
            book::upsert_pairs(conn, dep, &decode_all(table, rows)?).await?;
            book::delete_pairs(conn, dep, &decode_all(table, keys)?).await
        }
        Table::Tokens => {
            book::upsert_tokens(conn, dep, &decode_all(table, rows)?).await?;
            book::delete_tokens(conn, dep, &decode_all(table, keys)?).await
        }
        Table::Markets => {
            markets::upsert_markets(conn, dep, &decode_all(table, rows)?).await?;
            markets::delete_markets(conn, dep, &decode_all(table, keys)?).await
        }
        Table::MarketVersions => {
            markets::upsert_versions(conn, dep, &decode_all(table, rows)?).await?;
            markets::delete_versions(conn, dep, &decode_all(table, keys)?).await
        }
        Table::WarmRanges => {
            markets::upsert_warm(conn, dep, &decode_all(table, rows)?).await?;
            markets::delete_warm(conn, dep, &decode_all(table, keys)?).await
        }
        Table::PoolOrders => {
            pool_orders::upsert(conn, dep, &decode_all(table, rows)?).await?;
            pool_orders::delete(conn, dep, &decode_all(table, keys)?).await
        }
        Table::BookAccounts => {
            accounts::upsert_accounts(conn, dep, &decode_all(table, rows)?).await?;
            accounts::delete_accounts(conn, dep, &decode_all(table, keys)?).await
        }
        Table::FeePots => {
            book::upsert_pots(conn, dep, &decode_all(table, rows)?).await?;
            book::delete_pots(conn, dep, &decode_all(table, keys)?).await
        }
        Table::WalletHourly => {
            accounts::upsert_hourly(conn, dep, &decode_all(table, rows)?).await?;
            accounts::delete_hourly(conn, dep, &decode_all(table, keys)?).await
        }
        Table::BatchSlots => {
            batch::upsert_slots(conn, dep, &decode_all(table, rows)?).await?;
            batch::delete_slots(conn, dep, &decode_all(table, keys)?).await
        }
        Table::BatchOrders => {
            batch::upsert_orders(conn, dep, &decode_all(table, rows)?).await?;
            batch::delete_orders(conn, dep, &decode_all(table, keys)?).await
        }
        Table::Brokers => {
            brokers::upsert_brokers(conn, dep, &decode_all(table, rows)?).await?;
            brokers::delete_brokers(conn, dep, &decode_all(table, keys)?).await
        }
        Table::BrokerDelegates => {
            brokers::upsert_delegates(conn, dep, &decode_all(table, rows)?).await?;
            brokers::delete_delegates(conn, dep, &decode_all(table, keys)?).await
        }
        Table::FlipStrategies => {
            brokers::upsert_strategies(conn, dep, &decode_all(table, rows)?).await?;
            brokers::delete_strategies(conn, dep, &decode_all(table, keys)?).await
        }
        Table::HostingTotals => {
            brokers::upsert_hosting(conn, dep, &decode_all(table, rows)?).await?;
            brokers::delete_hosting(conn, dep, &decode_all(table, keys)?).await
        }
        Table::FlipPairs => {
            pairs::upsert_pairs(conn, dep, &decode_all(table, rows)?).await?;
            pairs::delete_pairs(conn, dep, &decode_all(table, keys)?).await
        }
        Table::FlipLegBindings => {
            pairs::upsert_bindings(conn, dep, &decode_all(table, rows)?).await?;
            pairs::delete_bindings(conn, dep, &decode_all(table, keys)?).await
        }
        Table::Sources => {
            sources::upsert(conn, dep, &decode_all(table, rows)?).await?;
            sources::delete(conn, dep, &decode_all(table, keys)?).await
        }
    }
}

/// `book_settings` has one row, which is never deleted (SYNC.md 7.1).
async fn write_settings(
    conn: &mut PgConnection,
    dep: i16,
    rows: &[&[u8]],
    keys: &[&[u8]],
) -> Result<(), StoreError> {
    let table = Table::BookSettings;
    for row in rows {
        book::upsert_settings(conn, dep, &decode_as(table, row)?).await?;
    }
    if keys.is_empty() {
        Ok(())
    } else {
        Err(StoreError::Row {
            table,
            message: "the book's settings row is never deleted".to_owned(),
        })
    }
}

/// A row or key of `table` in the encoding of STATE.md 6.2.
fn decode_as<T: Decode>(table: Table, bytes: &[u8]) -> Result<T, StoreError> {
    decode(bytes).map_err(|error| StoreError::Row {
        table,
        message: error.to_string(),
    })
}

fn decode_all<T: Decode>(table: Table, items: &[&[u8]]) -> Result<Vec<T>, StoreError> {
    items.iter().map(|bytes| decode_as(table, bytes)).collect()
}
