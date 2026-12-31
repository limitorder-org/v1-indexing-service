//! A rollback of the tail (SYNC.md 4.3; SCHEMA.md 6, last paragraph), one transaction: the fencing update moving the
//! cursor back; the `rows` lists of the undo records (STATE.md 6.2) applied newest block first, each entry from the
//! last to the first, as an upsert of its previous row or a delete by its full primary key when it was absent; the
//! history rows above the target deleted by block number, in the four tables partitioned by time bounded below by the
//! earliest time of the blocks rolled back, so that PostgreSQL prunes the partitions before it (SCHEMA.md 6, "The time
//! bound"); the tail rows above it deleted. It runs on the task's connection (SYNC.md 6.2). A `COMMIT` whose outcome is
//! unknown is decided by the durable cursor, as a batch's (SYNC.md 6.2).

use olobook_core::state::tables::{RowWrite, Table};
use olobook_core::state::undo::UndoRecord;
use sqlx::PgConnection;
use std::collections::BTreeMap;

use super::columns::big;
use super::cursor::{self, Expected, NewCursor};
use super::rows::state;
use super::write::{CommitOutcome, outcome_by_cursor};
use super::{Held, StoreError};

/// A rollback to the cursor `cursor` describes, from the durable cursor `expected`.
#[derive(Debug)]
pub struct RollbackInput<'a> {
    /// The durable cursor, this writer's epoch (SCHEMA.md 6 step 1).
    pub expected: Expected,
    /// The cursor after the rollback: the target block's.
    pub cursor: NewCursor,
    /// The undo records of every block above the target, with their blocks, in any order.
    pub undo: &'a [(u64, UndoRecord)],
    /// The earliest time of the blocks above the target, unix seconds: every history row above it carries one of
    /// their times (SCHEMA.md 6, "The time bound").
    pub earliest: u64,
}

/// The state rows a rollback writes: for each row an undo record names, its previous image in the oldest block
/// above the target that changed it (the image before any of them), or none where it did not exist then. A table
/// code no table has is a record this service did not write: refused.
pub fn row_writes(undo: &[(u64, UndoRecord)]) -> Result<Vec<RowWrite>, StoreError> {
    let mut records: Vec<&(u64, UndoRecord)> = undo.iter().collect();
    records.sort_by_key(|(block, _)| std::cmp::Reverse(*block));
    let mut writes: BTreeMap<(Table, Vec<u8>), Option<Vec<u8>>> = BTreeMap::new();
    for (block, record) in records {
        for change in record.rows.iter().rev() {
            let table = Table::from_code(change.table).ok_or_else(|| {
                StoreError::Column(
                    "undo",
                    format!(
                        "block {block}'s undo record names table code {}",
                        change.table
                    ),
                )
            })?;
            writes.insert((table, change.key.clone()), change.previous.clone());
        }
    }
    Ok(writes
        .into_iter()
        .map(|((table, key), row)| RowWrite { table, key, row })
        .collect())
}

/// Commits a rollback. An error before `COMMIT` rolls the transaction back and is returned; [`StoreError::Fenced`]
/// means another writer holds the deployment.
pub async fn rollback(held: &Held, input: &RollbackInput<'_>) -> Result<CommitOutcome, StoreError> {
    let dep = input.expected.dep;
    let mut conn = held.take().await?;
    let mut tx = sqlx::Connection::begin(&mut *conn).await?;
    cursor::compare_and_set(&mut tx, &input.expected, &input.cursor).await?;
    state::write(&mut tx, dep, &row_writes(input.undo)?).await?;
    delete_above(&mut tx, dep, input.cursor.block, input.earliest).await?;
    match tx.commit().await {
        Ok(()) => {
            held.give_back(conn);
            Ok(CommitOutcome::Committed)
        }
        Err(_) => {
            drop(conn);
            outcome_by_cursor(held.pool(), &input.expected, &input.cursor).await
        }
    }
}

/// The history rows and the tail rows of the blocks above `to` (SCHEMA.md 6), those of the partitioned tables at or
/// after `earliest`.
pub(crate) async fn delete_above(
    conn: &mut PgConnection,
    dep: i16,
    to: u64,
    earliest: u64,
) -> Result<(), StoreError> {
    let to = big(to, "block_number")?;
    delete_partitioned_above(conn, dep, to, big(earliest, "block_time")?).await?;
    delete_unpartitioned_above(conn, dep, to).await
}

/// The rows above `to` of the four tables partitioned by time, bounded below by `earliest` (SCHEMA.md 6, "The time bound").
async fn delete_partitioned_above(
    conn: &mut PgConnection,
    dep: i16,
    to: i64,
    earliest: i64,
) -> Result<(), StoreError> {
    sqlx::query!(
        "DELETE FROM takes WHERE dep = $1 AND block_number > $2 AND block_time >= to_timestamp($3::bigint)",
        dep,
        to,
        earliest
    )
    .execute(&mut *conn)
    .await?;
    sqlx::query!(
        "DELETE FROM fills WHERE dep = $1 AND block_number > $2 AND block_time >= to_timestamp($3::bigint)",
        dep,
        to,
        earliest
    )
    .execute(&mut *conn)
    .await?;
    sqlx::query!(
        "DELETE FROM order_events WHERE dep = $1 AND block_number > $2 AND block_time >= to_timestamp($3::bigint)",
        dep,
        to,
        earliest
    )
    .execute(&mut *conn)
    .await?;
    sqlx::query!(
        "DELETE FROM batch_updates WHERE dep = $1 AND block_number > $2 AND block_time >= to_timestamp($3::bigint)",
        dep,
        to,
        earliest
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// The rows above `to` of the other history tables and of the tail.
async fn delete_unpartitioned_above(
    conn: &mut PgConnection,
    dep: i16,
    to: i64,
) -> Result<(), StoreError> {
    sqlx::query!(
        "DELETE FROM broker_transfers WHERE dep = $1 AND block_number > $2",
        dep,
        to
    )
    .execute(&mut *conn)
    .await?;
    sqlx::query!(
        "DELETE FROM flips WHERE dep = $1 AND block_number > $2",
        dep,
        to
    )
    .execute(&mut *conn)
    .await?;
    sqlx::query!(
        "DELETE FROM flip_pair_events WHERE dep = $1 AND block_number > $2",
        dep,
        to
    )
    .execute(&mut *conn)
    .await?;
    sqlx::query!(
        "DELETE FROM swaps WHERE dep = $1 AND block_number > $2",
        dep,
        to
    )
    .execute(&mut *conn)
    .await?;
    sqlx::query!(
        "DELETE FROM anomalies WHERE dep = $1 AND block_number > $2",
        dep,
        to
    )
    .execute(&mut *conn)
    .await?;
    sqlx::query!(
        "DELETE FROM account_mismatches WHERE dep = $1 AND block_number > $2",
        dep,
        to
    )
    .execute(&mut *conn)
    .await?;
    sqlx::query!(
        "DELETE FROM tail_blocks WHERE dep = $1 AND block_number > $2",
        dep,
        to
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// The tail rows above `above`, newest first: each block's number and hash (SYNC.md 4.3 step 1).
pub async fn tail_hashes(
    conn: &mut PgConnection,
    dep: i16,
    above: u64,
) -> Result<Vec<(u64, alloy_primitives::B256)>, StoreError> {
    let rows = sqlx::query!(
        "SELECT block_number, block_hash FROM tail_blocks WHERE dep = $1 AND block_number > $2
          ORDER BY block_number DESC",
        dep,
        big(above, "block_number")?,
    )
    .fetch_all(&mut *conn)
    .await?;
    rows.into_iter()
        .map(|r| {
            Ok((
                super::columns::unsigned(r.block_number, "block_number")?,
                super::columns::parse_word(&r.block_hash, "block_hash")?,
            ))
        })
        .collect()
}
