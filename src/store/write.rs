//! The batch transaction (SCHEMA.md 6; SYNC.md 6.2): one PostgreSQL transaction, `READ COMMITTED`, in this order: the
//! fencing compare-and-set of the cursor; the history rows by `COPY`; the state rows (`book_accounts` and
//! `wallet_hourly` among them); the tail blocks; `COMMIT`. When `COMMIT` itself fails, or the connection is lost while
//! it is in flight, the outcome is unknown: the durable cursor, read on a fresh connection, decides (SYNC.md 6.2, "The
//! outcome of a commit"), never the error.

use alloy_primitives::B256;
use olobook_core::state::rows::HistoryRows;
use olobook_core::state::tables::RowWrite;
use sqlx::PgPool;

use super::columns::{big, word};
use super::cursor::{self, Expected, NewCursor};
use super::rows::history::{self, MismatchRow};
use super::rows::state;
use super::{Held, StoreError};

/// A tail block's row (SCHEMA.md 2.3): every applied block above the new finalized block.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TailBlock {
    /// Its number.
    pub number: u64,
    /// Its hash.
    pub hash: B256,
    /// Its parent's hash.
    pub parent_hash: B256,
    /// Its time, unix seconds.
    pub time: u64,
    /// Its undo record (STATE.md 6.2), zstd-compressed.
    pub undo: Vec<u8>,
}

/// What one batch commits.
#[derive(Debug)]
pub struct CommitInput<'a> {
    /// The cursor the batch applied from, under this writer's epoch.
    pub expected: Expected,
    /// The cursor after it.
    pub cursor: NewCursor,
    /// Its history rows, in position order.
    pub history: &'a HistoryRows,
    /// Its reconciliation's mismatches (SYNC.md 5.4), the service's own history rows.
    pub mismatches: &'a [MismatchRow],
    /// Its state rows (the core's `row_writes`).
    pub state: &'a [RowWrite],
    /// Its tail blocks.
    pub tail: &'a [TailBlock],
    /// Delete the tail rows at or below the new finalized block: the commit moves it, or it is the writer's first commit
    /// of the deployment (SCHEMA.md 6 step 6).
    pub delete_tail: bool,
}

/// How a batch's commit ended (SYNC.md 6.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommitOutcome {
    /// Durable: keep the batch and publish it.
    Committed,
    /// Not durable: undo the batch in memory and retry it.
    NotCommitted,
}

/// Commits a batch on the task's connection (SYNC.md 6.2). An error before `COMMIT` is sent rolls the transaction back
/// and is returned (the batch is undone and retried); [`StoreError::Fenced`] means another writer holds the deployment
/// (the process exits, SYNC.md 6.2).
pub async fn commit(held: &Held, input: &CommitInput<'_>) -> Result<CommitOutcome, StoreError> {
    let mut conn = held.take().await?;
    let mut tx = sqlx::Connection::begin(&mut *conn).await?;
    cursor::compare_and_set(&mut tx, &input.expected, &input.cursor).await?;
    history::write(&mut tx, input.expected.dep, input.history).await?;
    history::write_mismatches(&mut tx, input.expected.dep, input.mismatches).await?;
    state::write(&mut tx, input.expected.dep, input.state).await?;
    write_tail(
        &mut tx,
        input.expected.dep,
        input.tail,
        input.delete_tail.then_some(input.cursor.finalized_block),
    )
    .await?;
    crate::fault!("before_commit");
    match tx.commit().await {
        Ok(()) => {
            held.give_back(conn);
            held.committed();
            Ok(CommitOutcome::Committed)
        }
        Err(_) => {
            drop(conn);
            let outcome = outcome_by_cursor(held.pool(), &input.expected, &input.cursor).await?;
            if outcome == CommitOutcome::Committed {
                held.committed();
            }
            Ok(outcome)
        }
    }
}

/// SCHEMA.md 6 step 6: insert the batch's tail blocks; delete the rows at or below the new finalized block when it is
/// given, only by a commit that moves it or the writer's first.
async fn write_tail(
    conn: &mut sqlx::PgConnection,
    dep: i16,
    tail: &[TailBlock],
    finalized: Option<u64>,
) -> Result<(), StoreError> {
    if !tail.is_empty() {
        let number = tail
            .iter()
            .map(|t| big(t.number, "block_number"))
            .collect::<Result<Vec<_>, _>>()?;
        let hash: Vec<Vec<u8>> = tail.iter().map(|t| word(t.hash)).collect();
        let parent: Vec<Vec<u8>> = tail.iter().map(|t| word(t.parent_hash)).collect();
        let time = tail
            .iter()
            .map(|t| big(t.time, "block_time"))
            .collect::<Result<Vec<_>, _>>()?;
        let undo: Vec<Vec<u8>> = tail.iter().map(|t| t.undo.clone()).collect();
        sqlx::query!(
            "INSERT INTO tail_blocks (dep, block_number, block_hash, parent_hash, block_time, undo)
             SELECT $1, u.n, u.h, u.p, to_timestamp(u.t), u.u
               FROM UNNEST($2::bigint[], $3::bytea[], $4::bytea[], $5::bigint[], $6::bytea[])
                 AS u(n, h, p, t, u)",
            dep,
            &number,
            &hash,
            &parent,
            &time,
            &undo,
        )
        .execute(&mut *conn)
        .await?;
    }
    if let Some(finalized) = finalized {
        sqlx::query!(
            "DELETE FROM tail_blocks WHERE dep = $1 AND block_number <= $2",
            dep,
            big(finalized, "finalized_number")?
        )
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

/// SYNC.md 6.2's table: the durable cursor, read on a fresh connection (retried with the backoff of SYNC.md 2.5 until
/// a read succeeds), decides the outcome of a commit whose `COMMIT` failed.
pub(crate) async fn outcome_by_cursor(
    pool: &PgPool,
    expected: &Expected,
    new: &NewCursor,
) -> Result<CommitOutcome, StoreError> {
    let mut attempt = 0_u32;
    loop {
        let read = async {
            let mut conn = pool.acquire().await?;
            cursor::read(&mut conn, expected.dep).await
        };
        match read.await {
            Ok(Some(durable)) if durable.epoch != expected.epoch => {
                return Err(StoreError::Fenced {
                    dep: expected.dep,
                    epoch: expected.epoch,
                });
            }
            // the whole new cursor, `fc` included: a commit of `fc` alone moves nothing else (SYNC.md 3.4)
            Ok(Some(durable))
                if (durable.block, durable.hash) == (new.block, new.hash)
                    && (durable.finalized_block, durable.finalized_hash)
                        == (new.finalized_block, new.finalized_hash) =>
            {
                return Ok(CommitOutcome::Committed);
            }
            Ok(Some(durable))
                if durable.block == expected.block && durable.hash == expected.hash =>
            {
                return Ok(CommitOutcome::NotCommitted);
            }
            Ok(_) => {
                return Err(StoreError::Fenced {
                    dep: expected.dep,
                    epoch: expected.epoch,
                });
            }
            Err(_) => {
                tokio::time::sleep(crate::backoff::delay(attempt)).await;
                attempt = attempt.saturating_add(1); // a retry count: never near u32::MAX
            }
        }
    }
}
