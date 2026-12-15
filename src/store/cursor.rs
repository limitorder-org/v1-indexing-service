//! The cursor of a deployment (SCHEMA.md 2.2) and the fencing compare-and-set every batch commits with (SCHEMA.md 6
//! step 1; SYNC.md 6.2, 7.2): the update names the writer's epoch and the block and hash it expects, so a writer that
//! lost the lock, or a stale view of the cursor, updates no row, and the transaction is rolled back.

use alloy_primitives::B256;
use sqlx::PgConnection;

use super::StoreError;
use super::columns::{big, parse_word, unsigned, word};

/// `chain_cursor.status` (SCHEMA.md 1.3).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CursorStatus {
    /// 0: from the first start until a range ends at the head.
    Backfill,
    /// 1: synced to the head.
    Live,
    /// 2: waiting for an operator (SYNC.md 6.4).
    Paused,
    /// 3: a resync is rebuilding it (SYNC.md 7.4).
    Resyncing,
}

impl CursorStatus {
    /// Its code.
    pub fn code(self) -> i16 {
        match self {
            CursorStatus::Backfill => 0,
            CursorStatus::Live => 1,
            CursorStatus::Paused => 2,
            CursorStatus::Resyncing => 3,
        }
    }

    /// The status a code names.
    pub fn from_code(code: i16) -> Result<Self, StoreError> {
        match code {
            0 => Ok(CursorStatus::Backfill),
            1 => Ok(CursorStatus::Live),
            2 => Ok(CursorStatus::Paused),
            3 => Ok(CursorStatus::Resyncing),
            other => Err(StoreError::Column(
                "chain_cursor.status",
                format!("code {other}"),
            )),
        }
    }
}

/// What a commit expects the durable cursor to be: this writer's epoch, the block and hash it applied from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Expected {
    /// The deployment.
    pub dep: i16,
    /// This writer's epoch for it (SYNC.md 7.2 step 1).
    pub epoch: i64,
    /// The cursor block before the batch.
    pub block: u64,
    /// Its hash.
    pub hash: B256,
}

/// The cursor a commit moves to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NewCursor {
    /// The batch's last block.
    pub block: u64,
    /// Its hash.
    pub hash: B256,
    /// Its time, unix seconds.
    pub time: u64,
    /// The last finalized block applied.
    pub finalized_block: u64,
    /// Its hash.
    pub finalized_hash: B256,
    /// The status after the batch.
    pub status: CursorStatus,
    /// Set by the batch that first ends at the head (SYNC.md 5.1); kept once set.
    pub live_since_block: Option<u64>,
}

/// The durable cursor as a fresh read gives it (SYNC.md 6.2, "The outcome of a commit").
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Durable {
    /// The last applied block.
    pub block: u64,
    /// Its hash.
    pub hash: B256,
    /// The epoch of the writer that last raised it.
    pub epoch: i64,
    /// The status.
    pub status: CursorStatus,
    /// The confirmed block `fc` (SYNC.md 4.1).
    pub finalized_block: u64,
    /// Its hash.
    pub finalized_hash: B256,
}

/// SCHEMA.md 6 step 1: the fencing compare-and-set. Zero rows updated is [`StoreError::Fenced`].
pub async fn compare_and_set(
    conn: &mut PgConnection,
    expected: &Expected,
    new: &NewCursor,
) -> Result<(), StoreError> {
    let live_since = new
        .live_since_block
        .map(|block| big(block, "live_since_block"))
        .transpose()?;
    let result = sqlx::query!(
        "UPDATE chain_cursor
            SET block_number = $5, block_hash = $6, block_time = to_timestamp($7::bigint),
                finalized_number = $8, finalized_hash = $9, status = $10,
                live_since_block = coalesce(live_since_block, $11), updated_at = now()
          WHERE dep = $1 AND epoch = $2 AND block_number = $3 AND block_hash = $4",
        expected.dep,
        expected.epoch,
        big(expected.block, "block_number")?,
        word(expected.hash),
        big(new.block, "block_number")?,
        word(new.hash),
        big(new.time, "block_time")?,
        big(new.finalized_block, "finalized_number")?,
        word(new.finalized_hash),
        new.status.code(),
        live_since,
    )
    .execute(&mut *conn)
    .await?;
    if result.rows_affected() == 1 {
        Ok(())
    } else {
        Err(StoreError::Fenced {
            dep: expected.dep,
            epoch: expected.epoch,
        })
    }
}

/// The durable cursor of `dep`, read outside any batch transaction.
pub async fn read(conn: &mut PgConnection, dep: i16) -> Result<Option<Durable>, StoreError> {
    let row = sqlx::query!(
        "SELECT block_number, block_hash, epoch, status, finalized_number, finalized_hash FROM chain_cursor
          WHERE dep = $1",
        dep
    )
    .fetch_optional(&mut *conn)
    .await?;
    row.map(|row| {
        Ok(Durable {
            block: unsigned(row.block_number, "block_number")?,
            hash: parse_word(&row.block_hash, "block_hash")?,
            epoch: row.epoch,
            status: CursorStatus::from_code(row.status)?,
            finalized_block: unsigned(row.finalized_number, "finalized_number")?,
            finalized_hash: parse_word(&row.finalized_hash, "finalized_hash")?,
        })
    })
    .transpose()
}

/// SYNC.md 7.2 step 1: raises the epoch of `dep`'s cursor, a statement of its own (its own transaction). The cursor and
/// the raised epoch, this writer's from now on; none when `dep` has no cursor. Its `UPDATE` waits for the row lock an
/// old writer's batch transaction holds, so an old batch either commits before it or fails its compare-and-set.
pub async fn raise_epoch(conn: &mut PgConnection, dep: i16) -> Result<Option<Durable>, StoreError> {
    let row = sqlx::query!(
        "UPDATE chain_cursor SET epoch = epoch + 1 WHERE dep = $1
         RETURNING block_number, block_hash, epoch, status, finalized_number, finalized_hash",
        dep
    )
    .fetch_optional(&mut *conn)
    .await?;
    row.map(|row| {
        Ok(Durable {
            block: unsigned(row.block_number, "block_number")?,
            hash: parse_word(&row.block_hash, "block_hash")?,
            epoch: row.epoch,
            status: CursorStatus::from_code(row.status)?,
            finalized_block: unsigned(row.finalized_number, "finalized_number")?,
            finalized_hash: parse_word(&row.finalized_hash, "finalized_hash")?,
        })
    })
    .transpose()
}

/// Where and why a deployment pauses (SYNC.md 6.4 step 2).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PauseRow {
    /// `paused_reason`.
    pub reason: &'static str,
    /// `paused_at_block`: the block of the log or read that paused it, when there is one.
    pub at_block: Option<u64>,
    /// `paused_at_log`: the log's index, when a log paused it.
    pub at_log: Option<u32>,
}

/// SYNC.md 6.4 step 2: pauses `dep` in a statement of its own, fenced by `epoch` and never over a `resyncing` cursor.
/// Whether it paused: false when the cursor is `resyncing`; [`StoreError::Fenced`] when another writer holds it.
pub async fn pause(
    conn: &mut PgConnection,
    dep: i16,
    epoch: i64,
    pause: &PauseRow,
) -> Result<bool, StoreError> {
    let at_block = pause
        .at_block
        .map(|b| big(b, "paused_at_block"))
        .transpose()?;
    let at_log = pause
        .at_log
        .map(|l| i32::try_from(l).map_err(|_| StoreError::Column("paused_at_log", l.to_string())))
        .transpose()?;
    let paused = sqlx::query!(
        "UPDATE chain_cursor SET status = 2, paused_reason = $3, paused_at_block = $4, paused_at_log = $5,
                                 updated_at = now()
          WHERE dep = $1 AND epoch = $2 AND status <> 3",
        dep,
        epoch,
        pause.reason,
        at_block,
        at_log,
    )
    .execute(&mut *conn)
    .await?;
    if paused.rows_affected() == 1 {
        return Ok(true);
    }
    match read(conn, dep).await? {
        Some(durable) if durable.epoch == epoch => Ok(false),
        _ => Err(StoreError::Fenced { dep, epoch }),
    }
}

/// SYNC.md 3.6, 6.4: lifts an `rpc_unavailable` pause once a round agrees again, fenced by `epoch`; the status goes
/// back to `live` when the deployment has been live, else `backfill`. Whether a pause was lifted: false when there is
/// no `rpc_unavailable` pause to lift (an operator's `unpause` lifted it already, 7.4, or the pause has another
/// reason); [`StoreError::Fenced`] when another writer holds it.
pub async fn resume_rpc_unavailable(
    conn: &mut PgConnection,
    dep: i16,
    epoch: i64,
) -> Result<bool, StoreError> {
    let resumed = sqlx::query!(
        "UPDATE chain_cursor
            SET status = CASE WHEN live_since_block IS NULL THEN 0 ELSE 1 END, paused_reason = NULL,
                paused_at_block = NULL, paused_at_log = NULL, updated_at = now()
          WHERE dep = $1 AND epoch = $2 AND status = 2 AND paused_reason = 'rpc_unavailable'",
        dep,
        epoch,
    )
    .execute(&mut *conn)
    .await?;
    if resumed.rows_affected() == 1 {
        return Ok(true);
    }
    if read(conn, dep)
        .await?
        .is_some_and(|durable| durable.epoch == epoch)
    {
        Ok(false)
    } else {
        Err(StoreError::Fenced { dep, epoch })
    }
}

/// What a start needs of the cursor besides its block (SYNC.md 7.3, 7.7): the status, the pause's reason, and the
/// reducer version that wrote the state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Standing {
    /// The status.
    pub status: CursorStatus,
    /// `paused_reason`, while paused.
    pub paused_reason: Option<String>,
    /// `reducer_version`.
    pub reducer_version: i32,
    /// `live_since_block`: the deployment has been `live` since (SYNC.md 5.1).
    pub live_since_block: Option<u64>,
}

/// The standing of `dep`'s cursor, none when it has none.
pub async fn standing(conn: &mut PgConnection, dep: i16) -> Result<Option<Standing>, StoreError> {
    let row = sqlx::query!(
        "SELECT status, paused_reason, reducer_version, live_since_block FROM chain_cursor WHERE dep = $1",
        dep
    )
    .fetch_optional(&mut *conn)
    .await?;
    row.map(|r| {
        Ok(Standing {
            status: CursorStatus::from_code(r.status)?,
            paused_reason: r.paused_reason,
            reducer_version: r.reducer_version,
            live_since_block: r
                .live_since_block
                .map(|b| unsigned(b, "live_since_block"))
                .transpose()?,
        })
    })
    .transpose()
}

/// SYNC.md 7.3: lifts a `config_changed` pause once the config's sources equal the row's again, as `unpause` would,
/// fenced by `epoch`; whether one was lifted.
pub async fn lift_config_changed(
    conn: &mut PgConnection,
    dep: i16,
    epoch: i64,
) -> Result<bool, StoreError> {
    let lifted = sqlx::query!(
        "UPDATE chain_cursor
            SET status = CASE WHEN live_since_block IS NULL THEN 0 ELSE 1 END, paused_reason = NULL,
                paused_at_block = NULL, paused_at_log = NULL, updated_at = now()
          WHERE dep = $1 AND epoch = $2 AND status = 2 AND paused_reason = 'config_changed'",
        dep,
        epoch,
    )
    .execute(&mut *conn)
    .await?;
    Ok(lifted.rows_affected() == 1)
}
