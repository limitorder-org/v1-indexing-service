//! The `commands` table (SCHEMA.md 2.5; SYNC.md 7.4): a CLI's insert, its lookups and its cancel; the writer's claim,
//! its fenced progress and end (each `WHERE epoch = $mine` and `$mine` still `instance_writer.epoch`), and the release
//! of a clean stop. A fenced write that matches no row is [`StoreError::CommandFenced`]: the writer is no longer the
//! writer (exit code 3).

use serde_json::Value;
use sqlx::PgConnection;

use super::StoreError;

/// SCHEMA.md 1.3 `commands.status`.
pub mod status {
    /// Queued.
    pub const QUEUED: i16 = 0;
    /// Running.
    pub const RUNNING: i16 = 1;
    /// Succeeded.
    pub const SUCCEEDED: i16 = 2;
    /// Failed.
    pub const FAILED: i16 = 3;
    /// Cancelled.
    pub const CANCELLED: i16 = 4;
}

/// A `commands` row.
#[derive(Clone, Debug, PartialEq)]
pub struct CommandRow {
    /// Its id, also the order commands run in.
    pub id: i64,
    /// The instance whose writer runs it.
    pub instance: String,
    /// Its idempotency key.
    pub idempotency_key: String,
    /// `unpause`, `resync-chain`, `drop-history-month`, `export-snapshot` or `retire-chain`.
    pub command: String,
    /// The deployment's chain, none for `drop-history-month`.
    pub chain_id: Option<i64>,
    /// The deployment's book.
    pub book: Option<Vec<u8>>,
    /// The parameters.
    pub params: Value,
    /// Its status.
    pub status: i16,
    /// While running: the step reached.
    pub progress: Option<Value>,
    /// Once ended: its result or error.
    pub result: Option<Value>,
    /// Who or what asked.
    pub requested_by: String,
    /// The epoch of the writer that last claimed it.
    pub epoch: Option<i64>,
    /// Its claims after unclean stops, plus one.
    pub attempts: i32,
    /// Set by a writer that stopped cleanly while running it.
    pub released: bool,
}

macro_rules! rows {
    ($query:expr) => {
        $query.into_iter().map(|r| CommandRow {
            id: r.id,
            instance: r.instance,
            idempotency_key: r.idempotency_key,
            command: r.command,
            chain_id: r.chain_id,
            book: r.book,
            params: r.params,
            status: r.status,
            progress: r.progress,
            result: r.result,
            requested_by: r.requested_by,
            epoch: r.epoch,
            attempts: r.attempts,
            released: r.released,
        })
    };
}

/// The instance's queued and running commands, in `id` order (SYNC.md 7.4, Lifecycle step 2).
pub async fn open(conn: &mut PgConnection, instance: &str) -> Result<Vec<CommandRow>, StoreError> {
    let found = sqlx::query!(
        "SELECT id, instance, idempotency_key, command, chain_id, book, params, status, progress, result, requested_by,
                epoch, attempts, released
           FROM commands WHERE instance = $1 AND status IN (0, 1) ORDER BY id",
        instance
    )
    .fetch_all(&mut *conn)
    .await?;
    Ok(rows!(found).collect())
}

/// A command by its id.
pub async fn get(conn: &mut PgConnection, id: i64) -> Result<Option<CommandRow>, StoreError> {
    let found = sqlx::query!(
        "SELECT id, instance, idempotency_key, command, chain_id, book, params, status, progress, result, requested_by,
                epoch, attempts, released
           FROM commands WHERE id = $1",
        id
    )
    .fetch_optional(&mut *conn)
    .await?;
    Ok(rows!(found).next())
}

/// A command by its instance and idempotency key.
pub async fn by_key(
    conn: &mut PgConnection,
    instance: &str,
    key: &str,
) -> Result<Option<CommandRow>, StoreError> {
    let found = sqlx::query!(
        "SELECT id, instance, idempotency_key, command, chain_id, book, params, status, progress, result, requested_by,
                epoch, attempts, released
           FROM commands WHERE instance = $1 AND idempotency_key = $2",
        instance,
        key
    )
    .fetch_optional(&mut *conn)
    .await?;
    Ok(rows!(found).next())
}

/// What a CLI queues (SYNC.md 7.4, Lifecycle step 1).
#[derive(Clone, Debug, PartialEq)]
pub struct NewCommand<'a> {
    /// The instance.
    pub instance: &'a str,
    /// The idempotency key.
    pub key: &'a str,
    /// The command's name.
    pub command: &'a str,
    /// The deployment, none for `drop-history-month`.
    pub target: Option<(i64, Vec<u8>)>,
    /// The parameters.
    pub params: Value,
    /// Who or what asks.
    pub by: &'a str,
}

/// Inserts the command, queued; none when a row with its key exists (`ON CONFLICT DO NOTHING`).
pub async fn insert(
    conn: &mut PgConnection,
    new: &NewCommand<'_>,
) -> Result<Option<i64>, StoreError> {
    let (chain_id, book) = match &new.target {
        Some((chain, book)) => (Some(*chain), Some(book.clone())),
        None => (None, None),
    };
    Ok(sqlx::query_scalar!(
        "INSERT INTO commands (instance, idempotency_key, command, chain_id, book, params, status, requested_by)
         VALUES ($1, $2, $3, $4, $5, $6, 0, $7)
         ON CONFLICT (instance, idempotency_key) DO NOTHING RETURNING id",
        new.instance,
        new.key,
        new.command,
        chain_id,
        book,
        new.params,
        new.by,
    )
    .fetch_optional(&mut *conn)
    .await?)
}

/// Cancels a command that is still queued (`cancel`, and `no_writer`); whether it was.
pub async fn cancel(conn: &mut PgConnection, id: i64) -> Result<bool, StoreError> {
    let done = sqlx::query!(
        "UPDATE commands SET status = 4, finished_at = now() WHERE id = $1 AND status = 0",
        id
    )
    .execute(&mut *conn)
    .await?;
    Ok(done.rows_affected() == 1)
}

/// Whether a writer is running for `instance`: its row's heartbeat is at most 30 s old by the database's clock (SYNC.md
/// 7.4, "Without a writer").
pub async fn writer_running(conn: &mut PgConnection, instance: &str) -> Result<bool, StoreError> {
    Ok(sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM instance_writer WHERE instance = $1 AND now() - heartbeat_at <= interval '30 seconds') AS "running!""#,
        instance
    )
    .fetch_one(&mut *conn)
    .await?)
}

/// The claim (SYNC.md 7.4, Lifecycle step 2): the command running under `mine`, its attempts counted unless it was
/// released; its attempts and progress, none when it was not claimable (ended, or held by `mine` already).
pub async fn claim(
    conn: &mut PgConnection,
    (id, instance, mine): (i64, &str, i64),
) -> Result<Option<(i32, Option<Value>)>, StoreError> {
    let claimed = sqlx::query!(
        "UPDATE commands SET status = 1, started_at = coalesce(started_at, now()), epoch = $3,
                attempts = attempts + (CASE WHEN released THEN 0 ELSE 1 END), released = false
          WHERE id = $1 AND (status = 0 OR (status = 1 AND epoch < $3))
            AND $3 = (SELECT epoch FROM instance_writer WHERE instance = $2)
         RETURNING attempts, progress",
        id,
        instance,
        mine
    )
    .fetch_optional(&mut *conn)
    .await?;
    Ok(claimed.map(|r| (r.attempts, r.progress)))
}

/// Records a running command's progress, fenced (SYNC.md 7.4, Fencing).
pub async fn progress(
    conn: &mut PgConnection,
    (id, instance, mine): (i64, &str, i64),
    progress: &Value,
) -> Result<(), StoreError> {
    let done = sqlx::query!(
        "UPDATE commands SET progress = $4
          WHERE id = $1 AND status = 1 AND epoch = $3 AND $3 = (SELECT epoch FROM instance_writer WHERE instance = $2)",
        id,
        instance,
        mine,
        progress
    )
    .execute(&mut *conn)
    .await?;
    fenced(done.rows_affected(), id, mine)
}

/// Ends a running command, `succeeded` or `failed` with its result, fenced (SYNC.md 7.4, Lifecycle step 5).
pub async fn end(
    conn: &mut PgConnection,
    (id, instance, mine): (i64, &str, i64),
    (status, result): (i16, &Value),
) -> Result<(), StoreError> {
    let done = sqlx::query!(
        "UPDATE commands SET status = $4, result = $5, finished_at = now()
          WHERE id = $1 AND status = 1 AND epoch = $3 AND $3 = (SELECT epoch FROM instance_writer WHERE instance = $2)",
        id,
        instance,
        mine,
        status,
        result
    )
    .execute(&mut *conn)
    .await?;
    fenced(done.rows_affected(), id, mine)
}

/// A clean stop's release (SYNC.md 7.4, Lifecycle step 6): every command running under `mine` is left running,
/// released, for the next writer; how many.
pub async fn release(
    conn: &mut PgConnection,
    instance: &str,
    mine: i64,
) -> Result<u64, StoreError> {
    let done = sqlx::query!(
        "UPDATE commands SET released = true
          WHERE instance = $1 AND status = 1 AND epoch = $2
            AND $2 = (SELECT epoch FROM instance_writer WHERE instance = $1)",
        instance,
        mine
    )
    .execute(&mut *conn)
    .await?;
    Ok(done.rows_affected())
}

/// How long the instance's oldest queued command has waited, seconds by the database's clock; 0 when none.
pub async fn queue_age(conn: &mut PgConnection, instance: &str) -> Result<u64, StoreError> {
    let age = sqlx::query_scalar!(
        r#"SELECT coalesce(extract(epoch FROM now() - min(requested_at)), 0)::bigint AS "age!"
             FROM commands WHERE instance = $1 AND status = 0"#,
        instance
    )
    .fetch_one(&mut *conn)
    .await?;
    Ok(u64::try_from(age).unwrap_or(0))
}

fn fenced(rows: u64, id: i64, epoch: i64) -> Result<(), StoreError> {
    if rows == 1 {
        Ok(())
    } else {
        Err(StoreError::CommandFenced { id, epoch })
    }
}
