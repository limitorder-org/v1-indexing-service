//! The `instance_writer` row (SCHEMA.md 2.4; SYNC.md 7.2 step 2): upserted by a process when it becomes the writer,
//! its epoch one more than the row's (1 for a new row), then its heartbeat set every 5 s, fenced by that epoch.

use sqlx::PgConnection;

use super::StoreError;

/// Upserts the row of `instance` with `endpoint`, raising its epoch; the epoch this writer holds for its commands.
pub async fn register(
    conn: &mut PgConnection,
    instance: &str,
    endpoint: &str,
) -> Result<i64, StoreError> {
    let epoch = sqlx::query_scalar!(
        "INSERT INTO instance_writer (instance, endpoint, since, epoch, heartbeat_at) VALUES ($1, $2, now(), 1, now())
         ON CONFLICT (instance) DO UPDATE
            SET endpoint = EXCLUDED.endpoint, since = now(), epoch = instance_writer.epoch + 1, heartbeat_at = now()
         RETURNING epoch",
        instance,
        endpoint,
    )
    .fetch_one(&mut *conn)
    .await?;
    Ok(epoch)
}

/// Sets the heartbeat of `instance` while `epoch` is still its writer's; whether it was.
pub async fn heartbeat(
    conn: &mut PgConnection,
    instance: &str,
    epoch: i64,
) -> Result<bool, StoreError> {
    let result = sqlx::query!(
        "UPDATE instance_writer SET heartbeat_at = now() WHERE instance = $1 AND epoch = $2",
        instance,
        epoch,
    )
    .execute(&mut *conn)
    .await?;
    Ok(result.rows_affected() == 1)
}
