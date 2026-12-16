//! Becoming the writer (SYNC.md 7.2): the advisory lock that elects it, taken on a connection of its own and tried
//! every second until it is granted, `k = hashtextextended('olobook-indexer:' || <service.instance>, 0)`; while the
//! process is a planned handover's successor, waited for queued instead, `pg_advisory_lock(k)` under a `lock_timeout` of
//! 250 ms asked again after each timeout, so that the lock is granted to it the moment the writer releases it (SYNC.md
//! 7.8, the successor's step 1). The lock is held as long as that connection lives, and lost with it. The lock elects
//! but does not fence: the epochs do (`store::cursor::raise_epoch`, `store::writer::register`).

use sqlx::postgres::PgConnectOptions;
use sqlx::{Connection, PgConnection};
use std::time::Duration;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::store::StoreError;

/// How often the lock is tried until it is granted (SYNC.md 7.2).
pub const TRY_EVERY: Duration = Duration::from_secs(1);

/// SQLSTATE `lock_not_available`: a queued wait's `lock_timeout` ran out.
const LOCK_NOT_AVAILABLE: &str = "55P03";

/// The writer's lock, held while its connection lives.
#[derive(Debug)]
pub struct Lock {
    conn: PgConnection,
}

/// Tries the lock of `instance` once on `conn`; whether it was granted.
async fn try_lock(conn: &mut PgConnection, instance: &str) -> Result<bool, StoreError> {
    let granted = sqlx::query_scalar!(
        r#"SELECT pg_try_advisory_lock(hashtextextended('olobook-indexer:' || $1, 0)) AS "granted!""#,
        instance
    )
    .fetch_one(&mut *conn)
    .await?;
    Ok(granted)
}

/// Sets the connection's `lock_timeout` to [`QUEUED_FOR`]: a queued wait is asked again that often.
async fn set_lock_timeout(conn: &mut PgConnection) -> Result<(), StoreError> {
    let timeout = format!("{}ms", QUEUED_FOR.as_millis());
    sqlx::query_scalar!(
        r#"SELECT set_config('lock_timeout', $1, false) AS "set!""#,
        timeout
    )
    .fetch_one(&mut *conn)
    .await?;
    Ok(())
}

/// How long one queued wait for the lock lasts before it is asked again (SYNC.md 7.8, the successor's step 1).
pub const QUEUED_FOR: Duration = Duration::from_millis(250);

/// Waits for the lock of `instance` queued, at most the connection's `lock_timeout`; whether it was granted.
async fn wait_lock(conn: &mut PgConnection, instance: &str) -> Result<bool, StoreError> {
    let waited = sqlx::query_scalar!(
        r#"SELECT pg_advisory_lock(hashtextextended('olobook-indexer:' || $1, 0)) IS NOT NULL AS "granted!""#,
        instance
    )
    .fetch_one(&mut *conn)
    .await;
    match waited {
        Ok(_) => Ok(true),
        Err(sqlx::Error::Database(error))
            if error.code().as_deref() == Some(LOCK_NOT_AVAILABLE) =>
        {
            Ok(false)
        }
        Err(error) => Err(error.into()),
    }
}

impl Lock {
    /// Opens the lock's own connection and tries the lock of `instance` once; none when another process holds it.
    pub async fn try_acquire(
        options: &PgConnectOptions,
        instance: &str,
    ) -> Result<Option<Lock>, StoreError> {
        let mut conn = PgConnection::connect_with(options).await?;
        if try_lock(&mut conn, instance).await? {
            Ok(Some(Lock { conn }))
        } else {
            conn.close().await?;
            Ok(None)
        }
    }

    /// Tries the lock every second on one connection until it is granted; none when `cancel` fires first.
    pub async fn acquire(
        options: &PgConnectOptions,
        instance: &str,
        cancel: &CancellationToken,
    ) -> Result<Option<Lock>, StoreError> {
        // never queued: the sender lives as long as the tries, so that its end does not wake them
        let (_never, queued) = watch::channel(false);
        Self::acquire_or_queue(options, instance, cancel, queued).await
    }

    /// Tries the lock every second on one connection until it is granted, and waits for it queued while `queued` holds
    /// (SYNC.md 7.8); none when `cancel` fires first.
    pub async fn acquire_or_queue(
        options: &PgConnectOptions,
        instance: &str,
        cancel: &CancellationToken,
        mut queued: watch::Receiver<bool>,
    ) -> Result<Option<Lock>, StoreError> {
        let mut conn = PgConnection::connect_with(options).await?;
        let mut timeout_set = false;
        let mut watching = true;
        loop {
            if *queued.borrow_and_update() {
                if !timeout_set {
                    set_lock_timeout(&mut conn).await?;
                    timeout_set = true;
                }
                if wait_lock(&mut conn, instance).await? {
                    return Ok(Some(Lock { conn }));
                }
                if cancel.is_cancelled() {
                    conn.close().await?;
                    return Ok(None);
                }
                continue;
            }
            if try_lock(&mut conn, instance).await? {
                return Ok(Some(Lock { conn }));
            }
            tokio::select! {
                () = cancel.cancelled() => {
                    conn.close().await?;
                    return Ok(None);
                }
                () = tokio::time::sleep(TRY_EVERY) => {}
                changed = queued.changed(), if watching => watching = changed.is_ok(),
            }
        }
    }

    /// Whether the lock is still held: its connection answers. An error means the lock is lost (SYNC.md 7.2: the
    /// process stops its pipelines and exits with code 3).
    pub async fn check(&mut self) -> Result<(), StoreError> {
        self.conn.ping().await?;
        Ok(())
    }

    /// Releases the lock by closing its connection (SYNC.md 7.6).
    pub async fn release(self) -> Result<(), StoreError> {
        self.conn.close().await?;
        Ok(())
    }
}

/// How often the writer sets its heartbeat (SCHEMA.md 2.4).
pub const HEARTBEAT_EVERY: Duration = Duration::from_secs(5);

/// Why the heartbeat stopped before its cancellation.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum HeartbeatError {
    /// The row carries another writer's epoch: this process is no longer the writer.
    #[error("instance {instance} has a newer writer than epoch {epoch}")]
    Superseded {
        /// The instance.
        instance: String,
        /// This writer's epoch.
        epoch: i64,
    },
}

/// Sets the heartbeat of `instance` every [`HEARTBEAT_EVERY`] while `epoch` is its writer's, until `cancel` fires. A
/// database error is logged and the next beat tried: a heartbeat that stops tells the commands' CLI that no writer runs
/// (SYNC.md 7.4), which the lock decides, not the heartbeat.
pub async fn heartbeat(
    pool: &sqlx::PgPool,
    instance: &str,
    epoch: i64,
    cancel: &CancellationToken,
) -> Result<(), HeartbeatError> {
    loop {
        tokio::select! {
            () = cancel.cancelled() => return Ok(()),
            () = tokio::time::sleep(HEARTBEAT_EVERY) => {}
        }
        let beat = match pool.acquire().await {
            Ok(mut conn) => crate::store::writer::heartbeat(&mut conn, instance, epoch).await,
            Err(error) => Err(error.into()),
        };
        match beat {
            Ok(true) => {}
            Ok(false) => {
                return Err(HeartbeatError::Superseded {
                    instance: instance.to_owned(),
                    epoch,
                });
            }
            Err(error) => tracing::warn!(%error, instance, "heartbeat failed"),
        }
    }
}
