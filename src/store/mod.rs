//! Persistence (SCHEMA.md): the connection pool, migrations, the batch transaction (SCHEMA.md 6) and the rows it
//! writes. Every static query is checked at compile time against the schema `migrations/` builds (`sqlx::query!`,
//! CONTRIBUTING.md R32); the dynamic statements (binary `COPY`, partition DDL) are confined to the modules
//! CONTRIBUTING.md lists.

pub mod carries;
pub mod columns;
pub mod commands;
pub mod copy;
pub mod cursor;
pub mod deployments;
pub mod handovers;
pub mod load;
pub mod migrate;
pub mod partitions;
pub mod rollback;
pub mod rows;
pub mod undo;
pub mod write;
pub mod writer;

use sqlx::Postgres;
use sqlx::pool::PoolConnection;
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, PoisonError};

use crate::config::{DatabaseConfig, Environment};

/// Why a database step failed.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    /// The database answered with an error, or the connection failed.
    #[error("database: {0}")]
    Database(#[from] sqlx::Error),
    /// A migration could not run (SYNC.md 7.7).
    #[error("migration: {0}")]
    Migrate(String),
    /// A value does not fit its column, or a column's value is no value the state holds.
    #[error("column {0}: {1}")]
    Column(&'static str, String),
    /// A row or key the core encoded does not decode as its table's (STATE.md 6.2).
    #[error("row of {table:?}: {message}")]
    Row {
        /// The table.
        table: olobook_core::state::tables::Table,
        /// Why.
        message: String,
    },
    /// A command's fenced write matched no row: this process is no longer the writer (SYNC.md 7.4, Fencing).
    #[error("fenced: command {id} is no longer this writer's at epoch {epoch}")]
    CommandFenced {
        /// The command.
        id: i64,
        /// The epoch this writer held.
        epoch: i64,
    },
    /// The fencing compare-and-set matched no row: this process is no longer the writer (SYNC.md 6.2, 7.2).
    #[error("fenced: deployment {dep} is no longer this writer's at epoch {epoch}")]
    Fenced {
        /// The deployment.
        dep: i16,
        /// The epoch this writer held.
        epoch: i64,
    },
}

/// A deployment task's own connection for its commits (SYNC.md 6.2; SCHEMA.md 6; CONFIG.md 3.2): taken from the pool
/// once and held while the task runs, in either mode, so that no commit waits for a connection or pays the pool's test
/// of one before it is lent. A connection a commit left in doubt is not given back, and the next commit takes a new
/// one. It also knows whether the writer has committed this deployment yet (SCHEMA.md 6 step 6).
#[derive(Debug)]
pub struct Held {
    pool: PgPool,
    conn: Mutex<Option<PoolConnection<Postgres>>>,
    committed: AtomicBool,
}

impl Held {
    /// Nothing held yet: the first commit takes a connection of `pool`.
    pub fn new(pool: &PgPool) -> Held {
        Held {
            pool: pool.clone(),
            conn: Mutex::new(None),
            committed: AtomicBool::new(false),
        }
    }

    /// The pool, for a fresh connection (SYNC.md 6.2: a commit's unknown outcome is read on one).
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// The held connection, or a new one of the pool when none is held.
    pub async fn take(&self) -> Result<PoolConnection<Postgres>, StoreError> {
        let held = self
            .conn
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        match held {
            Some(conn) => Ok(conn),
            None => Ok(self.pool.acquire().await?),
        }
    }

    /// Holds `conn` again, after a statement or a transaction that ended cleanly.
    pub fn give_back(&self, conn: PoolConnection<Postgres>) {
        *self.conn.lock().unwrap_or_else(PoisonError::into_inner) = Some(conn);
    }

    /// No commit of this deployment by this task has succeeded yet.
    pub fn first_commit(&self) -> bool {
        !self.committed.load(Ordering::Relaxed)
    }

    /// A commit succeeded.
    pub fn committed(&self) {
        self.committed.store(true, Ordering::Relaxed);
    }
}

/// The connection options of `[database]`: the URL, and the password from `PGPASSWORD` when the URL carries none
/// (CONFIG.md 1; the config refuses both at once).
pub fn connect_options(
    config: &DatabaseConfig,
    env: &dyn Environment,
) -> Result<PgConnectOptions, StoreError> {
    let mut options = PgConnectOptions::from_str(&config.url)?;
    if !crate::config::url_has_password(&config.url)
        && let Some(password) = env.var("PGPASSWORD")
    {
        options = options.password(&password);
    }
    Ok(options)
}

/// A pool of `[database] pool` connections.
pub async fn pool(config: &DatabaseConfig, env: &dyn Environment) -> Result<PgPool, StoreError> {
    let options = connect_options(config, env)?;
    Ok(PgPoolOptions::new()
        .max_connections(config.pool)
        .connect_with(options)
        .await?)
}
