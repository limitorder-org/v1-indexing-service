//! A temporary PostgreSQL database per test (CONTRIBUTING.md R28): created from the admin connection
//! `OLOBOOK_TEST_PG_URL` (default `postgres://localhost/postgres`) as `olobook_test_<pid>_<n>`, migrated, and dropped
//! when the test ends; one of the same name left by an earlier process with this process's id is dropped first. Nothing
//! else on the server is touched. Without a server the test is skipped, unless `OLOBOOK_REQUIRE_POSTGRES=1` (as
//! `scripts/check.sh` sets it), which makes it fail.

use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};
use sqlx::{Connection, PgConnection};
use std::str::FromStr;
use std::sync::atomic::{AtomicU32, Ordering};

static NEXT: AtomicU32 = AtomicU32::new(0);

fn admin_url() -> String {
    std::env::var("OLOBOOK_TEST_PG_URL")
        .unwrap_or_else(|_| "postgres://localhost/postgres".to_owned())
}

/// A migrated temporary database, dropped on `Drop`. The drop blocks its thread until the database is gone, and
/// PostgreSQL's `DROP DATABASE` waits on every backend of the server, which a backend in a `COPY` does not answer until
/// its client sends the data: a `TestDb` is never dropped while a future on the same thread may be in a `COPY` (join
/// concurrent runs first), or the two wait on each other.
pub(crate) struct TestDb {
    pub(crate) pool: PgPool,
    pub(crate) name: String,
    admin: String,
}

impl TestDb {
    /// A new migrated database; none (the test skips) when no server answers and Postgres is not required.
    pub(crate) async fn new() -> Option<TestDb> {
        TestDb::migrated_through(None).await
    }

    /// A new database migrated through migration `through` only, as a release before the later migrations left it, or
    /// through every migration when none; none (the test skips) as for `new`.
    pub(crate) async fn migrated_through(through: Option<i64>) -> Option<TestDb> {
        let admin = admin_url();
        let mut conn = match PgConnection::connect(&admin).await {
            Ok(conn) => conn,
            Err(error) if std::env::var("OLOBOOK_REQUIRE_POSTGRES").as_deref() == Ok("1") => {
                panic!(
                    "PostgreSQL is required (OLOBOOK_REQUIRE_POSTGRES=1) and {admin} refused: {error}"
                )
            }
            Err(error) => {
                eprintln!(
                    "skipped: no PostgreSQL at {admin} ({error}); set OLOBOOK_REQUIRE_POSTGRES=1 to fail"
                );
                return None;
            }
        };
        let name = format!(
            "olobook_test_{}_{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        // a database of this name is a run's that ended before its drop (a run stopped, a full disk) under a process
        // that had this process's id: that process is gone, so its database is dropped
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP DATABASE IF EXISTS {name} WITH (FORCE)"
        )))
        .execute(&mut conn)
        .await
        .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
            .execute(&mut conn)
            .await
            .unwrap();
        let options = PgConnectOptions::from_str(&admin).unwrap().database(&name);
        let pool = PgPoolOptions::new()
            .max_connections(8)
            .connect_with(options)
            .await
            .unwrap();
        match through {
            None => olobook_indexer::store::migrate::run(&pool).await.unwrap(),
            Some(version) => {
                let migrations = olobook_indexer::store::migrate::migrator()
                    .iter()
                    .filter(|migration| migration.version <= version)
                    .cloned()
                    .collect();
                sqlx::migrate::Migrator::with_migrations(migrations)
                    .run(&pool)
                    .await
                    .unwrap();
            }
        }
        Some(TestDb { pool, name, admin })
    }
}

/// How long a drop waits for its `DROP DATABASE` (which forces a checkpoint, minutes on a loaded machine): past it, a
/// test that is not failing already fails.
const DROP_WITHIN: std::time::Duration = std::time::Duration::from_secs(300);

impl Drop for TestDb {
    fn drop(&mut self) {
        let (admin, name) = (self.admin.clone(), self.name.clone());
        let (done, dropped) = std::sync::mpsc::channel();
        // Drop cannot await: a thread with its own runtime drops the database.
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let result = runtime.block_on(async {
                let mut conn = PgConnection::connect(&admin).await?;
                sqlx::query(sqlx::AssertSqlSafe(format!(
                    "DROP DATABASE IF EXISTS {name} WITH (FORCE)"
                )))
                .execute(&mut conn)
                .await
            });
            drop(done.send(result));
        });
        match dropped.recv_timeout(DROP_WITHIN) {
            Ok(Ok(_)) => {}
            Ok(Err(error)) => eprintln!("could not drop {}: {error}", self.name),
            Err(_) if std::thread::panicking() => {
                eprintln!("{} not dropped within {DROP_WITHIN:?}", self.name);
            }
            Err(_) => panic!(
                "{} not dropped within {DROP_WITHIN:?}: DROP DATABASE waits on every backend of the server",
                self.name
            ),
        }
    }
}
