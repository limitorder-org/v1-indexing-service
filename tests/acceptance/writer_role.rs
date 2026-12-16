//! The writer role on the acceptance chain (SYNC.md 1, 7.2, 7.6): with the lock it first-starts the deployment and runs
//! its rounds to the head; a shutdown stops the pipeline between rounds and releases the lock; a lock whose connection
//! drops deposes it.

use olobook_indexer::api::state::{Liveness, Registry, Role};
use olobook_indexer::clock::SystemClock;
use olobook_indexer::config::{self, Config};
use olobook_indexer::leader::Lock;
use olobook_indexer::writer::{self, Exit};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

use crate::support::anvil::{Anvil, Fixture};
use crate::support::pg::TestDb;
use crate::support::service::wait_for_cursor;

/// The service's config for the acceptance chain (ACCEPTANCE.md 1: every source, `rpc_threshold = 1`).
pub(crate) fn acceptance_config(fixture: &Fixture, url: &str) -> Config {
    let d = &fixture.deployment;
    let source = |name: &str, key: &str| {
        format!(
            "  [chains.{name}]\n  address = \"{}\"\n  start_block = {}\n",
            d[key].as_str().unwrap(),
            d["startBlocks"][key].as_u64().unwrap()
        )
    };
    let text = format!(
        "[service]\ninstance = \"acceptance\"\n[database]\nurl = \"postgres://localhost/unused\"\n[[chains]]\nchain_id = {}\n\
         name = \"anvil\"\nrpc_http = [\"{url}\"]\n{}{}{}{}  [chains.fetch]\n  poll_ms = 100\n",
        d["chainId"].as_u64().unwrap(),
        source("book", "book"),
        source("router", "router"),
        source("broker_factory", "brokerFactory"),
        source("flip_strategy_factory", "flipFactory"),
    );
    config::parse(&text, &BTreeMap::<String, String>::new()).unwrap()
}

/// A writer's share with an API nobody reads here.
pub(crate) fn shared() -> writer::Shared {
    writer::Shared {
        registry: Arc::new(Registry::default()),
        liveness: Arc::new(Liveness::default()),
        clock: Arc::new(SystemClock),
        role: Arc::new(std::sync::RwLock::new(Role::Follower)),
        controls: Arc::default(),
        streams: Arc::default(),
    }
}

/// Spec: SYNC 7.2 (with the lock: the writer row, then each deployment started and run), 7.1, 7.6 (a shutdown stops
/// the pipelines, closes its streams and releases the lock); SCHEMA 2.4
#[tokio::test]
async fn the_writer_runs_to_the_head_and_shuts_down_releasing_its_lock() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let Some(db) = TestDb::new().await else {
        return;
    };
    for label in fixture.params["scenarioA"]
        .as_array()
        .unwrap()
        .iter()
        .take(5)
    {
        anvil.send(fixture.step(label.as_str().unwrap())).await;
    }
    let head = anvil.head().await;
    let config = Arc::new(acceptance_config(&fixture, &anvil.url));
    let options = (*db.pool.connect_options()).clone();
    let cancel = CancellationToken::new();
    let share = shared();
    let role = tokio::spawn({
        let (config, pool, options, cancel, share) = (
            Arc::clone(&config),
            db.pool.clone(),
            options.clone(),
            cancel.clone(),
            share.clone(),
        );
        async move {
            writer::run(
                config,
                pool,
                options,
                ("http://127.0.0.1:8080", share),
                cancel,
            )
            .await
        }
    });
    wait_for_cursor(&db, head).await;
    let (epoch, endpoint): (i64, String) =
        sqlx::query_as("SELECT epoch, endpoint FROM instance_writer WHERE instance = 'acceptance'")
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!((epoch, endpoint.as_str()), (1, "http://127.0.0.1:8080"));
    cancel.cancel();
    assert_eq!(role.await.unwrap().unwrap(), Exit::Shutdown);
    assert!(
        share.streams.refusing(),
        "its streams were closed, new ones refused, before the lock went"
    );
    let mut granted = None;
    for _ in 0..RELEASE_POLLS {
        granted = Lock::try_acquire(&options, "acceptance").await.unwrap();
        if granted.is_some() {
            break;
        }
        tokio::time::sleep(RELEASE_POLL).await;
    }
    assert!(granted.is_some(), "the lock was released");
}

/// Spec: SYNC 7.2 (when the lock's connection drops, the process stops its pipelines: no longer the writer)
#[tokio::test]
async fn a_dropped_lock_connection_deposes_the_writer() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let Some(db) = TestDb::new().await else {
        return;
    };
    let head = anvil.head().await;
    let config = Arc::new(acceptance_config(&fixture, &anvil.url));
    let options = (*db.pool.connect_options()).clone();
    let role = tokio::spawn({
        let (pool, cancel) = (db.pool.clone(), CancellationToken::new());
        async move {
            writer::run(
                config,
                pool,
                options,
                ("http://127.0.0.1:8080", shared()),
                cancel,
            )
            .await
        }
    });
    wait_for_cursor(&db, head).await;
    let killed: Vec<Value> = sqlx::query_scalar(
        // this test's database only: the server's other databases are other tests'
        "SELECT to_jsonb(pg_terminate_backend(pid)) FROM pg_locks
          WHERE locktype = 'advisory' AND granted
            AND database = (SELECT oid FROM pg_database WHERE datname = current_database())",
    )
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        killed,
        vec![Value::Bool(true)],
        "one advisory lock, terminated"
    );
    let exit = tokio::time::timeout(Duration::from_secs(10), role)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(exit, Exit::Deposed);
}

/// How often a test reads whether the stopped writer's lock is free: the writer releases it by closing its connection
/// (SYNC.md 7.6), and the server frees it when that connection's backend ends, which can be just after the role has
/// returned.
const RELEASE_POLL: Duration = Duration::from_millis(10);

/// How many times a test reads it before the lock counts as kept: 10 s of [`RELEASE_POLL`].
const RELEASE_POLLS: usize = 1_000;

/// Whether this test database's advisory lock is held: read on a pooled connection, so at once.
async fn lock_held(db: &TestDb) -> bool {
    let held: i64 = sqlx::query_scalar(
        // this test's database only: the server's other databases are other tests'
        "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND granted
           AND database = (SELECT oid FROM pg_database WHERE datname = current_database())",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    held == 1
}

/// Whether this test database's advisory lock is free within [`RELEASE_POLLS`] reads.
async fn lock_released(db: &TestDb) -> bool {
    for _ in 0..RELEASE_POLLS {
        if !lock_held(db).await {
            return true;
        }
        tokio::time::sleep(RELEASE_POLL).await;
    }
    false
}

/// A writer on the acceptance chain at its head, with an open stream counted in its share; `before_stop` runs on the
/// database before it is stopped. Once stopped: the close round comes while that stream is open, with the lock still
/// held; the stream then ends and the role's end is returned.
async fn stopped_with_a_stream_open(
    before_stop: &[&'static str],
) -> Option<Result<Exit, olobook_indexer::store::StoreError>> {
    let fixture = Fixture::load();
    let anvil = Anvil::start(&fixture).await?;
    let db = TestDb::new().await?;
    let config = Arc::new(acceptance_config(&fixture, &anvil.url));
    let options = (*db.pool.connect_options()).clone();
    let (cancel, share) = (CancellationToken::new(), shared());
    let role = tokio::spawn({
        let (pool, cancel, share) = (db.pool.clone(), cancel.clone(), share.clone());
        async move {
            writer::run(
                config,
                pool,
                options,
                ("http://127.0.0.1:8080", share),
                cancel,
            )
            .await
        }
    });
    wait_for_cursor(&db, anvil.head().await).await;
    let stream = share.streams.enter(10).unwrap();
    let mut closes = share.streams.closes();
    for statement in before_stop {
        sqlx::query(*statement).execute(&db.pool).await.unwrap();
    }
    cancel.cancel();
    tokio::time::timeout(Duration::from_secs(30), closes.changed())
        .await
        .expect("the close round")
        .unwrap();
    assert!(
        lock_held(&db).await,
        "the streams are closed before the lock is released"
    );
    drop(stream);
    let ended = tokio::time::timeout(Duration::from_secs(30), role)
        .await
        .unwrap()
        .unwrap();
    assert!(lock_released(&db).await, "the lock was released");
    Some(ended)
}

/// Spec: SYNC 7.6 (a stopping writer closes every stream with 1012 and waits until the closes are sent, at most 1 s,
/// before it releases the lock)
#[tokio::test]
async fn a_stopping_writer_closes_its_streams_before_it_releases_its_lock() {
    let Some(ended) = stopped_with_a_stream_open(&[]).await else {
        return;
    };
    assert_eq!(ended.unwrap(), Exit::Shutdown);
}

/// Spec: SYNC 7.6 (the order holds when releasing the commands fails: the streams are closed, then the lock released,
/// and the error returned after), 7.4 step 6
#[tokio::test]
async fn a_failed_release_of_the_commands_still_closes_the_streams_first() {
    let Some(ended) =
        stopped_with_a_stream_open(&["ALTER TABLE commands RENAME TO commands_kept"]).await
    else {
        return;
    };
    assert!(
        ended.is_err(),
        "the release's error, returned after the lock: {ended:?}"
    );
}
