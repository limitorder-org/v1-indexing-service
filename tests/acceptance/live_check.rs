//! `/v1/live` (API.md 2.2) of a writer of two chains while one chain's provider does not answer, or answers slowly, and
//! while one chain's pipeline is stuck: the liveness of the writer's tasks, on the wall clock's minutes run in seconds
//! (tokio's clock, paused and moved on by the test, which the writer's timeouts and waits go by).

use olobook_indexer::api::state::Live;
use olobook_indexer::clock::Clock;
use olobook_indexer::config::Config;
use olobook_indexer::writer::{self, Exit};
use sqlx::{Connection, PgConnection};
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::support::anvil::{Anvil, Fixture};
use crate::support::pg::TestDb;
use crate::support::rpc_proxy::RpcProxy;
use crate::support::service::Progress;
use crate::writer_role::{acceptance_config, shared};

/// The chain whose provider or pipeline fails the test's way; anvil's own chain goes on beside it.
const FAILING: u64 = 31_338;
const HEALTHY: u64 = 31_337;

/// A deployment may replace a process whose liveness check fails for 300 s: each test looks for longer.
const WATCHED_SECS: u32 = 400;

/// The wall clock, which goes by tokio's once that one is paused.
struct TokioClock {
    start: Instant,
    unix: u64,
}

impl TokioClock {
    fn new() -> TokioClock {
        let unix = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        TokioClock {
            start: Instant::now(),
            unix: unix.as_secs(),
        }
    }
}

impl Clock for TokioClock {
    fn unix_now(&self) -> u64 {
        self.unix + self.start.elapsed().as_secs()
    }
}

/// Tokio's paused clock moved on by a second, then real time for what that started, until PostgreSQL has done what it
/// was asked: the clock stands still while the database works, so that a commit slow in real time, as on a loaded
/// machine, is not a minute of the writer's time. A statement that waits for a lock (the stuck test's commit) is no
/// work, nor is the test's own connection `except`. A blocking task keeps the clock from moving on by itself, as it does
/// once every task waits.
async fn second(db: &TestDb, except: Option<i32>) {
    tokio::time::advance(Duration::from_secs(1)).await;
    let start = std::time::Instant::now();
    loop {
        tokio::task::spawn_blocking(|| std::thread::sleep(Duration::from_millis(20)))
            .await
            .unwrap();
        if still(working(db, except)).await == 0 {
            return;
        }
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "the database is still working"
        );
    }
}

/// The statements this test's database runs, or whose transaction it holds open, for the writer: not the reading
/// connection's own, nor `except`'s, nor one that waits for a lock.
async fn working(db: &TestDb, except: Option<i32>) -> i64 {
    // this test's database only: the server's other databases are other tests'
    sqlx::query_scalar(
        "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND backend_type = 'client backend'
            AND pid <> pg_backend_pid() AND pid IS DISTINCT FROM $1
            AND state IN ('active', 'idle in transaction', 'idle in transaction (aborted)')
            AND wait_event_type IS DISTINCT FROM 'Lock'",
    )
    .bind(except)
    .fetch_one(&db.pool)
    .await
    .unwrap()
}

/// `work` done while tokio's paused clock stands still.
async fn still<F: Future>(work: F) -> F::Output {
    let (done, wait) = std::sync::mpsc::channel::<()>();
    let standing = tokio::task::spawn_blocking(move || wait.recv().ok());
    let output = work.await;
    drop(done);
    standing.await.unwrap();
    output
}

/// A running writer of both chains.
struct Running {
    share: writer::Shared,
    cancel: CancellationToken,
    role: JoinHandle<Result<Exit, olobook_indexer::store::StoreError>>,
}

impl Running {
    fn start(config: &Arc<Config>, db: &TestDb) -> Running {
        let share = writer::Shared {
            clock: Arc::new(TokioClock::new()),
            ..shared()
        };
        let cancel = CancellationToken::new();
        let role = tokio::spawn({
            let (config, pool, share, cancel) = (
                Arc::clone(config),
                db.pool.clone(),
                share.clone(),
                cancel.clone(),
            );
            let options = (*db.pool.connect_options()).clone();
            async move {
                let endpoint = "http://127.0.0.1:8080";
                writer::run(config, pool, options, (endpoint, share), cancel).await
            }
        });
        Running {
            share,
            cancel,
            role,
        }
    }

    /// What its `/v1/live` answers now.
    fn live(&self) -> Live {
        self.share.liveness.status(self.share.clock.unix_now())
    }

    /// Waits until it answers 200, as it does once its start has loaded every deployment.
    async fn loaded(&self) {
        let mut progress = Progress::new("the writer's /v1/live on its way to 200");
        while self.live() != Live::Ok(None) {
            progress.note(format!("{:?}", self.live()));
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn stop(self) {
        self.cancel.cancel();
        assert_eq!(self.role.await.unwrap().unwrap(), Exit::Shutdown);
    }
}

/// The committed cursor of the deployment on `chain`.
async fn cursor(db: &TestDb, chain: u64) -> Option<i64> {
    sqlx::query_scalar(
        "SELECT c.block_number FROM chain_cursor c JOIN deployments d ON d.dep = c.dep WHERE d.chain_id = $1",
    )
    .bind(i64::try_from(chain).unwrap())
    .fetch_optional(&db.pool)
    .await
    .unwrap()
}

/// Waits until the cursor on `chain` is at `block`.
async fn until_cursor(db: &TestDb, chain: u64, block: u64) {
    let target = Some(i64::try_from(block).unwrap());
    let mut progress = Progress::new(format!("chain {chain}'s cursor on its way to {block}"));
    loop {
        let at = cursor(db, chain).await;
        if at == target {
            return;
        }
        progress.note(at);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The two chains, the failing one's provider behind a proxy, and a writer's config of both.
struct Chains {
    healthy: Anvil,
    failing: Anvil,
    proxy: RpcProxy,
    config: Arc<Config>,
    db: TestDb,
}

impl Chains {
    /// Both deployments first-started and brought to their chains' heads by a writer that has stopped; none when anvil
    /// or PostgreSQL is missing.
    async fn at_their_heads() -> Option<Chains> {
        let fixture = Fixture::load();
        let healthy = Anvil::start(&fixture).await?;
        let failing = Anvil::start_on(&fixture, Some(FAILING)).await?;
        let db = TestDb::new().await?;
        let proxy = RpcProxy::start(&failing.url).await;
        let mut config = acceptance_config(&fixture, &healthy.url);
        let mut other = config.chains[0].clone();
        other.chain_id = FAILING;
        other.name = "failing".to_owned();
        other.rpc_http = vec![proxy.url.clone()];
        config.chains.push(other);
        let chains = Chains {
            healthy,
            failing,
            proxy,
            config: Arc::new(config),
            db,
        };
        let writer = Running::start(&chains.config, &chains.db);
        chains.until_heads().await;
        writer.stop().await;
        Some(chains)
    }

    async fn until_heads(&self) {
        until_cursor(&self.db, HEALTHY, self.healthy.head().await).await;
        until_cursor(&self.db, FAILING, self.failing.head().await).await;
    }

    /// Moves tokio's paused clock on for `WATCHED_SECS`, `writer`'s `/v1/live` answering 200 at each second, and the
    /// healthy chain followed meanwhile.
    async fn watch(&self, writer: &Running) {
        let before = still(cursor(&self.db, HEALTHY)).await.unwrap();
        still(self.healthy.mine(1)).await;
        for at in 1..=WATCHED_SECS {
            second(&self.db, None).await;
            assert_eq!(writer.live(), Live::Ok(None), "{at} s after the pause");
        }
        let after = still(cursor(&self.db, HEALTHY)).await.unwrap();
        assert_eq!(after, before + 1, "the healthy chain's block was committed");
    }
}

/// Spec: API 2.2 (`/v1/live`: a pipeline's task that waits for a provider reports as each of its requests ends, so a
/// provider that takes requests and never answers fails no check, for longer than the 300 s a container's check
/// allows), SYNC 1 (no provider affects the process's liveness, and another deployment goes on), 2.5 (the requests'
/// timeout and retries)
#[tokio::test]
async fn a_provider_that_never_answers_leaves_the_process_alive() {
    let Some(chains) = Chains::at_their_heads().await else {
        return;
    };
    let block = cursor(&chains.db, FAILING).await;
    chains.failing.mine(1).await;
    chains.proxy.hold_all(true);
    let writer = Running::start(&chains.config, &chains.db);
    writer.loaded().await;
    tokio::time::pause();
    chains.watch(&writer).await;
    assert_eq!(
        still(cursor(&chains.db, FAILING)).await,
        block,
        "its provider answered nothing"
    );
    // a stop waits for the reads a round starts with
    chains.proxy.hold_all(false);
    tokio::time::resume();
    writer.stop().await;
}

/// Spec: API 2.2 (`/v1/live`: a pipeline's task reports as each of its requests ends: a round of reads answered 20 s
/// late each, far longer than the 60 s within which a task reports, fails no check), SYNC 1
#[tokio::test]
async fn a_round_longer_than_a_minute_leaves_the_process_alive() {
    let Some(chains) = Chains::at_their_heads().await else {
        return;
    };
    chains.failing.mine(1).await;
    let head = chains.failing.head().await;
    chains.proxy.delay_all(Duration::from_secs(20));
    let writer = Running::start(&chains.config, &chains.db);
    writer.loaded().await;
    tokio::time::pause();
    chains.watch(&writer).await;
    let block = still(cursor(&chains.db, FAILING)).await;
    assert_eq!(block, Some(i64::try_from(head).unwrap()), "it caught up");
    chains.proxy.delay_all(Duration::ZERO);
    tokio::time::resume();
    writer.stop().await;
}

/// Spec: API 2.2 (`/v1/live`: a pipeline's task that has not reported in the last 60 s, here one whose commit waits for
/// ever on a lock, fails the check, though its provider answers its chain's other reads meanwhile)
#[tokio::test]
async fn a_stuck_pipeline_fails_the_liveness() {
    let Some(chains) = Chains::at_their_heads().await else {
        return;
    };
    let writer = Running::start(&chains.config, &chains.db);
    writer.loaded().await;
    let mut conn = PgConnection::connect_with(&chains.db.pool.connect_options())
        .await
        .unwrap();
    let locker: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    let mut locked = conn.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM chain_cursor c JOIN deployments d ON d.dep = c.dep WHERE d.chain_id = $1 FOR UPDATE OF c")
        .bind(i64::try_from(FAILING).unwrap())
        .execute(&mut *locked)
        .await
        .unwrap();
    chains.failing.mine(1).await;
    let mut progress = Progress::new("the commit on its way to the lock");
    loop {
        // this test's database only: the server's other databases are other tests'
        let waiting: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'",
        )
        .fetch_one(&chains.db.pool)
        .await
        .unwrap();
        if waiting > 0 {
            break;
        }
        progress.note(waiting);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::pause();
    let mut silent_for = 0;
    while writer.live() == Live::Ok(None) {
        second(&chains.db, Some(locker)).await;
        silent_for += 1;
        assert!(silent_for <= 70, "it still answers 200");
    }
    assert_eq!(
        writer.live(),
        Live::Failing(format!("deployment {FAILING} stopped reporting"))
    );
    assert!(silent_for >= 55, "after {silent_for} s");
    tokio::time::resume();
    locked.rollback().await.unwrap();
    writer.stop().await;
}
