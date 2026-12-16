//! The writer's command executor (SYNC.md 7.4) on a database of its own: a poll whose read of the commands fails is
//! tried again at the next, the executor's liveness held meanwhile; a fenced write that matches no row, a claim that
//! fails and an end the executor writes that fails end it, the writer's exit code 3, and the writer that takes over
//! continues the command.

use olobook_indexer::api::state::Live;
use olobook_indexer::clock::{Clock, SystemClock};
use olobook_indexer::commands::executor::{Executor, RoleEnd, run};
use olobook_indexer::config::Config;
use olobook_indexer::store::StoreError;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;

use crate::support::pg::TestDb;

const EPOCH: i64 = 7;

fn config() -> Config {
    olobook_indexer::config::parse(
        "[service]\ninstance = \"exec\"\n[database]\nurl = \"postgres://localhost/unused\"\n",
        &BTreeMap::<String, String>::new(),
    )
    .unwrap()
}

/// The executor of the writer of instance `exec` at `epoch`, which names no deployment; its process loaded.
async fn executor(db: &TestDb, epoch: i64) -> Arc<Executor> {
    sqlx::query(
        "INSERT INTO instance_writer (instance, endpoint, since, epoch, heartbeat_at) VALUES ('exec', 'x', now(), $1, now())
         ON CONFLICT (instance) DO UPDATE SET epoch = $1",
    )
    .bind(epoch)
    .execute(&db.pool)
    .await
    .unwrap();
    let executor = Arc::new(Executor {
        pool: db.pool.clone(),
        config: Arc::new(config()),
        instance: "exec".to_owned(),
        epoch,
        controls: Arc::default(),
        liveness: Arc::default(),
        clock: Arc::new(SystemClock),
        months: Arc::default(),
        idle: Arc::default(),
    });
    executor.liveness.loaded();
    executor
}

/// Runs each statement on `db`.
async fn execute(db: &TestDb, statements: &[&'static str]) {
    for statement in statements {
        sqlx::query(*statement).execute(&db.pool).await.unwrap();
    }
}

/// A queued `unpause` of a deployment the config does not name: its run ends it failed with `unknown_deployment`.
async fn queued(db: &TestDb) -> i64 {
    sqlx::query_scalar(
        "INSERT INTO commands (instance, idempotency_key, command, params, status, requested_by, chain_id, book)
         VALUES ('exec', 'k', 'unpause', '{}', 0, 'test', 31337, decode(repeat('11', 20), 'hex')) RETURNING id",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap()
}

/// The command's status, its result's error and its attempts.
async fn command(db: &TestDb, id: i64) -> (i16, Option<String>, i32) {
    sqlx::query_as("SELECT status, result->>'error', attempts FROM commands WHERE id = $1")
        .bind(id)
        .fetch_one(&db.pool)
        .await
        .unwrap()
}

/// Waits until the command has ended, at most 30 s: its status, its result's error and its attempts.
async fn until_ended(db: &TestDb, id: i64) -> (i16, Option<String>, i32) {
    let start = Instant::now();
    loop {
        let row = command(db, id).await;
        if row.0 > 1 {
            return row;
        }
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "not ended: {row:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Runs `executor` until it ends by itself, at most 30 s.
async fn ended(executor: Arc<Executor>) -> Result<(), RoleEnd> {
    tokio::time::timeout(
        Duration::from_secs(30),
        run(executor, CancellationToken::new()),
    )
    .await
    .expect("the executor ends by itself")
}

/// Spec: SYNC 7.4 (Lifecycle step 2: the executor reads the commands every second; "A poll whose read of the commands
/// fails with a database error is tried again at the next poll; the executor reports to `/v1/live` only after a poll
/// whose reads went through"; Failures: a command that fails ends failed, with its error in `result`), API 2.2
/// (`/v1/live` fails once a task has not reported for 60 s)
#[tokio::test]
async fn a_poll_whose_read_fails_is_tried_again_at_the_next() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let executor = executor(&db, EPOCH).await;
    // the commands cannot be read for a while: each read fails with a database error, and a sequence counts them
    execute(
        &db,
        &[
            "CREATE SEQUENCE failed_reads",
            "CREATE FUNCTION read_fails() RETURNS boolean LANGUAGE plpgsql AS $$ BEGIN \
             PERFORM nextval('failed_reads'); RAISE EXCEPTION 'the commands cannot be read'; END $$",
            "ALTER TABLE commands RENAME TO commands_kept",
            "CREATE VIEW commands AS SELECT * FROM commands_kept WHERE (SELECT read_fails())",
        ],
    )
    .await;
    let started = SystemClock.unix_now();
    let cancel = CancellationToken::new();
    let running = tokio::spawn(run(Arc::clone(&executor), cancel.clone()));
    // a read every second: four within 6 s
    let start = Instant::now();
    loop {
        let reads: i64 = sqlx::query_scalar(
            "SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM failed_reads",
        )
        .fetch_one(&db.pool)
        .await
        .unwrap();
        if reads >= 4 {
            break;
        }
        assert!(start.elapsed() < Duration::from_secs(6), "{reads} reads");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(!running.is_finished(), "the executor polls on");
    // it reported as it started, and not since: 63 s on, it has not reported for more than 60
    assert_eq!(
        executor.liveness.status(started + 63),
        Live::Failing("command executor stopped reporting".to_owned())
    );
    // readable again: the next poll claims a queued command and runs it, and reports
    execute(
        &db,
        &[
            "DROP VIEW commands",
            "ALTER TABLE commands_kept RENAME TO commands",
        ],
    )
    .await;
    let id = queued(&db).await;
    assert_eq!(
        until_ended(&db, id).await,
        (3, Some("unknown_deployment".to_owned()), 1),
        "claimed, run and ended failed"
    );
    assert_eq!(
        executor.liveness.status(SystemClock.unix_now() + 30),
        Live::Ok(None)
    );
    assert!(!running.is_finished(), "the executor polls on");
    cancel.cancel();
    let stopped = tokio::time::timeout(Duration::from_secs(30), running)
        .await
        .expect("a clean stop in time");
    assert!(stopped.unwrap().is_ok(), "a clean stop");
}

/// Spec: SYNC 7.4 (Lifecycle step 3, Fencing: a fenced write of a command that matches no row ends the writer role,
/// exit code 3, 7.2; step 5: a command's end is such a write)
#[tokio::test]
async fn a_fenced_write_that_matches_no_row_ends_the_executor() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let executor = executor(&db, EPOCH).await;
    // the command's end matches no row, as when another writer has taken over
    execute(
        &db,
        &[
            "CREATE FUNCTION no_end() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$",
            "CREATE TRIGGER no_end BEFORE UPDATE ON commands FOR EACH ROW WHEN (NEW.status > 1) \
             EXECUTE FUNCTION no_end()",
        ],
    )
    .await;
    let id = queued(&db).await;
    let ended = ended(executor).await;
    let Err(RoleEnd::Fenced(StoreError::CommandFenced { id: fenced, epoch })) = ended else {
        panic!("not fenced: {ended:?}");
    };
    assert_eq!((fenced, epoch), (id, EPOCH));
}

/// Spec: SYNC 7.4 (Lifecycle step 2: "A claim whose `UPDATE` fails may have committed, its outcome unknown: the writer
/// exits with code 3, and the writer that takes over continues the command (step 7)"; step 7: a claim after a stop that
/// did not release the command counts an attempt)
#[tokio::test]
async fn a_claim_that_fails_ends_the_executor() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let first = executor(&db, EPOCH).await;
    execute(
        &db,
        &[
            "CREATE FUNCTION claim_fails() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             RAISE EXCEPTION 'the claim fails'; END $$",
            "CREATE TRIGGER claim_fails BEFORE UPDATE ON commands FOR EACH ROW WHEN (NEW.status = 1) \
             EXECUTE FUNCTION claim_fails()",
        ],
    )
    .await;
    let id = queued(&db).await;
    let ended = ended(first).await;
    assert!(
        matches!(ended, Err(RoleEnd::Unknown(StoreError::Database(_)))),
        "{ended:?}"
    );
    assert_eq!(
        command(&db, id).await,
        (0, None, 0),
        "this claim rolled back"
    );
    // had it committed, the command would run under the epoch that ended: the next writer claims it and runs it
    execute(
        &db,
        &[
            "DROP TRIGGER claim_fails ON commands",
            "UPDATE commands SET status = 1, epoch = 7, attempts = 1, started_at = now()",
        ],
    )
    .await;
    let next = executor(&db, EPOCH + 1).await;
    let cancel = CancellationToken::new();
    let running = tokio::spawn(run(next, cancel.clone()));
    assert_eq!(
        until_ended(&db, id).await,
        (3, Some("unknown_deployment".to_owned()), 2),
        "continued by the next writer, its attempt counted"
    );
    cancel.cancel();
    let stopped = tokio::time::timeout(Duration::from_secs(30), running)
        .await
        .expect("a clean stop in time");
    assert!(stopped.unwrap().is_ok(), "a clean stop");
}

/// Spec: SYNC 7.4 (Failures: "The end the executor writes in a transaction of its own (step 5, and `too_many_attempts`,
/// step 7) is no effect's: a database error on it leaves its outcome unknown, the writer exits with code 3")
#[tokio::test]
async fn an_end_the_executor_writes_that_fails_ends_the_executor() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let executor = executor(&db, EPOCH).await;
    execute(
        &db,
        &[
            "CREATE FUNCTION end_fails() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             RAISE EXCEPTION 'the end fails'; END $$",
            "CREATE TRIGGER end_fails BEFORE UPDATE ON commands FOR EACH ROW WHEN (NEW.status > 1) \
             EXECUTE FUNCTION end_fails()",
        ],
    )
    .await;
    let id = queued(&db).await;
    let ended = ended(executor).await;
    assert!(
        matches!(ended, Err(RoleEnd::Unknown(StoreError::Database(_)))),
        "{ended:?}"
    );
    assert_eq!(
        command(&db, id).await.0,
        1,
        "still running, for the next writer"
    );
}

/// Spec: SYNC 7.4 (Lifecycle step 7: a claim that would make `attempts` 4 ends the command failed,
/// `too_many_attempts`; Failures: that end, the executor's own, failing with a database error leaves its outcome
/// unknown, and the writer exits with code 3)
#[tokio::test]
async fn a_too_many_attempts_end_that_fails_ends_the_executor() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let executor = executor(&db, EPOCH).await;
    // three writers in a row died while it ran: the claim makes `attempts` 4
    let id: i64 = sqlx::query_scalar(
        "INSERT INTO commands (instance, idempotency_key, command, params, status, requested_by, chain_id, book, epoch,
                               attempts, started_at)
         VALUES ('exec', 'k', 'unpause', '{}', 1, 'test', 31337, decode(repeat('11', 20), 'hex'), 6, 3, now())
         RETURNING id",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    execute(
        &db,
        &[
            "CREATE FUNCTION end_fails() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             RAISE EXCEPTION 'the end fails'; END $$",
            "CREATE TRIGGER end_fails BEFORE UPDATE ON commands FOR EACH ROW WHEN (NEW.status > 1) \
             EXECUTE FUNCTION end_fails()",
        ],
    )
    .await;
    let ended = ended(executor).await;
    assert!(
        matches!(ended, Err(RoleEnd::Unknown(StoreError::Database(_)))),
        "{ended:?}"
    );
    let (status, _, attempts) = command(&db, id).await;
    assert_eq!((status, attempts), (1, 4), "claimed, its end not written");
}

/// Spec: SYNC 7.4 step 2 (from a planned handover's announcement on, the executor claims no command; it goes on
/// polling, and a command queued meanwhile waits for the next writer), 7.8 (the writer's step 1)
#[tokio::test]
async fn an_idle_executor_claims_nothing() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let executor = executor(&db, EPOCH).await;
    executor
        .idle
        .store(true, std::sync::atomic::Ordering::Release);
    let id = queued(&db).await;
    let cancel = CancellationToken::new();
    let running = tokio::spawn(run(Arc::clone(&executor), cancel.clone()));
    // polls at once and every second: none of them claims while idle
    tokio::time::sleep(Duration::from_millis(2_500)).await;
    assert_eq!(command(&db, id).await, (0, None, 0), "still queued");
    executor
        .idle
        .store(false, std::sync::atomic::Ordering::Release);
    assert_eq!(
        until_ended(&db, id).await,
        (3, Some("unknown_deployment".to_owned()), 1),
        "claimed once no longer idle"
    );
    cancel.cancel();
    running.await.unwrap().unwrap();
}
