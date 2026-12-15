//! `retire-chain` (SYNC.md 7.4) on scenario A's database: its deployment is one the executor's config does not name, a
//! chain taken out of the config. The command run as the writer's executor runs it, fenced by its epoch.

use olobook_indexer::commands::executor::{Executor, Run};
use olobook_indexer::commands::{Done, Stop, drop_month, retire};
use olobook_indexer::config::Config;
use olobook_indexer::pipeline::control::Controls;
use olobook_indexer::store::commands::CommandRow;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use crate::api::acceptance_chain;
use crate::round_trip::scenario_a;
use crate::support::pg::TestDb;

const INSTANCE: &str = "retires";
const EPOCH: i64 = 7;

/// The executor's config: no chain, or the acceptance chain too when `named`.
fn config(named: bool) -> Config {
    let mut config = olobook_indexer::config::parse(
        "[service]\ninstance = \"retires\"\n[database]\nurl = \"postgres://localhost/unused\"\n",
        &BTreeMap::<String, String>::new(),
    )
    .unwrap();
    if named {
        config.chains.push(acceptance_chain());
    }
    config
}

/// The writer's row at `EPOCH` and its executor, with no deployment started.
async fn executor(db: &TestDb, named: bool) -> Executor {
    writer_at(db, named, EPOCH).await
}

/// The writer at `epoch`, its row set to it (a new writer raises it, SYNC.md 7.2 step 2), and its executor.
async fn writer_at(db: &TestDb, named: bool, epoch: i64) -> Executor {
    sqlx::query(
        "INSERT INTO instance_writer (instance, endpoint, since, epoch, heartbeat_at) VALUES ($1, 'x', now(), $2, now())
         ON CONFLICT (instance) DO UPDATE SET epoch = EXCLUDED.epoch",
    )
    .bind(INSTANCE)
    .bind(epoch)
    .execute(&db.pool)
    .await
    .unwrap();
    Executor {
        pool: db.pool.clone(),
        config: Arc::new(config(named)),
        instance: INSTANCE.to_owned(),
        epoch,
        controls: Arc::new(Controls::default()),
        liveness: Arc::default(),
        clock: Arc::new(olobook_indexer::clock::SystemClock),
        months: Arc::default(),
        idle: Arc::default(),
    }
}

/// A command's row, running under the executor's epoch.
async fn claimed(
    db: &TestDb,
    key: &str,
    (command, target, params): (&str, Option<(i64, Vec<u8>)>, Value),
) -> CommandRow {
    let (chain_id, book) = target.unzip();
    let id: i64 = sqlx::query_scalar(
        "INSERT INTO commands (instance, idempotency_key, command, chain_id, book, params, status, requested_by, epoch,
                               attempts)
         VALUES ($1, $2, $3, $4, $5, $6, 1, 'test', $7, 1) RETURNING id",
    )
    .bind(INSTANCE)
    .bind(key)
    .bind(command)
    .bind(chain_id)
    .bind(book.clone())
    .bind(&params)
    .bind(EPOCH)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    CommandRow {
        id,
        instance: INSTANCE.to_owned(),
        idempotency_key: key.to_owned(),
        command: command.to_owned(),
        chain_id,
        book,
        params,
        status: 1,
        progress: None,
        result: None,
        requested_by: "test".to_owned(),
        epoch: Some(EPOCH),
        attempts: 1,
        released: false,
    }
}

/// Scenario A's deployment: its `dep`, chain id and book.
async fn deployment(db: &TestDb) -> (i16, i64, Vec<u8>) {
    scenario_a(db).await;
    sqlx::query_as("SELECT dep, chain_id, book FROM deployments")
        .fetch_one(&db.pool)
        .await
        .unwrap()
}

/// Its cursor last written `ago` before now, by the database's clock.
async fn written(db: &TestDb, dep: i16, ago: &str) {
    sqlx::query("UPDATE chain_cursor SET updated_at = now() - $2::interval WHERE dep = $1")
        .bind(dep)
        .bind(ago)
        .execute(&db.pool)
        .await
        .unwrap();
}

/// The rows of `dep` in every table with a `dep` column (SCHEMA.md 2 to 4, the partitions included).
async fn rows_of(db: &TestDb, dep: i16) -> i64 {
    let tables: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT table_name::text FROM information_schema.columns
          WHERE column_name = 'dep' AND table_schema = current_schema()",
    )
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert!(tables.len() > 30, "{tables:?}");
    let mut total = 0;
    for table in tables {
        let n: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT count(*) FROM {table} WHERE dep = $1"
        )))
        .bind(dep)
        .fetch_one(&db.pool)
        .await
        .unwrap();
        total += n;
    }
    total
}

fn refused(outcome: Result<Done, Stop>) -> &'static str {
    match outcome {
        Err(Stop::Failure(failure)) => failure.code,
        other => panic!("{other:?}"),
    }
}

/// Spec: SYNC 7.4 (`retire-chain`: a deployment the config does not name, its cursor not written for an hour, loses
/// every row, its cursor and its `deployments` row, and the command ends succeeded with `{ "chainId", "book", "dep" }`;
/// `drop-history-month` then refuses no deployment, `foreign_deployments`, and drops the oldest month), SCHEMA 2.5
/// (migration 0005: `retire-chain` is a command)
#[tokio::test]
async fn a_retired_deployment_leaves_no_row_and_the_drop_runs() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let (dep, chain_id, book) = deployment(&db).await;
    assert!(rows_of(&db, dep).await > 0, "scenario A has rows");
    written(&db, dep, "2 hours").await;
    let executor = executor(&db, false).await;
    let row = claimed(
        &db,
        "r1",
        ("retire-chain", Some((chain_id, book.clone())), json!({})),
    )
    .await;
    let id = row.id;
    let run = Run {
        executor: &executor,
        row,
        progress: None,
    };
    assert!(matches!(retire::run(&run).await, Ok(Done::Ended)));
    assert_eq!(rows_of(&db, dep).await, 0, "every row of it is deleted");
    let (deployments, cursors): (i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM deployments), (SELECT count(*) FROM chain_cursor)",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!((deployments, cursors), (0, 0));
    let (status, result): (i16, Value) =
        sqlx::query_as("SELECT status, result FROM commands WHERE id = $1")
            .bind(id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    let hex: String = book.iter().map(|b| format!("{b:02x}")).collect();
    assert_eq!(status, 2, "succeeded");
    assert_eq!(
        result,
        json!({ "chainId": chain_id, "book": format!("0x{hex}"), "dep": dep })
    );

    // scenario A's rows are of January 2027, its only month
    let drop = claimed(
        &db,
        "d1",
        ("drop-history-month", None, json!({ "month": "2027-01" })),
    )
    .await;
    let drop = Run {
        executor: &executor,
        row: drop,
        progress: None,
    };
    assert!(
        matches!(drop_month::run(&drop).await, Ok(Done::Succeeded(_))),
        "the drop refuses no deployment"
    );
}

/// Spec: SYNC 7.4 (`retire-chain` refused, nothing changed: `named_deployment` when the writer's config names the
/// deployment, `unknown_deployment` when no `deployments` row is it, `in_use` when its cursor was written within the last
/// hour)
#[tokio::test]
async fn retire_chain_refuses_a_named_an_unknown_and_a_recent_deployment() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let (dep, chain_id, book) = deployment(&db).await;
    let before = rows_of(&db, dep).await;
    let epoch: i64 = sqlx::query_scalar("SELECT epoch FROM chain_cursor WHERE dep = $1")
        .bind(dep)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    let target = Some((chain_id, book.clone()));

    written(&db, dep, "2 hours").await;
    let named = executor(&db, true).await;
    let row = claimed(&db, "n", ("retire-chain", target.clone(), json!({}))).await;
    let run = Run {
        executor: &named,
        row,
        progress: None,
    };
    assert_eq!(refused(retire::run(&run).await), "named_deployment");

    let unnamed = executor(&db, false).await;
    let other = Some((chain_id, vec![0x22; 20]));
    let row = claimed(&db, "u", ("retire-chain", other, json!({}))).await;
    let run = Run {
        executor: &unnamed,
        row,
        progress: None,
    };
    assert_eq!(refused(retire::run(&run).await), "unknown_deployment");

    written(&db, dep, "59 minutes").await;
    let row = claimed(&db, "i", ("retire-chain", target, json!({}))).await;
    let run = Run {
        executor: &unnamed,
        row,
        progress: None,
    };
    assert_eq!(refused(retire::run(&run).await), "in_use");

    assert_eq!(rows_of(&db, dep).await, before, "nothing is deleted");
    let after: i64 = sqlx::query_scalar("SELECT epoch FROM chain_cursor WHERE dep = $1")
        .bind(dep)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(after, epoch, "nor its epoch raised");
}

/// The backends of this database waiting on a lock in a deletion from `markets`: a run held between two of its chunks.
async fn waiting_on_markets(db: &TestDb) -> Vec<i32> {
    sqlx::query_scalar(
        "SELECT pid FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'
            AND query LIKE 'DELETE FROM markets %'",
    )
    .fetch_all(&db.pool)
    .await
    .unwrap()
}

/// Runs `row` on `writer` until its deletion waits on `dep`'s rows of `markets`, which a lock holds, after the history
/// and the tables before it; then stops it there as a writer that stops does: the run dropped, its backend ended.
async fn stopped_at_markets(db: &TestDb, dep: i16, writer: &Executor, row: CommandRow) {
    let mut blocker = db.pool.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM markets WHERE dep = $1 FOR UPDATE")
        .bind(dep)
        .execute(&mut *blocker)
        .await
        .unwrap();
    let run = Run {
        executor: writer,
        row,
        progress: None,
    };
    let mut first = Box::pin(retire::run(&run));
    let mut held = Vec::new();
    for _ in 0..600 {
        tokio::select! {
            outcome = &mut first => panic!("the first run ended: {outcome:?}"),
            () = tokio::time::sleep(Duration::from_millis(50)) => {}
        }
        held = waiting_on_markets(db).await;
        if !held.is_empty() {
            break;
        }
    }
    assert!(!held.is_empty(), "the first run reaches markets");
    drop(first);
    for pid in held {
        sqlx::query("SELECT pg_terminate_backend($1)")
            .bind(pid)
            .execute(&db.pool)
            .await
            .unwrap();
    }
    blocker.rollback().await.unwrap();
}

/// Spec: SYNC 7.4 (`retire-chain`: a run after a stop starts again from step 1; the check does not take the stopped
/// run's raised epoch for `in_use`, since a raise writes no `updated_at`; a new take raises the epoch again, and the
/// deletion and the removal finish, what was deleted staying deleted; Lifecycle step 7: the writer that takes over
/// claims the running command and continues it)
#[tokio::test]
async fn a_run_stopped_in_its_deletion_is_finished_by_the_next_writer() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let (dep, chain_id, book) = deployment(&db).await;
    let before = rows_of(&db, dep).await;
    let cursor_epoch = || async {
        sqlx::query_scalar::<_, i64>("SELECT epoch FROM chain_cursor WHERE dep = $1")
            .bind(dep)
            .fetch_one(&db.pool)
            .await
            .unwrap()
    };
    let epoch_before = cursor_epoch().await;
    written(&db, dep, "2 hours").await;
    let row = claimed(
        &db,
        "r",
        ("retire-chain", Some((chain_id, book)), json!({})),
    )
    .await;
    let id = row.id;
    stopped_at_markets(&db, dep, &executor(&db, false).await, row.clone()).await;

    let left = rows_of(&db, dep).await;
    assert!(
        0 < left && left < before,
        "a part is deleted: {left} of {before}"
    );
    assert_eq!(
        cursor_epoch().await,
        epoch_before + 1,
        "the first run took the deployment"
    );
    let progress: Value = sqlx::query_scalar("SELECT progress FROM commands WHERE id = $1")
        .bind(id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(progress["step"], json!("deleting"));

    // the next writer claims the running command (SYNC.md 7.4 step 7) and continues it from its progress
    let next_writer = writer_at(&db, false, EPOCH + 1).await;
    sqlx::query("UPDATE commands SET epoch = $2, attempts = 2 WHERE id = $1")
        .bind(id)
        .bind(EPOCH + 1)
        .execute(&db.pool)
        .await
        .unwrap();
    let run = Run {
        executor: &next_writer,
        row: CommandRow {
            epoch: Some(EPOCH + 1),
            attempts: 2,
            ..row
        },
        progress: Some(progress),
    };
    assert!(matches!(retire::run(&run).await, Ok(Done::Ended)));
    assert_eq!(rows_of(&db, dep).await, 0, "every row of it is deleted");
    let (deployments, status): (i64, i16) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM deployments), (SELECT status FROM commands WHERE id = $1)",
    )
    .bind(id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        (deployments, status),
        (0, 2),
        "its row is gone, and the command succeeded"
    );
}
