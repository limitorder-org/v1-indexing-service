//! `/v1/info`'s `progress` and `command` (API.md 2.1) read from the deployment's cursor and the running command's
//! row (SYNC.md 7.4; SCHEMA.md 2.2, 2.5), so that the writer and its followers report the same.

use serde_json::{Value, json};

use crate::api::{acceptance_chain, get, server, tls};
use crate::support::pg::TestDb;

/// The test servers' `service.instance` (`crate::api::serving`).
const INSTANCE: &str = "acceptance";

/// Runs each statement on `db`, `bind` bound to those that take it.
async fn run(db: &TestDb, statements: &[&'static str], bind: Value) {
    for statement in statements {
        let query = sqlx::query(*statement);
        let query = if statement.contains("$1") {
            query.bind(bind.clone())
        } else {
            query
        };
        query.execute(&db.pool).await.unwrap();
    }
}

/// The deployment's `progress` and `command` as `/v1/info` at `base` reports them.
async fn shown(base: &str) -> (Value, Value) {
    let chain = get(&format!("{base}/v1/info")).await.1["chains"][0].clone();
    (chain["progress"].clone(), chain["command"].clone())
}

/// Inserts a running command of the instance, the deployment's when `of_deployment`; its `command` as `/v1/info`
/// reports it.
async fn running(
    db: &TestDb,
    (key, command, params): (&str, &str, Value),
    of_deployment: bool,
) -> Value {
    let book = acceptance_chain().book.address.0;
    let (id, started): (i64, i64) = sqlx::query_as(
        "INSERT INTO commands (instance, idempotency_key, command, params, status, requested_by, chain_id, book,
                               started_at, epoch, attempts)
         VALUES ($1, $2, $3, $4, 1, 'test', $5, $6, now(), 1, 1)
         RETURNING id, extract(epoch FROM started_at)::bigint",
    )
    .bind(INSTANCE)
    .bind(key)
    .bind(command)
    .bind(params)
    .bind(of_deployment.then_some(31_337_i64))
    .bind(of_deployment.then_some(book.as_slice()))
    .fetch_one(&db.pool)
    .await
    .unwrap();
    json!({ "id": id, "command": command, "status": "running", "startedAt": started })
}

/// A resync's steps 1 to 5 as its progress and the cursor record them (SYNC.md 7.4), each as `/v1/info` reports it.
async fn resync_steps(db: &TestDb, base: &str, (head, resync): (u64, &Value)) {
    let progress = ["UPDATE commands SET progress = $1"];
    run(
        db,
        &progress,
        json!({ "generation": 1, "step": "checking" }),
    )
    .await;
    let reads = (Value::Null, resync.clone());
    assert_eq!(
        shown(base).await,
        reads,
        "step 1 changes nothing: it answers reads"
    );
    run(
        db,
        &progress,
        json!({ "generation": 1, "step": "stopping" }),
    )
    .await;
    let starting = (json!({ "phase": "starting" }), resync.clone());
    assert_eq!(shown(base).await, starting);
    let deleting = json!({ "generation": 1, "step": "deleting", "rowsLeft": 42 });
    run(db, &["UPDATE chain_cursor SET status = 3"], Value::Null).await;
    run(db, &progress, deleting).await;
    let deleting = json!({ "phase": "deleting", "rowsLeft": 42 });
    assert_eq!(shown(base).await, (deleting, resync.clone()));
    run(
        db,
        &progress,
        json!({ "generation": 1, "step": "starting" }),
    )
    .await;
    assert_eq!(shown(base).await, starting);
    let replay = ["UPDATE chain_cursor SET status = 0, live_since_block = NULL"];
    run(db, &replay, Value::Null).await;
    run(
        db,
        &progress,
        json!({ "generation": 1, "step": "replaying" }),
    )
    .await;
    let block: i64 = sqlx::query_scalar("SELECT block_number FROM chain_cursor")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    let replaying = json!({ "phase": "replaying", "syncedBlock": block, "targetBlock": head });
    assert_eq!(shown(base).await, (replaying, resync.clone()));
}

/// Spec: API 2.1 (`progress`: null while the deployment answers reads; `{ phase: starting }` while a resync stops it or
/// starts it again; `{ phase: deleting, rowsLeft }` while it deletes its rows; `{ phase: replaying, syncedBlock,
/// targetBlock }` while it replays toward the head; `command`: the deployment's running command `{ id, command, status,
/// startedAt }`, `drop-history-month` on each deployment, the instance's alone), SYNC 7.4 (Errors, progress and
/// results: the steps of `resync-chain`), SCHEMA 2.5
#[tokio::test]
async fn info_reports_the_progress_and_the_command_the_database_holds() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let (base, api, cancel) = server(&db, None).await;
    assert_eq!(shown(&base).await, (Value::Null, Value::Null), "idle");
    let params = json!({ "fromStart": true });
    let resync = running(&db, ("r", "resync-chain", params), true).await;
    let head = api
        .registry
        .get("31337")
        .unwrap()
        .publisher
        .view()
        .chain_head;
    resync_steps(&db, &base, (head, &resync)).await;
    let ended = [
        "UPDATE chain_cursor SET status = 1, live_since_block = block_number",
        "UPDATE commands SET status = 2, finished_at = now()",
    ];
    run(&db, &ended, Value::Null).await;
    let idle = (Value::Null, Value::Null);
    assert_eq!(shown(&base).await, idle, "the resync ended");

    let params = json!({ "month": "2024-01" });
    let dropping = running(&db, ("d", "drop-history-month", params), false).await;
    let every = (Value::Null, dropping);
    assert_eq!(shown(&base).await, every, "shown on every deployment");
    run(
        &db,
        &["UPDATE commands SET instance = 'another'"],
        Value::Null,
    )
    .await;
    assert_eq!(shown(&base).await, idle, "another instance's command");
    cancel.cancel();
}
