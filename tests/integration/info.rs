//! `/v1/info`'s `sources` (API.md 2.1), the state's, and its `progress` and `command`, read from the deployment's cursor
//! and the running command's row (SYNC.md 7.4; SCHEMA.md 2.2, 2.5), so that the writer and its followers report the
//! same.

use alloy_primitives::{Address, B256};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::api::{acceptance_chain, get, server, tls};
use crate::moves::waiting_on_a_lock;
use crate::one_view::publish_with;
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

/// Spec: API 2.1 (`sources`: the routers and factories the published state lists; null while the process holds no state
/// of the deployment)
#[tokio::test]
async fn info_names_the_sources_of_the_state_it_holds() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let (base, api, cancel) = server(&db, None).await;
    let sources = async || {
        let info = get(&format!("{base}/v1/info")).await.1;
        info["chains"][0]["sources"].clone()
    };
    let listed = acceptance_chain().sources();
    let shown = sources().await;
    assert_eq!(shown["routers"], json!(listed.routers));
    assert_eq!(shown["brokerFactories"], json!(listed.broker_factories));
    assert_eq!(
        shown["flipFactory"],
        json!(listed.flip_factories[0].address)
    );
    api.registry.remove("31337");
    assert_eq!(sources().await, Value::Null);
    cancel.cancel();
}

/// Spec: API 2.1 (`syncedBlock`, `finalizedBlock` and `sources` are the published state's, one state's: a block that sets
/// the sources, published while the answer reads the database, is in both or in neither), SYNC 7.9
#[tokio::test]
async fn infos_blocks_and_sources_are_of_one_state() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let (base, api, cancel) = server(&db, None).await;
    let publisher = Arc::clone(&api.registry.get("31337").unwrap().publisher);
    let next = publisher.view().block + 1;
    let mut lists = acceptance_chain().sources();
    lists.routers.insert(0, Address::repeat_byte(0x71));
    // the answer waits in its read of the running command while the block is published
    let mut locked = db.pool.begin().await.unwrap();
    let lock = sqlx::query("LOCK TABLE commands IN ACCESS EXCLUSIVE MODE");
    lock.execute(&mut *locked).await.unwrap();
    let url = format!("{base}/v1/info");
    let info = tokio::spawn(async move { get(&url).await.1 });
    waiting_on_a_lock(&db).await;
    let set = (BTreeMap::new(), Some(lists.clone()));
    publish_with(&publisher, (next, B256::repeat_byte(0x71)), None, set);
    locked.rollback().await.unwrap();
    let chain = info.await.unwrap()["chains"][0].clone();
    assert_eq!(chain["sources"]["routers"], json!(lists.routers));
    assert_eq!(chain["syncedBlock"], json!(next));
    cancel.cancel();
}

/// Spec: API 2.1 (`startBlock`), SCHEMA 2.1 (`book_start_block`, written once): the deployment's, whatever a later
/// configuration says
#[tokio::test]
async fn infos_start_block_is_the_deployments() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let (base, _api, cancel) = server(&db, None).await;
    let configured = acceptance_chain().book.start_block;
    let raise = ["UPDATE deployments SET book_start_block = book_start_block + 1"];
    run(&db, &raise, Value::Null).await;
    let info = get(&format!("{base}/v1/info")).await.1;
    assert_eq!(info["chains"][0]["startBlock"], json!(configured + 1));
    cancel.cancel();
}
