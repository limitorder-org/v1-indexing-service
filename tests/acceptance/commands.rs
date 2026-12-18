//! The operators' commands (SYNC.md 7.4) against a writer process on the acceptance chain, its exports to a local
//! object store signed with a local key (ACCEPTANCE.md 1): `export-snapshot` and `unpause` queued by the CLI and run
//! by the writer's executor, the CLI's idempotency, `cancel`, and `no_writer` once the writer is gone.

use olobook_indexer::commands::cli::{self, Request, Timing};
use olobook_indexer::commands::names;
use olobook_indexer::config::{self, Config};
use olobook_indexer::process;
use olobook_indexer::snapshot::manifest::Manifest;
use olobook_indexer::store::StoreError;
use olobook_indexer::writer;
use p256::ecdsa::SigningKey;
use p256::pkcs8::{EncodePrivateKey, LineEnding};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

use crate::support::anvil::{Anvil, Fixture};
use crate::support::pg::TestDb;
use crate::support::service::{Progress, wait_for_cursor};

/// The acceptance config with `[snapshots.export]` on a local store and key under `dir`.
fn config_with_export(fixture: &Fixture, url: &str, dir: &std::path::Path) -> Config {
    let d = &fixture.deployment;
    let source = |name: &str, key: &str| {
        format!(
            "  [chains.{name}]\n  address = \"{}\"\n  start_block = {}\n",
            d[key].as_str().unwrap(),
            d["startBlocks"][key].as_u64().unwrap()
        )
    };
    let text = format!(
        "[service]\ninstance = \"acceptance\"\n[database]\nurl = \"postgres://localhost/unused\"\n\
         [snapshots.export]\nbucket = \"file://{store}\"\nkms_key = \"file://{key}\"\nstack = \"s1\"\npublish = true\n\
         [[chains]]\nchain_id = {}\nname = \"anvil\"\nrpc_http = [\"{url}\"]\n{}{}{}{}  [chains.fetch]\n  poll_ms = 100\n",
        d["chainId"].as_u64().unwrap(),
        source("book", "book"),
        source("router", "router"),
        source("broker_factory", "brokerFactory"),
        source("flip_strategy_factory", "flipFactory"),
        store = dir.join("store").display(),
        key = dir.join("key.pem").display(),
    );
    config::parse(&text, &BTreeMap::<String, String>::new()).unwrap()
}

/// Waits until the deployment is live, while its cursor advances (`STALL`).
async fn wait_until_live(db: &TestDb) {
    let mut progress = Progress::new("the deployment on its way to live");
    loop {
        let row: Option<(i16, i64)> =
            sqlx::query_as("SELECT status, block_number FROM chain_cursor")
                .fetch_optional(&db.pool)
                .await
                .unwrap();
        if row.is_some_and(|(status, _)| status == 1) {
            return;
        }
        progress.note(row.map(|(_, block)| block));
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn request(command: &'static str, key: &str, wait_secs: u64) -> Request {
    Request {
        command,
        chain: Some("31337".to_owned()),
        params: json!({}),
        wait_secs,
        key: Some(key.to_owned()),
        by: Some("acceptance".to_owned()),
    }
}

async fn row(db: &TestDb, key: &str) -> (i64, i16, Option<Value>, i32, Option<i64>) {
    sqlx::query_as(
        "SELECT id, status, result, attempts, epoch FROM commands WHERE idempotency_key = $1",
    )
    .bind(key)
    .fetch_one(&db.pool)
    .await
    .unwrap()
}

/// Spec: SYNC 7.4 (a CLI queues a command and waits for the result the writer writes back: `export-snapshot` names its
/// object, `unpause` of a deployment not paused is a `noop`; the same key follows its command, another command under
/// it is `idempotency_conflict`; `cancel` refuses a command that is not queued; with no writer running a queued
/// command is cancelled, `no_writer`; exit codes 0, 2, 4), STATE 8.2 (the export's manifest names the object), SYNC 9
/// (the exporter's metrics; series at 0 from the start: `olobook_reorgs_total`,
/// `olobook_reorg_depth`, `olobook_rpc_disagreements_total`, `olobook_live_handovers_total`, the failed
/// `olobook_commands_total`, `olobook_planned_handovers_total` of the first writer)
#[tokio::test]
async fn commands_queued_by_the_cli_run_in_the_writer() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let Some(db) = TestDb::new().await else {
        return;
    };
    drop(rustls::crypto::ring::default_provider().install_default());
    let dir = store_and_key().await;
    for label in &fixture.params["scenarioA"].as_array().unwrap()[0..7] {
        anvil.send(fixture.step(label.as_str().unwrap())).await;
    }
    let config = Arc::new(config_with_export(&fixture, &anvil.url, &dir));
    let metrics = {
        let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        free.local_addr().unwrap()
    };
    olobook_indexer::metrics::install(metrics).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let cancel = CancellationToken::new();
    let options = (*db.pool.connect_options()).clone();
    let writer = tokio::spawn(process::run(
        Arc::clone(&config),
        olobook_indexer::version::DEV.to_owned(),
        (db.pool.clone(), options),
        (base.clone(), listener),
        cancel.clone(),
    ));
    wait_for_cursor(&db, anvil.head().await).await;
    wait_until_live(&db).await;

    let timing = Timing::default();
    let code = cli::queue_and_wait(&config, &db.pool, &request(names::EXPORT, "k1", 60), timing)
        .await
        .unwrap();
    assert_eq!(code, cli::SUCCEEDED);
    let (id, status, result, attempts, epoch) = row(&db, "k1").await;
    assert_eq!((status, attempts), (2, 1));
    let writer_epoch: i64 = sqlx::query_scalar("SELECT epoch FROM instance_writer")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(epoch, Some(writer_epoch));
    let result = result.unwrap();
    let object = result["object"].as_str().unwrap();
    assert!(dir.join("store").join(object).exists(), "{result}");
    let book = format!("{:#x}", config.chains[0].book.address.0);
    let manifest = Manifest::parse(
        &std::fs::read(
            dir.join("store")
                .join(format!("31337/{book}/stacks/s1/latest.json")),
        )
        .unwrap(),
    )
    .unwrap();
    assert!(
        manifest.block >= result["block"].as_u64().unwrap(),
        "the manifest never moves back"
    );

    follow_conflict_and_refusals(&db, &config, id).await;
    check_metrics(metrics).await;
    check_verify(&config, &base).await;
    cancel.cancel();
    writer.await.unwrap().unwrap();
    // no writer: the heartbeat is older than 30 s by the database's clock
    sqlx::query("UPDATE instance_writer SET heartbeat_at = now() - interval '1 minute'")
        .execute(&db.pool)
        .await
        .unwrap();
    let quick = Timing {
        no_writer_after: Duration::from_millis(200),
        poll: Duration::from_millis(50),
    };
    let gone = cli::queue_and_wait(&config, &db.pool, &request(names::UNPAUSE, "k4", 10), quick)
        .await
        .unwrap();
    assert_eq!(gone, cli::CANCELLED, "no_writer");
    assert_eq!(row(&db, "k4").await.1, 4);
    drop(tokio::fs::remove_dir_all(&dir).await);
}

/// A local store and a local signing key under a fresh directory (ACCEPTANCE 1).
async fn store_and_key() -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("olobook-commands-{}", std::process::id()));
    drop(tokio::fs::remove_dir_all(&dir).await);
    tokio::fs::create_dir_all(dir.join("store")).await.unwrap();
    let key = SigningKey::from_slice(&[4_u8; 32]).unwrap();
    tokio::fs::write(
        dir.join("key.pem"),
        key.to_pkcs8_pem(LineEnding::LF).unwrap().as_bytes(),
    )
    .await
    .unwrap();
    dir
}

/// The same key follows its command, another command under it is refused, an `unpause` of a running deployment is a
/// `noop`, a finished command is not cancelled, an unknown deployment is refused (SYNC 7.4).
async fn follow_conflict_and_refusals(db: &TestDb, config: &Config, id: i64) {
    let timing = Timing::default();
    let again = cli::queue_and_wait(config, &db.pool, &request(names::EXPORT, "k1", 60), timing)
        .await
        .unwrap();
    assert_eq!(again, cli::SUCCEEDED, "the same key follows its command");
    assert_eq!(row(db, "k1").await.0, id);
    let conflict =
        cli::queue_and_wait(config, &db.pool, &request(names::UNPAUSE, "k1", 60), timing)
            .await
            .unwrap();
    assert_eq!(conflict, cli::REFUSED, "idempotency_conflict");
    let noop = cli::queue_and_wait(config, &db.pool, &request(names::UNPAUSE, "k2", 60), timing)
        .await
        .unwrap();
    assert_eq!(noop, cli::SUCCEEDED);
    assert_eq!(row(db, "k2").await.2, Some(json!({ "noop": true })));
    assert_eq!(
        cli::cancel(&db.pool, id).await.unwrap(),
        cli::REFUSED,
        "not_queued"
    );
    let mut unknown = request(names::UNPAUSE, "k3", 60);
    unknown.chain = Some("1".to_owned());
    assert_eq!(
        cli::queue_and_wait(config, &db.pool, &unknown, timing)
            .await
            .unwrap(),
        cli::REFUSED
    );
}

async fn full_hash(base: &str) -> String {
    let response = reqwest::get(format!("{base}/v1/31337/snapshot"))
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), 200);
    response.headers()["x-olobook-full-hash"]
        .to_str()
        .unwrap()
        .to_owned()
}

/// Spec: SYNC 7.4 (`resync-chain --from-start`: the deployment checked, stopped, its rows deleted, started again as a
/// first start with a new generation, and replayed until live; the command succeeds with the new life's generation and
/// `liveSinceBlock`), STATE 1 (the same chain replayed gives the same state)
#[tokio::test]
async fn a_resync_from_the_start_rebuilds_the_deployment() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let Some(db) = TestDb::new().await else {
        return;
    };
    drop(rustls::crypto::ring::default_provider().install_default());
    let dir = store_and_key().await;
    for label in &fixture.params["scenarioA"].as_array().unwrap()[0..7] {
        anvil.send(fixture.step(label.as_str().unwrap())).await;
    }
    let config = Arc::new(config_with_export(&fixture, &anvil.url, &dir));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let cancel = CancellationToken::new();
    let options = (*db.pool.connect_options()).clone();
    let writer = tokio::spawn(process::run(
        Arc::clone(&config),
        olobook_indexer::version::DEV.to_owned(),
        (db.pool.clone(), options),
        (base.clone(), listener),
        cancel.clone(),
    ));
    wait_for_cursor(&db, anvil.head().await).await;
    wait_until_live(&db).await;
    let before = full_hash(&base).await;
    let old_generation: i64 = sqlx::query_scalar("SELECT generation FROM deployments")
        .fetch_one(&db.pool)
        .await
        .unwrap();

    let mut resync = request(names::RESYNC, "r1", 120);
    resync.params = json!({ "fromStart": true });
    let code = cli::queue_and_wait(&config, &db.pool, &resync, Timing::default())
        .await
        .unwrap();
    assert_eq!(code, cli::SUCCEEDED);
    let (_, status, result, _, _) = row(&db, "r1").await;
    let result = result.unwrap();
    assert_eq!(status, 2);
    let generation: i64 = sqlx::query_scalar("SELECT generation FROM deployments")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert!(generation > old_generation, "a new generation");
    assert_eq!(result["generation"], json!(generation));
    assert!(result["liveSinceBlock"].is_u64(), "{result}");
    wait_for_cursor(&db, anvil.head().await).await;
    // the API serves the new life once it is published, the same chain replayed giving the same state: the block it
    // serves advances until then (`STALL`)
    let mut progress = Progress::new("the snapshot of the new life, its full hash the old one's");
    loop {
        let response = reqwest::get(format!("{base}/v1/31337/snapshot"))
            .await
            .unwrap();
        let mut served = None;
        if response.status().as_u16() == 200 {
            let header = |name: &str| response.headers()[name].to_str().unwrap().to_owned();
            if header("x-olobook-full-hash") == before {
                break;
            }
            served = header("x-olobook-block").parse::<u64>().ok();
        }
        progress.note(served);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    cancel.cancel();
    writer.await.unwrap().unwrap();
    drop(tokio::fs::remove_dir_all(&dir).await);
}

/// A writer process on `db`, listening on a free port; its cancellation and its task.
async fn writer(
    config: &Arc<Config>,
    db: &TestDb,
) -> (
    CancellationToken,
    tokio::task::JoinHandle<Result<writer::Exit, StoreError>>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let cancel = CancellationToken::new();
    let options = (*db.pool.connect_options()).clone();
    let task = tokio::spawn(process::run(
        Arc::clone(config),
        olobook_indexer::version::DEV.to_owned(),
        (db.pool.clone(), options),
        (base, listener),
        cancel.clone(),
    ));
    (cancel, task)
}

/// Spec: SYNC 7.4 (a run after a stop goes by `progress.step` and the deployment's status: a resync stopped at
/// `stopping`, its step 2 never committed, starts again at step 1 with the deployment's current generation recorded,
/// and rebuilds the deployment under a new generation)
#[tokio::test]
async fn a_resync_stopped_before_its_step_2_starts_again_at_step_1() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let Some(db) = TestDb::new().await else {
        return;
    };
    drop(rustls::crypto::ring::default_provider().install_default());
    let dir = store_and_key().await;
    for label in &fixture.params["scenarioA"].as_array().unwrap()[0..7] {
        anvil.send(fixture.step(label.as_str().unwrap())).await;
    }
    let config = Arc::new(config_with_export(&fixture, &anvil.url, &dir));
    let (cancel, task) = writer(&config, &db).await;
    wait_for_cursor(&db, anvil.head().await).await;
    wait_until_live(&db).await;
    cancel.cancel();
    task.await.unwrap().unwrap();
    // the stopped writer had claimed the resync and recorded `stopping`
    let mut resync = request(names::RESYNC, "r2", 0);
    resync.params = json!({ "fromStart": true });
    cli::queue_and_wait(&config, &db.pool, &resync, Timing::default())
        .await
        .unwrap();
    let claimed: i64 = sqlx::query_scalar("SELECT generation FROM deployments")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE commands SET status = 1, attempts = 1, started_at = now(), progress = $1,
                epoch = (SELECT epoch FROM instance_writer WHERE instance = 'acceptance')
          WHERE idempotency_key = 'r2'",
    )
    .bind(json!({ "generation": claimed, "step": "stopping" }))
    .execute(&db.pool)
    .await
    .unwrap();

    let (cancel, task) = writer(&config, &db).await;
    resync.wait_secs = 120;
    let code = cli::queue_and_wait(&config, &db.pool, &resync, Timing::default())
        .await
        .unwrap();
    assert_eq!(code, cli::SUCCEEDED);
    let generation: i64 = sqlx::query_scalar("SELECT generation FROM deployments")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert!(generation > claimed, "the deployment rebuilt, a new life");
    let (result, progress): (Value, Value) =
        sqlx::query_as("SELECT result, progress FROM commands WHERE idempotency_key = 'r2'")
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(
        (&result["generation"], &progress["generation"]),
        (&json!(generation), &json!(claimed)),
        "the new life's generation, and the generation step 1 recorded again"
    );
    cancel.cancel();
    task.await.unwrap().unwrap();
    drop(tokio::fs::remove_dir_all(&dir).await);
}

/// A writer on `db` with the acceptance chain at scenario A's step 7, live, and a resync of it from the start under
/// `key` (not queued); none without anvil.
async fn live_writer(
    db: &TestDb,
    key: &str,
) -> Option<(
    Anvil,
    Fixture,
    Arc<Config>,
    (
        CancellationToken,
        tokio::task::JoinHandle<Result<writer::Exit, StoreError>>,
    ),
    Request,
    std::path::PathBuf,
)> {
    let fixture = Fixture::load();
    let anvil = Anvil::start(&fixture).await?;
    drop(rustls::crypto::ring::default_provider().install_default());
    let dir = store_and_key().await;
    for label in &fixture.params["scenarioA"].as_array().unwrap()[0..7] {
        anvil.send(fixture.step(label.as_str().unwrap())).await;
    }
    let config = Arc::new(config_with_export(&fixture, &anvil.url, &dir));
    let running = writer(&config, db).await;
    wait_for_cursor(db, anvil.head().await).await;
    wait_until_live(db).await;
    let mut resync = request(names::RESYNC, key, 0);
    resync.params = json!({ "fromStart": true });
    Some((anvil, fixture, config, running, resync, dir))
}

/// Spec: SYNC 7.4 (`resync-chain` step 2: once the pipeline has stopped, a transaction that fails before its `COMMIT`
/// starts the deployment again, loaded as 7.3 does, before the command ends failed, `database_error`: the deployment
/// goes on as it was)
#[tokio::test]
async fn a_resync_whose_step_2_fails_starts_the_deployment_again() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let Some((anvil, fixture, config, (cancel, task), mut resync, dir)) =
        live_writer(&db, "r3").await
    else {
        return;
    };
    // the database refuses the cursor's move to `resyncing`: step 2's transaction fails, nothing committed
    for statement in [
        "CREATE FUNCTION refuse_resyncing() RETURNS trigger LANGUAGE plpgsql AS
         $$ BEGIN RAISE EXCEPTION 'refused'; END $$",
        "CREATE TRIGGER refuse_resyncing BEFORE UPDATE ON chain_cursor FOR EACH ROW
         WHEN (NEW.status = 3) EXECUTE FUNCTION refuse_resyncing()",
    ] {
        sqlx::query(statement).execute(&db.pool).await.unwrap();
    }
    resync.wait_secs = 120;
    let code = cli::queue_and_wait(&config, &db.pool, &resync, Timing::default())
        .await
        .unwrap();
    let (_, status, result, _, _) = row(&db, "r3").await;
    assert_eq!(
        (code, status, result.unwrap()["error"].clone()),
        (cli::FAILED, 3, json!("database_error"))
    );
    // the deployment runs again: it follows the chain on
    anvil.send(fixture.step("A8")).await;
    wait_for_cursor(&db, anvil.head().await).await;
    cancel.cancel();
    task.await.unwrap().unwrap();
    drop(tokio::fs::remove_dir_all(&dir).await);
}

/// Spec: SYNC 7.4 (`resync-chain` step 2: a `COMMIT` that fails, its outcome unknown, ends the writer role, exit code
/// 3, the command left running and the deployment not started again; Failures; Lifecycle step 7: the writer that takes
/// over continues the command from its progress and the deployment's status, and rebuilds the deployment)
#[tokio::test]
async fn a_resync_whose_step_2_commit_fails_is_continued_by_the_next_writer() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let Some((_anvil, _fixture, config, (_cancel, task), mut resync, dir)) =
        live_writer(&db, "r4").await
    else {
        return;
    };
    let before: i64 = sqlx::query_scalar("SELECT generation FROM deployments")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    // step 2's transaction fails at its COMMIT, as one whose answer is lost
    for statement in [
        "CREATE FUNCTION refuse_at_commit() RETURNS trigger LANGUAGE plpgsql AS
         $$ BEGIN RAISE EXCEPTION 'refused at commit'; END $$",
        "CREATE CONSTRAINT TRIGGER refuse_at_commit AFTER UPDATE ON chain_cursor DEFERRABLE INITIALLY DEFERRED
         FOR EACH ROW WHEN (NEW.status = 3) EXECUTE FUNCTION refuse_at_commit()",
    ] {
        sqlx::query(statement).execute(&db.pool).await.unwrap();
    }
    cli::queue_and_wait(&config, &db.pool, &resync, Timing::default())
        .await
        .unwrap();
    let exit = tokio::time::timeout(Duration::from_secs(60), task).await;
    assert!(
        matches!(exit, Ok(Ok(Ok(writer::Exit::Deposed)))),
        "the writer role ends: {exit:?}"
    );
    assert_eq!(row(&db, "r4").await.1, 1, "the command is left running");
    sqlx::query("DROP TRIGGER refuse_at_commit ON chain_cursor")
        .execute(&db.pool)
        .await
        .unwrap();
    let (cancel, task) = writer(&config, &db).await;
    resync.wait_secs = 120;
    let code = cli::queue_and_wait(&config, &db.pool, &resync, Timing::default())
        .await
        .unwrap();
    assert_eq!(code, cli::SUCCEEDED);
    let after: i64 = sqlx::query_scalar("SELECT generation FROM deployments")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert!(after > before, "the deployment rebuilt, a new life");
    cancel.cancel();
    task.await.unwrap().unwrap();
    drop(tokio::fs::remove_dir_all(&dir).await);
}

/// SYNC 9: the exporter serves the deployment's and the instance's metrics, and the series at 0 from the start of
/// events the run never has.
async fn check_metrics(metrics: std::net::SocketAddr) {
    let text = reqwest::get(format!("http://{metrics}/metrics"))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    for name in [
        "olobook_cursor_block{chain=\"31337\"}",
        "olobook_finalized_block",
        "olobook_lag_blocks",
        "olobook_batch_seconds",
        "olobook_rpc_requests_total",
        "olobook_commands_total{command=\"export-snapshot\",outcome=\"succeeded\"} 1",
        "olobook_command_queue_age_seconds",
        "olobook_paused{chain=\"31337\"} 0",
        // counters and histograms at 0 from the deployment's start and the writer's registration: no reorg, no
        // disagreement, no failed command, the first writer with no planned handover before it
        "olobook_reorgs_total{chain=\"31337\"} 0",
        "olobook_reorg_depth_count{chain=\"31337\"} 0",
        "olobook_rpc_disagreements_total{chain=\"31337\"} 0",
        "olobook_live_handovers_total{chain=\"31337\",reason=\"failure\"} 0",
        "olobook_commands_total{command=\"export-snapshot\",outcome=\"failed\"} 0",
        "olobook_commands_total{command=\"resync-chain\",outcome=\"failed\"} 0",
        "olobook_planned_handovers_total{outcome=\"ready\"} 0",
        "olobook_planned_handovers_total{outcome=\"not_ready\"} 0",
        "olobook_planned_handovers_total{outcome=\"unclaimed\"} 0",
    ] {
        assert!(text.contains(name), "{name} in:\n{text}");
    }
}

/// STATE 9.2: the service's snapshot, read over its API, agrees with the chain at its block.
async fn check_verify(config: &Config, base: &str) {
    let rpc =
        olobook_indexer::writer::providers(&config.chains[0], &reqwest::Client::new()).unwrap();
    let verdict = olobook_indexer::verify::from_api(
        &rpc,
        &config.chains[0],
        (&format!("{base}/v1/31337/snapshot"), None),
    )
    .await
    .unwrap();
    assert!(verdict.differences.is_empty(), "{:?}", verdict.differences);
}
