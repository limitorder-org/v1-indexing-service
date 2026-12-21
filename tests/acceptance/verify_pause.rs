//! The verification inside the running service (STATE.md 9.2) and the pause it leads to, end to end: the whole
//! process (`process::run`) on the acceptance chain behind a JSON-RPC proxy. A state the chain no longer agrees with
//! pauses the deployment with `verify_mismatch`, and its stream's heartbeats say `paused`; a restarted process starts
//! it paused and serves its reads; an `unpause` queued by the CLI and run by the writer resumes it, the first batch
//! after verifies again at once, and the heartbeats say `live`; a read of the pass that fails gives no verdict and
//! pauses nothing; a command that cannot run fails with its code. Each pass's log line names its chain and its block.

use alloy_primitives::{Address, U256, keccak256};
use futures_util::StreamExt;
use olobook_indexer::commands::cli::{self, Request, Timing};
use olobook_indexer::commands::names;
use olobook_indexer::config::{self, Config};
use olobook_indexer::process;
use p256::ecdsa::SigningKey;
use p256::pkcs8::{EncodePrivateKey, LineEnding};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;

use crate::support::anvil::{Anvil, Fixture};
use crate::support::pg::TestDb;
use crate::support::rpc_proxy::RpcProxy;
use crate::support::service::logged;

/// The log line of a pass that found no difference.
const AGREES: &str = "verification: the state agrees with the chain";

/// The acceptance config on `url`, verifying every `every` blocks; with `[snapshots.export]` on a local store and key
/// under `export` (ACCEPTANCE 1).
fn config_on(fixture: &Fixture, url: &str, every: u32, export: Option<&std::path::Path>) -> Config {
    let d = &fixture.deployment;
    let source = |name: &str, key: &str| {
        format!(
            "  [chains.{name}]\n  address = \"{}\"\n  start_block = {}\n",
            d[key].as_str().unwrap(),
            d["startBlocks"][key].as_u64().unwrap()
        )
    };
    let export = export.map_or_else(String::new, |dir| {
        format!(
            "[snapshots.export]\nbucket = \"file://{}\"\nkms_key = \"file://{}\"\nstack = \"s1\"\npublish = true\n",
            dir.join("store").display(),
            dir.join("key.pem").display()
        )
    });
    let text = format!(
        "[service]\ninstance = \"acceptance\"\n[database]\nurl = \"postgres://localhost/unused\"\n{export}\
         [[chains]]\nchain_id = {}\nname = \"anvil\"\nrpc_http = [\"{url}\"]\nverify_every_blocks = {every}\n\
         finality = 1\n\
         {}{}{}{}  [chains.fetch]\n  poll_ms = 100\n",
        d["chainId"].as_u64().unwrap(),
        source("book", "book"),
        source("router", "router"),
        source("broker_factory", "brokerFactory"),
        source("flip_strategy_factory", "flipFactory"),
    );
    config::parse(&text, &BTreeMap::<String, String>::new()).unwrap()
}

/// A local store and a local signing key under a fresh directory (ACCEPTANCE 1).
async fn store_and_key() -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("olobook-verify-pause-{}", std::process::id()));
    drop(tokio::fs::remove_dir_all(&dir).await);
    tokio::fs::create_dir_all(dir.join("store")).await.unwrap();
    let key = SigningKey::from_slice(&[5_u8; 32]).unwrap();
    let pem = key.to_pkcs8_pem(LineEnding::LF).unwrap();
    tokio::fs::write(dir.join("key.pem"), pem.as_bytes())
        .await
        .unwrap();
    dir
}

/// A process of the service on `db`: its API's base URL, its shutdown and its task.
struct Service {
    base: String,
    cancel: CancellationToken,
    task: JoinHandle<()>,
}

impl Service {
    async fn start(config: &Arc<Config>, db: &TestDb) -> Service {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let cancel = CancellationToken::new();
        let options = (*db.pool.connect_options()).clone();
        let run = process::run(
            Arc::clone(config),
            olobook_indexer::version::DEV.to_owned(),
            (db.pool.clone(), options),
            (base.clone(), listener),
            cancel.clone(),
        );
        let task = tokio::spawn(async move {
            run.await.unwrap();
        });
        Service { base, cancel, task }
    }

    async fn stop(self) {
        self.cancel.cancel();
        self.task.await.unwrap();
    }
}

/// The service's log (SYNC.md 9), as its JSON subscriber writes it: kept for the test's thread, on which its runtime runs
/// every task of the service.
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Log {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Log {
    /// The log from now on, until the guard drops.
    fn keep() -> (Log, tracing::subscriber::DefaultGuard) {
        let log = Log::default();
        let writer = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .json()
            .with_writer(move || writer.clone())
            .finish();
        (log, tracing::subscriber::set_default(subscriber))
    }

    /// The `chain` and `block` of each line whose message is `message`.
    fn of(&self, message: &str) -> Vec<(Option<u64>, Option<i64>)> {
        let text = String::from_utf8(self.0.lock().unwrap().clone()).unwrap();
        logged(&text, message)
            .iter()
            .map(|line| {
                (
                    line["fields"]["chain"].as_u64(),
                    line["fields"]["block"].as_i64(),
                )
            })
            .collect()
    }
}

/// The cursor's status, pause reason, pause block and block, once `done` holds, at most 60 s.
async fn until(
    db: &TestDb,
    what: &str,
    done: impl Fn(&(i16, Option<String>, Option<i64>, i64)) -> bool,
) -> (i16, Option<String>, Option<i64>, i64) {
    let start = Instant::now();
    loop {
        let row: Option<(i16, Option<String>, Option<i64>, i64)> = sqlx::query_as(
            "SELECT status, paused_reason, paused_at_block, block_number FROM chain_cursor",
        )
        .fetch_optional(&db.pool)
        .await
        .unwrap();
        if let Some(row) = row.as_ref().filter(|r| done(r)) {
            return row.clone();
        }
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "{what}: still {row:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Waits until `check` holds, at most 60 s.
async fn until_true(what: &str, check: impl Fn() -> bool) {
    let start = Instant::now();
    while !check() {
        assert!(start.elapsed() < Duration::from_secs(60), "{what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn get(url: &str) -> (u16, Value) {
    let response = reqwest::get(url).await.unwrap();
    let status = response.status().as_u16();
    let bytes = response.bytes().await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

/// A subscriber of the deployment's stream (API.md 4.3): every frame, with when it arrived; it stops on `Drop`.
struct Frames {
    seen: Arc<Mutex<Vec<(Instant, Value)>>>,
    task: JoinHandle<()>,
}

impl Frames {
    /// Subscribes at `base` without a resume; returns once the `hello` frame arrived, the subscription made.
    async fn subscribe(base: &str) -> Frames {
        let url = format!("{}/v1/31337/stream", base.replacen("http", "ws", 1));
        let (mut socket, _) = tokio_tungstenite::connect_async(url).await.unwrap();
        let hello = tokio::time::timeout(Duration::from_secs(60), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let hello: Value = serde_json::from_str(hello.to_text().unwrap()).unwrap();
        assert_eq!(hello["type"], "hello", "{hello}");
        let seen = Arc::new(Mutex::new(Vec::new()));
        let held = Arc::clone(&seen);
        let task = tokio::spawn(async move {
            while let Some(Ok(message)) = socket.next().await {
                if let Message::Text(text) = message {
                    let frame: Value = serde_json::from_str(&text).unwrap();
                    held.lock().unwrap().push((Instant::now(), frame));
                }
            }
        });
        Frames { seen, task }
    }

    /// The first heartbeat that arrived after `since`, at most 30 s (one comes 10 s after the last frame).
    async fn heartbeat_after(&self, since: Instant) -> Value {
        let start = Instant::now();
        loop {
            let found = (self.seen.lock().unwrap().iter())
                .find(|(at, frame)| *at > since && frame["type"] == "heartbeat")
                .map(|(_, frame)| frame.clone());
            if let Some(frame) = found {
                return frame;
            }
            assert!(
                start.elapsed() < Duration::from_secs(30),
                "no heartbeat: {:?}",
                self.seen.lock().unwrap()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

impl Drop for Frames {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn heartbeat(block: i64, status: &str) -> Value {
    json!({ "type": "heartbeat", "chainHead": block, "syncedBlock": block, "status": status })
}

/// The reads of a paused deployment answer (API.md 1.3, 2.1): `/v1/info` and a consistent read, status `paused`.
async fn assert_reads_paused(base: &str, block: i64) {
    let (_, info) = get(&format!("{base}/v1/info")).await;
    assert_eq!(info["chains"][0]["status"], "paused", "{info}");
    let (status, page) = get(&format!("{base}/v1/31337/takes?limit=1")).await;
    assert_eq!(status, 200, "{page}");
    assert_eq!(
        (
            page["meta"]["status"].as_str(),
            page["meta"]["syncedBlock"].as_i64()
        ),
        (Some("paused"), Some(block))
    );
}

fn request(command: &'static str, key: &str) -> Request {
    Request {
        command,
        chain: Some("31337".to_owned()),
        params: json!({}),
        wait_secs: 60,
        key: Some(key.to_owned()),
        by: Some("acceptance".to_owned()),
    }
}

/// A command's status and result.
async fn command(db: &TestDb, key: &str) -> (i16, Option<Value>) {
    sqlx::query_as("SELECT status, result FROM commands WHERE idempotency_key = $1")
        .bind(key)
        .fetch_one(&db.pool)
        .await
        .unwrap()
}

/// The book's storage slot of `pendingOwner` (`Owned2Step`): the slot after the one holding the owner, the deployer D.
async fn pending_owner_slot(anvil: &Anvil, fixture: &Fixture) -> U256 {
    let book = fixture.deployment["book"].as_str().unwrap();
    let owner: Address = fixture.deployment["actors"]["D"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    for slot in 0_u64..16 {
        let word: String = anvil
            .call(
                "eth_getStorageAt",
                json!([book, format!("{slot:#x}"), "latest"]),
            )
            .await;
        if word.to_lowercase() == format!("0x{:0>64}", alloy_primitives::hex::encode(owner)) {
            return U256::from(slot + 1);
        }
    }
    panic!("no slot holds the owner");
}

/// Writes `pendingOwner` into the book's storage without a log: the chain moves where the state cannot follow. Only
/// the slot's low 20 bytes change: the book packs `marketCount` and `globalFeeFloor` beside `pendingOwner`, and the
/// verification reads the global floor too (STATE 9.2, `pairDefaultsOf(address(0), address(1))`).
async fn set_pending_owner(anvil: &Anvil, fixture: &Fixture, slot: U256, pending: Address) {
    let book = fixture.deployment["book"].as_str().unwrap();
    let word: String = anvil
        .call(
            "eth_getStorageAt",
            json!([book, format!("{slot:#x}"), "latest"]),
        )
        .await;
    let word = U256::from_str_radix(word.trim_start_matches("0x"), 16).unwrap();
    let word: U256 = (word >> 160_usize << 160_usize) | U256::from_be_slice(pending.as_slice());
    let value = format!(
        "0x{}",
        alloy_primitives::hex::encode(word.to_be_bytes::<32>())
    );
    let _: Value = anvil
        .call(
            "anvil_setStorageAt",
            json!([book, format!("{slot:#x}"), value]),
        )
        .await;
    let selector = format!(
        "0x{}",
        alloy_primitives::hex::encode(&keccak256(b"pendingOwner()")[..4])
    );
    let read: String = anvil
        .call(
            "eth_call",
            json!([{ "to": book, "data": selector }, "latest"]),
        )
        .await;
    assert_eq!(
        read.to_lowercase(),
        format!("0x{:0>64}", alloy_primitives::hex::encode(pending)),
        "pendingOwner() reads the slot"
    );
}

/// `export-snapshot` of the paused deployment fails with `not_live` (SYNC.md 7.4), exit code 1.
async fn assert_export_refused(config: &Config, db: &TestDb) {
    let request = request(names::EXPORT, "e1");
    let code = cli::queue_and_wait(config, &db.pool, &request, Timing::default())
        .await
        .unwrap();
    assert_eq!(code, cli::FAILED);
    let (state, result) = command(db, "e1").await;
    let result = result.unwrap();
    assert_eq!(
        (state, result["error"].as_str()),
        (3, Some("not_live")),
        "{result}"
    );
    assert!(result["message"].is_string(), "{result}");
}

/// A new process on `db`, once it serves the paused deployment's reads at `block` (SYNC.md 7.3; API.md 1.5).
async fn restarted_paused(config: &Arc<Config>, db: &TestDb, block: i64) -> Service {
    let service = Service::start(config, db).await;
    let start = Instant::now();
    loop {
        let (status, _) = get(&format!("{}/v1/31337/takes?limit=1", service.base)).await;
        if status == 200 {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "the paused deployment's reads"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_reads_paused(&service.base, block).await;
    service
}

/// Spec: STATE 9.2 (after catching up the writer verifies, at `fc`; a difference pauses the deployment with
/// `verify_mismatch` at the verified block, SYNC 6.4); SYNC 7.3 (a start of a paused deployment serves its reads), 7.4 (`unpause` queued
/// by the CLI and run by the writer: the status back to `live`, the task started again; `export-snapshot` of a
/// deployment that is not live fails with `not_live`, exit code 1); API 1.3, 2.1 (the reads answer, status `paused`),
/// 4.3 and SYNC 6.4 step 3 (a subscriber's heartbeats say `paused` once the running process paused the deployment,
/// `live` after the unpause); SYNC 9 (each verdict's log line has its `chain` and its `block`, the verified `fc`)
#[tokio::test]
async fn a_verification_difference_pauses_and_unpause_resumes_and_verifies_at_once() {
    let (log, _kept) = Log::keep();
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let Some(db) = TestDb::new().await else {
        return;
    };
    drop(rustls::crypto::ring::default_provider().install_default());
    for label in &fixture.params["scenarioA"].as_array().unwrap()[0..7] {
        anvil.send(fixture.step(label.as_str().unwrap())).await;
    }
    // the chain's pendingOwner no log set: the state, which follows the logs, has none
    let slot = pending_owner_slot(&anvil, &fixture).await;
    set_pending_owner(&anvil, &fixture, slot, Address::repeat_byte(0x77)).await;
    // a block on top: fc, one below the head (finality 1), is then the block whose state holds it, and the pass compares
    // at fc (STATE 9.2)
    anvil.mine(1).await;
    let proxy = RpcProxy::start(&anvil.url).await;
    // the first pass's reads wait at the proxy until a client subscribed to the stream
    proxy.hold_verification(true);
    // one pass after catching up, the next 1,000 blocks later
    let dir = store_and_key().await;
    let config = Arc::new(config_on(&fixture, &proxy.url, 1_000, Some(&dir)));
    let service = Service::start(&config, &db).await;
    let head = i64::try_from(anvil.head().await).unwrap();
    until_true("the first verification", || proxy.verification_reads() > 0).await;
    let frames = Frames::subscribe(&service.base).await;
    proxy.hold_verification(false);
    let (status, reason, at, block) = until(&db, "paused", |r| r.0 == 2).await;
    let paused = Instant::now();
    assert_eq!(
        (status, reason.as_deref(), at, block),
        (2, Some("verify_mismatch"), Some(head - 1), head)
    );
    assert_eq!(
        log.of("verification: differences"),
        [(Some(31_337), Some(head - 1))]
    );
    assert_eq!(log.of(AGREES), []);
    // the subscriber is told: the next heartbeat says paused, as /v1/info and the reads do
    assert_eq!(
        frames.heartbeat_after(paused).await,
        heartbeat(head, "paused")
    );
    drop(frames);
    assert_reads_paused(&service.base, head).await;
    assert_export_refused(&config, &db).await;

    // a new process starts it paused, and serves its reads
    service.stop().await;
    let service = restarted_paused(&config, &db, head).await;

    // the cause fixed, in the head's state, and a block on top: `unpause` resumes it, and the first batch after, a
    // catch-up round to that block, takes fc to the head, whose state holds the fix, and verifies again at once there
    set_pending_owner(&anvil, &fixture, slot, Address::ZERO).await;
    anvil.mine(1).await;
    let before = proxy.verification_reads();
    let timing = Timing::default();
    let code = cli::queue_and_wait(&config, &db.pool, &request(names::UNPAUSE, "u1"), timing)
        .await
        .unwrap();
    assert_eq!(code, cli::SUCCEEDED);
    assert_eq!(
        command(&db, "u1").await,
        (2, Some(json!({ "status": "live" })))
    );
    until(&db, "the next block", |r| r.3 > head).await;
    until_true("a verification of the next block", || {
        proxy.verification_reads() > before
    })
    .await;
    until_true("the pass's verdict", || !log.of(AGREES).is_empty()).await;
    let (status, reason, _, _) = until(&db, "live", |r| r.0 == 1).await;
    assert_eq!(
        (status, reason),
        (1, None),
        "the state agrees with the chain"
    );
    assert_eq!(log.of(AGREES), [(Some(31_337), Some(head))]);
    // a subscriber's heartbeats say live, at the new block
    let frames = Frames::subscribe(&service.base).await;
    assert_eq!(
        frames.heartbeat_after(Instant::now()).await,
        heartbeat(head + 1, "live")
    );
    drop(frames);
    service.stop().await;
    drop(tokio::fs::remove_dir_all(&dir).await);
}

/// Spec: STATE 9.2 (the pass is pinned at `fc`: a difference above `fc`, which a rollback may still undo, pauses
/// nothing)
#[tokio::test]
async fn a_difference_above_fc_pauses_nothing() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let Some(db) = TestDb::new().await else {
        return;
    };
    drop(rustls::crypto::ring::default_provider().install_default());
    for label in &fixture.params["scenarioA"].as_array().unwrap()[0..7] {
        anvil.send(fixture.step(label.as_str().unwrap())).await;
    }
    // the head's state holds a pendingOwner no log set; fc, one block below it (finality 1), does not
    let slot = pending_owner_slot(&anvil, &fixture).await;
    set_pending_owner(&anvil, &fixture, slot, Address::repeat_byte(0x77)).await;
    let proxy = RpcProxy::start(&anvil.url).await;
    let config = Arc::new(config_on(&fixture, &proxy.url, 1_000, None));
    let service = Service::start(&config, &db).await;
    let head = i64::try_from(anvil.head().await).unwrap();
    until(&db, "at the head", |r| r.3 == head).await;
    until_true("the verification", || proxy.verification_reads() > 0).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let row = until(&db, "the cursor's row", |_| true).await;
    assert_eq!(
        (row.0, row.1),
        (1, None),
        "a difference above fc pauses nothing"
    );
    service.stop().await;
}

/// Spec: STATE 9.2 (a read of the pass that fails gives no verdict: nothing pauses, and the next pass runs as due); SYNC 9
/// (its log line has its `chain`)
#[tokio::test]
async fn a_verification_whose_reads_fail_pauses_nothing() {
    let (log, _kept) = Log::keep();
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let Some(db) = TestDb::new().await else {
        return;
    };
    drop(rustls::crypto::ring::default_provider().install_default());
    let proxy = RpcProxy::start(&anvil.url).await;
    proxy.fail_verification(true);
    let config = Arc::new(config_on(&fixture, &proxy.url, 1, None));
    let service = Service::start(&config, &db).await;
    until(&db, "live", |r| r.0 == 1).await;
    until_true("a verification", || proxy.verification_reads() > 0).await;
    for _ in 0..2 {
        let before = proxy.verification_reads();
        anvil.mine(1).await;
        until_true("the next block's verification", || {
            proxy.verification_reads() > before
        })
        .await;
    }
    let head = i64::try_from(anvil.head().await).unwrap();
    let row = until(&db, "at the head", |r| r.3 == head).await;
    assert_eq!((row.0, row.1), (1, None), "no verdict pauses nothing");
    let without = log.of("verification: no verdict");
    assert!(!without.is_empty(), "no verdict is logged");
    assert!(
        without.iter().all(|(chain, _)| *chain == Some(31_337)),
        "{without:?}"
    );
    assert_eq!(log.of(AGREES), []);

    // the reads answer again: the next pass agrees
    proxy.fail_verification(false);
    let before = proxy.verification_reads();
    anvil.mine(1).await;
    until_true("the next verification", || {
        proxy.verification_reads() > before
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let row = until(&db, "live", |r| r.0 == 1).await;
    assert_eq!((row.0, row.1), (1, None));
    service.stop().await;
}
