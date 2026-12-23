//! The fork test's runs and checks (VERIFICATION.md 6, steps 3 and 4): processes of the service's binary on the
//! forked chain, each on a temporary database and taking the blocks its own way; waits on what they serve; the
//! comparison of ACCEPTANCE.md 1 ("What 'equal' means") of their states and tables; and the `verify` command
//! (STATE.md 9.2) against the fork.

use alloy_primitives::B256;
use olobook_core::state::DeploymentConfig;
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use super::chain::{Deployment, Snapshot};
use super::dump::{self, HISTORY_TABLES, Rows, STATE_TABLES};
use super::pg::TestDb;

/// How long a wait goes on without progress: the first sync replays the deployment's history through the fork.
const STALL: Duration = Duration::from_secs(600);

/// A process's own reads, left out of the comparison (ACCEPTANCE.md 1, "What 'equal' means").
const READS: [&str; 3] = [
    "book_accounts.balance",
    "book_accounts.read_block",
    "tokens.metadata_block",
];

/// The deployment's sources as the service's config names them.
pub(crate) fn deployment_config(dep: &Deployment) -> DeploymentConfig {
    DeploymentConfig {
        chain_id: dep.chain_id,
        book: dep.book.0,
        router: Some(dep.router.0),
        broker_factory: Some(dep.broker_factory.0),
        flip_factory: Some(dep.flip_factory.0),
    }
}

/// How a process of the run takes the forked chain's new blocks (VERIFICATION.md 6, step 3).
#[derive(Clone, Copy)]
pub(crate) enum Way {
    /// The live mode's per-block fetch, one provider (SYNC.md 10.4).
    PerBlock,
    /// Catch-up rounds alone: its live mode hands over to catch-up mode as soon as the head is a block ahead (SYNC.md
    /// 10.1), so the reference, resumed, syncs the new blocks by catch-up rounds.
    CatchUp,
}

/// Every process's `max_head_age_secs`, the key's most (CONFIG.md 3.4; 30 s by default): until the scenario mines, the
/// fork's head is the fork block, with its mainnet time, so its age is the fork block's (on Ethereum the provider's
/// finalized block is about 13 minutes old) plus the first sync, not a provider's health; past it, the processes
/// quarantine the fork as stale (SYNC.md 3.2) and sync nothing.
const MAX_HEAD_AGE_SECS: u32 = 3_600;

/// The config of a process on `db` that follows the fork at `rpc` the `way` it says, its API and its metrics each on a
/// free port; and their URLs. Its live mode reads the finalized block every second.
pub(crate) fn config(
    dep: &Deployment,
    rpc: &str,
    db: &TestDb,
    way: Way,
) -> (String, String, String) {
    let admin = std::env::var("OLOBOOK_TEST_PG_URL")
        .unwrap_or_else(|_| "postgres://localhost/postgres".to_owned());
    let mut url = reqwest::Url::parse(&admin).unwrap();
    url.set_path(&db.name);
    let free = || {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    };
    let (port, metrics) = (free(), free());
    let providers = format!("rpc_http = [\"{rpc}\"]\n");
    let mut text = format!(
        "[service]\ninstance = \"fork\"\nlisten = \"127.0.0.1:{port}\"\nmetrics = \"127.0.0.1:{metrics}\"\nlog = \"info\"\n\
         [database]\nurl = \"{url}\"\npool = 4\n\
         [[chains]]\nchain_id = {}\nname = \"{}\"\n{providers}verify_every_blocks = 0\n\
         max_head_age_secs = {MAX_HEAD_AGE_SECS}\n",
        dep.chain_id, dep.name
    );
    // every process imports the same snapshot at its first start, then syncs on from its block (STATE.md 8.3)
    if let Some(snapshot) = &dep.snapshot {
        text.push_str(&format!(
            "snapshot_import = \"{}\"\nsnapshot_pubkey = '''\n{}'''\n",
            snapshot.url, snapshot.pubkey
        ));
    }
    for (name, (address, start)) in [
        ("book", dep.book),
        ("router", dep.router),
        ("broker_factory", dep.broker_factory),
        ("flip_strategy_factory", dep.flip_factory),
    ] {
        text.push_str(&format!(
            "  [chains.{name}]\n  address = \"{address:#x}\"\n  start_block = {start}\n"
        ));
    }
    text.push_str("  [chains.live]\n  finalized_poll_ms = 1000\n");
    if let Way::CatchUp = way {
        text.push_str("  max_lag_blocks = 1\n");
    }
    text.push_str("  [chains.fetch]\n  poll_ms = 200\n");
    (
        text,
        format!("http://127.0.0.1:{port}"),
        format!("http://127.0.0.1:{metrics}/metrics"),
    )
}

/// The live mode's blocks and its handovers, each by `reason`.
pub(crate) type LiveCounts = (BTreeMap<String, u64>, BTreeMap<String, u64>);

/// The Prometheus text the process at `metrics` serves.
async fn metrics_text(metrics: &str) -> String {
    reqwest::get(metrics).await.unwrap().text().await.unwrap()
}

/// The live mode's counts as the process at `metrics` has them (SYNC.md 9).
pub(crate) async fn live_counts(metrics: &str) -> LiveCounts {
    let text = metrics_text(metrics).await;
    (
        super::metrics::live_blocks(&text),
        super::metrics::handovers(&text),
    )
}

/// The tokens whose metadata the process at `metrics` has not read yet (SYNC.md 5.3, 9).
pub(crate) async fn tokens_pending(metrics: &str) -> u64 {
    super::metrics::tokens_pending(&metrics_text(metrics).await)
}

/// A process of the binary, killed on `Drop`.
pub(crate) struct Service {
    child: Child,
    pub(crate) base: String,
}

impl Service {
    pub(crate) fn start(binary: &Path, config: &str, base: &str, log: &Path) -> Service {
        let out = std::fs::File::create(log).unwrap();
        let child = Command::new(binary)
            .arg("run")
            .env("OLOBOOK_CONFIG", config)
            .stdin(Stdio::null())
            .stdout(out.try_clone().unwrap())
            .stderr(out)
            .spawn()
            .unwrap();
        Service {
            child,
            base: base.to_owned(),
        }
    }

    fn signal(&self, signal: &str) {
        let pid = self.child.id().to_string();
        assert!(
            Command::new("kill")
                .args([signal, &pid])
                .status()
                .unwrap()
                .success(),
            "kill {signal} {pid}"
        );
    }

    /// Stops it (SIGSTOP) until `resume`.
    pub(crate) fn pause(&self) {
        self.signal("-STOP");
    }

    pub(crate) fn resume(&self) {
        self.signal("-CONT");
    }

    /// SIGTERM, and its exit within a minute.
    pub(crate) async fn terminate(&mut self) {
        self.signal("-TERM");
        for _ in 0..1_200 {
            if self.child.try_wait().unwrap().is_some() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("{} did not stop on SIGTERM", self.base);
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        if let Err(error) = self.child.kill().and_then(|()| self.child.wait().map(drop)) {
            eprintln!("{} did not stop: {error}", self.base);
        }
    }
}

/// The block the process at `base` has replayed to on `chain` (`/v1/info`'s `syncedBlock`, API.md 2.1): before its
/// first start is live, its chain's reads answer `503 syncing` (API.md 1.5).
async fn replayed(base: &str, chain: u64) -> Option<u64> {
    let response = reqwest::get(format!("{base}/v1/info")).await.ok()?;
    let body: Value = serde_json::from_slice(&response.bytes().await.ok()?).ok()?;
    body.get("chains")?
        .as_array()?
        .iter()
        .find(|entry| entry.get("chainId").and_then(Value::as_u64) == Some(chain))?
        .get("syncedBlock")?
        .as_u64()
}

/// Waits until the process at `base` serves `block` with `hash` on `chain` (`meta.syncedBlock`, `meta.syncedHash`),
/// while what it serves advances (`STALL`); before its first start is live, which serves no read (API.md 1.5), while
/// its replay advances (`replayed`): the first sync of a mainnet's deployment can outlast `STALL`.
pub(crate) async fn wait_for_block(base: &str, chain: u64, (block, hash): (u64, &str)) {
    let (mut best, mut since) = (None, Instant::now());
    loop {
        let body: Option<Value> =
            match reqwest::get(format!("{base}/v1/{chain}/takes?limit=1")).await {
                Ok(response) => (response.bytes().await.ok())
                    .and_then(|bytes| serde_json::from_slice(&bytes).ok()),
                Err(_) => None,
            };
        let synced = body
            .as_ref()
            .and_then(|b| b.pointer("/meta/syncedBlock"))
            .and_then(Value::as_u64);
        let synced_hash = body
            .as_ref()
            .and_then(|b| b.pointer("/meta/syncedHash"))
            .and_then(Value::as_str);
        if synced == Some(block) && synced_hash == Some(hash) {
            return;
        }
        let progress = match synced {
            Some(_) => synced,
            None => replayed(base, chain).await,
        };
        if progress > best {
            (best, since) = (progress, Instant::now());
        }
        assert!(
            since.elapsed() <= STALL,
            "{base}: no progress to block {block} for {STALL:?}, at {best:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Waits until the process at `base` confirms `block` on `chain` (`meta.finalizedBlock`, API.md 1.3), while what it
/// confirms advances (`STALL`): the live mode moves its confirmed block on its timer (SYNC.md 3.4).
pub(crate) async fn wait_for_finalized(base: &str, chain: u64, block: u64) {
    let (mut best, mut since) = (None, Instant::now());
    loop {
        let body: Option<Value> =
            match reqwest::get(format!("{base}/v1/{chain}/takes?limit=1")).await {
                Ok(response) => (response.bytes().await.ok())
                    .and_then(|bytes| serde_json::from_slice(&bytes).ok()),
                Err(_) => None,
            };
        let finalized = body
            .as_ref()
            .and_then(|b| b.pointer("/meta/finalizedBlock"))
            .and_then(Value::as_u64);
        if finalized == Some(block) {
            return;
        }
        if finalized > best {
            (best, since) = (finalized, Instant::now());
        }
        assert!(
            since.elapsed() <= STALL,
            "{base}: no confirmed block {block} for {STALL:?}, at {best:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// What a run is compared by: its state's full hash and snapshot encoding (each token's metadata block 0), and its
/// tables but `READS`.
#[derive(Debug, PartialEq)]
pub(crate) struct Outcome {
    block: u64,
    full: B256,
    encoding: Vec<u8>,
    tables: BTreeMap<String, Rows>,
}

pub(crate) async fn outcome(db: &TestDb, config: DeploymentConfig) -> Outcome {
    let state = dump::loaded(&db.pool, config).await;
    let (full, encoding) = dump::encoded(&db.pool, &state).await;
    let dep = dump::only_dep(&db.pool).await;
    let tables = [&STATE_TABLES[..], &HISTORY_TABLES[..]].concat();
    Outcome {
        block: state.book().cursor().block,
        full,
        encoding: dump::without_metadata_blocks(&state, encoding),
        tables: dump::tables(&db.pool, dep, &tables, &READS).await,
    }
}

/// Asserts two runs' outcomes equal (ACCEPTANCE.md 1); `what` names them.
pub(crate) fn assert_equal(ours: &Outcome, reference: &Outcome, what: &str) {
    assert_eq!(
        (ours.block, ours.full),
        (reference.block, reference.full),
        "{what}: the cursor and the full hash"
    );
    assert!(
        ours.encoding == reference.encoding,
        "{what}: the snapshot encodings differ"
    );
    dump::assert_tables_equal(&ours.tables, &reference.tables, what);
}

/// The block of the manifest `snapshot` names, read before any process imports it, so that a snapshot the processes
/// would refuse fails the run at once with its reason: it is of this build's reducer version (STATE.md 8.3), which a
/// rebuild release's is not (SYNC.md 7.7: such a release imports a manifest of its own stack, or replays from the start
/// blocks), and at or below the fork block `block`, whose chain holds its block.
pub(crate) async fn snapshot_block(snapshot: &Snapshot, block: u64) -> u64 {
    let response = reqwest::get(&snapshot.url)
        .await
        .and_then(reqwest::Response::error_for_status)
        .unwrap_or_else(|e| panic!("the snapshot's manifest at {}: {e}", snapshot.url));
    let bytes = response.bytes().await.unwrap();
    let manifest: Value = serde_json::from_slice(&bytes).unwrap();
    let theirs = manifest["reducerVersion"].as_u64().unwrap();
    let ours = u64::from(olobook_core::REDUCER_VERSION);
    assert_eq!(
        theirs, ours,
        "the snapshot at {} is of reducer version {theirs} and this build's is {ours}: a rebuild release imports a \
         manifest of its own stack (OLOBOOK_FORK_SNAPSHOT=<base>/<chainId>/<book>/stacks/<stack>/latest.json) or \
         replays from the start blocks (OLOBOOK_FORK_SNAPSHOT=none)",
        snapshot.url
    );
    let at = manifest["block"].as_u64().unwrap();
    assert!(
        at <= block,
        "the snapshot's block {at} is above the fork block {block}"
    );
    at
}

/// The first block the process at `base` holds history from on `chain` (`meta.historyFrom.block`, API.md 1.3): a
/// snapshot's block + 1 after an import (STATE.md 8.6), else the book's start block.
pub(crate) async fn history_from(base: &str, chain: u64) -> u64 {
    let response = reqwest::get(format!("{base}/v1/{chain}/takes?limit=1"))
        .await
        .unwrap();
    let body: Value = serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
    body.pointer("/meta/historyFrom/block")
        .and_then(Value::as_u64)
        .unwrap_or_else(|| panic!("{base}: no meta.historyFrom.block in {body}"))
}

/// `olobook-indexer verify` of the process at `base` (STATE.md 9.2): its exit status and its output. It is awaited
/// off the runtime: the fork's anvil reads its upstream through this process's proxy, which the runtime serves.
pub(crate) async fn verify(binary: &Path, config: &str, chain: u64, base: &str) -> (bool, String) {
    let mut command = Command::new(binary);
    command
        .args(["verify", "--chain", &chain.to_string(), "--api", base])
        .env("OLOBOOK_CONFIG", config);
    let output = tokio::task::spawn_blocking(move || command.output())
        .await
        .unwrap()
        .unwrap();
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    (output.status.success(), text)
}

/// The run's directory: `OLOBOOK_FORK_OUT`, else `target/fork-runs/<chain>-<block>`.
pub(crate) fn directory(dep: &Deployment, block: u64) -> PathBuf {
    let dir = std::env::var("OLOBOOK_FORK_OUT").map_or_else(
        |_| PathBuf::from(format!("target/fork-runs/{}-{block}", dep.name)),
        PathBuf::from,
    );
    std::fs::create_dir_all(&dir).unwrap();
    dir
}
