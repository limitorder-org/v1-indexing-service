//! The service as the scenarios run it (ACCEPTANCE.md 1, "Service"): the `fault-injection` binary in a process of its
//! own, its config in `OLOBOOK_CONFIG`, every source configured on the anvil node with `rpc_threshold = 1`, its log
//! kept in a file; started, killed with SIGKILL, stopped with SIGTERM, and a fault armed by a file (src/fault.rs).

use olobook_core::state::Sources;
use serde_json::Value;
use std::fmt::Debug;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::support::anvil::{Anvil, Fixture};
use crate::support::contracts;
use crate::support::pg::TestDb;

/// The binary under test.
pub(crate) const BINARY: &str = env!("CARGO_BIN_EXE_olobook-indexer");

/// What a scenario sets beyond the acceptance deployment.
#[derive(Clone, Default)]
pub(crate) struct Options {
    /// `[snapshots.export]` on the local store and key under this directory (`store/`, `key.pem`), and its `at`.
    pub(crate) export: Option<(PathBuf, String)>,
    /// `snapshot_import` and the PEM of its public key.
    pub(crate) import: Option<(String, String)>,
    /// `fetch.range_initial` and `fetch.range_max`.
    pub(crate) range: Option<u32>,
    /// `service.metrics` on a free port.
    pub(crate) metrics: bool,
    /// `rpc_ws`: the provider's WebSocket, anvil's own (ACCEPTANCE.md 6, L1 and L2).
    pub(crate) ws: Option<String>,
    /// `live.finalized_poll_ms`, 500 when none: the live mode reads the finalized block every 500 ms, not every minute
    /// as on Ethereum (CONFIG.md 3.5).
    pub(crate) finalized_poll_ms: Option<u32>,
    /// `service.stop_delay_ms`: 0, a process stops at its signal, unless a scenario says otherwise (ACCEPTANCE.md 1).
    pub(crate) stop_delay_ms: u32,
    /// `service.handover_wait_ms`, CONFIG.md's default when none (SYNC.md 7.8).
    pub(crate) handover_wait_ms: Option<u32>,
    /// `service.advertise`: how followers reach the process as the writer (scenario H3 puts a proxy there).
    pub(crate) advertise: Option<String>,
    /// A second deployment, the acceptance deployment's contracts on another chain: its chain id and its provider
    /// (scenario H6).
    pub(crate) second: Option<(u64, String)>,
    /// The routers and factories the configuration lists, the fixture's one of each when none (scenario M).
    pub(crate) sources: Option<Sources>,
    /// `reconcile_in_backfill`: balances read and reconciled in every batch, backfill included (SYNC.md 5.4; the
    /// attribution harness's P4, VERIFICATION.md 2).
    pub(crate) reconcile_in_backfill: bool,
}

/// A free loopback port (bound and released: the process binds it next).
pub(crate) fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// The URL of the test database (`OLOBOOK_TEST_PG_URL` with its database replaced).
pub(crate) fn database_url(db: &TestDb) -> String {
    let admin = std::env::var("OLOBOOK_TEST_PG_URL")
        .unwrap_or_else(|_| "postgres://localhost/postgres".to_owned());
    let mut url = reqwest::Url::parse(&admin).unwrap();
    url.set_path(&db.name);
    url.to_string()
}

/// A process's config document and the addresses it listens on.
#[derive(Clone)]
pub(crate) struct Config {
    pub(crate) text: String,
    pub(crate) base: String,
    pub(crate) metrics: Option<String>,
}

impl Config {
    /// The same config on new free ports, its API's and its metrics'.
    fn on_new_ports(&self) -> Config {
        let address = |url: &str| {
            url.trim_start_matches("http://")
                .trim_end_matches("/metrics")
                .to_owned()
        };
        let listen = format!("127.0.0.1:{}", free_port());
        let mut text = self.text.replacen(
            &format!("listen = \"{}\"", address(&self.base)),
            &format!("listen = \"{listen}\""),
            1,
        );
        let metrics = self.metrics.as_deref().map(|old| {
            let new = format!("127.0.0.1:{}", free_port());
            text = text.replacen(
                &format!("metrics = \"{}\"", address(old)),
                &format!("metrics = \"{new}\""),
                1,
            );
            format!("http://{new}/metrics")
        });
        Config {
            text,
            base: format!("http://{listen}"),
            metrics,
        }
    }
}

/// How long a started process may take to listen on its API's port: it connects to its database and migrates it first.
const LISTEN_WITHIN: Duration = Duration::from_secs(120);

/// How many times a process is started, each on new ports: one that exits because another process took one of its
/// ports between the port's choice and its bind is started again.
const STARTS: u32 = 5;

/// How a started process ended its start.
enum Started {
    /// It listens on its API's port.
    Listening,
    /// It exited first.
    Exited,
}

/// A process's pool: CONFIG.md's least, so the suite's connections stay within the bound of `.config/nextest.toml`.
const POOL: u32 = 4;

/// The config of a process of the instance `acceptance` on `db`, listening on a free port, with a pool of `POOL`.
pub(crate) fn config(fixture: &Fixture, (rpc, db): (&str, &str), options: &Options) -> Config {
    let d = &fixture.deployment;
    let listen = format!("127.0.0.1:{}", free_port());
    let metrics = options
        .metrics
        .then(|| format!("127.0.0.1:{}", free_port()));
    let mut service = metrics
        .as_ref()
        .map(|m| format!("metrics = \"{m}\"\n"))
        .unwrap_or_default();
    service.push_str(&format!("stop_delay_ms = {}\n", options.stop_delay_ms));
    if let Some(wait) = options.handover_wait_ms {
        service.push_str(&format!("handover_wait_ms = {wait}\n"));
    }
    if let Some(advertise) = &options.advertise {
        service.push_str(&format!("advertise = \"{advertise}\"\n"));
    }
    let mut text = format!(
        "[service]\ninstance = \"acceptance\"\nlisten = \"{listen}\"\nlog = \"info\"\n{service}[database]\nurl = \"{db}\"\npool = {POOL}\n",
    );
    if let Some((dir, at)) = &options.export {
        text.push_str(&format!(
            "[snapshots.export]\nbucket = \"file://{}\"\nkms_key = \"file://{}\"\nat = \"{at}\"\nstack = \"s1\"\npublish = true\n",
            dir.join("store").display(),
            dir.join("key.pem").display()
        ));
    }
    text.push_str(&format!(
        "[[chains]]\nchain_id = {}\nname = \"anvil\"\nrpc_http = [\"{rpc}\"]\nverify_every_blocks = 0\n",
        d["chainId"].as_u64().unwrap()
    ));
    if let Some(ws) = &options.ws {
        text.push_str(&format!("rpc_ws = [\"{ws}\"]\n"));
    }
    if options.reconcile_in_backfill {
        text.push_str("reconcile_in_backfill = true\n");
    }
    if let Some((url, pem)) = &options.import {
        text.push_str(&format!(
            "snapshot_import = \"{url}\"\nsnapshot_pubkey = '''\n{pem}'''\n"
        ));
    }
    let tables = |text: &mut String| {
        match &options.sources {
            Some(sources) => text.push_str(&contracts::toml_with(d, sources)),
            None => text.push_str(&contracts::toml(d)),
        }
        let poll = options.finalized_poll_ms.unwrap_or(500);
        text.push_str(&format!("  [chains.live]\n  finalized_poll_ms = {poll}\n"));
        text.push_str("  [chains.fetch]\n  poll_ms = 100\n");
        if let Some(range) = options.range {
            text.push_str(&format!(
                "  range_initial = {range}\n  range_max = {range}\n"
            ));
        }
    };
    tables(&mut text);
    if let Some((chain_id, rpc)) = &options.second {
        text.push_str(&format!(
            "[[chains]]\nchain_id = {chain_id}\nname = \"second\"\nrpc_http = [\"{rpc}\"]\nverify_every_blocks = 0\n",
        ));
        tables(&mut text);
    }
    Config {
        text,
        base: format!("http://{listen}"),
        metrics: metrics.map(|m| format!("http://{m}/metrics")),
    }
}

/// A running process of the binary, killed on `Drop`.
pub(crate) struct Process {
    child: Child,
    /// Its API's base URL.
    pub(crate) base: String,
    /// Its metrics endpoint's URL, when it has one.
    pub(crate) metrics: Option<String>,
    log: PathBuf,
}

impl Process {
    /// Starts `olobook-indexer run` with `config` and the environment `env` (`OLOBOOK_FAULT`, ...), its output in
    /// `log`, and waits until it listens on its API's port or exits. One that exits because another process took one of
    /// its ports is started again on new ports, its `base` and `metrics` then not `config`'s; one that exits for another
    /// reason is returned as it is, for the test to read its exit; one that does neither within `LISTEN_WITHIN`, or
    /// whose ports were taken at each of `STARTS` starts, fails the test with its log.
    pub(crate) async fn start(config: &Config, env: &[(&str, &str)], log: &Path) -> Process {
        let mut config = config.clone();
        for _ in 0..STARTS {
            let from = std::fs::metadata(log).map_or(0, |m| m.len());
            let mut process = Process::spawn(&config, env, log);
            match process.listening(from).await {
                Started::Listening => return process,
                Started::Exited if process.log_from(from).contains("Address already in use") => {
                    config = config.on_new_ports();
                }
                Started::Exited => return process,
            }
        }
        panic!(
            "{}: a port of its was taken at each of its {STARTS} starts; its log:\n{}",
            config.base,
            std::fs::read_to_string(log).unwrap_or_default()
        )
    }

    /// Waits until it listens on its API's port, or exits; fails once `LISTEN_WITHIN` has passed. It binds its port
    /// right after it logs `migrated`; an answer there counts once it still runs a second after it, since another
    /// process that took the port answers too, and this one then exits at its bind. `from` is where its log began.
    async fn listening(&mut self, from: u64) -> Started {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        let start = Instant::now();
        loop {
            if self.child.try_wait().unwrap().is_some() {
                return Started::Exited;
            }
            if self.log_from(from).contains("\"migrated\"")
                && client
                    .get(format!("{}/v1/live", self.base))
                    .send()
                    .await
                    .is_ok()
            {
                tokio::time::sleep(Duration::from_secs(1)).await;
                return match self.child.try_wait().unwrap() {
                    Some(_) => Started::Exited,
                    None => Started::Listening,
                };
            }
            assert!(
                start.elapsed() <= LISTEN_WITHIN,
                "{}: not listening within {LISTEN_WITHIN:?}, and still running; its log:\n{}",
                self.base,
                self.log_from(from)
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Its log from byte `from` on.
    fn log_from(&self, from: u64) -> String {
        let log = self.log();
        log.get(usize::try_from(from).unwrap_or(usize::MAX)..)
            .unwrap_or_default()
            .to_owned()
    }

    /// `olobook-indexer run` started with `config` and `env`, its output appended to `log`.
    fn spawn(config: &Config, env: &[(&str, &str)], log: &Path) -> Process {
        let out = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(log)
            .unwrap();
        let mut command = Command::new(BINARY);
        command
            .arg("run")
            .env("OLOBOOK_CONFIG", &config.text)
            .env_remove("OLOBOOK_FAULT")
            .env_remove("OLOBOOK_FAULT_ARMED")
            .env_remove("OLOBOOK_VERSION")
            .stdin(Stdio::null())
            .stdout(out.try_clone().unwrap())
            .stderr(out);
        for (name, value) in env {
            command.env(name, value);
        }
        Process {
            child: command.spawn().unwrap(),
            base: config.base.clone(),
            metrics: config.metrics.clone(),
            log: log.to_owned(),
        }
    }

    /// Its process id: what the local object store's `writes.log` names a write's process by.
    pub(crate) fn pid(&self) -> u32 {
        self.child.id()
    }

    /// SIGKILL, and its exit.
    pub(crate) fn kill(&mut self) {
        self.child.kill().ok();
        self.child.wait().ok();
    }

    /// SIGTERM, and its exit status within 60 s.
    pub(crate) async fn terminate(&mut self) -> ExitStatus {
        self.signal_term();
        let pid = self.child.id();
        self.exited(Duration::from_secs(60))
            .await
            .unwrap_or_else(|| panic!("{pid} did not stop on SIGTERM"))
    }

    /// SIGTERM, not waiting for its exit: a process with a `stop_delay_ms` goes on that long (SYNC.md 7.6), and a
    /// writer then hands over first (7.8).
    pub(crate) fn signal_term(&self) {
        let pid = self.child.id().to_string();
        let sent = Command::new("kill").args(["-TERM", &pid]).status().unwrap();
        assert!(sent.success(), "kill -TERM {pid}");
    }

    /// Stops it (SIGSTOP) until `resume`: what the chain does meanwhile it sees at its next round as one change.
    pub(crate) fn pause(&self) {
        let pid = self.child.id().to_string();
        let sent = Command::new("kill").args(["-STOP", &pid]).status().unwrap();
        assert!(sent.success(), "kill -STOP {pid}");
    }

    /// Lets it run on after `pause` (SIGCONT).
    pub(crate) fn resume(&self) {
        let pid = self.child.id().to_string();
        let sent = Command::new("kill").args(["-CONT", &pid]).status().unwrap();
        assert!(sent.success(), "kill -CONT {pid}");
    }

    /// Its exit status, once it exits within `within`.
    pub(crate) async fn exited(&mut self, within: Duration) -> Option<ExitStatus> {
        let polls = within.as_millis() / 50;
        for _ in 0..polls {
            if let Some(status) = self.child.try_wait().unwrap() {
                return Some(status);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        None
    }

    /// Fails when it has exited: a wait for what it does would never end.
    pub(crate) fn running(&mut self, what: &str) {
        if let Some(status) = self.child.try_wait().unwrap() {
            panic!(
                "{what}: the process exited ({status}); its log:\n{}",
                self.log()
            );
        }
    }

    /// Its log so far.
    pub(crate) fn log(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        self.kill();
    }
}

/// Whether a process aborted at a fault point (SIGABRT).
pub(crate) fn aborted(status: ExitStatus) -> bool {
    use std::os::unix::process::ExitStatusExt;
    status.signal() == Some(6)
}

/// The lines of a JSON log whose `fields.message` is `message`.
pub(crate) fn logged(log: &str, message: &str) -> Vec<Value> {
    log.lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|line| line.pointer("/fields/message").and_then(Value::as_str) == Some(message))
        .collect()
}

/// The seconds since its day began of an RFC 3339 time in UTC, as the log writes it: `...T10:11:12.345Z`.
pub(crate) fn seconds_of_day(timestamp: &str) -> f64 {
    let (_, time) = timestamp.split_once('T').unwrap();
    let parts: Vec<f64> = time
        .trim_end_matches('Z')
        .split(':')
        .map(|part| part.parse().unwrap())
        .collect();
    parts[0] * 3_600.0 + parts[1] * 60.0 + parts[2]
}

/// The seconds from `from` to `to`, two of `seconds_of_day`'s, across midnight too.
pub(crate) fn seconds_between(from: f64, to: f64) -> f64 {
    (to - from).rem_euclid(86_400.0)
}

/// A GET's status and JSON body (null when it has none or the process does not answer).
pub(crate) async fn get(url: &str) -> (u16, Value) {
    match reqwest::get(url).await {
        Ok(response) => {
            let status = response.status().as_u16();
            let body = response.bytes().await.unwrap_or_default();
            (status, serde_json::from_slice(&body).unwrap_or(Value::Null))
        }
        Err(_) => (0, Value::Null),
    }
}

/// How long a wait goes on without progress before it fails. A run that load slows down still advances and is waited
/// for, however long it takes; one that stopped fails within this much wall-clock time.
pub(crate) const STALL: Duration = Duration::from_secs(60);

/// A wait's progress by the wall clock: the highest value it has seen, and when it first saw it. A value above every
/// earlier one is progress; a wait whose target is fixed can make it only so many times, so it ends. A read that failed
/// is no progress, and the wait that stalls says how its last read failed.
pub(crate) struct Progress<T> {
    what: String,
    best: Option<T>,
    since: Instant,
    failed: Option<String>,
}

impl<T: Ord + Debug> Progress<T> {
    /// A wait for `what`.
    pub(crate) fn new(what: impl Into<String>) -> Progress<T> {
        Progress {
            what: what.into(),
            best: None,
            since: Instant::now(),
            failed: None,
        }
    }

    /// Notes `value`; fails once `STALL` has passed since the last progress.
    pub(crate) fn note(&mut self, value: T) {
        self.failed = None;
        if self.best.as_ref().is_none_or(|best| value > *best) {
            self.best = Some(value);
            self.since = Instant::now();
            return;
        }
        self.stalled();
    }

    /// Notes a read that failed, as `why`: no progress; fails once `STALL` has passed since the last progress.
    pub(crate) fn failed(&mut self, why: impl Into<String>) {
        self.failed = Some(why.into());
        self.stalled();
    }

    fn stalled(&self) {
        let stalled = self.since.elapsed();
        assert!(
            stalled <= STALL,
            "{}: no progress for {stalled:?}, last {:?}{}",
            self.what,
            self.best,
            (self.failed.as_ref())
                .map_or_else(String::new, |why| format!(", the last read failed: {why}"))
        );
    }
}

/// The deployment's committed cursor block, none before its first commit; the database's error when the read fails.
async fn cursor_block(db: &TestDb) -> Result<Option<i64>, sqlx::Error> {
    sqlx::query_scalar("SELECT block_number FROM chain_cursor")
        .fetch_optional(&db.pool)
        .await
}

/// Waits until the deployment's committed cursor is at `block`, while it advances (`STALL`).
pub(crate) async fn wait_for_cursor(db: &TestDb, block: u64) {
    let target = Some(i64::try_from(block).unwrap());
    let mut progress = Progress::new(format!("the cursor on its way to block {block}"));
    loop {
        match cursor_block(db).await {
            Ok(at) if at == target => return,
            Ok(at) => progress.note(at),
            Err(error) => progress.failed(error.to_string()),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// `wait_for_cursor` for the process that moves the cursor: its exit fails the wait at once.
pub(crate) async fn wait_for_cursor_of(process: &mut Process, db: &TestDb, block: u64) {
    let target = Some(i64::try_from(block).unwrap());
    let mut progress = Progress::new(format!("the cursor on its way to block {block}"));
    loop {
        let at = match cursor_block(db).await {
            Ok(at) if at == target => return,
            Ok(at) => {
                progress.note(at);
                format!("{at:?}")
            }
            Err(error) => {
                let why = error.to_string();
                progress.failed(why.clone());
                format!("unread ({why})")
            }
        };
        process.running(&format!("the cursor at {at} on its way to block {block}"));
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The JSON body of `url`'s answer when it is 200; else how the request failed: the status and body, or the error.
pub(crate) async fn read(url: &str) -> Result<Value, String> {
    match reqwest::get(url).await {
        Ok(response) => {
            let status = response.status().as_u16();
            let body = response.bytes().await.map_err(|e| e.to_string())?;
            let value = serde_json::from_slice(&body).unwrap_or(Value::Null);
            if status == 200 {
                Ok(value)
            } else {
                Err(format!("{url} answered {status}: {value}"))
            }
        }
        Err(error) => Err(format!("{url}: {error}")),
    }
}

/// Waits until the process at `base` serves the chain at `block`, while what it serves advances (`STALL`).
pub(crate) async fn wait_for_synced(base: &str, block: u64) {
    wait_for_synced_of(base, 0, block).await;
}

/// [`wait_for_synced`] for its deployment `index` in the config's order.
pub(crate) async fn wait_for_synced_of(base: &str, index: usize, block: u64) {
    let mut progress = Progress::new(format!(
        "{base} on its way to block {block} of chain {index}"
    ));
    loop {
        match read(&format!("{base}/v1/info")).await {
            Ok(info) => {
                let synced = info
                    .pointer(&format!("/chains/{index}/syncedBlock"))
                    .and_then(Value::as_u64);
                if synced == Some(block) {
                    return;
                }
                progress.note(synced);
            }
            Err(why) => progress.failed(why),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Waits until the process's confirmed block is `block` (API.md 1.3, `finalizedBlock`): once the chain stops, a writer
/// in the live mode moves it to the chain's finalized block on its own, at the next read of its timer (SYNC.md 3.4).
pub(crate) async fn wait_for_finalized(base: &str, block: u64) {
    let mut progress = Progress::new(format!(
        "{base}'s confirmed block on its way to block {block}"
    ));
    loop {
        match read(&format!("{base}/v1/info")).await {
            Ok(info) => {
                let finalized = info
                    .pointer("/chains/0/finalizedBlock")
                    .and_then(Value::as_u64);
                if finalized == Some(block) {
                    return;
                }
                progress.note(finalized);
            }
            Err(why) => progress.failed(why),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The blocks the process's live mode took, fetched on their own (SYNC.md 9,
/// `olobook_live_blocks_total{reason="fetched"}`), from its metrics endpoint `url` (`Options::metrics`).
pub(crate) async fn live_blocks(url: Option<&str>) -> f64 {
    let url = url.expect("the metrics endpoint");
    let rendered = reqwest::get(url).await.unwrap().text().await.unwrap();
    let series = "olobook_live_blocks_total{chain=\"31337\",reason=\"fetched\"}";
    rendered
        .lines()
        .find_map(|line| line.strip_prefix(series)?.trim().parse().ok())
        .unwrap_or(0.0)
}

/// Waits until [`live_blocks`] is `blocks`, at most 30 s: a block is counted once its commit is published, so the
/// count trails the published view a moment. The count then.
pub(crate) async fn until_live_blocks(url: Option<&str>, blocks: u64) -> f64 {
    let expected = f64::from(u32::try_from(blocks).unwrap());
    let start = std::time::Instant::now();
    loop {
        let taken = live_blocks(url).await;
        if Some(taken) == Some(expected) || start.elapsed() > Duration::from_secs(30) {
            return taken;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Waits until the process has logged `message`: its exit fails the wait at once, and so does `STALL` without the line
/// (a log line is no progress to measure).
pub(crate) async fn wait_logged(process: &mut Process, message: &str) -> Value {
    let mut progress = Progress::new(format!("the log line {message:?}"));
    loop {
        if let Some(line) = logged(&process.log(), message).into_iter().next() {
            return line;
        }
        progress.note(());
        process.running(&format!("waiting for the log line {message:?}"));
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The chain while the processes at `live` follow it, step by step: a transaction is sent only once every one of them
/// serves the chain's head, so each step's block is a batch of its own with its balance reads (SYNC.md 5.1). The reason
/// is the test chain's: anvil (Foundry 1.8.5), asked for a read pinned by the hash of its newest block while it mines
/// the next one, can answer with the state after that next block, which a node never does; a live writer's balance
/// reads at its batch's last block would then see the next step's transaction and report a mismatch (ACCEPTANCE.md 1).
/// An empty block leaves the state as it was, so it is mined without waiting; an `eth_call` at the head can then see
/// its block number and timestamp, which no balance read depends on. With no live process it is the chain as it is.
pub(crate) struct Stepwise<'a> {
    pub(crate) anvil: &'a Anvil,
    live: Vec<String>,
}

impl<'a> Stepwise<'a> {
    /// `anvil` followed by the processes at `live`.
    pub(crate) fn new(anvil: &'a Anvil, live: &[&str]) -> Stepwise<'a> {
        Stepwise {
            anvil,
            live: live.iter().map(|base| (*base).to_owned()).collect(),
        }
    }

    /// `anvil` with no live process.
    pub(crate) fn alone(anvil: &'a Anvil) -> Stepwise<'a> {
        Stepwise::new(anvil, &[])
    }

    /// From now on followed by the processes at `live`: those that started, less those that stopped.
    pub(crate) fn follow(&mut self, live: &[&str]) {
        self.live = live.iter().map(|base| (*base).to_owned()).collect();
    }

    /// Waits until every live process serves the head; a wait that ends without it fails the test.
    pub(crate) async fn caught_up(&self) {
        if self.live.is_empty() {
            return;
        }
        let head = self.anvil.head().await;
        for base in &self.live {
            wait_for_synced(base, head).await;
        }
    }

    /// Sends a step's transaction once the live processes caught up; its receipt.
    pub(crate) async fn send(&self, step: &Value) -> Value {
        self.caught_up().await;
        self.anvil.send(step).await
    }

    /// Mines `blocks` empty blocks.
    pub(crate) async fn mine(&self, blocks: u64) {
        self.anvil.mine(blocks).await;
    }
}

/// `/events` after `block` of `hash` under `generation` (API.md 4.2): the answer's status and the numbers of the blocks
/// it carries.
pub(crate) async fn events_after(
    base: &str,
    (block, hash, generation): (u64, &str, i64),
) -> (u16, Vec<u64>) {
    let (status, body) = get(&format!(
        "{base}/v1/31337/events?after={block}&hash={hash}&generation={generation}"
    ))
    .await;
    let blocks = body["blocks"]
        .as_array()
        .map(|blocks| {
            blocks
                .iter()
                .map(|m| m["number"].as_u64().unwrap())
                .collect()
        })
        .unwrap_or_default();
    (status, blocks)
}

/// Waits until the process at `base` answers `/v1/info` with `role`.
pub(crate) async fn wait_for_role(base: &str, role: &str) {
    for _ in 0..1_200 {
        let (_, info) = get(&format!("{base}/v1/info")).await;
        if info.pointer("/service/role").and_then(Value::as_str) == Some(role) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("{base} never became the {role}");
}

/// A fresh directory for a scenario's files.
pub(crate) fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("olobook-{name}-{}", std::process::id()));
    std::fs::remove_dir_all(&dir).ok();
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// A local store and a local P-256 signing key under `dir` (ACCEPTANCE.md 1); the key's public PEM.
pub(crate) fn store_and_key(dir: &Path, seed: u8) -> String {
    use p256::pkcs8::{EncodePrivateKey, EncodePublicKey, LineEnding};
    std::fs::create_dir_all(dir.join("store")).unwrap();
    let key = p256::ecdsa::SigningKey::from_slice(&[seed; 32]).unwrap();
    std::fs::write(
        dir.join("key.pem"),
        key.to_pkcs8_pem(LineEnding::LF).unwrap().as_bytes(),
    )
    .unwrap();
    key.verifying_key()
        .to_public_key_pem(LineEnding::LF)
        .unwrap()
}

/// Serves the files under `root` over HTTP on the loopback, as a bucket's distribution does; the base URL.
pub(crate) async fn serve_files(root: PathBuf) -> String {
    use axum::extract::{Path as Key, State};
    use axum::http::StatusCode;
    use axum::response::IntoResponse;
    async fn file(State(root): State<Arc<PathBuf>>, Key(key): Key<String>) -> impl IntoResponse {
        match tokio::fs::read(root.join(key)).await {
            Ok(bytes) => (StatusCode::OK, bytes).into_response(),
            Err(_) => StatusCode::NOT_FOUND.into_response(),
        }
    }
    let app = axum::Router::new()
        .route("/{*key}", axum::routing::get(file))
        .with_state(Arc::new(root));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    base
}
