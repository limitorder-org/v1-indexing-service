//! The acceptance chain (ACCEPTANCE.md 1): a fresh anvil with the frozen prologue of `tests/acceptance/fixtures/`
//! loaded (`anvil_loadState`), its blocks a fixed `blockTime` apart and final `finalLag` (2 x `slotsInAnEpoch`)
//! blocks behind the head, as `tools/chain/generate.sh` ran it; and the scenarios' transactions (`steps.json`),
//! replayed by label with `eth_sendTransaction` from anvil's unlocked accounts. Without anvil the test is skipped,
//! unless `OLOBOOK_REQUIRE_ANVIL=1` (as `scripts/check.sh` sets it), which makes it fail (CONTRIBUTING.md R28).

use olobook_indexer::rpc::provider::Provider;
use olobook_indexer::rpc::transport::HttpTransport;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Once;
use std::time::Duration;

/// Every transaction's gas limit: the same as the generator's (tools/chain/replay.py), so nothing is estimated.
const GAS: u64 = 5_000_000;

/// How long a started anvil may take to answer, on a machine whose load slows it down.
const ANSWER_WITHIN: Duration = Duration::from_secs(60);

/// How many times anvil is started, each on a new port: one that exits before it answers lost its port to another
/// process between the port's choice and its bind.
const STARTS: u32 = 5;

/// How long a sent transaction may take to be mined, anvil mining it at once on a machine whose load slows it down.
const MINED_WITHIN: Duration = Duration::from_secs(60);

/// How a started anvil did not come to answer.
enum NotAnswering {
    /// It exited first, with this status.
    Exited(std::process::ExitStatus),
    /// It still ran when `ANSWER_WITHIN` had passed.
    TimedOut,
}

/// The fixture files.
pub(crate) struct Fixture {
    /// Their directory: the acceptance chain's, or another frozen chain made the same way (the attribution harness's,
    /// VERIFICATION.md 2).
    dir: PathBuf,
    pub(crate) params: Value,
    pub(crate) deployment: Value,
    steps: BTreeMap<String, Value>,
    pub(crate) logs: Value,
}

impl Fixture {
    pub(crate) fn load() -> Fixture {
        Fixture::load_from(&fixtures())
    }

    /// The fixture in `dir`: its `params.json` and `deployment.json`, and its `steps.json` and `logs.json` when it has
    /// them (a chain with no scripted steps has neither).
    pub(crate) fn load_from(dir: &Path) -> Fixture {
        let read = |name: &str| -> Option<Value> {
            let path = dir.join(name);
            let text = std::fs::read_to_string(&path).ok()?;
            Some(serde_json::from_str(&text).unwrap_or_else(|e| panic!("{}: {e}", path.display())))
        };
        let required = |name: &str| {
            read(name).unwrap_or_else(|| panic!("{}: missing", dir.join(name).display()))
        };
        let steps = read("steps.json")
            .map(|steps| {
                (steps.as_array().unwrap().iter())
                    .map(|s| (s["label"].as_str().unwrap().to_owned(), s.clone()))
                    .collect()
            })
            .unwrap_or_default();
        Fixture {
            dir: dir.to_owned(),
            params: required("params.json"),
            deployment: required("deployment.json"),
            steps,
            logs: read("logs.json").unwrap_or(Value::Null),
        }
    }

    /// The transaction a scenario step sends.
    pub(crate) fn step(&self, label: &str) -> &Value {
        self.steps
            .get(label)
            .unwrap_or_else(|| panic!("no step {label} in steps.json"))
    }

    /// The name deployment.json gives `address` (a contract or an actor), or the address itself.
    pub(crate) fn name_of(&self, address: &str) -> String {
        let address = address.to_lowercase();
        let named = |map: &Value| {
            map.as_object().and_then(|o| {
                o.iter()
                    .find(|(_, v)| v.as_str() == Some(address.as_str()))
                    .map(|(k, _)| k.clone())
            })
        };
        named(&self.deployment)
            .or_else(|| named(&self.deployment["actors"]))
            .unwrap_or(address)
    }

    /// The last block of the chain the fixture froze, as its generator recorded it (tools/chain/generate.sh: one
    /// transaction a block from block 1).
    pub(crate) fn prologue_last_block(&self) -> u64 {
        self.deployment["prologueLastBlock"].as_u64().unwrap()
    }
}

pub(crate) fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/acceptance/fixtures")
}

pub(crate) fn expected() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/acceptance/expected")
}

/// A running anvil with the prologue loaded, killed on `Drop`.
pub(crate) struct Anvil {
    child: Child,
    /// Its JSON-RPC address.
    pub(crate) url: String,
    pub(crate) rpc: Provider<HttpTransport>,
    /// The file its stderr goes to.
    stderr: PathBuf,
}

impl Anvil {
    /// Its WebSocket address: anvil serves `eth_subscribe` on its JSON-RPC port.
    pub(crate) fn ws_url(&self) -> String {
        self.url.replacen("http://", "ws://", 1)
    }

    /// A new chain at the prologue's last block; none (the test skips) when anvil is missing and not required. Each
    /// start waits until anvil answers `eth_chainId`; one that exits first is started again on a new port, and a start
    /// that neither answers nor exits within `ANSWER_WITHIN`, or `STARTS` exits, fail the test with anvil's stderr.
    pub(crate) async fn start(fixture: &Fixture) -> Option<Anvil> {
        Anvil::start_on(fixture, None).await
    }

    /// [`Anvil::start`] with the chain id `chain_id` instead of anvil's own: the same prologue on another chain.
    pub(crate) async fn start_on(fixture: &Fixture, chain_id: Option<u64>) -> Option<Anvil> {
        static PROVIDER: Once = Once::new();
        PROVIDER.call_once(|| {
            rustls::crypto::ring::default_provider()
                .install_default()
                .unwrap();
        });
        let mut exits = Vec::new();
        for _ in 0..STARTS {
            let mut anvil = Anvil::spawn(fixture, chain_id)?;
            match anvil.answering().await {
                Ok(()) => return Some(anvil.loaded(fixture).await),
                Err(NotAnswering::Exited(status)) => {
                    exits.push(format!(
                        "{}: exited ({status}): {}",
                        anvil.url,
                        anvil.stderr()
                    ));
                }
                Err(NotAnswering::TimedOut) => panic!(
                    "anvil at {} answered no eth_chainId within {ANSWER_WITHIN:?} and still runs; its stderr: {}",
                    anvil.url,
                    anvil.stderr()
                ),
            }
        }
        panic!("anvil exited before it answered at each of its {STARTS} starts: {exits:?}")
    }

    /// Anvil started on a free port, its stderr in a file of its own; none when it is missing and not required.
    fn spawn(fixture: &Fixture, chain_id: Option<u64>) -> Option<Anvil> {
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let stderr =
            std::env::temp_dir().join(format!("olobook-anvil-{}-{port}.log", std::process::id()));
        let slots = fixture.params["anvil"]["slotsInAnEpoch"].as_u64().unwrap();
        let chain = chain_id.map(|id| ["--chain-id".to_owned(), id.to_string()]);
        let spawned = Command::new("anvil")
            .args([
                "--port",
                &port.to_string(),
                "--slots-in-an-epoch",
                &slots.to_string(),
                "--silent",
                // a fixture's state is loaded with anvil_loadState in one request, which can pass anvil's 2 MB limit
                "--no-request-size-limit",
            ])
            .args(chain.iter().flatten())
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(&stderr).unwrap())
            .spawn();
        let child = match spawned {
            Ok(child) => child,
            Err(error) if std::env::var("OLOBOOK_REQUIRE_ANVIL").as_deref() == Ok("1") => {
                panic!("anvil is required (OLOBOOK_REQUIRE_ANVIL=1) and did not start: {error}")
            }
            Err(error) => {
                eprintln!("skipped: no anvil ({error}); set OLOBOOK_REQUIRE_ANVIL=1 to fail");
                return None;
            }
        };
        let url = format!("http://127.0.0.1:{port}");
        let transport = HttpTransport::new(reqwest::Client::new(), url.parse().unwrap());
        Some(Anvil {
            child,
            url,
            rpc: Provider::new(0, transport),
            stderr,
        })
    }

    /// Waits until it answers `eth_chainId`, or exits, or `ANSWER_WITHIN` passes. An answer counts once anvil still
    /// runs a second after it: another process that took the port first answers too, and anvil then exits at its bind.
    async fn answering(&mut self) -> Result<(), NotAnswering> {
        let start = std::time::Instant::now();
        loop {
            if (self.rpc.call::<Value>("eth_chainId", json!([])).await).is_ok() {
                tokio::time::sleep(Duration::from_secs(1)).await;
                return match self.child.try_wait().unwrap() {
                    Some(status) => Err(NotAnswering::Exited(status)),
                    None => Ok(()),
                };
            }
            if let Some(status) = self.child.try_wait().unwrap() {
                return Err(NotAnswering::Exited(status));
            }
            if start.elapsed() > ANSWER_WITHIN {
                return Err(NotAnswering::TimedOut);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// What it wrote to stderr.
    fn stderr(&self) -> String {
        std::fs::read_to_string(&self.stderr).unwrap_or_default()
    }

    /// The prologue loaded into it, Multicall3 set and its block interval fixed.
    async fn loaded(self, fixture: &Fixture) -> Anvil {
        let state = std::fs::read(fixture.dir.join("chain.state.json.gz")).unwrap();
        let loaded: bool = self
            .call("anvil_loadState", json!([format!("0x{}", hex(&state))]))
            .await;
        assert!(loaded, "anvil_loadState refused the prologue");
        assert_eq!(self.head().await, fixture.prologue_last_block());
        // Multicall3's aggregate3 at its address, as on every production chain (fixtures/multicall3.json)
        let multicall: Value = serde_json::from_str(
            &std::fs::read_to_string(fixtures().join("multicall3.json")).unwrap(),
        )
        .unwrap();
        let _: Value = self
            .call(
                "anvil_setCode",
                json!([multicall["address"], multicall["runtimeCode"]]),
            )
            .await;
        let interval = fixture.params["anvil"]["blockTime"].as_u64().unwrap();
        let _: Value = self
            .call("anvil_setBlockTimestampInterval", json!([interval]))
            .await;
        self
    }

    pub(crate) async fn call<R: serde::de::DeserializeOwned>(
        &self,
        method: &str,
        params: Value,
    ) -> R {
        self.rpc
            .call(method, params)
            .await
            .unwrap_or_else(|e| panic!("{method}: {e}"))
    }

    pub(crate) async fn head(&self) -> u64 {
        let head: String = self.call("eth_blockNumber", json!([])).await;
        quantity(&head)
    }

    /// The chain's finalized block (`eth_getBlockByNumber("finalized")`).
    pub(crate) async fn finalized(&self) -> u64 {
        let block: Value = self
            .call("eth_getBlockByNumber", json!(["finalized", false]))
            .await;
        quantity(block["number"].as_str().unwrap())
    }

    /// The `eth_sendTransaction` object of a step: its sender, target and calldata, and its value and gas limit when it
    /// names them.
    fn transaction(step: &Value) -> Value {
        let mut tx = json!({ "from": step["from"], "to": step["to"], "data": step["data"], "gas": format!("{GAS:#x}") });
        for field in ["value", "gas"] {
            if !step[field].is_null() {
                tx[field] = step[field].clone();
            }
        }
        tx
    }

    /// Sends a step's transaction and returns its hash; with automine on, anvil mines it in a block of its own.
    pub(crate) async fn submit(&self, step: &Value) -> String {
        self.call("eth_sendTransaction", json!([Self::transaction(step)]))
            .await
    }

    /// Sends a step's transaction, waits for its block and returns its receipt, which must show success.
    pub(crate) async fn send(&self, step: &Value) -> Value {
        let hash = self.submit(step).await;
        self.receipt(&hash).await
    }

    /// The receipt of a mined transaction, which must have succeeded.
    pub(crate) async fn receipt(&self, hash: &str) -> Value {
        let start = std::time::Instant::now();
        while start.elapsed() <= MINED_WITHIN {
            let receipt: Value = self.call("eth_getTransactionReceipt", json!([hash])).await;
            if !receipt.is_null() {
                assert_eq!(receipt["status"], "0x1", "transaction {hash} reverted");
                return receipt;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("transaction {hash} was not mined within {MINED_WITHIN:?}")
    }

    pub(crate) async fn mine(&self, blocks: u64) {
        for _ in 0..blocks {
            let _: Value = self.call("evm_mine", json!([])).await;
        }
    }

    pub(crate) async fn automine(&self, on: bool) {
        let _: Value = self.call("evm_setAutomine", json!([on])).await;
    }

    /// A block mined every `seconds` from now on, with or without a transaction; 0 stops it.
    pub(crate) async fn interval_mining(&self, seconds: u64) {
        let _: Value = self.call("evm_setIntervalMining", json!([seconds])).await;
    }

    /// `anvil_reorg`: the newest `depth` blocks replaced by new ones, `steps` in the first of them.
    pub(crate) async fn reorg(&self, depth: u64, steps: &[&Value]) {
        let pairs: Vec<Value> = steps
            .iter()
            .map(|step| json!([Self::transaction(step), 0]))
            .collect();
        let _: Value = self.call("anvil_reorg", json!([depth, pairs])).await;
    }

    pub(crate) async fn block(&self, number: u64) -> Value {
        self.call(
            "eth_getBlockByNumber",
            json!([format!("{number:#x}"), false]),
        )
        .await
    }
}

impl Drop for Anvil {
    fn drop(&mut self) {
        if let Err(error) = self.child.kill().and_then(|()| self.child.wait().map(drop)) {
            eprintln!("anvil did not stop: {error}");
        }
    }
}

pub(crate) fn quantity(value: &str) -> u64 {
    u64::from_str_radix(value.trim_start_matches("0x"), 16).unwrap()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
