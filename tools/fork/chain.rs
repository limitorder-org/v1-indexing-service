//! The forked chain of the fork test (VERIFICATION.md 6, steps 1 and 2): an anvil node forked from a mainnet at a
//! recent block, with a deployment's book, router and factories (tools/deployments.rs) and the real tokens of its
//! markets on it; the book's own words read from it (its markets, tokens, owner and listing fee); and transactions sent
//! from anvil's funded accounts and from accounts it impersonates (a token's holder, the book's owner).

use alloy_primitives::{Address, U256, keccak256};
use serde_json::{Value, json};
use std::fs::OpenOptions;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use super::actions::{Abi, Tx, abi_call};
use super::deployments::{Deployments, path};
pub(crate) use super::deployments::{ForkDeployment as Deployment, Holders, Snapshot};

/// Each request's timeout: anvil answers a fork's reads from its upstream provider.
const REQUEST: Duration = Duration::from_secs(120);

/// The acceptance chain's holder search, Ethereum's (tools/deployments.example.toml).
const HOLDERS: Holders = Holders {
    windows: (10, 500),
    reach: 10_000,
};

/// The deployment `name`: the acceptance chain's (`acceptance`, below), or one of the deployments file's
/// (tools/deployments.rs), its contracts and their start blocks, its tokens, price and holder search, and the store's
/// published snapshot of it when it starts from one.
pub(crate) fn deployment(name: &str) -> Deployment {
    if name == "acceptance" {
        let token = std::env::var("OLOBOOK_FORK_NEW_TOKEN")
            .unwrap_or_else(|_| panic!("OLOBOOK_FORK_NEW_TOKEN is not set"));
        return acceptance(address(&token));
    }
    let file = Deployments::read(&path()).unwrap_or_else(|e| panic!("{e}"));
    file.fork(name).unwrap_or_else(|e| panic!("{e}"))
}

/// The public key of the deployments file's store of published snapshots, which verifies the manifest that
/// `OLOBOOK_FORK_SNAPSHOT` names (STATE.md 8.5).
pub(crate) fn snapshot_pubkey() -> String {
    let file = Deployments::read(&path()).unwrap_or_else(|e| panic!("{e}"));
    let store = file.store().unwrap_or_else(|| {
        panic!("OLOBOOK_FORK_SNAPSHOT needs the [snapshots] table's key in the deployments file")
    });
    store.pubkey.clone()
}

fn address(text: &str) -> Address {
    text.parse().unwrap()
}

/// The acceptance chain's deployment (tests/acceptance/fixtures/deployment.json), with `new_token` deployed on it,
/// which the book has not registered (`tools/fork/run.sh acceptance` gives it as `OLOBOOK_FORK_NEW_TOKEN`).
pub(crate) fn acceptance(new_token: Address) -> Deployment {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/acceptance/fixtures/deployment.json"
    );
    let dep: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let source = |name: &str| {
        (
            address(dep[name].as_str().unwrap()),
            dep["startBlocks"][name].as_u64().unwrap(),
        )
    };
    Deployment {
        chain_id: dep["chainId"].as_u64().unwrap(),
        name: "acceptance".to_owned(),
        book: source("book"),
        router: source("router"),
        broker_factory: source("brokerFactory"),
        flip_factory: source("flipFactory"),
        wrapped_native: address(dep["weth"].as_str().unwrap()),
        new_tokens: vec![new_token],
        // about 2,123 QUOTE a WETH, as the scenarios' ticks are (params.json)
        price: (212_300, -2),
        holders: HOLDERS,
        snapshot: None,
    }
}

/// A JSON-RPC request to `url`; its result, or the error's message.
pub(crate) async fn request(
    client: &reqwest::Client,
    url: &str,
    method: &str,
    params: Value,
) -> Result<Value, String> {
    let body = json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params });
    let response = client
        .post(url)
        .header("content-type", "application/json")
        .body(body.to_string())
        .timeout(REQUEST)
        .send()
        .await
        .map_err(|e| format!("{method}: {}", e.without_url()))?;
    let bytes = response
        .bytes()
        .await
        .map_err(|e| format!("{method}: {}", e.without_url()))?;
    let answer: Value = serde_json::from_slice(&bytes).map_err(|e| format!("{method}: {e}"))?;
    match answer.get("error") {
        Some(error) => Err(format!("{method}: {error}")),
        None => Ok(answer["result"].clone()),
    }
}

pub(crate) fn quantity(value: &Value) -> u64 {
    u64::from_str_radix(value.as_str().unwrap().trim_start_matches("0x"), 16).unwrap()
}

fn hex(bytes: &[u8]) -> String {
    format!("0x{}", alloy_primitives::hex::encode(bytes))
}

/// `line` with each URL in it but a loopback one (`http://127.0.0.1`, `http://localhost`, the proxy's and the fork's)
/// replaced by `<redacted>`: anvil's log quotes the provider's errors, and one may name a link of the provider's, which
/// the run's directory must not hold (README.md, "The provider's URL").
fn redacted(line: &str) -> String {
    let mut out = String::with_capacity(line.len());
    let mut rest = line;
    loop {
        // ASCII lowercase keeps every byte where it is
        let lower = rest.to_ascii_lowercase();
        let Some(at) = [lower.find("http://"), lower.find("https://")]
            .into_iter()
            .flatten()
            .min()
        else {
            break;
        };
        out.push_str(&rest[..at]);
        let url = &rest[at..];
        let end = url
            .find(|c: char| c.is_whitespace() || "\"'<>()\\,".contains(c))
            .unwrap_or(url.len());
        let link = url[..end].to_ascii_lowercase();
        let loopback = ["http://127.0.0.1", "http://localhost"].iter().any(|own| {
            link.strip_prefix(own)
                .is_some_and(|after| after.is_empty() || after.starts_with([':', '/']))
        });
        out.push_str(if loopback { &url[..end] } else { "<redacted>" });
        rest = &url[end..];
    }
    out.push_str(rest);
    out
}

/// The provider's finalized block: the fork's default block, whose state the provider still serves.
pub(crate) async fn upstream_finalized(upstream: &str) -> u64 {
    let client = reqwest::Client::new();
    let block = request(
        &client,
        upstream,
        "eth_getBlockByNumber",
        json!(["finalized", false]),
    )
    .await
    .unwrap_or_else(|e| panic!("the provider's finalized block: {e}"));
    quantity(&block["number"])
}

/// A loopback JSON-RPC proxy of `upstream`, for the life of the process: its URL.
async fn upstream_proxy(upstream: String) -> String {
    use axum::extract::State;
    use std::sync::Arc;
    async fn forward(
        State(upstream): State<Arc<(reqwest::Client, String)>>,
        body: String,
    ) -> axum::response::Response {
        let (client, url) = &*upstream;
        let sent = client
            .post(url)
            .header("content-type", "application/json")
            .body(body)
            .timeout(REQUEST)
            .send()
            .await;
        let (status, bytes) = match sent {
            Ok(response) => (
                response.status().as_u16(),
                response.bytes().await.unwrap_or_default().to_vec(),
            ),
            Err(error) => (502, error.without_url().to_string().into_bytes()),
        };
        axum::response::Response::builder()
            .status(status)
            .header("content-type", "application/json")
            .body(axum::body::Body::from(bytes))
            .unwrap()
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let app = axum::Router::new()
        .route("/", axum::routing::post(forward))
        .with_state(Arc::new((reqwest::Client::new(), upstream)));
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    url
}

/// The anvil node forked from the provider, killed on `Drop`.
pub(crate) struct Fork {
    child: Child,
    pub(crate) url: String,
    client: reqwest::Client,
}

impl Fork {
    /// Forks the provider at `upstream` at `block`, its finalized block `2 × slots` below its head as on the
    /// acceptance chain, automine off, its output in `log` with every URL but a loopback one redacted (`redacted`).
    /// Anvil reaches the provider through a loopback proxy of this process, so the provider's URL, which may hold its
    /// key, is on no command line and in no log: anvil knows the proxy's alone.
    pub(crate) async fn start(upstream: &str, block: u64, slots: u64, log: &Path) -> Fork {
        let proxy = upstream_proxy(upstream.to_owned()).await;
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let mut child = Command::new("anvil")
            .args([
                "--fork-url",
                &proxy,
                "--fork-block-number",
                &block.to_string(),
                "--port",
                &port.to_string(),
                "--slots-in-an-epoch",
                &slots.to_string(),
            ])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap_or_else(|e| panic!("anvil did not start: {e}"));
        std::fs::File::create(log).unwrap();
        let streams: [Box<dyn Read + Send>; 2] = [
            Box::new(child.stdout.take().unwrap()),
            Box::new(child.stderr.take().unwrap()),
        ];
        for stream in streams {
            let mut out = OpenOptions::new().append(true).open(log).unwrap();
            // read to the end whatever a write does, so that anvil never blocks on a full pipe
            std::thread::spawn(move || {
                let mut reader = BufReader::new(stream);
                let mut line = Vec::new();
                while reader
                    .read_until(b'\n', &mut line)
                    .is_ok_and(|read| read > 0)
                {
                    let text = redacted(&String::from_utf8_lossy(&line));
                    out.write_all(text.as_bytes()).ok();
                    line.clear();
                }
            });
        }
        let fork = Fork {
            child,
            url: format!("http://127.0.0.1:{port}"),
            client: reqwest::Client::new(),
        };
        for _ in 0..600 {
            if fork.try_call("eth_chainId", json!([])).await.is_ok() {
                fork.call::<Value>("evm_setAutomine", json!([false])).await;
                return fork;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("the fork never answered");
    }

    pub(crate) async fn try_call(&self, method: &str, params: Value) -> Result<Value, String> {
        request(&self.client, &self.url, method, params).await
    }

    pub(crate) async fn call<R: serde::de::DeserializeOwned>(
        &self,
        method: &str,
        params: Value,
    ) -> R {
        let value = self
            .try_call(method, params)
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        serde_json::from_value(value).unwrap()
    }

    /// The storage word of `contract` at `slot`, at the head.
    pub(crate) async fn storage(&self, contract: Address, slot: alloy_primitives::B256) -> U256 {
        let word: String = self
            .call(
                "eth_getStorageAt",
                json!([format!("{contract:#x}"), format!("{slot:#x}"), "latest"]),
            )
            .await;
        word.parse().unwrap()
    }

    /// A view of `signature` at `to` answering one word.
    pub(crate) async fn word(&self, to: Address, signature: &str, args: Vec<Abi>) -> U256 {
        let data = abi_call(signature, args);
        let call = json!([{ "to": format!("{to:#x}"), "data": hex(&data) }, "latest"]);
        let answer = (self.try_call("eth_call", call).await)
            .unwrap_or_else(|e| panic!("{signature} at {to:#x}: {e}"));
        let answer = alloy_primitives::hex::decode(answer.as_str().unwrap()).unwrap();
        U256::from_be_slice(&answer[..32])
    }

    /// The fork's finalized block (`eth_getBlockByNumber("finalized")`).
    pub(crate) async fn finalized(&self) -> u64 {
        let block: Value = self
            .call("eth_getBlockByNumber", json!(["finalized", false]))
            .await;
        quantity(&block["number"])
    }

    pub(crate) async fn head(&self) -> (u64, String) {
        let block: Value = self
            .call("eth_getBlockByNumber", json!(["latest", false]))
            .await;
        (
            quantity(&block["number"]),
            block["hash"].as_str().unwrap().to_owned(),
        )
    }

    /// The next `CREATE` address of `creator`.
    pub(crate) async fn next_created(&self, creator: Address) -> Address {
        let nonce: Value = self
            .call(
                "eth_getTransactionCount",
                json!([format!("{creator:#x}"), "latest"]),
            )
            .await;
        super::actions::created(creator, quantity(&nonce))
    }

    /// Sends `txs` (each with its native value), mines them in one block, and returns each one's success.
    pub(crate) async fn mine(&self, txs: &[(Tx, U256)]) -> Vec<bool> {
        let mut hashes = Vec::new();
        for (tx, value) in txs {
            let mut json = tx.json();
            json["value"] = json!(format!("{value:#x}"));
            let hash: String = self.call("eth_sendTransaction", json!([json])).await;
            hashes.push(hash);
        }
        let _: Value = self.call("evm_mine", json!([])).await;
        let mut ok = Vec::new();
        for hash in hashes {
            let receipt: Value = self.call("eth_getTransactionReceipt", json!([hash])).await;
            ok.push(receipt["status"] == "0x1");
        }
        ok
    }

    /// Lets the node send transactions as `who`, with gas money.
    pub(crate) async fn impersonate(&self, who: Address) {
        let who = format!("{who:#x}");
        let _: Value = self.call("anvil_impersonateAccount", json!([who])).await;
        let _: Value = self
            .call("anvil_setBalance", json!([who, "0x56bc75e2d63100000"]))
            .await;
    }

    /// A holder of `token` with at least `need`: the largest balance among the recipients of its latest `Transfer`s,
    /// read back from the head in windows that start small and double, as far as `holders` says. Never `book`: its
    /// tokens back its accounts, and a transfer out of it is one of the book's own (EVENTS.md 2, F9), which the
    /// scenario's funding is not; a window may hold no recipient but the book (on the acceptance chain, the latest).
    pub(crate) async fn holder(
        &self,
        token: Address,
        need: U256,
        (book, holders): (Address, Holders),
    ) -> Address {
        let (head, _) = self.head().await;
        let transfer = keccak256(b"Transfer(address,address,uint256)");
        let mut best = (U256::ZERO, Address::ZERO);
        let (mut span, widest) = holders.windows;
        let (mut next, mut read) = (Some(head), 0);
        while let Some(to) = next
            && read < holders.reach
        {
            let from = to.saturating_sub(span - 1);
            (next, read, span) = (
                from.checked_sub(1),
                read + to - from + 1,
                widest.min(2 * span),
            );
            let filter = json!({
                "address": format!("{token:#x}"),
                "topics": [format!("{transfer:#x}")],
                "fromBlock": format!("{from:#x}"),
                "toBlock": format!("{to:#x}"),
            });
            let logs: Vec<Value> = self.call("eth_getLogs", json!([filter])).await;
            for log in logs.iter().rev().take(40) {
                let Some(topic) = log["topics"].get(2).and_then(Value::as_str) else {
                    continue;
                };
                let recipient =
                    Address::from_slice(&alloy_primitives::hex::decode(topic).unwrap()[12..]);
                if recipient == book {
                    continue;
                }
                let balance = self
                    .word(token, "balanceOf(address)", vec![Abi::address(recipient)])
                    .await;
                if balance > best.0 {
                    best = (balance, recipient);
                }
            }
            if best.0 >= need {
                return best.1;
            }
        }
        panic!("no holder of {token:#x} with {need} among its latest transfers");
    }
}

impl Drop for Fork {
    fn drop(&mut self) {
        if let Err(error) = self.child.kill().and_then(|()| self.child.wait().map(drop)) {
            eprintln!("anvil did not stop: {error}");
        }
    }
}
