//! A JSON-RPC proxy in front of the anvil node, on a loopback port: it forwards every request and counts the
//! verification's reads (STATE.md 9.2: an `eth_call` of Multicall3 whose calls include the book's `configOf`, which
//! every pass reads for each market), and, once told to, answers them with an error SYNC.md 2.5 makes fatal (a read
//! that fails at once, as one fails after its eight retries), or holds them until told to let them pass. Other reads,
//! the batch's balances included, pass, unless it is told to hold every request (scenario H, ACCEPTANCE.md 7: the
//! writer behind it then reads no new block), or the requests that name a block by number (L9, ACCEPTANCE.md 6: held,
//! or the first answered `null` and the later ones held, until let pass). Told to, it answers the per-block fetch's
//! requests (SYNC.md 10.4: a header by its number, logs by a block's hash, a receipt) late (H10, ACCEPTANCE.md 7), or
//! every request, or holds the calls of a token's metadata (SYNC.md 5.3); or, as the upstream of a fork, answers the
//! storage slots of a token's name and symbol late.

use alloy_primitives::{U256, keccak256};
use axum::Router;
use axum::extract::State;
use axum::routing::post;
use serde_json::{Value, json};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

struct Shared {
    upstream: String,
    client: reqwest::Client,
    /// The hex of `configOf(uint32)`'s selector.
    config_of: String,
    fail: AtomicBool,
    /// Whether the verification's reads wait.
    hold: watch::Sender<bool>,
    /// Whether every request waits.
    hold_all: watch::Sender<bool>,
    reads: AtomicU32,
    /// The block whose requests by number are held, and whether its first call is answered `null` instead.
    block: Mutex<Option<(u64, bool)>>,
    /// Whether that block's requests wait.
    hold_block: watch::Sender<bool>,
    /// The requests naming that block that arrived: the first answered `null`, if so, then those held.
    named: AtomicU32,
    /// How late the per-block fetch's requests are answered, in ms.
    fetch_delay: AtomicU64,
    /// How late every request is answered, in ms.
    delay: AtomicU64,
    /// Whether the calls of a token's metadata wait.
    hold_tokens: watch::Sender<bool>,
    /// How late a contract's first two storage slots are answered, in ms.
    text_delay: AtomicU64,
}

/// The proxy; it stops when dropped.
pub(crate) struct RpcProxy {
    /// Its URL.
    pub(crate) url: String,
    shared: Arc<Shared>,
    stop: CancellationToken,
}

impl RpcProxy {
    /// A proxy of `upstream`.
    pub(crate) async fn start(upstream: &str) -> RpcProxy {
        let selector = keccak256(b"configOf(uint32)");
        let shared = Arc::new(Shared {
            upstream: upstream.to_owned(),
            client: reqwest::Client::new(),
            config_of: alloy_primitives::hex::encode(&selector[..4]),
            fail: AtomicBool::new(false),
            hold: watch::Sender::new(false),
            hold_all: watch::Sender::new(false),
            reads: AtomicU32::new(0),
            block: Mutex::new(None),
            hold_block: watch::Sender::new(false),
            named: AtomicU32::new(0),
            fetch_delay: AtomicU64::new(0),
            delay: AtomicU64::new(0),
            hold_tokens: watch::Sender::new(false),
            text_delay: AtomicU64::new(0),
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let stop = CancellationToken::new();
        let app = Router::new()
            .route("/", post(forward))
            .with_state(Arc::clone(&shared));
        let stopped = stop.clone();
        tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(async move { stopped.cancelled().await })
                .await
                .unwrap();
        });
        RpcProxy { url, shared, stop }
    }

    /// From now on the verification's reads fail (`true`) or pass.
    pub(crate) fn fail_verification(&self, fail: bool) {
        self.shared.fail.store(fail, Ordering::SeqCst);
    }

    /// From now on the verification's reads wait (`true`), counted on arrival; `false` lets them pass.
    pub(crate) fn hold_verification(&self, hold: bool) {
        self.shared.hold.send_replace(hold);
    }

    /// From now on every request waits (`true`); `false` lets them pass.
    pub(crate) fn hold_all(&self, hold: bool) {
        self.shared.hold_all.send_replace(hold);
    }

    /// From now on a token's `symbol()`, `name()` and `decimals()` (SYNC.md 5.3) wait (`true`); `false` lets them pass.
    pub(crate) fn hold_tokens(&self, hold: bool) {
        self.shared.hold_tokens.send_replace(hold);
    }

    /// From now on a contract's first two storage slots, where an acceptance token keeps its name and its symbol, are
    /// answered `delay` late; zero answers them at once.
    pub(crate) fn delay_texts(&self, delay: std::time::Duration) {
        let delay = u64::try_from(delay.as_millis()).unwrap();
        self.shared.text_delay.store(delay, Ordering::SeqCst);
    }

    /// From now on every request is answered `delay` late; zero answers them at once.
    pub(crate) fn delay_all(&self, delay: std::time::Duration) {
        let delay = u64::try_from(delay.as_millis()).unwrap();
        self.shared.delay.store(delay, Ordering::SeqCst);
    }

    /// From now on the requests that name block `number` (`eth_getBlockByNumber`) wait, a batch whole, until
    /// [`Self::let_block_pass`]; with `null_first`, the first is answered `null` for its calls naming the block, the
    /// rest of it passing, and only the later ones wait.
    pub(crate) fn hold_block(&self, number: u64, null_first: bool) {
        *self.shared.block.lock().unwrap() = Some((number, null_first));
        self.shared.named.store(0, Ordering::SeqCst);
        self.shared.hold_block.send_replace(true);
    }

    /// How many requests naming the held block arrived since [`Self::hold_block`].
    pub(crate) fn block_requests(&self) -> u32 {
        self.shared.named.load(Ordering::SeqCst)
    }

    /// Lets the held block's requests pass, those waiting and those to come.
    pub(crate) fn let_block_pass(&self) {
        *self.shared.block.lock().unwrap() = None;
        self.shared.hold_block.send_replace(false);
    }

    /// From now on the per-block fetch's requests (SYNC.md 10.4) are answered `delay` late; zero answers them at once.
    pub(crate) fn delay_fetches(&self, delay: std::time::Duration) {
        let millis = u64::try_from(delay.as_millis()).unwrap();
        self.shared.fetch_delay.store(millis, Ordering::SeqCst);
    }

    /// How many verification reads it has seen.
    pub(crate) fn verification_reads(&self) -> u32 {
        self.shared.reads.load(Ordering::SeqCst)
    }
}

impl Drop for RpcProxy {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

/// Whether `request` is one of the verification's reads.
fn is_verification(shared: &Shared, request: &Value) -> bool {
    request["method"] == "eth_call"
        && request["params"][0]["data"]
            .as_str()
            .or(request["params"][0]["input"].as_str())
            .is_some_and(|data| data.to_lowercase().contains(&shared.config_of))
}

/// Whether `request` is a token's `symbol()`, `name()` or `decimals()` (SYNC.md 5.3).
fn is_metadata(request: &Value) -> bool {
    let data = &request["params"][0]["data"];
    request["method"] == "eth_call"
        && ["0x95d89b41", "0x06fdde03", "0x313ce567"]
            .map(Value::from)
            .contains(data)
}

/// Whether `request` reads one of a contract's first two storage slots.
fn is_text_slot(request: &Value) -> bool {
    request["method"] == "eth_getStorageAt"
        && request["params"][1]
            .as_str()
            .and_then(|slot| slot.parse::<U256>().ok())
            .is_some_and(|slot| slot < U256::from(2))
}

/// Whether `request` names block `number` by number.
fn names_block(request: &Value, number: u64) -> bool {
    request["method"] == "eth_getBlockByNumber" && request["params"][0] == format!("{number:#x}")
}

/// The held block's rule for a request whose calls are `requests`: its answer when it is the first and answered
/// `null`, the calls naming the block `null` and the others the upstream's; otherwise none, once it may pass.
async fn held_block(shared: &Shared, request: &Value, requests: &[Value]) -> Option<String> {
    let block = *shared.block.lock().unwrap();
    let (number, null_first) = block?;
    if !requests.iter().any(|one| names_block(one, number)) {
        return None;
    }
    if shared.named.fetch_add(1, Ordering::SeqCst) == 0 && null_first {
        let mut answers = Vec::new();
        for one in requests {
            answers.push(if names_block(one, number) {
                json!({ "jsonrpc": "2.0", "id": one["id"], "result": null })
            } else {
                upstream(shared, &one.to_string()).await
            });
        }
        return Some(match request {
            Value::Array(_) => Value::Array(answers).to_string(),
            _ => answers.remove(0).to_string(),
        });
    }
    let mut held = shared.hold_block.subscribe();
    held.wait_for(|hold| !*hold).await.unwrap();
    None
}

/// Whether `request` is one of the per-block fetch's (SYNC.md 10.4): a header by its number, logs by a block's hash,
/// a receipt. A range's logs, the latest and finalized headers and the balances' calls are not.
fn is_fetch(request: &Value) -> bool {
    let first = &request["params"][0];
    match request["method"].as_str() {
        Some("eth_getBlockByNumber") => first.as_str().is_some_and(|tag| tag.starts_with("0x")),
        Some("eth_getLogs") => first.get("blockHash").is_some(),
        Some("eth_getTransactionReceipt") => true,
        _ => false,
    }
}

/// The upstream's answer to one request.
async fn upstream(shared: &Shared, body: &str) -> Value {
    let response = shared
        .client
        .post(&shared.upstream)
        .header("content-type", "application/json")
        .body(body.to_owned())
        .send()
        .await
        .unwrap();
    serde_json::from_slice(&response.bytes().await.unwrap()).unwrap()
}

async fn forward(State(shared): State<Arc<Shared>>, body: String) -> String {
    let mut all = shared.hold_all.subscribe();
    all.wait_for(|hold| !*hold).await.unwrap();
    let late = std::time::Duration::from_millis(shared.delay.load(Ordering::SeqCst));
    if !late.is_zero() {
        tokio::time::sleep(late).await;
    }
    let request: Value = serde_json::from_str(&body).unwrap();
    let requests: Vec<Value> = match &request {
        Value::Array(batch) => batch.clone(),
        single => vec![single.clone()],
    };
    let delay = shared.fetch_delay.load(Ordering::SeqCst);
    if delay > 0 && requests.iter().any(is_fetch) {
        tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
    }
    let delay = shared.text_delay.load(Ordering::SeqCst);
    if delay > 0 && requests.iter().any(is_text_slot) {
        tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
    }
    if let Some(answer) = held_block(&shared, &request, &requests).await {
        return answer;
    }
    if requests.iter().any(is_metadata) {
        let mut held = shared.hold_tokens.subscribe();
        held.wait_for(|hold| !*hold).await.unwrap();
    }
    let verifying = (requests.iter())
        .filter(|one| is_verification(&shared, one))
        .count();
    if verifying > 0 {
        // at most a batch's requests
        shared
            .reads
            .fetch_add(u32::try_from(verifying).unwrap(), Ordering::SeqCst);
        let mut held = shared.hold.subscribe();
        held.wait_for(|hold| !*hold).await.unwrap();
    }
    let failing = shared.fail.load(Ordering::SeqCst);
    let failed: Vec<Value> = requests
        .iter()
        .filter(|one| failing && is_verification(&shared, one))
        .map(|one| one["id"].clone())
        .collect();
    if failed.is_empty() {
        let response = shared
            .client
            .post(&shared.upstream)
            .header("content-type", "application/json")
            .body(body);
        return response.send().await.unwrap().text().await.unwrap();
    }
    let error = |id: &Value| json!({ "jsonrpc": "2.0", "id": id, "error": { "code": -32602, "message": "refused by the test" } });
    match request {
        Value::Array(batch) => {
            let mut answers = Vec::new();
            for one in batch {
                if failed.contains(&one["id"]) {
                    answers.push(error(&one["id"]));
                } else {
                    let response = shared
                        .client
                        .post(&shared.upstream)
                        .header("content-type", "application/json")
                        .body(one.to_string())
                        .send()
                        .await
                        .unwrap();
                    let bytes = response.bytes().await.unwrap();
                    answers.push(serde_json::from_slice::<Value>(&bytes).unwrap());
                }
            }
            Value::Array(answers).to_string()
        }
        single => error(&single["id"]).to_string(),
    }
}
