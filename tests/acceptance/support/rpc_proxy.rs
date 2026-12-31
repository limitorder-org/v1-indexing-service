//! A JSON-RPC proxy in front of the anvil node, on a loopback port: it forwards every request and counts the
//! verification's reads (STATE.md 9.2: an `eth_call` of Multicall3 whose calls include the book's `configOf`, which
//! every pass reads for each market), and, once told to, answers them with an error SYNC.md 2.5 makes fatal (a read
//! that fails at once, as one fails after its eight retries), or holds them until told to let them pass. Other reads,
//! the batch's balances included, pass, unless it is told to hold every request (scenario H, ACCEPTANCE.md 7: the
//! writer behind it then reads no new block), the requests for a block, by its number or its logs by its hash (L9,
//! ACCEPTANCE.md 6: held, or the first answered as a block it lacks and the later ones held, until let pass), or the
//! batch's balances (L9 too). Told to, it
//! answers the per-block fetch's requests (SYNC.md 10.4: a header by its number, logs by a block's hash, a receipt) late
//! (H10, ACCEPTANCE.md 7), or every request, or holds the calls of a token's metadata (SYNC.md 5.3); or, as the upstream
//! of a fork, answers the storage slots of a token's name and symbol late.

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
    /// The block whose requests are held, and whether its first call is answered as a block it lacks instead.
    block: Mutex<Option<(u64, bool)>>,
    /// Whether that block's requests wait.
    hold_block: watch::Sender<bool>,
    /// The requests for that block that arrived: the first answered as one it lacks, if so, then those held.
    named: AtomicU32,
    /// The hex of the book's `balanceOf(uint256,address)`'s selector.
    balance_of: String,
    /// Whether the batch's balance reads wait.
    hold_balances: watch::Sender<bool>,
    /// The batch's balance reads that arrived while they are held.
    balances: AtomicU32,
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
        let selector =
            |signature: &str| alloy_primitives::hex::encode(&keccak256(signature.as_bytes())[..4]);
        let shared = Arc::new(Shared {
            upstream: upstream.to_owned(),
            client: reqwest::Client::new(),
            config_of: selector("configOf(uint32)"),
            fail: AtomicBool::new(false),
            hold: watch::Sender::new(false),
            hold_all: watch::Sender::new(false),
            reads: AtomicU32::new(0),
            block: Mutex::new(None),
            hold_block: watch::Sender::new(false),
            named: AtomicU32::new(0),
            balance_of: selector("balanceOf(uint256,address)"),
            hold_balances: watch::Sender::new(false),
            balances: AtomicU32::new(0),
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

    /// From now on the requests for block `number` (`eth_getBlockByNumber`, or `eth_getLogs` by its hash) wait, a batch
    /// whole, until [`Self::let_block_pass`]; with `lacking_first`, the first is answered as a node answers for a block it
    /// does not have, and only the later ones wait.
    pub(crate) fn hold_block(&self, number: u64, lacking_first: bool) {
        *self.shared.block.lock().unwrap() = Some((number, lacking_first));
        self.shared.named.store(0, Ordering::SeqCst);
        self.shared.hold_block.send_replace(true);
    }

    /// How many requests for the held block arrived since [`Self::hold_block`].
    pub(crate) fn block_requests(&self) -> u32 {
        self.shared.named.load(Ordering::SeqCst)
    }

    /// Lets the held block's requests pass, those waiting and those to come.
    pub(crate) fn let_block_pass(&self) {
        *self.shared.block.lock().unwrap() = None;
        self.shared.hold_block.send_replace(false);
    }

    /// From now on the batch's balance reads (SYNC.md 5.1) wait (`true`), counted on arrival; `false` lets them pass.
    pub(crate) fn hold_balances(&self, hold: bool) {
        self.shared.hold_balances.send_replace(hold);
    }

    /// How many of the batch's balance reads arrived while they were held.
    pub(crate) fn balance_requests(&self) -> u32 {
        self.shared.balances.load(Ordering::SeqCst)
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

/// Whether `request` is an `eth_call` whose calldata holds `selector`.
fn calls(request: &Value, selector: &str) -> bool {
    request["method"] == "eth_call"
        && request["params"][0]["data"]
            .as_str()
            .or(request["params"][0]["input"].as_str())
            .is_some_and(|data| data.to_lowercase().contains(selector))
}

/// Whether `request` is one of the verification's reads.
fn is_verification(shared: &Shared, request: &Value) -> bool {
    calls(request, &shared.config_of)
}

/// Whether `request` is one of the batch's balance reads (SYNC.md 5.1), not one of the verification's.
fn is_balances(shared: &Shared, request: &Value) -> bool {
    calls(request, &shared.balance_of) && !is_verification(shared, request)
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

/// Whether `request` is for block `number`: its header by number, or its logs by its hash, as the upstream has it.
async fn is_for_block(shared: &Shared, request: &Value, number: u64) -> bool {
    let tag = json!(format!("{number:#x}"));
    match request["method"].as_str() {
        Some("eth_getBlockByNumber") => request["params"][0] == tag,
        Some("eth_getLogs") if request["params"][0]["blockHash"].is_string() => {
            let header = json!({ "jsonrpc": "2.0", "id": 1, "method": "eth_getBlockByNumber", "params": [tag, false] });
            let header = upstream(shared, &header.to_string()).await;
            header["result"]["hash"] == request["params"][0]["blockHash"]
        }
        _ => false,
    }
}

/// The held block's rule for a request whose calls are `requests`: the answer of a node without the block when it is the
/// first and answered so, `null` for a header and an error for logs; otherwise none, once it may pass.
async fn held_block(shared: &Shared, request: &Value, requests: &[Value]) -> Option<String> {
    let block = *shared.block.lock().unwrap();
    let (number, lacking_first) = block?;
    let first = requests.first()?;
    if !is_for_block(shared, first, number).await {
        return None;
    }
    if shared.named.fetch_add(1, Ordering::SeqCst) == 0 && lacking_first {
        let answer = |one: &Value| {
            let mut answer = json!({ "jsonrpc": "2.0", "id": one["id"] });
            if one["method"] == "eth_getLogs" {
                answer["error"] = json!({ "code": -32000, "message": "unknown block" });
            } else {
                answer["result"] = Value::Null;
            }
            answer
        };
        return Some(match request {
            Value::Array(calls) => calls.iter().map(answer).collect::<Value>().to_string(),
            single => answer(single).to_string(),
        });
    }
    let mut held = shared.hold_block.subscribe();
    held.wait_for(|hold| !*hold).await.unwrap();
    None
}

/// Waits while the batch's balance reads are held, when one of `requests` is one, counted on arrival.
async fn held_balances(shared: &Shared, requests: &[Value]) {
    let mut held = shared.hold_balances.subscribe();
    if *held.borrow() && requests.iter().any(|one| is_balances(shared, one)) {
        shared.balances.fetch_add(1, Ordering::SeqCst);
        held.wait_for(|hold| !*hold).await.unwrap();
    }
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
    held_balances(&shared, &requests).await;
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
