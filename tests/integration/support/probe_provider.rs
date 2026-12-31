//! A provider the provider probe's tests ask (tools/probe; VERIFICATION.md 7): HTTP JSON-RPC at any path and its
//! WebSocket at any path ending in `/ws`, on one local port, each answering as a node does or as a test makes it
//! misbehave: a block above its head answered with `null`, with a not-found error, with a rate limit, or with errors
//! that quote the block asked or the key; every read by number refused, or answered `null`; batches answered, answered
//! with an error for each call, or refused with an HTTP status; heads sent or not, as the blocks its HTTP side reads or
//! as preconfirmations of other hashes, with the block's fields, one less or one other; the logs of a block asked by
//! its hash, or none for one it lacks or has only just; the `safe` and `finalized` tags
//! answered, at blocks that stay where they are, or refused; the state of every block, of its latest blocks only, or
//! no `eth_call` at all. Its chain moves one block every 50 ms. It records every method it was asked.

use alloy_primitives::B256;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{FromRequestParts, Request, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

/// How a block above its head is answered.
#[derive(Clone, Copy, Debug)]
pub(crate) enum UnknownBlock {
    /// `null`, as a node answers.
    Null,
    /// An error SYNC.md 2.5 reads as not found.
    NotFound,
    /// A rate limit's error, which says nothing of the block.
    Limited,
    /// A rate limit's error for the first this many blocks above its head asked, then `null`.
    LimitedFirst(usize),
    /// Method not found (-32601) for every read by number, a known block's too, quoting the number asked.
    NumberQuoted,
    /// `null` for every read by number, a block it has too.
    NullEverywhere,
    /// An error that says nothing of the block and quotes the key of the URL of provider 0 of a test, across the
    /// probe's 80-character cut of an error.
    KeyQuoted,
}

/// How it answers the logs of a block asked by its hash.
#[derive(Clone, Copy, Debug)]
pub(crate) enum LogsByHash {
    /// As geth: a block it has with its log, one it lacks with `unknown block`.
    Known,
    /// A block it lacks with no logs, as a gateway that answers from an index does.
    EmptyForUnknown,
    /// A block of its own with no logs for this long after the block came, then with its log.
    EmptyFor(Duration),
}

/// What a head it sends has beside its number, hash, parent and time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Pushed {
    /// The fields its HTTP side answers.
    Same,
    /// All but `gasUsed`.
    Less,
    /// Another `gasUsed`.
    Other,
}

/// Which blocks' state an `eth_call` pinned by a block's hash reads.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Kept {
    /// Every block's, as an archive node.
    Archive,
    /// That of its latest this many blocks: an older block's call fails with the error a pruned node gives.
    Latest(u64),
    /// None: `eth_call` is a method it does not have.
    NoCalls,
}

/// What its `eth_call` does with the gas a call names.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Gas {
    /// Runs the call with it.
    Takes,
    /// Refuses a call naming more than this, as a node with a lower cap that refuses rather than lowers.
    Refuses(u64),
    /// Runs a call naming more than this with this, as geth does above its `rpc.gascap`.
    Caps(u64),
}

/// How it answers an `eth_getCode` at a block named by its hash.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Code {
    /// As a node: a contract's code, `0x` for any other address, an error for a block it lacks.
    Node,
    /// `0x` for a block it lacks.
    EmptyWithoutTheBlock,
    /// With an error: it takes a block's number alone.
    NumbersOnly,
}

/// How it answers a call that fails in execution.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Failures {
    /// As geth: `execution reverted` (code 3 with data, -32000 without), `invalid opcode: INVALID`.
    Geth,
    /// With an error that says nothing of the call: `call failed`.
    Opaque,
}

/// What it does with a call that burns all its gas, which takes it [`BURNING`].
#[derive(Clone, Copy, Debug)]
pub(crate) enum Burn {
    /// Runs it to its end: `out of gas`.
    Runs,
    /// Stops it, with the error of geth's own limit of a call's time.
    Stops,
}

/// How the provider behaves.
#[derive(Clone, Debug)]
pub(crate) struct Behaviour {
    pub(crate) chain_id: u64,
    pub(crate) unknown_block: UnknownBlock,
    /// A batch refused with this HTTP status; none answers it.
    pub(crate) refuse_batches: Option<u16>,
    /// A batch answered with an array of an error for each call.
    pub(crate) batch_errors: bool,
    /// `web3_clientVersion`.
    pub(crate) version: String,
    /// The message of a method it does not have.
    pub(crate) no_method: String,
    /// Whether its WebSocket sends `newHeads`.
    pub(crate) heads: bool,
    /// Whether each head it sends is a preconfirmation, of another hash than the block its HTTP side reads
    /// (`preconfirmed`).
    pub(crate) preconfirmed: bool,
    /// Whether it answers the `safe` and `finalized` tags, with blocks `SAFE` and `FINALIZED`; else it refuses them
    /// as a number that is not hex.
    pub(crate) tags: bool,
    /// The blocks whose state its `eth_call` reads.
    pub(crate) state: Kept,
    /// What its `eth_call` does with the gas a call names.
    pub(crate) gas: Gas,
    /// How it answers an `eth_getCode` at a block named by its hash.
    pub(crate) code: Code,
    /// How it answers a call that fails in execution.
    pub(crate) failures: Failures,
    /// What it does with a call that burns all its gas.
    pub(crate) burn: Burn,
    /// How it answers the logs of a block asked by its hash.
    pub(crate) logs: LogsByHash,
    /// What the heads it sends have.
    pub(crate) pushed: Pushed,
}

impl Behaviour {
    /// A provider of chain `chain_id` that does what the service needs.
    pub(crate) fn good(chain_id: u64) -> Behaviour {
        Behaviour {
            chain_id,
            unknown_block: UnknownBlock::Null,
            refuse_batches: None,
            batch_errors: false,
            version: "Geth/v1.0.0-test/linux-amd64/go1.23".to_owned(),
            no_method: "the method does not exist/is not available".to_owned(),
            heads: true,
            preconfirmed: false,
            tags: true,
            state: Kept::Archive,
            gas: Gas::Takes,
            code: Code::Node,
            failures: Failures::Geth,
            burn: Burn::Runs,
            logs: LogsByHash::Known,
            pushed: Pushed::Same,
        }
    }
}

struct Shared {
    behaviour: Behaviour,
    born: Instant,
    asked: Mutex<Vec<String>>,
    /// The blocks above its head asked so far.
    unknown: AtomicUsize,
}

/// A running provider.
pub(crate) struct ProbeProvider {
    /// Its HTTP URL, with a key in its path.
    pub(crate) http: String,
    /// Its WebSocket URL, with the same key.
    pub(crate) ws: String,
    shared: Arc<Shared>,
}

/// The first block number; the chain moves one block every `BLOCK`.
const FIRST: u64 = 1_000;
const BLOCK: Duration = Duration::from_millis(50);
/// How long a call that burns all its gas takes.
pub(crate) const BURNING: Duration = Duration::from_millis(400);
/// The probe's code that does so.
const BURNER: &str = "0x5b6020600020600052600056";
/// The blocks its `safe` and `finalized` tags answer, below its first block, so below its head at any time.
pub(crate) const SAFE: u64 = 990;
pub(crate) const FINALIZED: u64 = 980;
/// The book's owner, which its `eth_call` answers as one word.
pub(crate) const OWNER: u64 = 0xa11ce;

/// Block `number`'s hash on this chain.
pub(crate) fn hash(number: u64) -> B256 {
    let mut bytes = [0xab_u8; 32];
    bytes[24..].copy_from_slice(&number.to_be_bytes());
    B256::from(bytes)
}

/// The hash a preconfirmation of block `number` has, which the chain does not keep.
pub(crate) fn preconfirmed(number: u64) -> B256 {
    let mut bytes = [0xcd_u8; 32];
    bytes[24..].copy_from_slice(&number.to_be_bytes());
    B256::from(bytes)
}

impl ProbeProvider {
    /// Starts a provider on a free local port; `key` is the secret part of its URLs.
    pub(crate) async fn start(behaviour: Behaviour, key: &str) -> ProbeProvider {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let shared = Arc::new(Shared {
            behaviour,
            born: Instant::now(),
            asked: Mutex::new(Vec::new()),
            unknown: AtomicUsize::new(0),
        });
        let app = axum::Router::new()
            .fallback(serve)
            .with_state(Arc::clone(&shared));
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        ProbeProvider {
            http: format!("http://{address}/v1/{key}"),
            ws: format!("ws://{address}/v1/{key}/ws"),
            shared,
        }
    }

    /// Every method it was asked, in order.
    pub(crate) fn asked(&self) -> Vec<String> {
        self.shared.asked.lock().unwrap().clone()
    }
}

impl Shared {
    fn head(&self) -> u64 {
        let blocks = self.born.elapsed().as_millis() / BLOCK.as_millis();
        FIRST + u64::try_from(blocks).unwrap()
    }

    fn header(&self, number: u64) -> Value {
        json!({
            "number": format!("{number:#x}"),
            "hash": hash(number),
            "parentHash": hash(number - 1),
            "timestamp": format!("{:#x}", 1_800_000_000 + number),
            "gasUsed": "0x5208",
            "transactions": [],
        })
    }

    /// One call's response.
    fn answer(&self, request: &Value) -> Value {
        let method = request["method"].as_str().unwrap_or_default().to_owned();
        self.asked.lock().unwrap().push(method.clone());
        let id = request["id"].clone();
        let params = &request["params"];
        let result: Result<Value, (i64, String)> = match method.as_str() {
            "eth_chainId" => Ok(json!(format!("{:#x}", self.behaviour.chain_id))),
            "eth_blockNumber" => Ok(json!(format!("{:#x}", self.head()))),
            "web3_clientVersion" => Ok(json!(self.behaviour.version)),
            "eth_getBlockByNumber" => match params[0].as_str() {
                Some("latest") => Ok(self.header(self.head())),
                Some("safe") if self.behaviour.tags => Ok(self.header(SAFE)),
                Some("finalized") if self.behaviour.tags => Ok(self.header(FINALIZED)),
                Some(text) => match u64::from_str_radix(text.trim_start_matches("0x"), 16) {
                    Ok(number) => self.by_number(number, text),
                    Err(_) => Err((
                        -32_602,
                        "invalid argument 0: hex string without 0x prefix".to_owned(),
                    )),
                },
                None => Err((-32_602, "missing value for required argument 0".to_owned())),
            },
            "eth_call" => self.call(params),
            "eth_getCode" => self.code(params),
            "eth_getLogs" => self.logs(params),
            _ => Err((-32_601, self.behaviour.no_method.clone())),
        };
        match result {
            Ok(result) => json!({ "jsonrpc": "2.0", "id": id, "result": result }),
            Err((code, message)) => {
                json!({ "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": message } })
            }
        }
    }

    /// An `eth_getCode` at the block `params[1]` names by its hash (EIP-1898): the book has code, no other address does.
    fn code(&self, params: &Value) -> Result<Value, (i64, String)> {
        let pinned: B256 = params[1]["blockHash"].as_str().unwrap().parse().unwrap();
        let number = u64::from_be_bytes(pinned[24..].try_into().unwrap());
        let held = pinned == hash(number) && number <= self.head();
        match self.behaviour.code {
            Code::NumbersOnly => Err((-32_602, "invalid argument 1: a block number".to_owned())),
            Code::Node if !held => Err((-32_000, "header for hash not found".to_owned())),
            Code::EmptyWithoutTheBlock if !held => Ok(json!("0x")),
            Code::Node | Code::EmptyWithoutTheBlock => {
                let book = params[0].as_str().unwrap().ends_with("b0");
                Ok(json!(if book { "0x6001" } else { "0x" }))
            }
        }
    }

    /// The logs of the block `params[0]` names by its hash: one, of the block's own contract.
    fn logs(&self, params: &Value) -> Result<Value, (i64, String)> {
        let asked: B256 = params[0]["blockHash"].as_str().unwrap().parse().unwrap();
        let number = u64::from_be_bytes(asked[24..].try_into().unwrap());
        let behind = self.head().checked_sub(number);
        let (true, Some(behind)) = (asked == hash(number), behind) else {
            return match self.behaviour.logs {
                LogsByHash::EmptyForUnknown => Ok(json!([])),
                LogsByHash::Known | LogsByHash::EmptyFor(_) => {
                    Err((-32_000, "unknown block".to_owned()))
                }
            };
        };
        if let LogsByHash::EmptyFor(wait) = self.behaviour.logs
            && u128::from(behind) * BLOCK.as_millis() < wait.as_millis()
        {
            return Ok(json!([]));
        }
        Ok(json!([{
            "address": format!("{:#042x}", 0xbeef),
            "topics": [],
            "data": "0x",
            "blockNumber": format!("{number:#x}"),
            "blockHash": asked,
            "logIndex": "0x0",
            "transactionHash": asked,
            "transactionIndex": "0x0",
        }]))
    }

    /// An `eth_call` at the block `params[1]` names by its hash (EIP-1898): the owner's word, where it has the block's
    /// state; for a call whose state override (`params[2]`) places code at its `to`, the gas the call starts with, the
    /// gas it runs with less 21,000 and the 2 of `GAS`, as the probe's code answers it on a node.
    fn call(&self, params: &Value) -> Result<Value, (i64, String)> {
        let named = params[0]["gas"]
            .as_str()
            .map(|gas| u64::from_str_radix(&gas[2..], 16).unwrap());
        // a call naming no gas runs with the provider's own: 50,000,000, or its cap
        let gas = match (self.behaviour.gas, named) {
            (Gas::Refuses(cap), Some(named)) if named > cap => {
                return Err((-32_000, format!("gas limit too high: {named} above {cap}")));
            }
            (Gas::Caps(cap), Some(named)) => named.min(cap),
            (Gas::Takes | Gas::Refuses(_), Some(named)) => named,
            (Gas::Takes, None) => 50_000_000,
            (Gas::Refuses(cap) | Gas::Caps(cap), None) => cap,
        };
        let to = params[0]["to"].as_str().unwrap_or_default().to_lowercase();
        if let Some(code) = params[2]
            .get(&to)
            .and_then(|account| account["code"].as_str())
        {
            if matches!(self.behaviour.state, Kept::NoCalls) {
                return Err((-32_601, self.behaviour.no_method.clone()));
            }
            return self.run(code, gas);
        }
        let kept = match self.behaviour.state {
            Kept::Archive => u64::MAX,
            Kept::Latest(blocks) => blocks,
            Kept::NoCalls => return Err((-32_601, self.behaviour.no_method.clone())),
        };
        let pinned: B256 = params[1]["blockHash"].as_str().unwrap().parse().unwrap();
        let number = u64::from_be_bytes(pinned[24..].try_into().unwrap());
        assert_eq!(
            pinned,
            hash(number),
            "a call pinned by a hash of this chain"
        );
        assert!(number <= self.head(), "a call at a block it has");
        if self.head() - number >= kept {
            return Err((
                -32_000,
                format!("historical state {pinned} is not available"),
            ));
        }
        Ok(json!(format!("{OWNER:#066x}")))
    }

    /// A call of `code`, placed by a state override, with `gas`: the gas it starts with for `GAS` and return, and for a
    /// revert or an invalid opcode the error its kind of node answers.
    fn run(&self, code: &str, gas: u64) -> Result<Value, (i64, String)> {
        let opaque = matches!(self.behaviour.failures, Failures::Opaque);
        match code {
            "0x5a60005260206000f3" => Ok(json!(format!("{:#066x}", gas - 21_002))),
            BURNER => Err((
                -32_000,
                match self.behaviour.burn {
                    Burn::Runs => "out of gas: gas required exceeds allowance (30000000)",
                    Burn::Stops => "execution aborted (timeout = 5s)",
                }
                .to_owned(),
            )),
            _ if opaque => Err((-32_000, "call failed".to_owned())),
            "0x60006000fd" => Err((-32_000, "execution reverted".to_owned())),
            "0x600160005260206000fd" => Err((3, "execution reverted".to_owned())),
            "0xfe" => Err((-32_000, "invalid opcode: INVALID".to_owned())),
            other => panic!("unexpected code {other}"),
        }
    }

    /// The header of block `number` (written `text`), or what a block above its head is answered with.
    fn by_number(&self, number: u64, text: &str) -> Result<Value, (i64, String)> {
        match self.behaviour.unknown_block {
            UnknownBlock::NumberQuoted => {
                let message = format!("eth_getBlockByNumber is not available for block {text}");
                return Err((-32_601, message));
            }
            UnknownBlock::NullEverywhere => return Ok(Value::Null),
            UnknownBlock::Null
            | UnknownBlock::NotFound
            | UnknownBlock::Limited
            | UnknownBlock::LimitedFirst(_)
            | UnknownBlock::KeyQuoted => {}
        }
        if number <= self.head() {
            return Ok(self.header(number));
        }
        match self.behaviour.unknown_block {
            UnknownBlock::Null => Ok(Value::Null),
            UnknownBlock::NotFound => Err((-32_000, "header not found".to_owned())),
            UnknownBlock::Limited => Err((-32_005, "limit exceeded".to_owned())),
            UnknownBlock::LimitedFirst(first) => {
                if self.unknown.fetch_add(1, Ordering::SeqCst) < first {
                    Err((-32_005, "limit exceeded".to_owned()))
                } else {
                    Ok(Value::Null)
                }
            }
            UnknownBlock::KeyQuoted => Err((
                -32_001,
                "future blocks are not on your plan, API key sekretkey0abcdef has no access to them".to_owned(),
            )),
            UnknownBlock::NumberQuoted | UnknownBlock::NullEverywhere => unreachable!("answered above"),
        }
    }
}

async fn serve(State(shared): State<Arc<Shared>>, request: Request) -> Response {
    let (mut parts, body) = request.into_parts();
    if parts.uri.path().ends_with("/ws") {
        let upgrade = WebSocketUpgrade::from_request_parts(&mut parts, &())
            .await
            .unwrap();
        return upgrade.on_upgrade(move |socket| connection(shared, socket));
    }
    let body = axum::body::to_bytes(body, usize::MAX).await.unwrap();
    let request: Value = serde_json::from_slice(&body).unwrap();
    if request["params"][2].to_string().contains(BURNER) {
        tokio::time::sleep(BURNING).await;
    }
    let response = match request {
        Value::Array(_) if shared.behaviour.refuse_batches.is_some() => {
            let status = StatusCode::from_u16(shared.behaviour.refuse_batches.unwrap()).unwrap();
            return (
                status,
                "batch requests are not supported, see https://docs.example.io/limits",
            )
                .into_response();
        }
        Value::Array(calls) if shared.behaviour.batch_errors => {
            let refused = |call: &Value| {
                let error = json!({ "code": -32_600, "message": "batch requests are not allowed" });
                json!({ "jsonrpc": "2.0", "id": call["id"], "error": error })
            };
            Value::Array(calls.iter().map(refused).collect())
        }
        Value::Array(calls) => Value::Array(calls.iter().map(|call| shared.answer(call)).collect()),
        call => shared.answer(&call),
    };
    axum::Json(response).into_response()
}

/// One WebSocket connection: answers, `newHeads` subscriptions, and each block's header sent as the chain moves.
async fn connection(shared: Arc<Shared>, socket: WebSocket) {
    let (mut sink, mut stream) = socket.split();
    let mut subscriptions: Vec<String> = Vec::new();
    let (mut next, mut sent) = (1_u64, shared.head());
    let mut tick = tokio::time::interval(BLOCK);
    loop {
        let mut out = Vec::new();
        tokio::select! {
            message = stream.next() => {
                let Some(Ok(Message::Text(text))) = message else { return };
                let request: Value = serde_json::from_str(&text).unwrap();
                let method = request["method"].as_str().unwrap_or_default();
                let response = if method == "eth_subscribe" {
                    shared.asked.lock().unwrap().push(method.to_owned());
                    let name = format!("{next:#x}");
                    next += 1;
                    if request["params"][0] == "newHeads" {
                        subscriptions.push(name.clone());
                    }
                    json!({ "jsonrpc": "2.0", "id": request["id"], "result": name })
                } else {
                    shared.answer(&request)
                };
                out.push(response);
            }
            _ = tick.tick() => {
                let head = shared.head();
                while shared.behaviour.heads && sent < head {
                    sent += 1;
                    let mut header = shared.header(sent);
                    if shared.behaviour.preconfirmed {
                        header["hash"] = json!(preconfirmed(sent));
                    }
                    let fields = header.as_object_mut().unwrap();
                    fields.remove("transactions");
                    match shared.behaviour.pushed {
                        Pushed::Same => {}
                        Pushed::Less => drop(fields.remove("gasUsed")),
                        Pushed::Other => drop(fields.insert("gasUsed".to_owned(), json!("0x1"))),
                    }
                    for name in &subscriptions {
                        let params = json!({ "subscription": name, "result": header });
                        out.push(json!({ "jsonrpc": "2.0", "method": "eth_subscription", "params": params }));
                    }
                }
            }
        }
        for message in out {
            if sink.send(Message::text(message.to_string())).await.is_err() {
                return;
            }
        }
    }
}
