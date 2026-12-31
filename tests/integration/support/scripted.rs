//! A provider whose answers a test changes while the pipeline runs: the frozen stream of [`FakeChain`], which it can
//! swap for another (a fork), with `eth_blockNumber` answered from the stream's last block, and two faults a live
//! provider shows. Down: every answer fails at once, with a code SYNC.md 2.5 makes fatal, so a round does not wait out
//! eight retries before its read is failed (the outcome a provider that stays down reaches after them). A node that
//! does not know a transaction yet: the next `n` reads of it answer null. Multicall3's `aggregate3` answers every call
//! with success and a zero word (the book balances a live batch reads, SYNC.md 5.1: any value serves a test of the
//! pipeline's control flow; a pair it reconciles may record a mismatch). Hung: every request is taken and never
//! answered, as an HTTP provider's that times out (SYNC.md 2.5). A block refused: its logs, in any range that covers
//! it, and its receipts are refused, as too big (SYNC.md 2.3) or with another error. The blocks a fork replaced, whose
//! logs it may go on answering by their hashes, as a node that still has them does; and the error it answers for a hash
//! it does not know, "unknown block" unless a test names another. A token's calls (SYNC.md 5.3), which revert, taken
//! and never answered, or answered.

use alloy_primitives::Address;
use olobook_indexer::rpc::{RpcTransport, TransportError};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use super::fake_chain::{FakeChain, StreamBlock};
use super::multicall;

/// How a token's `symbol()`, `name()` and `decimals()` are answered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Tokens {
    /// They revert.
    Revert,
    /// Never.
    Hang,
    /// Every token's `TKN`, `Token` and 18.
    Answer,
}

/// A handle: its clones answer alike, so the test keeps one while the pool owns another.
#[derive(Clone)]
pub(crate) struct Scripted(Arc<Inner>);

struct Inner {
    chain: Mutex<Arc<FakeChain>>,
    head: AtomicU64,
    /// The finalized (and safe) block is this many blocks below the head.
    finality_lag: AtomicU64,
    /// The header of this block is answered only after this long.
    delayed: Mutex<Option<(u64, std::time::Duration)>>,
    down: AtomicBool,
    /// How many more `eth_blockNumber` reads are answered, when limited; the ones after fail.
    block_numbers: Mutex<Option<u32>>,
    missing: Mutex<Option<(String, u32)>>,
    sender_reads: Mutex<Vec<(String, Instant)>>,
    /// The tag of every header read, in order.
    header_reads: Mutex<Vec<String>>,
    /// The hash of the block of every log read by one, in order.
    log_reads: Mutex<Vec<String>>,
    /// Reads of a header by its number fail.
    numbered_refused: AtomicBool,
    /// Every request is taken and never answered.
    hanging: AtomicBool,
    /// The requests taken while hung.
    hung: AtomicU64,
    /// The block whose logs and receipts are refused, and the error they are refused with.
    refused: Mutex<Option<(u64, Value)>>,
    /// The next read of this block's header by its number answers this header.
    once: Mutex<Option<(u64, Value)>>,
    tokens: Mutex<Tokens>,
    /// The block each call of a token taken named.
    token_blocks: Mutex<Vec<Value>>,
    /// The addresses that have code when asked (SYNC.md 7.9); no other does.
    deployed: Mutex<Vec<Address>>,
    /// The address of each `eth_getCode` taken.
    code_reads: Mutex<Vec<Address>>,
    /// The chains served before, when the logs of their blocks are still answered by hash.
    replaced: Mutex<Option<Vec<Arc<FakeChain>>>>,
    /// The error the logs of a hash it does not know are answered with.
    unknown: Mutex<Value>,
}

impl Scripted {
    pub(crate) fn new(stream: &[StreamBlock]) -> Scripted {
        let scripted = Scripted(Arc::new(Inner {
            chain: Mutex::new(Arc::new(FakeChain::new(Vec::new()))),
            head: AtomicU64::new(0),
            finality_lag: AtomicU64::new(0),
            delayed: Mutex::new(None),
            down: AtomicBool::new(false),
            block_numbers: Mutex::new(None),
            missing: Mutex::new(None),
            sender_reads: Mutex::new(Vec::new()),
            header_reads: Mutex::new(Vec::new()),
            log_reads: Mutex::new(Vec::new()),
            numbered_refused: AtomicBool::new(false),
            hanging: AtomicBool::new(false),
            hung: AtomicU64::new(0),
            refused: Mutex::new(None),
            once: Mutex::new(None),
            tokens: Mutex::new(Tokens::Revert),
            token_blocks: Mutex::new(Vec::new()),
            deployed: Mutex::default(),
            code_reads: Mutex::default(),
            replaced: Mutex::new(None),
            unknown: Mutex::new(json!({ "code": -32_000, "message": "unknown block" })),
        }));
        scripted.serve(stream);
        scripted
    }

    /// Answers from `stream` from now on.
    pub(crate) fn serve(&self, stream: &[StreamBlock]) {
        let head = stream.last().map_or(0, |block| block.number);
        let chain = Arc::new(FakeChain::new(stream.to_vec()));
        let before = std::mem::replace(&mut *self.0.chain.lock().unwrap(), chain);
        if let Some(replaced) = self.0.replaced.lock().unwrap().as_mut() {
            replaced.push(before);
        }
        self.0.head.store(head, Ordering::SeqCst);
    }

    /// From now on it answers for the logs of a block a fork replaces, by its hash, as a node that still has it does.
    pub(crate) fn keep_replaced(&self) {
        *self.0.replaced.lock().unwrap() = Some(Vec::new());
    }

    /// The logs of a hash it does not know answered with this error from now on.
    pub(crate) fn answer_unknown_with(&self, code: i64, message: &str) {
        *self.0.unknown.lock().unwrap() = json!({ "code": code, "message": message });
    }

    /// The chain whose blocks a read of logs by `hash` is answered from: its own, else the last one served that had it;
    /// none when it does not know the hash.
    fn knows(&self, hash: &str) -> Option<Arc<FakeChain>> {
        let own = Arc::clone(&self.0.chain.lock().unwrap());
        let replaced = self.0.replaced.lock().unwrap();
        let before = replaced.iter().flatten().rev().cloned();
        std::iter::once(own)
            .chain(before)
            .find(|chain| chain.has(hash))
    }

    /// The finalized and safe blocks `lag` below the head from now on.
    pub(crate) fn set_finality_lag(&self, lag: u64) {
        self.0.finality_lag.store(lag, Ordering::SeqCst);
    }

    /// The header of block `number` answered only after `delay` from now on.
    pub(crate) fn delay_header(&self, number: u64, delay: std::time::Duration) {
        *self.0.delayed.lock().unwrap() = Some((number, delay));
    }

    /// Headers answered at once from now on; a read already waiting out a delay goes on waiting.
    pub(crate) fn answer_headers_at_once(&self) {
        *self.0.delayed.lock().unwrap() = None;
    }

    /// Reads of a header by its number fail from now on, when `refused`; the latest and finalized headers are answered.
    pub(crate) fn refuse_numbered_headers(&self, refused: bool) {
        self.0.numbered_refused.store(refused, Ordering::SeqCst);
    }

    /// Every request from now on is taken and never answered, when `hang`: it times out after `REQUEST_TIMEOUT`, as
    /// an HTTP provider's request does (SYNC.md 2.5).
    pub(crate) fn hang(&self, hang: bool) {
        self.0.hanging.store(hang, Ordering::SeqCst);
    }

    /// The logs of block `number`, and its receipts, refused as too big from now on (SYNC.md 2.3).
    pub(crate) fn refuse_block(&self, number: u64) {
        self.refuse_block_with(number, -32_005, "response too large");
    }

    /// The logs of block `number`, and its receipts, answered with this error from now on.
    pub(crate) fn refuse_block_with(&self, number: u64, code: i64, message: &str) {
        let error = json!({ "code": code, "message": message });
        *self.0.refused.lock().unwrap() = Some((number, error));
    }

    /// The error `request` is refused with, when it is for the logs or a receipt of the block refused.
    fn refuses(&self, request: &Value) -> Option<Value> {
        let (number, error) = self.0.refused.lock().unwrap().clone()?;
        let chain = Arc::clone(&self.0.chain.lock().unwrap());
        let tag = Value::String(format!("{number:#x}"));
        let param = &request["params"][0];
        let quantity = |value: &Value| {
            u64::from_str_radix(value.as_str().unwrap().trim_start_matches("0x"), 16).unwrap()
        };
        let refused = match request["method"].as_str() {
            Some("eth_getLogs") if param["blockHash"].is_string() => {
                param["blockHash"] == chain.header(&tag)["hash"]
            }
            Some("eth_getLogs") => {
                (quantity(&param["fromBlock"])..=quantity(&param["toBlock"])).contains(&number)
            }
            Some("eth_getTransactionReceipt") => {
                chain.receipt(param.as_str().unwrap())["blockNumber"] == tag
            }
            _ => false,
        };
        refused.then_some(error)
    }

    /// The next read of block `number`'s header by its number answers `header` (another branch's), the reads after it
    /// the chain's again: a short reorg undone at once.
    pub(crate) fn answer_header_once(&self, number: u64, header: Value) {
        *self.0.once.lock().unwrap() = Some((number, header));
    }

    /// Whether the header `answer_header_once` set is still to be read.
    pub(crate) fn header_once_pending(&self) -> bool {
        self.0.once.lock().unwrap().is_some()
    }

    /// A token's calls answered as `tokens` says from now on.
    pub(crate) fn set_tokens(&self, tokens: Tokens) {
        *self.0.tokens.lock().unwrap() = tokens;
    }

    /// How many calls of a token it took, down or not.
    pub(crate) fn token_reads(&self) -> usize {
        self.0.token_blocks.lock().unwrap().len()
    }

    /// The hash of the block each of those calls named, in order.
    pub(crate) fn token_blocks(&self) -> Vec<Value> {
        (self.0.token_blocks.lock().unwrap().iter())
            .map(|block| block["blockHash"].clone())
            .collect()
    }

    /// `contracts` have code from now on, and no other address.
    pub(crate) fn deploy(&self, contracts: &[Address]) {
        *self.0.deployed.lock().unwrap() = contracts.to_vec();
    }

    /// The address of each `eth_getCode` it took, in order.
    pub(crate) fn code_reads(&self) -> Vec<Address> {
        self.0.code_reads.lock().unwrap().clone()
    }

    /// How many requests it took while hung.
    pub(crate) fn hung(&self) -> u64 {
        self.0.hung.load(Ordering::SeqCst)
    }

    pub(crate) fn set_down(&self, down: bool) {
        self.0.down.store(down, Ordering::SeqCst);
    }

    /// The next `n` `eth_blockNumber` reads (a round's head read, SYNC.md 3.3) are answered, and none after.
    pub(crate) fn answer_block_number(&self, n: u32) {
        *self.0.block_numbers.lock().unwrap() = Some(n);
    }

    /// The next `n` reads of transaction `hash` answer null.
    pub(crate) fn miss_sender(&self, hash: &str, n: u32) {
        *self.0.missing.lock().unwrap() = Some((hash.to_lowercase(), n));
    }

    /// How many times the header tagged `finalized` was read: each read of a finalized block's timer (SYNC.md 3.4).
    pub(crate) fn finalized_reads(&self) -> usize {
        let reads = self.0.header_reads.lock().unwrap();
        reads.iter().filter(|read| *read == "finalized").count()
    }

    /// How many times the header of block `number` was read by its number.
    pub(crate) fn header_reads(&self, number: u64) -> usize {
        let tag = format!("{number:#x}");
        (self.0.header_reads.lock().unwrap().iter())
            .filter(|read| **read == tag)
            .count()
    }

    /// How many times the logs of a block were read by its hash.
    pub(crate) fn log_reads(&self, hash: &str) -> usize {
        let reads = self.0.log_reads.lock().unwrap();
        reads.iter().filter(|read| **read == hash).count()
    }

    /// When transaction `hash` was read, in order.
    pub(crate) fn sender_reads(&self, hash: &str) -> Vec<Instant> {
        let hash = hash.to_lowercase();
        let reads = self.0.sender_reads.lock().unwrap();
        reads
            .iter()
            .filter(|(h, _)| *h == hash)
            .map(|(_, at)| *at)
            .collect()
    }

    /// The answer to a token's call, none for a revert: `symbol()` and `name()` as a bytes32, `decimals()` 18.
    async fn token_field(&self, call: &Value) -> Option<String> {
        let tokens = *self.0.tokens.lock().unwrap();
        match tokens {
            Tokens::Revert => return None,
            Tokens::Hang => std::future::pending().await,
            Tokens::Answer => {}
        }
        let text = match call["data"].as_str().or(call["input"].as_str()).unwrap() {
            "0x313ce567" => return Some(format!("{:#066x}", 18)),
            "0x95d89b41" => "TKN",
            "0x06fdde03" => "Token",
            other => panic!("a call {other}"),
        };
        Some(format!("0x{:0<64}", alloy_primitives::hex::encode(text)))
    }

    /// Whether the read of transaction `hash`, which it keeps, answers null.
    fn misses(&self, hash: &Value) -> bool {
        let hash = hash.as_str().unwrap_or_default().to_lowercase();
        let read = (hash.clone(), Instant::now());
        self.0.sender_reads.lock().unwrap().push(read);
        let mut missing = self.0.missing.lock().unwrap();
        match missing.as_mut().filter(|(h, n)| *h == hash && *n > 0) {
            Some((_, n)) => {
                *n -= 1;
                true
            }
            None => false,
        }
    }

    /// The answer to an `eth_getCode`, which it keeps.
    fn code(&self, request: &Value) -> &'static str {
        let address: Address = request["params"][0].as_str().unwrap().parse().unwrap();
        self.0.code_reads.lock().unwrap().push(address);
        let deployed = self.0.deployed.lock().unwrap().contains(&address);
        if deployed { "0x60" } else { "0x" }
    }

    /// The answer to `eth_blockNumber`.
    fn block_number(&self, id: &Value) -> Value {
        if let Some(left) = self.0.block_numbers.lock().unwrap().as_mut() {
            if *left == 0 {
                return not_served(id);
            }
            *left -= 1;
        }
        let head = self.0.head.load(Ordering::SeqCst);
        json!({ "jsonrpc": "2.0", "id": id, "result": format!("{head:#x}") })
    }

    /// The answer to `request`, for the logs of the block `hash`.
    fn logs_of(&self, hash: &str, request: &Value) -> Value {
        if let Some(chain) = self.knows(hash) {
            return chain.answer(request);
        }
        let error = self.0.unknown.lock().unwrap().clone();
        json!({ "jsonrpc": "2.0", "id": request["id"], "error": error })
    }

    async fn answer(&self, request: &Value) -> Value {
        let id = &request["id"];
        if request["method"] == "eth_call" && !is_multicall(&request["params"][0]) {
            let block = request["params"][1].clone();
            self.0.token_blocks.lock().unwrap().push(block);
        }
        if self.0.down.load(Ordering::SeqCst) {
            return not_served(id);
        }
        if request["method"] == "eth_getLogs"
            && let Some(hash) = request["params"][0]["blockHash"].as_str()
        {
            self.0.log_reads.lock().unwrap().push(hash.to_owned());
        }
        if let Some(error) = self.refuses(request) {
            return json!({ "jsonrpc": "2.0", "id": id, "error": error });
        }
        if let Some(hash) = request["params"][0]["blockHash"].as_str() {
            return self.logs_of(hash, request);
        }
        match request["method"].as_str() {
            Some("eth_blockNumber") => {
                return self.block_number(id);
            }
            Some("eth_call") if is_multicall(&request["params"][0]) => {
                let result = zero_results(&request["params"][0]);
                return json!({ "jsonrpc": "2.0", "id": id, "result": result });
            }
            Some("eth_call") => {
                if let Some(result) = self.token_field(&request["params"][0]).await {
                    return json!({ "jsonrpc": "2.0", "id": id, "result": result });
                }
            }
            Some("eth_getBlockByNumber") => {
                let tag = request["params"][0].as_str().unwrap_or_default().to_owned();
                self.0.header_reads.lock().unwrap().push(tag.clone());
                if tag == "finalized" || tag == "safe" {
                    let head = self.0.head.load(Ordering::SeqCst);
                    let lag = self.0.finality_lag.load(Ordering::SeqCst);
                    let number = format!("{:#x}", head.saturating_sub(lag));
                    let chain = Arc::clone(&self.0.chain.lock().unwrap());
                    let header = chain.header(&Value::String(number));
                    return json!({ "jsonrpc": "2.0", "id": id, "result": header });
                }
                if tag.starts_with("0x") && self.0.numbered_refused.load(Ordering::SeqCst) {
                    return not_served(id);
                }
                let once = self
                    .0
                    .once
                    .lock()
                    .unwrap()
                    .take_if(|(number, _)| tag == format!("{number:#x}"));
                if let Some((_, header)) = once {
                    return json!({ "jsonrpc": "2.0", "id": id, "result": header });
                }
                let delay = *self.0.delayed.lock().unwrap();
                if let Some((number, delay)) = delay
                    && tag == format!("{number:#x}")
                {
                    tokio::time::sleep(delay).await;
                }
            }
            Some("eth_getCode") => {
                return json!({ "jsonrpc": "2.0", "id": id, "result": self.code(request) });
            }
            Some("eth_getTransactionByHash") if self.misses(&request["params"][0]) => {
                return json!({ "jsonrpc": "2.0", "id": id, "result": null });
            }
            _ => {}
        }
        let chain = Arc::clone(&self.0.chain.lock().unwrap());
        let body = chain
            .post(serde_json::to_vec(request).unwrap())
            .await
            .unwrap();
        serde_json::from_slice(&body).unwrap()
    }
}

impl RpcTransport for Scripted {
    async fn post(&self, body: Vec<u8>) -> Result<Vec<u8>, TransportError> {
        if self.0.hanging.load(Ordering::SeqCst) {
            self.0.hung.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(olobook_indexer::rpc::REQUEST_TIMEOUT).await;
            return Err(TransportError::Timeout);
        }
        let request: Value = serde_json::from_slice(&body).unwrap();
        let response = match &request {
            Value::Array(batch) => {
                let mut answers = Vec::with_capacity(batch.len());
                for one in batch {
                    answers.push(self.answer(one).await);
                }
                Value::Array(answers)
            }
            single => self.answer(single).await,
        };
        Ok(serde_json::to_vec(&response).unwrap())
    }
}

fn is_multicall(call: &Value) -> bool {
    call["to"].as_str().is_some_and(|to| {
        to.eq_ignore_ascii_case(&format!(
            "{:#x}",
            olobook_indexer::rpc::multicall::MULTICALL3
        ))
    })
}

/// `aggregate3`'s result for its calls: each `(true, abi.encode(0))`.
fn zero_results(call: &Value) -> String {
    let data = call["data"].as_str().or(call["input"].as_str()).unwrap();
    let zero = |_| Some(vec![0; 32]);
    let answers: Vec<_> = multicall::calls(data).into_iter().map(zero).collect();
    multicall::result(&answers)
}

/// The error a provider answers a method it does not serve with.
fn not_served(id: &Value) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "error": { "code": -32601, "message": "the method is not served" } })
}

/// The stream with the blocks from `from` on given other hashes: another chain from there (a fork).
pub(crate) fn forked(stream: &[StreamBlock], from: u64) -> Vec<StreamBlock> {
    forked_as(stream, from, "f0")
}

/// [`forked`], its hashes marked by `mark` (one byte, in hex): forks marked differently are different chains.
pub(crate) fn forked_as(stream: &[StreamBlock], from: u64, mark: &str) -> Vec<StreamBlock> {
    let mut previous: Option<String> = None;
    stream
        .iter()
        .map(|block| {
            let mut block = block.clone();
            if let Some(parent) = previous.take() {
                block.parent_hash = parent;
            }
            if block.number >= from {
                block.hash = format!("0x{}{}", mark.repeat(4), &block.hash[10..]);
                previous = Some(block.hash.clone());
            }
            block
        })
        .collect()
}

/// The stream with an empty block after its last: the chain moved on.
pub(crate) fn grown(stream: &[StreamBlock]) -> Vec<StreamBlock> {
    let last = stream.last().unwrap();
    let mut out = stream.to_vec();
    out.push(StreamBlock {
        number: last.number + 1,
        hash: format!("0x{}", "e1".repeat(32)),
        parent_hash: last.hash.clone(),
        time: last.time + 1,
        logs: Vec::new(),
        senders: BTreeMap::new(),
    });
    out
}
