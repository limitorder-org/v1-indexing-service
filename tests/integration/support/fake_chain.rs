//! A JSON-RPC provider answering from a frozen event stream (`tests/fixtures/*/blocks.jsonl`, the format of
//! v1-sdk's testdata): `eth_getLogs` filtered by address and topics as a node filters them, headers of the
//! stream's blocks, the senders the stream recorded, and a revert for every `eth_call` (a token whose metadata cannot be
//! read: SYNC.md 5.3 stores null). The block before the stream's first, which a first start rests on (SYNC.md 2.4), is
//! not in the stream: its header is the first block's parent hash, with a time one second before the first block's.

use alloy_primitives::Address;
use olobook_indexer::rpc::{RpcTransport, TransportError};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Mutex;

use super::multicall;
use crate::api::acceptance_chain;
use crate::sample_batch::devnet_sources;

/// One block of the stream.
#[derive(Clone, Debug)]
pub(crate) struct StreamBlock {
    pub(crate) number: u64,
    pub(crate) hash: String,
    pub(crate) parent_hash: String,
    pub(crate) time: u64,
    pub(crate) logs: Vec<Value>,
    pub(crate) senders: BTreeMap<String, String>,
}

/// Reads a `blocks.jsonl` file.
pub(crate) fn read_stream(path: &str) -> Vec<StreamBlock> {
    let text = std::fs::read_to_string(path).unwrap();
    text.lines()
        .map(|line| {
            let block: Value = serde_json::from_str(line).unwrap();
            StreamBlock {
                number: block["number"].as_u64().unwrap(),
                hash: block["hash"].as_str().unwrap().to_owned(),
                parent_hash: block["parentHash"].as_str().unwrap().to_owned(),
                time: block["time"].as_u64().unwrap(),
                logs: block["logs"].as_array().unwrap().clone(),
                senders: serde_json::from_value(block["senders"].clone()).unwrap(),
            }
        })
        .collect()
}

/// The provider, with a count of the requests of each method.
pub(crate) struct FakeChain {
    blocks: BTreeMap<u64, StreamBlock>,
    /// The header of the block before the stream's first.
    before: Option<(u64, Value)>,
    pub(crate) calls: Mutex<BTreeMap<String, u32>>,
}

impl FakeChain {
    pub(crate) fn new(blocks: Vec<StreamBlock>) -> FakeChain {
        let before = blocks.first().map(|first| {
            let header = json!({ "number": format!("{:#x}", first.number - 1), "hash": first.parent_hash,
                                 "parentHash": format!("{:#x}", alloy_primitives::B256::ZERO),
                                 "timestamp": format!("{:#x}", first.time - 1) });
            (first.number - 1, header)
        });
        FakeChain {
            before,
            blocks: blocks.into_iter().map(|b| (b.number, b)).collect(),
            calls: Mutex::new(BTreeMap::new()),
        }
    }

    /// Whether the stream has the block `hash`.
    pub(crate) fn has(&self, hash: &str) -> bool {
        (self.blocks.values()).any(|block| block.hash.eq_ignore_ascii_case(hash))
    }

    pub(crate) fn answer(&self, request: &Value) -> Value {
        let method = request["method"].as_str().unwrap();
        *self
            .calls
            .lock()
            .unwrap()
            .entry(method.to_owned())
            .or_default() += 1;
        let params = &request["params"];
        let result = match method {
            "eth_blockNumber" => {
                let head = self.blocks.keys().next_back();
                Ok(json!(format!("{:#x}", head.unwrap())))
            }
            "eth_getLogs" => self.logs(&params[0]),
            "eth_getBlockByNumber" => Ok(self.header(&params[0])),
            "eth_getTransactionByHash" => Ok(self.sender(params[0].as_str().unwrap())),
            "eth_getTransactionReceipt" => Ok(self.receipt(params[0].as_str().unwrap())),
            "eth_call" => (self.roles(&params[0]))
                .ok_or_else(|| json!({ "code": 3, "message": "execution reverted" })),
            other => Err(json!({ "code": -32601, "message": format!("method {other} not found") })),
        };
        match result {
            Ok(value) => json!({ "jsonrpc": "2.0", "id": request["id"], "result": value }),
            Err(error) => json!({ "jsonrpc": "2.0", "id": request["id"], "error": error }),
        }
    }

    /// What `aggregate3` answers a call that asks the routers and factories for their roles (SYNC.md 7.9): `book()` the
    /// emitter of the stream's first log, `weth()` one address of every router's, `brokerFactory()` the BrokerFactory
    /// that the devnet's or the acceptance deployment's FlipStrategyFactory serves. None for any other call.
    fn roles(&self, call: &Value) -> Option<Value> {
        let data = call["data"]
            .as_str()
            .filter(|data| data.starts_with("0x82ad56cb"))?;
        let factories = [devnet_sources(), acceptance_chain().sources()].map(|s| s.flip_factories);
        let answers: Option<Vec<_>> = (multicall::calls(data).into_iter())
            .map(|(to, question)| {
                let answer = match question.as_slice() {
                    [0x05, 0xa8, 0xda, 0x72] => {
                        self.blocks.values().next()?.logs.first()?["address"]
                            .as_str()?
                            .parse()
                            .ok()?
                    }
                    [0x3f, 0xc8, 0xce, 0xf3] => Address::repeat_byte(0xee),
                    [0xc7, 0x2c, 0x4c, 0x23] => {
                        let factory = factories
                            .iter()
                            .flatten()
                            .find(|factory| factory.address == to);
                        factory?.broker_factory
                    }
                    _ => return None,
                };
                Some(Some(answer.into_word().to_vec()))
            })
            .collect();
        Some(json!(multicall::result(&answers?)))
    }

    /// The logs a node's `eth_getLogs` gives for `filter`: by `fromBlock` and `toBlock`, or by `blockHash` (EIP-234; a
    /// hash the stream does not have is an unknown block).
    fn logs(&self, filter: &Value) -> Result<Value, Value> {
        let number = |v: &Value| {
            u64::from_str_radix(v.as_str().unwrap().trim_start_matches("0x"), 16).unwrap()
        };
        let (from, to) = match filter["blockHash"].as_str() {
            Some(hash) => match self
                .blocks
                .values()
                .find(|b| b.hash.eq_ignore_ascii_case(hash))
            {
                Some(block) => (block.number, block.number),
                None => {
                    return Err(json!({ "code": -32_000, "message": "unknown block" }));
                }
            },
            None => (number(&filter["fromBlock"]), number(&filter["toBlock"])),
        };
        let addresses: Vec<String> = match &filter["address"] {
            Value::Array(list) => list
                .iter()
                .map(|a| a.as_str().unwrap().to_lowercase())
                .collect(),
            Value::String(one) => vec![one.to_lowercase()],
            Value::Null | Value::Bool(_) | Value::Number(_) | Value::Object(_) => Vec::new(),
        };
        let topics = filter["topics"].as_array().cloned().unwrap_or_default();
        let mut out = Vec::new();
        for block in self.blocks.range(from..=to).map(|(_, b)| b) {
            for log in &block.logs {
                let address = log["address"].as_str().unwrap().to_lowercase();
                if !addresses.is_empty() && !addresses.contains(&address) {
                    continue;
                }
                if !topics_match(&topics, log["topics"].as_array().unwrap()) {
                    continue;
                }
                out.push(json!({
                    "address": address, "topics": log["topics"], "data": log["data"],
                    "blockNumber": format!("{:#x}", block.number), "blockHash": block.hash,
                    "logIndex": format!("{:#x}", log["logIndex"].as_u64().unwrap()),
                    "transactionHash": log["txHash"],
                    "transactionIndex": format!("{:#x}", log["txIndex"].as_u64().unwrap()),
                    "removed": false,
                }));
            }
        }
        Ok(Value::Array(out))
    }

    /// A receipt: every log the stream holds of the transaction (the logs the filters return: a Transfer that no
    /// filter returns is not in the stream, and no rule reads it), its sender when the stream has it, else the zero
    /// address.
    pub(crate) fn receipt(&self, hash: &str) -> Value {
        let Some(block) = self.blocks.values().find(|b| {
            b.logs.iter().any(|log| {
                log["txHash"]
                    .as_str()
                    .is_some_and(|tx| tx.eq_ignore_ascii_case(hash))
            })
        }) else {
            return Value::Null;
        };
        let logs: Vec<Value> = block
            .logs
            .iter()
            .filter(|log| {
                log["txHash"]
                    .as_str()
                    .is_some_and(|tx| tx.eq_ignore_ascii_case(hash))
            })
            .map(|log| {
                json!({
                    "address": log["address"], "topics": log["topics"], "data": log["data"],
                    "blockNumber": format!("{:#x}", block.number), "blockHash": block.hash,
                    "logIndex": format!("{:#x}", log["logIndex"].as_u64().unwrap()),
                    "transactionHash": log["txHash"],
                    "transactionIndex": format!("{:#x}", log["txIndex"].as_u64().unwrap()),
                    "removed": false,
                })
            })
            .collect();
        let from = block
            .senders
            .get(hash)
            .cloned()
            .unwrap_or_else(|| format!("{:#x}", alloy_primitives::Address::ZERO));
        json!({ "transactionHash": hash, "from": from, "blockHash": block.hash,
                "blockNumber": format!("{:#x}", block.number), "logs": logs })
    }

    pub(crate) fn header(&self, tag: &Value) -> Value {
        let tag = tag.as_str().unwrap();
        let block = match tag {
            "latest" | "finalized" | "safe" => self.blocks.values().next_back(),
            hex => {
                let number = u64::from_str_radix(hex.trim_start_matches("0x"), 16).unwrap();
                if let Some((_, header)) = self.before.as_ref().filter(|(n, _)| *n == number) {
                    return header.clone();
                }
                self.blocks.get(&number)
            }
        };
        block.map_or(Value::Null, |b| {
            // the transactions the stream has logs of, by their index
            let transactions: BTreeMap<u64, &Value> = (b.logs.iter())
                .map(|log| (log["txIndex"].as_u64().unwrap(), &log["txHash"]))
                .collect();
            json!({ "number": format!("{:#x}", b.number), "hash": b.hash, "parentHash": b.parent_hash,
                    "timestamp": format!("{:#x}", b.time),
                    "transactions": transactions.values().collect::<Vec<_>>() })
        })
    }

    fn sender(&self, hash: &str) -> Value {
        self.blocks
            .values()
            .find_map(|b| {
                b.senders
                    .get(hash)
                    .map(|from| json!({ "hash": hash, "from": from, "blockHash": b.hash }))
            })
            .unwrap_or(Value::Null)
    }
}

/// A node's topic filter: position by position, null any, a string exactly, an array one of.
fn topics_match(filter: &[Value], topics: &[Value]) -> bool {
    filter
        .iter()
        .enumerate()
        .all(|(i, wanted)| match (wanted, topics.get(i)) {
            (Value::Null, _) => true,
            (Value::String(one), Some(t)) => one.eq_ignore_ascii_case(t.as_str().unwrap()),
            (Value::Array(set), Some(t)) => set.iter().any(|s| {
                s.as_str()
                    .unwrap()
                    .eq_ignore_ascii_case(t.as_str().unwrap())
            }),
            _ => false,
        })
}

impl RpcTransport for FakeChain {
    async fn post(&self, body: Vec<u8>) -> Result<Vec<u8>, TransportError> {
        let request: Value = serde_json::from_slice(&body).unwrap();
        let response = match &request {
            Value::Array(batch) => Value::Array(batch.iter().map(|r| self.answer(r)).collect()),
            single => self.answer(single),
        };
        Ok(serde_json::to_vec(&response).unwrap())
    }
}

/// The stream laid on consecutive numbers, so that it can be read block by block (SYNC.md 10.4): every number between
/// two of its blocks gets an empty block (its time its predecessor's), and every block's parent hash is the hash of the
/// block before it. The logs, senders, numbers and times of the stream's blocks are unchanged, so a catch-up round
/// applies them as on the stream itself.
pub(crate) fn contiguous(stream: &[StreamBlock]) -> Vec<StreamBlock> {
    let mut out: Vec<StreamBlock> = Vec::new();
    for block in stream {
        if let Some(last) = out.last().cloned() {
            let mut previous = last;
            for number in previous.number + 1..block.number {
                let empty = StreamBlock {
                    number,
                    hash: format!("0x{:064x}", 0xe0e0_0000_0000_u64 + number),
                    parent_hash: previous.hash.clone(),
                    time: previous.time,
                    logs: Vec::new(),
                    senders: BTreeMap::new(),
                };
                out.push(empty.clone());
                previous = empty;
            }
        }
        let mut block = block.clone();
        if let Some(previous) = out.last() {
            block.parent_hash = previous.hash.clone();
        }
        out.push(block);
    }
    out
}

/// `n` blocks without logs after `last`, a second apart, each the child of the one before.
pub(crate) fn empty_after(last: &StreamBlock, n: u64) -> Vec<StreamBlock> {
    let mut previous = last.clone();
    (1..=n)
        .map(|i| {
            let number = last.number + i;
            let block = StreamBlock {
                number,
                hash: format!("0x{:064x}", 0xe1e1_0000_0000_u64 + number),
                parent_hash: previous.hash.clone(),
                time: previous.time + 1,
                logs: Vec::new(),
                senders: BTreeMap::new(),
            };
            previous = block.clone();
            block
        })
        .collect()
}
