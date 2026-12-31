//! Tests of the creations each read path takes (EVENTS.md 2.1, "Creations of a read"; SYNC.md 2.1, 2.3) against a
//! scripted chain: a range read ahead after the range that made the clone, a final part and a tail part read with the
//! clone registered. A strategy of the clone is watched and its logs read; a strategy of a contract that only answers
//! as a clone is neither.

use crate::config::Finality;
use crate::fetch::discovery::Discovery;
use crate::fetch::plan::{Contracts, Created};
use crate::fetch::range::{Part, Reader};
use crate::fetch::sizer::RangeSizer;
use crate::fetch::tail::Parent;
use crate::rpc::agree::{Pool, Settings};
use crate::rpc::{Provider, RpcTransport, TransportError};
use crate::test_support::ManualClock;
use alloy_primitives::{Address, B256, U256};
use olobook_core::protocol::topics;
use olobook_core::state::{FlipFactory, Sources};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const BOOK: Address = Address::repeat_byte(0xb0);
const BROKERS: Address = Address::repeat_byte(0xbf);
const FLIPS: Address = Address::repeat_byte(0xf1);
const OWNER: Address = Address::repeat_byte(0x0e);
/// The clone BrokerFactory makes in block 5.
const CLONE: Address = Address::repeat_byte(0xc1);
/// A contract that answers `owner()` and `factory()` as a clone does.
const ANSWERING: Address = Address::repeat_byte(0xbb);
/// The clone's strategy, made in block 15.
const STRATEGY: Address = Address::repeat_byte(0x51);
/// The other contract's strategy, made in block 16.
const OTHER: Address = Address::repeat_byte(0x52);
/// A strategy event's topic; neither Q1, Q3 nor Q4 matches it.
const POLICY: B256 = B256::repeat_byte(0x93);

fn hash(n: u64) -> B256 {
    B256::from(U256::from(0x00c0_ffee_0000_u64 + n))
}

/// The one transaction of block `n`.
fn transaction(n: u64) -> B256 {
    B256::from(U256::from(0x7a00_u64 + n))
}

fn contracts() -> Contracts {
    Contracts {
        book: BOOK,
        sources: Sources {
            routers: Vec::new(),
            broker_factories: vec![BROKERS],
            flip_factories: vec![FlipFactory {
                address: FLIPS,
                broker_factory: BROKERS,
            }],
        },
    }
}

/// One log: `(block, log index, emitter, topics)`, its transaction the block's.
type Scripted = (u64, u64, Address, Vec<B256>);

/// The chain: the clone in block 5; `create(clone)` in block 15 and `create(other)` in block 16, each strategy's
/// `Initialized` before the factory's log; each strategy's own event in block 17. Every request is kept.
struct Chain {
    logs: Vec<Scripted>,
    asked: Mutex<Vec<Value>>,
    /// A read by block range of more blocks than this is refused as too big (SYNC.md 2.2, 2.5).
    cap: Option<u64>,
    /// A read of logs that covers this block is refused as too big, of that block alone too.
    too_big: Option<u64>,
}

impl Chain {
    fn capped(cap: u64) -> Arc<Self> {
        let chain = Arc::into_inner(Self::new()).unwrap();
        Arc::new(Self {
            cap: Some(cap),
            ..chain
        })
    }

    fn new() -> Arc<Self> {
        let created = |broker: Address, strategy: Address| {
            vec![
                topics::STRATEGY_CREATED,
                OWNER.into_word(),
                broker.into_word(),
                strategy.into_word(),
            ]
        };
        let initialized = |broker: Address| {
            vec![
                topics::STRATEGY_INITIALIZED,
                OWNER.into_word(),
                broker.into_word(),
            ]
        };
        Arc::new(Self {
            logs: vec![
                (
                    5,
                    0,
                    BROKERS,
                    vec![topics::BROKER_CREATED, OWNER.into_word(), CLONE.into_word()],
                ),
                (15, 0, STRATEGY, initialized(CLONE)),
                (15, 1, FLIPS, created(CLONE, STRATEGY)),
                (16, 0, OTHER, initialized(ANSWERING)),
                (16, 1, FLIPS, created(ANSWERING, OTHER)),
                (17, 0, STRATEGY, vec![POLICY]),
                (17, 1, OTHER, vec![POLICY]),
            ],
            asked: Mutex::new(Vec::new()),
            cap: None,
            too_big: None,
        })
    }

    fn json(&self, (n, index, address, topics): &Scripted) -> Value {
        json!({ "address": address, "topics": topics, "data": "0x", "blockNumber": format!("{n:#x}"),
                "blockHash": hash(*n), "logIndex": format!("{index:#x}"),
                "transactionHash": transaction(*n), "transactionIndex": "0x0",
                "removed": false })
    }

    /// The logs `filter` matches, as a node matches them: its blocks, its addresses, its topic 0; a range longer than
    /// the cap refused.
    fn logs(&self, filter: &Value) -> Result<Value, Value> {
        let number = |key: &str| {
            filter[key]
                .as_str()
                .map(|v| u64::from_str_radix(v.trim_start_matches("0x"), 16).unwrap())
        };
        let by_hash: Option<B256> = serde_json::from_value(filter["blockHash"].clone()).ok();
        let (from, to) = match by_hash {
            Some(by) => {
                let n = (1..1_000).find(|n| hash(*n) == by).unwrap();
                (n, n)
            }
            None => (number("fromBlock").unwrap(), number("toBlock").unwrap()),
        };
        let too_big = self.too_big.is_some_and(|n| (from..=to).contains(&n));
        if too_big || self.cap.is_some_and(|cap| to - from + 1 > cap) {
            return Err(
                json!({ "code": -32_005, "message": "query returned more than 10000 results" }),
            );
        }
        let addresses: Option<Vec<Address>> =
            serde_json::from_value(filter["address"].clone()).ok();
        let topic0: Option<Vec<B256>> = serde_json::from_value(filter["topics"][0].clone()).ok();
        Ok(Value::Array(
            self.logs
                .iter()
                .filter(|(n, _, address, topics)| {
                    (from..=to).contains(n)
                        && addresses.as_ref().is_none_or(|list| list.contains(address))
                        && topic0
                            .as_ref()
                            .is_none_or(|set| topics.first().is_some_and(|t| set.contains(t)))
                })
                .map(|log| self.json(log))
                .collect(),
        ))
    }

    fn answer(&self, call: &Value) -> Value {
        let params = &call["params"];
        let result = match call["method"].as_str().unwrap() {
            "eth_getBlockByNumber" => {
                let n = params[0].as_str().unwrap();
                let n = u64::from_str_radix(n.trim_start_matches("0x"), 16).unwrap();
                json!({ "number": format!("{n:#x}"), "hash": hash(n), "parentHash": hash(n - 1),
                        "timestamp": format!("{:#x}", 1_000 + n), "transactions": [transaction(n)] })
            }
            "eth_getTransactionReceipt" => {
                let n = (1..1_000).find(|n| json!(transaction(*n)) == params[0]);
                let n = n.unwrap();
                let logs: Vec<Value> = (self.logs.iter())
                    .filter(|(block, ..)| *block == n)
                    .map(|log| self.json(log))
                    .collect();
                json!({ "transactionHash": transaction(n), "from": OWNER, "blockHash": hash(n),
                        "blockNumber": format!("{n:#x}"), "logs": logs })
            }
            "eth_getLogs" => match self.logs(&params[0]) {
                Ok(logs) => logs,
                Err(error) => return json!({ "jsonrpc": "2.0", "id": call["id"], "error": error }),
            },
            other => panic!("unexpected {other}"),
        };
        json!({ "jsonrpc": "2.0", "id": call["id"], "result": result })
    }

    /// Every address list a log request named.
    fn address_lists(&self) -> Vec<Vec<Address>> {
        let asked = self.asked.lock().unwrap();
        let mut calls = Vec::new();
        for request in asked.iter() {
            match request {
                Value::Array(batch) => calls.extend(batch.iter().cloned()),
                single => calls.push(single.clone()),
            }
        }
        calls
            .iter()
            .filter(|call| call["method"] == "eth_getLogs")
            .filter_map(|call| serde_json::from_value(call["params"][0]["address"].clone()).ok())
            .collect()
    }
}

impl RpcTransport for Arc<Chain> {
    async fn post(&self, body: Vec<u8>) -> Result<Vec<u8>, TransportError> {
        let request: Value = serde_json::from_slice(&body).unwrap();
        self.asked.lock().unwrap().push(request.clone());
        let response = match &request {
            Value::Array(batch) => {
                Value::Array(batch.iter().map(|call| self.answer(call)).collect())
            }
            single => self.answer(single),
        };
        Ok(serde_json::to_vec(&response).unwrap())
    }
}

fn pool(chain: &Arc<Chain>) -> Pool<Arc<Chain>> {
    let settings = Settings {
        threshold: 1,
        quarantine: Duration::from_secs(60),
        max_head_age: u64::MAX,
        max_head_lag: u64::MAX,
        finality: Finality::Depth(64),
    };
    Pool::new(
        vec![Provider::new(0, Arc::clone(chain))],
        settings,
        Arc::new(ManualClock::new_for_test(1_000)),
    )
    .labeled("8453")
}

/// The `(block, log index, emitter)` of every log a part applies.
fn applied(part: &Part) -> Vec<(u64, u32, Address)> {
    part.blocks
        .iter()
        .flat_map(|block| {
            block
                .logs
                .iter()
                .map(move |log| (block.number, log.log_index, log.address))
        })
        .collect()
}

/// The clone, the strategy, both or none.
fn created(clone: bool, strategy: bool) -> Created {
    Created {
        clones: clone.then_some(CLONE).into_iter().collect(),
        strategies: strategy.then_some(STRATEGY).into_iter().collect(),
    }
}

/// What a read of `[11, 20]` with the clone watched applies: both factory logs, the clone's strategy's own logs, none
/// of the other's.
fn of_the_clone() -> Vec<(u64, u32, Address)> {
    vec![
        (15, 0, STRATEGY),
        (15, 1, FLIPS),
        (16, 1, FLIPS),
        (17, 0, STRATEGY),
    ]
}

/// Spec: SYNC 2.1 (a range read ahead takes its creations with every earlier range's: the clone range [1, 10] made is
/// the broker of a strategy range [11, 20] makes), EVENTS 2.1 ("Creations of a read"), 5.5
#[tokio::test]
async fn a_range_read_ahead_takes_its_creations_with_the_earlier_ranges() {
    let chain = Chain::new();
    let pool = pool(&chain);
    let contracts = contracts();
    let reader = Reader {
        pool: &pool,
        contracts: &contracts,
        book_start: 1,
    };
    let sizer = Mutex::new(RangeSizer::new(1_000, 1_000));
    let discovery = Discovery::new(created(false, false));
    discovery.open(1);
    discovery.open(11);
    // the later range first: it waits for the earlier one's creations
    let (later, earlier) = tokio::join!(
        reader.ahead_part(&sizer, &discovery, 11, 20),
        reader.ahead_part(&sizer, &discovery, 1, 10),
    );
    let (later, earlier) = (later.unwrap(), earlier.unwrap());
    assert_eq!(earlier.creations, created(true, false));
    assert_eq!(later.creations, created(false, true));
    assert_eq!(applied(&later), of_the_clone());
    assert!(
        chain
            .address_lists()
            .iter()
            .all(|list| !list.contains(&OTHER)),
        "the other strategy is never asked for"
    );
}

/// Spec: SYNC 2.3 (a final part's Q1 and a tail part's Q1 of every block, each taken with the address lists the range
/// is read with), EVENTS 2.1 ("Creations of a read"), 5.5
#[tokio::test]
async fn a_final_and_a_tail_part_take_their_creations_with_the_registered_clones() {
    let chain = Chain::new();
    let pool = pool(&chain);
    let contracts = contracts();
    let reader = Reader {
        pool: &pool,
        contracts: &contracts,
        book_start: 1,
    };
    let mut sizer = RangeSizer::new(1_000, 1_000);
    let part = reader
        .final_part(&mut sizer, &created(true, false), 11, 20)
        .await
        .unwrap();
    assert_eq!(part.creations, created(false, true));
    assert_eq!(applied(&part), of_the_clone());
    let parent = Parent {
        number: 10,
        hash: hash(10),
        is_cursor: true,
    };
    let part = reader
        .tail_part(&created(true, false), parent, 20)
        .await
        .unwrap();
    assert_eq!(part.creations, created(false, true));
    assert_eq!(applied(&part), of_the_clone());
    // read with nothing registered, a strategy of the clone counts only with its BrokerCreated in the same read
    let alone = reader
        .tail_part(&created(false, false), parent, 20)
        .await
        .unwrap();
    assert_eq!(alone.creations, created(false, false));
    let whole = reader
        .tail_part(
            &created(false, false),
            Parent {
                number: 0,
                hash: hash(0),
                is_cursor: true,
            },
            20,
        )
        .await
        .unwrap();
    assert_eq!(whole.creations, created(true, true));
    assert!(
        chain
            .address_lists()
            .iter()
            .all(|list| !list.contains(&OTHER)),
        "the other strategy is never asked for"
    );
}

/// Spec: SYNC 2.2 (a span refused as too big is read as its halves, in order, each watching the creations of the ones
/// before: the clone of [1, 10] is the broker of the strategy [11, 20] makes), 2.3, EVENTS 2.1 ("Creations of a read")
#[tokio::test]
async fn a_split_final_part_watches_its_earlier_pieces_creations() {
    let chain = Chain::capped(10);
    let pool = pool(&chain);
    let contracts = contracts();
    let reader = Reader {
        pool: &pool,
        contracts: &contracts,
        book_start: 1,
    };
    let mut sizer = RangeSizer::new(1_000, 1_000);
    let part = reader
        .final_part(&mut sizer, &created(false, false), 1, 20)
        .await
        .unwrap();
    assert_eq!(part.creations, created(true, true));
    let mut expected = vec![(5, 0, BROKERS)];
    expected.extend(of_the_clone());
    assert_eq!(applied(&part), expected);
    let ranges: Vec<(Value, Value)> = (chain.asked.lock().unwrap().iter())
        .filter(|call| call["method"] == "eth_getLogs")
        .map(|call| {
            (
                call["params"][0]["fromBlock"].clone(),
                call["params"][0]["toBlock"].clone(),
            )
        })
        .collect();
    assert!(
        ranges.contains(&(json!("0xb"), json!("0x14"))),
        "the second half read on its own: {ranges:?}"
    );
}

/// Spec: SYNC 2.2 (one block alone cannot be split), 2.3 ("A block refused as too big": a final block refused by its
/// number is read by its receipts, in a part read in order and in one read ahead, its creations taken as from its logs)
#[tokio::test]
async fn a_final_block_refused_as_too_big_is_read_by_its_receipts() {
    let chain = Arc::into_inner(Chain::new()).unwrap();
    let chain = Arc::new(Chain {
        too_big: Some(15),
        ..chain
    });
    let pool = pool(&chain);
    let contracts = contracts();
    let reader = Reader {
        pool: &pool,
        contracts: &contracts,
        book_start: 1,
    };
    let mut sizer = RangeSizer::new(1_000, 1_000);
    let part = reader
        .final_part(&mut sizer, &created(true, false), 11, 20)
        .await
        .unwrap();
    assert_eq!(part.creations, created(false, true));
    assert_eq!(applied(&part), of_the_clone());
    let sizer = Mutex::new(RangeSizer::new(1_000, 1_000));
    let discovery = Discovery::new(created(true, false));
    discovery.open(11);
    let ahead = reader.ahead_part(&sizer, &discovery, 11, 20).await.unwrap();
    assert_eq!(ahead, part);
}

/// Spec: SYNC 2.3 (a range's tail part rests on its final part and watches the clones and strategies the final part
/// created: the clone of the final part [1, 10] is the broker of the strategy of the tail part [11, 20]), EVENTS 2.1
#[tokio::test]
async fn a_tail_part_watches_its_final_parts_creations() {
    let chain = Chain::new();
    let pool = pool(&chain);
    let contracts = contracts();
    let reader = Reader {
        pool: &pool,
        contracts: &contracts,
        book_start: 1,
    };
    let mut sizer = RangeSizer::new(1_000, 1_000);
    let cursor = Parent {
        number: 0,
        hash: hash(0),
        is_cursor: true,
    };
    let blocks = reader
        .range(&mut sizer, &created(false, false), cursor, (10, 20))
        .await
        .unwrap();
    let logs: Vec<(u64, u32, Address)> = blocks
        .iter()
        .flat_map(|block| {
            (block.logs.iter()).map(move |log| (block.number, log.log_index, log.address))
        })
        .collect();
    let mut expected = vec![(5, 0, BROKERS)];
    expected.extend(of_the_clone());
    assert_eq!(logs, expected);
    // the tail part is every block of [11, 20]; the final part, the blocks with logs and its last
    let numbers: Vec<u64> = blocks.iter().map(|block| block.number).collect();
    let mut tail: Vec<u64> = vec![5, 10];
    tail.extend(11..=20);
    assert_eq!(numbers, tail);
}
