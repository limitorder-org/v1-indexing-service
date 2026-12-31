//! Tests of the tail part read in batched steps (SYNC.md 2.3, "Tail part"; 2.5, Batches and "Not found"; 3.3, "Reads
//! asked together") against scripted chains, each request taking one round trip of [`RTT`] on paused time.

use super::*;
use crate::config::Finality;
use crate::fetch::plan::Contracts;
use crate::rpc::agree::{Pool, Settings};
use crate::rpc::{Provider, TransportError};
use crate::test_support::ManualClock;
use alloy_primitives::U256;
use olobook_core::state::{FlipFactory, Sources};
use serde_json::json;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

/// One request's round trip.
const RTT: Duration = Duration::from_millis(100);
const BOOK: Address = Address::repeat_byte(0xb0);
const ROUTER: Address = Address::repeat_byte(0xa0);
const BROKERS: Address = Address::repeat_byte(0xbf);
const FLIPS: Address = Address::repeat_byte(0xf1);
const WALLET: Address = Address::repeat_byte(0x77);
/// The topic of every book log of the chain: none of Q1, Q3 or Q4 matches it.
const TOPIC: B256 = B256::repeat_byte(0x11);

/// The hash of block `n` of the chain.
fn hash(n: u64) -> B256 {
    B256::from(U256::from(0x00c0_ffee_0000_u64 + n))
}

/// The transaction of block `n`'s one book log.
fn tx(n: u64) -> B256 {
    B256::from(U256::from(0x7a00_0000_u64 + n))
}

/// What one scripted provider does unlike the chain.
#[derive(Clone, Copy, Default)]
struct Quirks {
    /// Names this block's header with another hash.
    header_lie: Option<u64>,
    /// Answers this block's book logs with other data.
    logs_lie: Option<u64>,
    /// Answers every log read by this block's hash with "unknown block".
    unknown: Option<u64>,
    /// Refuses a batch of more calls than this with HTTP 413.
    cap: Option<usize>,
    /// This block's header rests on another parent than the block before it.
    fork: Option<u64>,
    /// Has no block above this one.
    head: Option<u64>,
    /// Refuses this block's logs as too big, and its receipt too when the flag says so.
    too_big: Option<(u64, bool)>,
    /// Once logs were asked for, has another block of this number, one of no transaction.
    moved: Option<u64>,
}

/// The error of a provider that refuses an answer as too big (SYNC.md 2.5).
fn too_big() -> Value {
    json!({ "code": -32_005, "message": "response too large" })
}

/// A chain whose block `n` has the hash `hash(n)`, rests on `hash(n - 1)` and holds one book log, as one provider
/// answers it; every request body is kept.
struct Chain {
    quirks: Quirks,
    posts: Mutex<Vec<Value>>,
}

impl Chain {
    fn new(quirks: Quirks) -> Arc<Self> {
        Arc::new(Self {
            quirks,
            posts: Mutex::new(Vec::new()),
        })
    }

    /// Every call it was sent, as `(method, params)`, in the order sent.
    fn calls(&self) -> Vec<(String, Value)> {
        let posts = self.posts.lock().unwrap();
        let mut calls = Vec::new();
        for post in posts.iter() {
            let one = |call: &Value| {
                (
                    call["method"].as_str().unwrap().to_owned(),
                    call["params"].clone(),
                )
            };
            match post {
                Value::Array(batch) => calls.extend(batch.iter().map(one)),
                single => calls.push(one(single)),
            }
        }
        calls
    }

    /// How many requests it was sent.
    fn requests(&self) -> usize {
        self.posts.lock().unwrap().len()
    }

    fn header(&self, n: u64) -> Value {
        if self.quirks.head.is_some_and(|head| n > head) {
            return Value::Null;
        }
        if self.quirks.moved == Some(n) && !asked(self, "eth_getLogs").is_empty() {
            return json!({ "number": format!("{n:#x}"), "hash": B256::repeat_byte(0xab), "transactions": [] });
        }
        let own = if self.quirks.header_lie == Some(n) {
            B256::repeat_byte(0xdd)
        } else {
            hash(n)
        };
        let parent = if self.quirks.fork == Some(n) {
            B256::repeat_byte(0xee)
        } else {
            hash(n - 1)
        };
        json!({ "number": format!("{n:#x}"), "hash": own, "parentHash": parent, "timestamp": format!("{:#x}", 1_000 + n),
                "transactions": [tx(n)] })
    }

    fn log(&self, n: u64) -> Value {
        let data = if self.quirks.logs_lie == Some(n) {
            "0x01"
        } else {
            "0x"
        };
        json!({ "address": BOOK, "topics": [TOPIC], "data": data, "blockNumber": format!("{n:#x}"),
                "blockHash": hash(n), "logIndex": "0x0", "transactionHash": tx(n), "transactionIndex": "0x0",
                "removed": false })
    }

    /// The logs `filter` matches by its block hash, as a node matches them; an unknown hash is an error.
    fn logs(&self, filter: &Value) -> Result<Value, Value> {
        let by: B256 = serde_json::from_value(filter["blockHash"].clone()).unwrap();
        let Some(n) = (1..10_000).find(|n| hash(*n) == by) else {
            return Err(json!({ "code": -32_000, "message": "unknown block" }));
        };
        if self.quirks.unknown == Some(n) {
            return Err(json!({ "code": -32_000, "message": "unknown block" }));
        }
        if self.quirks.too_big.is_some_and(|(refused, _)| refused == n) {
            return Err(too_big());
        }
        let address_matches = match &filter["address"] {
            Value::Array(list) => list
                .iter()
                .any(|a| a.as_str().unwrap().parse::<Address>().unwrap() == BOOK),
            _ => true,
        };
        let topics_match = match &filter["topics"] {
            Value::Array(topics) => {
                topics.iter().enumerate().all(|(at, wanted)| match wanted {
                    Value::Array(any) => {
                        at == 0
                            && any
                                .iter()
                                .any(|t| t.as_str().unwrap().parse::<B256>().unwrap() == TOPIC)
                    }
                    _ => true,
                }) && topics.len() <= 1
            }
            _ => true,
        };
        Ok(if address_matches && topics_match {
            json!([self.log(n)])
        } else {
            json!([])
        })
    }

    fn answer(&self, call: &Value) -> Value {
        let params = &call["params"];
        let result = match call["method"].as_str().unwrap() {
            "eth_getBlockByNumber" => {
                let number = params[0].as_str().unwrap();
                Ok(self.header(u64::from_str_radix(number.trim_start_matches("0x"), 16).unwrap()))
            }
            "eth_getLogs" => self.logs(&params[0]),
            "eth_getTransactionByHash" => {
                let asked: B256 = serde_json::from_value(params[0].clone()).unwrap();
                let n = (1..10_000).find(|n| tx(*n) == asked).unwrap();
                Ok(json!({ "hash": asked, "from": WALLET, "blockHash": hash(n) }))
            }
            "eth_getTransactionReceipt" => {
                let asked: B256 = serde_json::from_value(params[0].clone()).unwrap();
                let n = (1..10_000).find(|n| tx(*n) == asked).unwrap();
                if self.quirks.too_big == Some((n, true)) {
                    Err(too_big())
                } else {
                    Ok(
                        json!({ "transactionHash": asked, "from": WALLET, "blockHash": hash(n),
                               "blockNumber": format!("{n:#x}"), "logs": [self.log(n)] }),
                    )
                }
            }
            other => panic!("unexpected {other}"),
        };
        match result {
            Ok(result) => json!({ "jsonrpc": "2.0", "id": call["id"], "result": result }),
            Err(error) => json!({ "jsonrpc": "2.0", "id": call["id"], "error": error }),
        }
    }
}

impl RpcTransport for Arc<Chain> {
    async fn post(&self, body: Vec<u8>) -> Result<Vec<u8>, TransportError> {
        tokio::time::sleep(RTT).await;
        let request: Value = serde_json::from_slice(&body).unwrap();
        self.posts.lock().unwrap().push(request.clone());
        if let (Some(cap), Value::Array(batch)) = (self.quirks.cap, &request)
            && batch.len() > cap
        {
            return Err(TransportError::Status {
                status: 413,
                body: "batch too large".to_owned(),
            });
        }
        let response = match &request {
            Value::Array(batch) => {
                Value::Array(batch.iter().map(|call| self.answer(call)).collect())
            }
            single => self.answer(single),
        };
        Ok(serde_json::to_vec(&response).unwrap())
    }
}

fn pool(chains: &[Arc<Chain>], threshold: usize) -> Pool<Arc<Chain>> {
    let settings = Settings {
        threshold,
        quarantine: Duration::from_secs(60),
        max_head_age: u64::MAX,
        max_head_lag: u64::MAX,
        finality: Finality::Depth(64),
    };
    let providers = chains
        .iter()
        .enumerate()
        .map(|(index, chain)| Provider::new(index, Arc::clone(chain)))
        .collect();
    Pool::new(
        providers,
        settings,
        Arc::new(ManualClock::new_for_test(1_000)),
    )
    .labeled("8453")
}

/// Every source configured: Q1 to Q4 are each sent.
fn contracts() -> Contracts {
    Contracts {
        book: BOOK,
        sources: Sources {
            routers: vec![ROUTER],
            broker_factories: vec![BROKERS],
            flip_factories: vec![FlipFactory {
                address: FLIPS,
                broker_factory: BROKERS,
            }],
        },
    }
}

/// The tail `[from, to]` read from `chains` with threshold `threshold`, the book starting at `book_start`.
async fn read(
    chains: &[Arc<Chain>],
    threshold: usize,
    (from, to): (u64, u64),
    book_start: u64,
) -> Result<TailPart, RangeError> {
    let pool = pool(chains, threshold);
    let contracts = contracts();
    let reader = Reader {
        pool: &pool,
        contracts: &contracts,
        book_start,
    };
    let parent = Parent {
        number: from - 1,
        hash: hash(from - 1),
        is_cursor: true,
    };
    reader.tail_part(&Created::default(), parent, to).await
}

/// The tail `[from, to]` as the chain has it: every block with its book log.
fn expected(from: u64, to: u64) -> Vec<(u64, B256, usize)> {
    (from..=to).map(|n| (n, hash(n), 1)).collect()
}

fn blocks(part: &TailPart) -> Vec<(u64, B256, usize)> {
    part.blocks
        .iter()
        .map(|block| (block.number, block.hash, block.logs.len()))
        .collect()
}

/// The calls of `method` a provider was sent, as the block numbers or hashes they name.
fn asked(chain: &Chain, method: &str) -> Vec<Value> {
    chain
        .calls()
        .into_iter()
        .filter(|(m, _)| m == method)
        .map(|(_, params)| match method {
            "eth_getLogs" => params[0]["blockHash"].clone(),
            _ => params[0].clone(),
        })
        .collect()
}

/// Spec: SYNC 2.3 ("Tail part": a tail part costs at most four round trips per provider asked, the headers, Q1, Q2 to
/// Q4 and the senders, whatever its length), 2.5 (Batches: at most 100 calls a batch, several sent at once)
#[tokio::test(start_paused = true)]
async fn a_tail_parts_round_trips_do_not_grow_with_its_length() {
    for (from, to) in [(101, 104), (101, 164)] {
        let chains = [Chain::new(Quirks::default()), Chain::new(Quirks::default())];
        let start = Instant::now();
        // the book starts at the tail's first block: its first log's sender is read (SYNC 2.4)
        let part = read(&chains, 2, (from, to), from).await.unwrap();
        assert_eq!(start.elapsed(), RTT * 4, "the tail {from} to {to}");
        assert_eq!(blocks(&part), expected(from, to));
        assert_eq!(
            part.blocks.first().unwrap().senders,
            BTreeMap::from([(tx(from), WALLET)])
        );
        // 64 blocks' Q2 to Q4 are 192 calls: two batches of at most 100, sent at once
        let q2_to_q4 = (to - from + 1) * 3;
        let batches = 3 + usize::try_from(q2_to_q4.div_ceil(100)).unwrap();
        for chain in &chains {
            assert_eq!(chain.requests(), batches, "the tail {from} to {to}");
        }
    }
}

/// Spec: SYNC 3.3 ("Reads asked together": each read agreed on its own; only a read not yet accepted is asked of the
/// next healthy provider; a provider whose answer differs from the accepted value is outvoted, step 5)
#[tokio::test(start_paused = true)]
async fn a_disagreement_on_one_block_asks_the_next_provider_that_read_alone() {
    let liar = Quirks {
        header_lie: Some(105),
        ..Quirks::default()
    };
    let chains = [
        Chain::new(Quirks::default()),
        Chain::new(liar),
        Chain::new(Quirks::default()),
    ];
    let pool = pool(&chains, 2);
    let contracts = contracts();
    let reader = Reader {
        pool: &pool,
        contracts: &contracts,
        book_start: 1,
    };
    let parent = Parent {
        number: 100,
        hash: hash(100),
        is_cursor: true,
    };
    let part = reader
        .tail_part(&Created::default(), parent, 110)
        .await
        .unwrap();
    assert_eq!(blocks(&part), expected(101, 110));
    assert_eq!(
        asked(&chains[2], "eth_getBlockByNumber"),
        vec![json!("0x69")]
    );
    assert_eq!(pool.healthy(), vec![0, 2], "the liar is outvoted");
}

/// Spec: SYNC 3.3 ("Reads asked together": an outvoted provider's answers to the step's other reads count as any
/// other's, so only the read it was outvoted on is asked of the next provider), 2.3 (tail step 2: Q2 to Q4 of a block,
/// one read)
#[tokio::test(start_paused = true)]
async fn an_outvoted_providers_other_answers_count() {
    let liar = Quirks {
        logs_lie: Some(107),
        ..Quirks::default()
    };
    let chains = [
        Chain::new(Quirks::default()),
        Chain::new(liar),
        Chain::new(Quirks::default()),
    ];
    let part = read(&chains, 2, (101, 110), 1).await.unwrap();
    assert_eq!(blocks(&part), expected(101, 110));
    let block = part
        .blocks
        .iter()
        .find(|block| block.number == 107)
        .unwrap();
    assert_eq!(
        block.logs.first().unwrap().data,
        Vec::<u8>::new(),
        "the chain's log"
    );
    assert_eq!(
        asked(&chains[2], "eth_getLogs"),
        vec![json!(hash(107)); 3],
        "Q2, Q3 and Q4 of block 107, and nothing else"
    );
    assert!(asked(&chains[2], "eth_getBlockByNumber").is_empty());
}

/// Spec: SYNC 2.3 (tail step 1: the headers MUST form one chain; a header that does not rest on the block before it, or
/// a block the chain no longer has, moves the round; a first header that does not rest on the cursor is a reorg of the
/// tail, 4.2)
#[tokio::test(start_paused = true)]
async fn a_reorg_inside_the_tail_starts_the_round_again() {
    let forked = Quirks {
        fork: Some(106),
        ..Quirks::default()
    };
    let moved = read(&[Chain::new(forked), Chain::new(forked)], 2, (101, 110), 1).await;
    assert!(matches!(moved, Err(RangeError::Moved(_))), "{moved:?}");
    let shorter = Quirks {
        head: Some(108),
        ..Quirks::default()
    };
    let gone = read(
        &[Chain::new(shorter), Chain::new(shorter)],
        2,
        (101, 110),
        1,
    )
    .await;
    assert_eq!(
        gone.err(),
        Some(RangeError::Moved("no block 109".to_owned()))
    );
    let first = Quirks {
        fork: Some(101),
        ..Quirks::default()
    };
    let reorged = read(&[Chain::new(first), Chain::new(first)], 2, (101, 110), 1).await;
    assert_eq!(reorged.err(), Some(RangeError::Reorged { block: 100 }));
}

/// The fallback counts of `rendered` for provider 0 of chain 8453: refused, then waiting.
fn fallbacks(rendered: &str) -> (f64, f64) {
    let count = |reason: &str| {
        let series = format!(
            "olobook_rpc_batch_fallbacks_total{{chain=\"8453\",provider=\"0\",reason=\"{reason}\"}}"
        );
        rendered
            .lines()
            .find_map(|line| line.strip_prefix(&series))
            .map_or(0.0, |value| value.trim().parse().unwrap())
    };
    (count("refused"), count("waiting"))
}

/// Spec: SYNC 2.5 (Batches: a provider that refuses a batch, a 413 for one too big, is sent its calls as single
/// requests, and every later batch's while the wait runs; each batch sent so is counted in
/// `olobook_rpc_batch_fallbacks_total`, 9, `refused` or `waiting`)
#[test]
fn a_refused_batch_goes_as_single_requests_and_is_counted() {
    let capped = Quirks {
        cap: Some(50),
        ..Quirks::default()
    };
    let chain = Chain::new(capped);
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap();
    let part = metrics::with_local_recorder(&recorder, || {
        runtime.block_on(read(std::slice::from_ref(&chain), 1, (101, 164), 1))
    })
    .unwrap();
    assert_eq!(blocks(&part), expected(101, 164));
    // the headers' batch of 64 calls is refused; Q1 (64 calls) and Q2 to Q4 (two batches, 192 calls) go as single
    // requests while the wait runs
    assert_eq!(fallbacks(&handle.render()), (1.0, 3.0));
    let batches = chain
        .posts
        .lock()
        .unwrap()
        .iter()
        .filter(|post| post.is_array())
        .count();
    assert_eq!(batches, 1, "the refused one, and no batch after it");
    assert_eq!(chain.requests(), 1 + 64 + 64 + 192);
}

/// Spec: SYNC 2.3 (tail step 2: a provider that does not know a hash is asked again as 2.5 says, "Not found", 50 ms
/// apart, up to 10 times; then its answer to that block's read fails and the read is asked of the next healthy
/// provider, 3.3; a round that cannot agree starts again)
#[tokio::test(start_paused = true)]
async fn an_unknown_hash_inside_a_batch_is_asked_again_then_read_elsewhere() {
    let lacking = Quirks {
        unknown: Some(104),
        ..Quirks::default()
    };
    let chains = [
        Chain::new(Quirks::default()),
        Chain::new(lacking),
        Chain::new(Quirks::default()),
    ];
    let part = read(&chains, 2, (101, 108), 1).await.unwrap();
    assert_eq!(blocks(&part), expected(101, 108));
    let q1_of_104 = |chain: &Chain| {
        chain
            .calls()
            .iter()
            .filter(|(method, params)| {
                method == "eth_getLogs"
                    && params[0]["blockHash"] == json!(hash(104))
                    && params[0]["address"] == json!([BROKERS, FLIPS])
            })
            .count()
    };
    assert_eq!(q1_of_104(&chains[1]), 11, "asked once, then 10 times again");
    assert_eq!(
        asked(&chains[2], "eth_getLogs"),
        vec![json!(hash(104)); 4],
        "Q1, then Q2 to Q4 of block 104, and nothing else"
    );
    let both = [Chain::new(lacking), Chain::new(lacking)];
    let moved = read(&both, 2, (101, 108), 1).await;
    assert!(matches!(moved, Err(RangeError::Moved(_))), "{moved:?}");
}

/// Spec: SYNC 2.3 ("A block refused as too big": a tail block's logs refused by their hash are read from that provider
/// by the block's receipts, and agree with another's logs; the other blocks' reads are unchanged), 3.6 (refused both
/// ways by too many providers, the block is too big: the round is not started again)
#[tokio::test(start_paused = true)]
async fn a_tail_block_refused_as_too_big_is_read_by_its_receipts() {
    let refusing = |receipts_too: bool| {
        Chain::new(Quirks {
            too_big: Some((104, receipts_too)),
            ..Quirks::default()
        })
    };
    let chains = [refusing(false), Chain::new(Quirks::default())];
    let part = read(&chains, 2, (101, 108), 1).await.unwrap();
    assert_eq!(blocks(&part), expected(101, 108));
    // Q1 is one read, Q2 to Q4 another
    assert_eq!(
        asked(&chains[0], "eth_getTransactionReceipt"),
        vec![json!(tx(104)); 2]
    );
    assert!(asked(&chains[1], "eth_getTransactionReceipt").is_empty());
    let chains = [
        refusing(true),
        refusing(true),
        Chain::new(Quirks::default()),
    ];
    assert_eq!(
        read(&chains, 2, (101, 108), 1).await,
        Err(RangeError::Agree(AgreeError::TooBig { block: 104 }))
    );
}

/// Spec: SYNC 2.3 ("A block refused as too big": the block read whole MUST be the one the read names, by its hash; tail
/// step 2: a read that cannot agree starts the round again from the headers)
#[tokio::test(start_paused = true)]
async fn a_tail_block_replaced_before_it_is_read_whole_starts_the_round_again() {
    let chains = [Chain::new(Quirks {
        too_big: Some((104, false)),
        moved: Some(104),
        ..Quirks::default()
    })];
    let moved = read(&chains, 1, (101, 108), 1).await;
    assert!(matches!(moved, Err(RangeError::Moved(_))), "{moved:?}");
}
