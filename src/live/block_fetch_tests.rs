//! Tests of the per-block fetch (SYNC.md 10.4, 3.5, 2.5) against a scripted chain: headers by number, logs by block
//! hash filtered by address as a node filters them, and receipts holding every log of their transaction.

use super::*;
use crate::config::{Finality, FinalityTag};
use crate::fetch::plan::Contracts;
use crate::rpc::TransportError;
use crate::rpc::agree::Settings;
use crate::test_support::ManualClock;
use alloy_primitives::address;
use olobook_core::protocol::topics;
use olobook_core::state::{FlipFactory, Sources};
use serde_json::json;
use std::sync::{Arc, Mutex};
use std::time::Duration;

const BOOK: Address = address!("0x00000000000000000000000000000000000000b0");
const ROUTER: Address = address!("0x00000000000000000000000000000000000000a0");
const FACTORY: Address = address!("0x00000000000000000000000000000000000000f0");
const CLONE: Address = address!("0x00000000000000000000000000000000000000c1");
const WALLET: Address = address!("0x0000000000000000000000000000000000000077");
const TOKEN: Address = address!("0x0000000000000000000000000000000000000071");
const OTHER: Address = address!("0x0000000000000000000000000000000000000078");

/// A log of the scripted chain: its emitter, topics, index and transaction (by byte).
#[derive(Clone)]
struct ChainLog {
    address: Address,
    topics: Vec<B256>,
    index: u64,
    tx: u8,
}

fn log(address: Address, topics: Vec<B256>, index: u64, tx: u8) -> ChainLog {
    ChainLog {
        address,
        topics,
        index,
        tx,
    }
}

/// What a provider refuses as too big.
#[derive(Clone, Copy, PartialEq, Eq)]
enum TooBig {
    /// Every `eth_getLogs`.
    Logs,
    /// Every `eth_getLogs` and receipt.
    LogsAndReceipts,
    /// Every `eth_getLogs`; after the first, its chain has another block of this number, one of no transaction.
    LogsThenMoved,
}

/// One block of the scripted chain, every log of its transactions included.
struct Chain {
    number: u64,
    hash: B256,
    parent: B256,
    logs: Vec<ChainLog>,
    /// The hash its receipts name (another block's to make them lie).
    receipt_block: B256,
    /// Header asks answered null before the header is given.
    absent: Mutex<u32>,
    /// Header asks answered with a header that does not decode, before the header is given.
    garbled: Mutex<u32>,
    /// Log asks answered with logs that do not decode, before the logs are given.
    garbled_logs: Mutex<u32>,
    /// The hash its logs name in place of the block's (another block's to make them lie).
    logs_block: B256,
    /// What it refuses as too big, if anything.
    too_big: Option<TooBig>,
    /// Every request body received.
    posts: Mutex<Vec<Value>>,
}

#[derive(Clone)]
struct Scripted(Arc<Chain>);

impl Chain {
    fn new(logs: Vec<ChainLog>) -> Chain {
        Chain {
            number: 100,
            hash: B256::repeat_byte(0x64),
            parent: B256::repeat_byte(0x63),
            logs,
            receipt_block: B256::repeat_byte(0x64),
            absent: Mutex::new(0),
            garbled: Mutex::new(0),
            garbled_logs: Mutex::new(0),
            logs_block: B256::repeat_byte(0x64),
            too_big: None,
            posts: Mutex::new(Vec::new()),
        }
    }

    /// The number of calls of `method` it was sent.
    fn asked(&self, method: &str) -> usize {
        let posts = self.posts.lock().unwrap();
        (posts.iter())
            .map(|post| match post {
                Value::Array(batch) => batch.iter().filter(|call| call["method"] == method).count(),
                single => usize::from(single["method"] == method),
            })
            .sum()
    }

    fn json(&self, log: &ChainLog) -> Value {
        json!({ "address": log.address, "topics": log.topics, "data": "0x",
                "blockNumber": format!("{:#x}", self.number), "blockHash": self.hash,
                "logIndex": format!("{:#x}", log.index), "transactionHash": B256::repeat_byte(log.tx),
                "transactionIndex": format!("{:#x}", log.tx), "removed": false })
    }

    fn answer(&self, method: &str, params: &Value) -> Value {
        match method {
            "eth_getBlockByNumber" => {
                let mut absent = self.absent.lock().unwrap();
                if *absent > 0 {
                    *absent -= 1;
                    return Value::Null;
                }
                let mut garbled = self.garbled.lock().unwrap();
                if *garbled > 0 {
                    *garbled -= 1;
                    return json!({ "number": "not a quantity" });
                }
                // three transactions, by byte 0, 1 and 2: each at the place its logs name
                json!({ "number": format!("{:#x}", self.number), "hash": self.hash, "parentHash": self.parent,
                        "timestamp": "0x3e8", "transactions": ([0, 1, 2].map(B256::repeat_byte)) })
            }
            "eth_getLogs" => {
                let mut garbled = self.garbled_logs.lock().unwrap();
                if *garbled > 0 {
                    *garbled -= 1;
                    return json!([{ "address": "not an address" }]);
                }
                drop(garbled);
                let filter = &params[0];
                let hash: B256 = serde_json::from_value(filter["blockHash"].clone()).unwrap();
                assert_eq!(hash, self.hash);
                let addresses: Vec<Address> =
                    serde_json::from_value(filter["address"].clone()).unwrap();
                Value::Array(
                    self.logs
                        .iter()
                        .filter(|log| addresses.contains(&log.address))
                        .map(|log| {
                            let mut json = self.json(log);
                            json["blockHash"] = json!(self.logs_block);
                            json
                        })
                        .collect(),
                )
            }
            "eth_getTransactionReceipt" => {
                let tx: B256 = serde_json::from_value(params[0].clone()).unwrap();
                let logs: Vec<Value> = self
                    .logs
                    .iter()
                    .filter(|log| B256::repeat_byte(log.tx) == tx)
                    .map(|log| self.json(log))
                    .collect();
                json!({ "transactionHash": tx, "from": WALLET, "blockHash": self.receipt_block,
                        "blockNumber": format!("{:#x}", self.number), "logs": logs })
            }
            other => panic!("unexpected {other}"),
        }
    }
}

impl RpcTransport for Scripted {
    async fn post(&self, body: Vec<u8>) -> Result<Vec<u8>, TransportError> {
        let request: Value = serde_json::from_slice(&body).unwrap();
        self.0.posts.lock().unwrap().push(request.clone());
        let answer = |request: &Value| {
            let method = request["method"].as_str().unwrap();
            let refused = match self.0.too_big {
                None => false,
                Some(TooBig::Logs | TooBig::LogsThenMoved) => method == "eth_getLogs",
                Some(TooBig::LogsAndReceipts) => method != "eth_getBlockByNumber",
            };
            if refused {
                return json!({ "jsonrpc": "2.0", "id": request["id"],
                               "error": { "code": -32_005, "message": "response too large" } });
            }
            let mut result = self.0.answer(method, &request["params"]);
            if self.0.too_big == Some(TooBig::LogsThenMoved) && self.0.asked("eth_getLogs") > 0 {
                result["hash"] = json!(B256::repeat_byte(0x55));
                result["transactions"] = json!([]);
            }
            json!({ "jsonrpc": "2.0", "id": request["id"], "result": result })
        };
        let response = match &request {
            Value::Array(batch) => Value::Array(batch.iter().map(answer).collect()),
            single => answer(single),
        };
        Ok(serde_json::to_vec(&response).unwrap())
    }
}

fn contracts() -> Contracts {
    Contracts {
        book: BOOK,
        sources: Sources {
            routers: vec![ROUTER],
            broker_factories: vec![FACTORY],
            flip_factories: Vec::new(),
        },
    }
}

fn pool(chain: &Arc<Chain>) -> Pool<Scripted> {
    let settings = Settings {
        threshold: 1,
        quarantine: Duration::from_secs(60),
        max_head_age: u64::MAX,
        max_head_lag: u64::MAX,
        finality: Finality::Tag(FinalityTag::Finalized),
    };
    let provider = Provider::new(0, Scripted(Arc::clone(chain)));
    Pool::new(
        vec![provider],
        settings,
        Arc::new(ManualClock::new_for_test(1_000)),
    )
}

fn request(chain: &Chain) -> BlockRequest {
    BlockRequest {
        number: chain.number,
        parent: Some(chain.parent),
        watched: Created::default(),
    }
}

/// The fetch of the deployment from `pool`.
fn fetcher<'a>(
    pool: &'a Pool<Scripted>,
    contracts: &'a Contracts,
    book_start: u64,
) -> Fetcher<'a, Scripted> {
    Fetcher {
        pool,
        contracts,
        book_start,
        logs_bloom: None,
        push_headers: true,
    }
}

/// No provider named the block: its header is read over HTTP, and nothing is hedged (SYNC.md 10.4).
fn unnamed() -> Hedge {
    Hedge::new(watch::channel(HeadsView::default()).1, 0)
}

/// The provider's answer for the block's logs.
async fn answer(chain: &Arc<Chain>) -> Result<Answer, Attempt> {
    let (pool, contracts) = (pool(chain), contracts());
    let provider = Provider::new(0, Scripted(Arc::clone(chain)));
    let block = (chain.number, chain.hash);
    let reading = fetcher(&pool, &contracts, 1).reading(None);
    reading
        .answer(&provider, block, (&Created::default(), None))
        .await
}

/// The block's header over HTTP.
async fn header(chain: &Arc<Chain>) -> Result<NewHead, AgreeError> {
    let (pool, contracts) = (pool(chain), contracts());
    fetcher(&pool, &contracts, 1)
        .header(chain.number, &unnamed())
        .await
}

fn word(address: Address) -> B256 {
    address.into_word()
}

/// A transaction with a book log and, in its receipt, every kind of `Transfer` and another log.
fn transfers() -> Vec<ChainLog> {
    let approval = B256::repeat_byte(0xa9);
    vec![
        log(BOOK, vec![topics::DEPOSIT], 0, 1),
        log(
            TOKEN,
            vec![topics::TRANSFER, word(WALLET), word(BOOK)],
            1,
            1,
        ),
        log(
            TOKEN,
            vec![topics::TRANSFER, word(BOOK), word(WALLET)],
            2,
            1,
        ),
        log(
            TOKEN,
            vec![
                topics::TRANSFER,
                word(WALLET),
                word(BOOK),
                B256::repeat_byte(9),
            ],
            3,
            1,
        ),
        log(
            TOKEN,
            vec![topics::TRANSFER, word(WALLET), word(OTHER)],
            4,
            1,
        ),
        log(TOKEN, vec![approval, word(WALLET), word(BOOK)], 5, 1),
        log(TOKEN, vec![topics::TRANSFER, word(OTHER), word(BOOK)], 6, 2),
    ]
}

fn indices(logs: &[RpcLog]) -> Vec<u64> {
    logs.iter().map(|log| log.log_index.to::<u64>()).collect()
}

/// Spec: SYNC 10.4 (a block with no log costs one round trip per provider asked, its logs by the header's hash; no step
/// 3)
#[tokio::test]
async fn an_empty_block_costs_one_round_trip() {
    let chain = Arc::new(Chain::new(Vec::new()));
    let answer = answer(&chain).await.unwrap();
    assert!(answer.logs.is_empty());
    assert_eq!(chain.posts.lock().unwrap().len(), 1);
}

/// Spec: SYNC 10.4 (a block with logs costs two round trips: its logs, then the receipts in one batch)
#[tokio::test]
async fn a_block_with_logs_costs_two_round_trips() {
    let chain = Arc::new(Chain::new(transfers()));
    answer(&chain).await.unwrap();
    let posts = chain.posts.lock().unwrap();
    assert_eq!(posts.len(), 2);
    assert_eq!(posts[1].as_array().unwrap().len(), 1, "one receipt");
}

/// Spec: SYNC 10.4 step 3, 2.5 (Batches: the receipts of a block's transactions go in batches of at most 100: those of
/// 250 transactions in three, sent at once after the logs)
#[tokio::test]
async fn a_large_blocks_receipts_go_in_batches_of_100() {
    let logs = (0..250_u8)
        .map(|tx| log(BOOK, vec![topics::DEPOSIT], u64::from(tx), tx))
        .collect();
    let chain = Arc::new(Chain::new(logs));
    let answer = answer(&chain).await.unwrap();
    assert_eq!(indices(&answer.logs), (0..250).collect::<Vec<u64>>());
    let posts = chain.posts.lock().unwrap();
    let sizes: Vec<usize> = (posts.iter().map(|post| post.as_array().unwrap().len())).collect();
    assert_eq!(sizes, vec![1, 100, 100, 50]);
}

/// Spec: SYNC 10.4 step 3 (from each receipt, the logs Q3 or Q4 match by position: topic 0 Transfer and topic 2 the
/// book, or topic 0 Transfer and topic 1 the book, any topics after, so a four-topic ERC-721 Transfer too; a
/// transaction with no log from step 2 is not read)
#[tokio::test]
async fn receipts_give_the_transfers_q3_and_q4_match() {
    let chain = Arc::new(Chain::new(transfers()));
    let answer = answer(&chain).await.unwrap();
    assert_eq!(indices(&answer.logs), vec![0, 1, 2, 3]);
}

/// Spec: SYNC 10.4 step 2 (a factory's log is kept only when Q1 matches it, topic 0 BrokerCreated or StrategyCreated)
#[tokio::test]
async fn a_factorys_other_logs_are_left_out() {
    let other = B256::repeat_byte(0x5e);
    let chain = Arc::new(Chain::new(vec![
        log(FACTORY, vec![other], 0, 1),
        log(BOOK, vec![topics::DEPOSIT], 1, 1),
    ]));
    let answer = answer(&chain).await.unwrap();
    assert_eq!(indices(&answer.logs), vec![1]);
}

/// Spec: SYNC 10.4 step 2, EVENTS 2.1 (a block whose kept logs create a clone: the same provider is asked, by the same
/// hash and in the next batch, for the new address's logs, those before its creation log included; step 3: a
/// transaction only those logs name has its receipt read in one more batch, three round trips in all)
#[tokio::test]
async fn a_creation_reads_the_new_clones_logs_by_the_same_hash() {
    let chain = Arc::new(Chain::new(vec![
        log(CLONE, vec![topics::CLONE_INITIALIZED, word(WALLET)], 0, 1),
        log(
            FACTORY,
            vec![topics::BROKER_CREATED, word(WALLET), word(CLONE)],
            1,
            1,
        ),
        log(CLONE, vec![topics::PAUSED_SET], 2, 2),
    ]));
    let answer = answer(&chain).await.unwrap();
    assert_eq!(indices(&answer.logs), vec![0, 1, 2]);
    let created = Created {
        clones: [CLONE].into(),
        ..Created::default()
    };
    assert_eq!(
        (answer.creations, answer.watched),
        (created.clone(), created)
    );
    assert_eq!(chain.posts.lock().unwrap().len(), 3);
}

/// Spec: SYNC 10.4 step 2 (the logs are asked for at the book, every router, every BrokerFactory, every
/// FlipStrategyFactory and every clone and strategy registered below the block, then at what the block's own creation
/// logs name), EVENTS 2.1 (a clone or a strategy of any listed factory)
#[tokio::test]
async fn a_block_is_read_at_every_contract_listed() {
    let [r1, r2, b1, b2, f1, f2] = [1, 2, 3, 4, 5, 6].map(Address::repeat_byte);
    let [registered, clone1, clone2, strategy1, strategy2] =
        [11, 12, 13, 14, 15].map(Address::repeat_byte);
    let serving = |address, broker_factory| FlipFactory {
        address,
        broker_factory,
    };
    let contracts = Contracts {
        book: BOOK,
        sources: Sources {
            routers: vec![r1, r2],
            broker_factories: vec![b1, b2],
            flip_factories: vec![serving(f1, b1), serving(f2, b2)],
        },
    };
    let event = |topics: &[B256]| topics.to_vec();
    let made = |clone| event(&[topics::BROKER_CREATED, word(WALLET), word(clone)]);
    let flips = |clone, strategy| {
        event(&[
            topics::STRATEGY_CREATED,
            word(WALLET),
            word(clone),
            word(strategy),
        ])
    };
    let emitted = [
        (BOOK, event(&[topics::TAKE])),
        (r1, event(&[topics::SWEPT])),
        (r2, event(&[topics::SWEPT])),
        (registered, event(&[topics::PAUSED_SET])),
        (b1, made(clone1)),
        (b2, made(clone2)),
        (f1, flips(clone1, strategy1)),
        (f2, flips(clone2, strategy2)),
        (clone1, event(&[topics::PAUSED_SET])),
        (clone2, event(&[topics::PAUSED_SET])),
        (strategy1, event(&[topics::POLICY_SET])),
        (strategy2, event(&[topics::POLICY_SET])),
        (OTHER, event(&[topics::SWEPT])),
    ];
    let logs =
        (emitted.into_iter().zip(0..)).map(|((at, topics), index)| log(at, topics, index, 1));
    let chain = Arc::new(Chain::new(logs.collect()));
    let pool = pool(&chain);
    let block = (chain.number, chain.hash);
    let watched = Created {
        clones: [registered].into(),
        ..Created::default()
    };
    let answer = (fetcher(&pool, &contracts, 1).logs(block, (&watched, None), &unnamed()))
        .await
        .unwrap();
    assert_eq!(indices(&answer.logs), (0..12).collect::<Vec<_>>());
    let created = Created {
        clones: [clone1, clone2].into(),
        strategies: [strategy1, strategy2].into(),
    };
    assert_eq!(answer.creations, created);
    let with_them = Created {
        clones: [registered, clone1, clone2].into(),
        ..created.clone()
    };
    assert_eq!(answer.watched, with_them);
    let asked: Vec<BTreeSet<Address>> = (chain.posts.lock().unwrap().iter())
        .flat_map(|post| post.as_array().unwrap().clone())
        .filter(|call| call["method"] == "eth_getLogs")
        .map(|call| serde_json::from_value(call["params"][0]["address"].clone()).unwrap())
        .collect();
    let listed = BTreeSet::from([BOOK, r1, r2, b1, b2, f1, f2, registered]);
    assert_eq!(asked, [listed, created.addresses().collect()]);
}

/// Spec: SYNC 10.4 step 3 (each receipt's blockHash MUST be the header's hash, else the answer is failed)
#[tokio::test]
async fn a_receipt_of_another_block_fails_the_answer() {
    let mut chain = Chain::new(transfers());
    chain.receipt_block = B256::repeat_byte(0x99);
    let chain = Arc::new(chain);
    assert!(matches!(answer(&chain).await, Err(Attempt::Failed { .. })));
}

/// Spec: SYNC 10.4 step 2 (a block's logs by its hash: one that names another block fails the answer), 3.3
#[tokio::test]
async fn logs_of_another_block_fail_the_answer() {
    let mut chain = Chain::new(vec![log(BOOK, vec![topics::DEPOSIT], 0, 1)]);
    chain.logs_block = B256::repeat_byte(0x55);
    let answered = answer(&Arc::new(chain)).await;
    assert!(
        matches!(answered, Err(Attempt::Failed { .. })),
        "{answered:?}"
    );
}

/// Spec: SYNC 2.5 (Not found: a header answered null is asked again of the same provider after 50 ms, up to 10 times,
/// before the answer counts as failed)
#[tokio::test(start_paused = true)]
async fn a_block_not_found_is_asked_again_ten_times() {
    let header_asks = |chain: &Chain| {
        chain
            .posts
            .lock()
            .unwrap()
            .iter()
            .filter(|post| post.to_string().contains("eth_getBlockByNumber"))
            .count()
    };
    let chain = Arc::new(Chain::new(Vec::new()));
    *chain.absent.lock().unwrap() = 10;
    assert!(header(&chain).await.is_ok());
    assert_eq!(header_asks(&chain), 11);
    let gone = Arc::new(Chain::new(Vec::new()));
    *gone.absent.lock().unwrap() = 11;
    assert!(header(&gone).await.is_err());
    assert_eq!(header_asks(&gone), 11);
}

/// Spec: SYNC 9 (`olobook_rpc_requests_total{result}`: a `null` its read asks again because the provider lacks the
/// block counts as `not_found`, an answer as `ok`), 2.5 (Not found: asked again after 50 ms, up to 10 times)
#[test]
fn a_block_not_found_counts_as_not_found() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap();
    let chain = Arc::new(Chain::new(Vec::new()));
    *chain.absent.lock().unwrap() = 10;
    metrics::with_local_recorder(&recorder, || {
        runtime.block_on(async {
            assert!(header(&chain).await.is_ok());
        });
    });
    let rendered = handle.render();
    let count = |result: &str| {
        let series = format!(
            "olobook_rpc_requests_total{{chain=\"\",provider=\"0\",method=\"eth_getBlockByNumber\",result=\"{result}\"}}"
        );
        rendered
            .lines()
            .find_map(|line| line.strip_prefix(&series))
            .map_or(0, |value| value.trim().parse::<u64>().unwrap())
    };
    // the first ask and 9 asked again answer null; the 11th answers
    assert_eq!(
        (count("ok"), count("error"), count("not_found")),
        (1, 0, 10)
    );
}

/// Spec: SYNC 2.5 (an answer that does not decode is failed, not a block not found: it is not asked again 10 times)
#[tokio::test]
async fn a_header_that_does_not_decode_is_failed_not_missing() {
    let chain = Arc::new(Chain::new(Vec::new()));
    *chain.garbled.lock().unwrap() = 1;
    assert!(header(&chain).await.is_err());
    let header_asks = (chain.posts.lock().unwrap().iter())
        .filter(|post| post.to_string().contains("eth_getBlockByNumber"))
        .count();
    assert_eq!(header_asks, 1);
}

/// Spec: SYNC 2.5 (an answer that does not decode is failed), 10.4 step 2
#[tokio::test]
async fn logs_that_do_not_decode_fail_the_answer() {
    let chain = Arc::new(Chain::new(vec![log(BOOK, vec![], 0, 1)]));
    *chain.garbled_logs.lock().unwrap() = 1;
    let answered = answer(&chain).await;
    assert!(
        matches!(
            answered,
            Err(Attempt::Failed {
                error: RpcError::Decode(_),
                ..
            })
        ),
        "{answered:?}"
    );
}

/// Spec: SYNC 2.5 (an answer that does not decode is failed: a log whose index does not fit 32 bits, which the core
/// takes, though its JSON reads), 10.4 steps 2 and 3 (whether it is a log of step 2 or a `Transfer` of a receipt)
#[tokio::test]
async fn a_log_index_past_32_bits_fails_the_answer() {
    let past = 1 << 32;
    let transfer = log(
        TOKEN,
        vec![topics::TRANSFER, word(WALLET), word(BOOK)],
        past,
        1,
    );
    for logs in [
        vec![log(BOOK, vec![], past, 1)],
        vec![log(BOOK, vec![topics::DEPOSIT], 0, 1), transfer],
    ] {
        let chain = Arc::new(Chain::new(logs));
        let answered = answer(&chain).await;
        assert!(
            matches!(
                answered,
                Err(Attempt::Failed {
                    error: RpcError::Decode(_),
                    ..
                })
            ),
            "{answered:?}"
        );
    }
}

/// Spec: SYNC 10.4 step 1 (the header's parent hash MUST be the expected one, else the block is not taken; its logs are
/// not asked for)
#[tokio::test]
async fn a_block_on_another_parent_is_not_chained() {
    let chain = Arc::new(Chain::new(Vec::new()));
    let (pool, contracts) = (pool(&chain), contracts());
    let fetcher = fetcher(&pool, &contracts, 1);
    let mut asked = request(&chain);
    let at = (90, B256::repeat_byte(0x5a));
    let input = fetcher.block(&asked, at, &unnamed()).await.unwrap();
    assert_eq!(
        (input.number, input.hash, input.parent_hash, input.time),
        (100, chain.hash, chain.parent, 1_000)
    );
    assert_eq!((input.reason, input.finalized), (Reason::Fetched, at));
    let logs = chain.asked("eth_getLogs");
    asked.parent = Some(B256::repeat_byte(0x01));
    assert!(matches!(
        fetcher.block(&asked, at, &unnamed()).await,
        Err(FetchError::NotChained { number: 100, .. })
    ));
    assert_eq!(chain.asked("eth_getLogs"), logs);
}

/// Spec: SYNC 3.5 (one block's logs, read on their own: the logs deduplicated and sorted by logIndex, its senders
/// sorted by transaction hash; providers that list logs in another order or repeat one give the same bytes)
#[test]
fn one_blocks_answer_normalizes_whatever_its_order() {
    let chain = Chain::new(Vec::new());
    let rpc = |index: u64| -> RpcLog {
        serde_json::from_value(chain.json(&log(BOOK, vec![topics::DEPOSIT], index, 1))).unwrap()
    };
    let senders: BTreeMap<B256, Address> = [(B256::repeat_byte(1), WALLET)].into_iter().collect();
    let one = normalize::block_logs(&[rpc(0), rpc(1)], &senders);
    let other = normalize::block_logs(&[rpc(1), rpc(0), rpc(1)], &senders);
    assert_eq!(one, other);
    // two counts, two logs of one topic and no data, one sender
    assert_eq!(
        one.len(),
        4 + 2 * (20 + 1 + 32 + 4 + 8 + 32 + 4 + 32 + 4) + 4 + 32 + 20
    );
}

/// Spec: SYNC 10.4 (a block whose new clone logs only in transactions the first logs named: the new address's logs and
/// the receipts share the second batch, two round trips)
#[tokio::test]
async fn a_creation_in_a_named_transaction_costs_two_round_trips() {
    let chain = Arc::new(Chain::new(vec![
        log(CLONE, vec![topics::CLONE_INITIALIZED, word(WALLET)], 0, 1),
        log(
            FACTORY,
            vec![topics::BROKER_CREATED, word(WALLET), word(CLONE)],
            1,
            1,
        ),
    ]));
    let answer = answer(&chain).await.unwrap();
    assert_eq!(indices(&answer.logs), vec![0, 1]);
    assert_eq!(chain.posts.lock().unwrap().len(), 2);
}

/// Spec: SYNC 10.4 step 2, EVENTS 2.1 ("Creations of a read": a block's kept logs add a strategy only when its broker
/// is a clone registered below the block or created in it), 5.5 (a strategy of a contract that only answers as a clone:
/// no address, its own logs never read)
#[tokio::test]
async fn a_blocks_strategy_counts_only_with_a_known_clone() {
    const FLIPS: Address = address!("0x00000000000000000000000000000000000000f1");
    const ANSWERING: Address = address!("0x00000000000000000000000000000000000000bb");
    const LONE: Address = address!("0x0000000000000000000000000000000000000051");
    const OWN: Address = address!("0x0000000000000000000000000000000000000052");
    let created = |broker: Address, strategy: Address| {
        vec![
            topics::STRATEGY_CREATED,
            word(WALLET),
            word(broker),
            word(strategy),
        ]
    };
    let initialized =
        |broker: Address| vec![topics::STRATEGY_INITIALIZED, word(WALLET), word(broker)];
    let chain = Arc::new(Chain::new(vec![
        log(LONE, initialized(ANSWERING), 0, 1),
        log(FLIPS, created(ANSWERING, LONE), 1, 1),
        log(OWN, initialized(CLONE), 2, 2),
        log(FLIPS, created(CLONE, OWN), 3, 2),
    ]));
    let mut contracts = contracts();
    contracts.sources.flip_factories = vec![FlipFactory {
        address: FLIPS,
        broker_factory: FACTORY,
    }];
    let pool = pool(&chain);
    let provider = Provider::new(0, Scripted(Arc::clone(&chain)));
    let block = (chain.number, chain.hash);
    let watched = Created {
        clones: [CLONE].into(),
        ..Created::default()
    };
    let reading = fetcher(&pool, &contracts, 1).reading(None);
    let answer = reading
        .answer(&provider, block, (&watched, None))
        .await
        .unwrap();
    let own = Created {
        strategies: [OWN].into(),
        ..Created::default()
    };
    assert_eq!(answer.creations, own);
    assert_eq!(indices(&answer.logs), vec![1, 2, 3]);
    assert!(!answer.watched.strategies.contains(&LONE));
}

#[path = "block_whole_tests.rs"]
mod whole;
