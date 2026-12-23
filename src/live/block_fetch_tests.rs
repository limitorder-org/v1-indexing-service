//! Tests of the per-block fetch (SYNC.md 10.4, 3.5, 2.5) against a scripted chain: headers by number, logs by block
//! hash filtered by address as a node filters them, and receipts holding every log of their transaction.

use super::*;
use crate::config::{Finality, FinalityTag};
use crate::rpc::TransportError;
use crate::rpc::agree::Settings;
use crate::test_support::ManualClock;
use alloy_primitives::address;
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
    /// Another block's hash the provider knows: its logs are the same logs, under that hash.
    fork: Option<B256>,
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
            fork: None,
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
                let block = if Some(hash) == self.fork {
                    hash
                } else {
                    assert_eq!(hash, self.hash);
                    self.hash
                };
                let addresses: Vec<Address> =
                    serde_json::from_value(filter["address"].clone()).unwrap();
                Value::Array(
                    self.logs
                        .iter()
                        .filter(|log| addresses.contains(&log.address))
                        .map(|log| {
                            let mut json = self.json(log);
                            json["blockHash"] = json!(block);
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

fn config() -> DeploymentConfig {
    DeploymentConfig {
        chain_id: 56,
        book: BOOK,
        router: Some(ROUTER),
        broker_factory: Some(FACTORY),
        flip_factory: None,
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

fn request(chain: &Chain, hash: Option<B256>) -> BlockRequest {
    BlockRequest {
        number: chain.number,
        parent: Some(chain.parent),
        hash,
        bloom: None,
        watched: BTreeSet::new(),
    }
}

async fn answer(chain: &Arc<Chain>, hash: Option<B256>) -> Result<Answer, Attempt> {
    let config = config();
    let pool = pool(chain);
    let fetcher = Fetcher {
        pool: &pool,
        config: &config,
        book_start: 1,
        logs_bloom: None,
    };
    let provider = Provider::new(0, Scripted(Arc::clone(chain)));
    fetcher
        .reading()
        .answer(&provider, &request(chain, hash))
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

/// Spec: SYNC 10.4 (a block with no log costs one round trip per provider asked: its header and its logs by the hash
/// a provider named, in one batch; no step 2)
#[tokio::test]
async fn an_empty_block_costs_one_round_trip() {
    let chain = Arc::new(Chain::new(Vec::new()));
    let answer = answer(&chain, Some(chain.hash)).await.unwrap();
    assert!(answer.logs.is_empty());
    assert_eq!(chain.posts.lock().unwrap().len(), 1);
}

/// Spec: SYNC 10.4 (a block with logs costs two round trips: header and logs, then the receipts in one batch)
#[tokio::test]
async fn a_block_with_logs_costs_two_round_trips() {
    let chain = Arc::new(Chain::new(transfers()));
    answer(&chain, Some(chain.hash)).await.unwrap();
    let posts = chain.posts.lock().unwrap();
    assert_eq!(posts.len(), 2);
    assert_eq!(posts[1].as_array().unwrap().len(), 1, "one receipt");
}

/// Spec: SYNC 10.4 step 2, 2.5 (Batches: the receipts of a block's transactions go in batches of at most 100: those of
/// 250 transactions in three, sent at once after the header and logs)
#[tokio::test]
async fn a_large_blocks_receipts_go_in_batches_of_100() {
    let logs = (0..250_u8)
        .map(|tx| log(BOOK, vec![topics::DEPOSIT], u64::from(tx), tx))
        .collect();
    let chain = Arc::new(Chain::new(logs));
    let answer = answer(&chain, Some(chain.hash)).await.unwrap();
    assert_eq!(indices(&answer.logs), (0..250).collect::<Vec<u64>>());
    let posts = chain.posts.lock().unwrap();
    let sizes: Vec<usize> = (posts.iter().map(|post| post.as_array().unwrap().len())).collect();
    assert_eq!(sizes, vec![2, 100, 100, 50]);
}

/// Spec: SYNC 10.4 step 2 (from each receipt, the logs Q3 or Q4 match by position: topic 0 Transfer and topic 2 the
/// book, or topic 0 Transfer and topic 1 the book, any topics after, so a four-topic ERC-721 Transfer too; a
/// transaction with no step-1 log is not read)
#[tokio::test]
async fn receipts_give_the_transfers_q3_and_q4_match() {
    let chain = Arc::new(Chain::new(transfers()));
    let answer = answer(&chain, Some(chain.hash)).await.unwrap();
    assert_eq!(indices(&answer.logs), vec![0, 1, 2, 3]);
}

/// Spec: SYNC 10.4 step 1 (a factory's log is kept only when Q1 matches it, topic 0 BrokerCreated or StrategyCreated)
#[tokio::test]
async fn a_factorys_other_logs_are_left_out() {
    let other = B256::repeat_byte(0x5e);
    let chain = Arc::new(Chain::new(vec![
        log(FACTORY, vec![other], 0, 1),
        log(BOOK, vec![topics::DEPOSIT], 1, 1),
    ]));
    let answer = answer(&chain, Some(chain.hash)).await.unwrap();
    assert_eq!(indices(&answer.logs), vec![1]);
}

/// Spec: SYNC 10.4 step 1, EVENTS 2.1 (a block whose kept logs create a clone: the same provider is asked, by the same
/// hash and in the next batch, for the new address's logs, those before its creation log included; step 2: a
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
    let answer = answer(&chain, Some(chain.hash)).await.unwrap();
    assert_eq!(indices(&answer.logs), vec![0, 1, 2]);
    assert_eq!(answer.creations, vec![CLONE]);
    assert!(answer.watched.contains(&CLONE));
    assert_eq!(chain.posts.lock().unwrap().len(), 3);
}

/// Spec: SYNC 10.4 step 2 (each receipt's blockHash MUST be the header's hash, else the answer is failed)
#[tokio::test]
async fn a_receipt_of_another_block_fails_the_answer() {
    let mut chain = Chain::new(transfers());
    chain.receipt_block = B256::repeat_byte(0x99);
    let chain = Arc::new(chain);
    assert!(matches!(
        answer(&chain, Some(chain.hash)).await,
        Err(Attempt::Failed { .. })
    ));
}

/// Spec: SYNC 10.4 step 1 (when no hash is known, the logs are read by the header's hash in another request)
#[tokio::test]
async fn without_a_hash_the_logs_follow_the_header() {
    let chain = Arc::new(Chain::new(Vec::new()));
    answer(&chain, None).await.unwrap();
    let posts = chain.posts.lock().unwrap();
    assert_eq!(posts.len(), 2);
    assert_eq!(posts[1][0]["method"], "eth_getLogs");
}

/// Spec: SYNC 2.5 (Not found: a block another provider named, answered null, is asked again of the same provider
/// after 50 ms, up to 10 times, before the answer counts as failed)
#[tokio::test]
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
    assert!(answer(&chain, Some(chain.hash)).await.is_ok());
    assert_eq!(header_asks(&chain), 11);
    let gone = Arc::new(Chain::new(Vec::new()));
    *gone.absent.lock().unwrap() = 11;
    assert!(matches!(
        answer(&gone, Some(gone.hash)).await,
        Err(Attempt::Failed { .. })
    ));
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
            assert!(answer(&chain, Some(chain.hash)).await.is_ok());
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
    // the first ask, with the logs by the named hash, and 9 asked again answer null; the 11th answers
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
    assert!(matches!(
        answer(&chain, Some(chain.hash)).await,
        Err(Attempt::Failed { .. })
    ));
    let header_asks = (chain.posts.lock().unwrap().iter())
        .filter(|post| post.to_string().contains("eth_getBlockByNumber"))
        .count();
    assert_eq!(header_asks, 1);
}

/// Spec: SYNC 2.5 (an answer that does not decode is failed), 10.4 step 1 (the logs read with the header by the hash a
/// provider named, or by the header's hash after it)
#[tokio::test]
async fn logs_that_do_not_decode_fail_the_answer() {
    for hash in [Some(B256::repeat_byte(0x64)), None] {
        let chain = Arc::new(Chain::new(vec![log(BOOK, vec![], 0, 1)]));
        *chain.garbled_logs.lock().unwrap() = 1;
        let answered = answer(&chain, hash).await;
        assert!(
            matches!(
                answered,
                Err(Attempt::Failed {
                    error: RpcError::Decode(_),
                    ..
                })
            ),
            "{hash:?}: {answered:?}"
        );
    }
}

/// Spec: SYNC 2.5 (an answer that does not decode is failed: a log whose index does not fit 32 bits, which the core
/// takes, though its JSON reads), 10.4 steps 1 and 2 (whether it is a log of step 1 or a `Transfer` of a receipt)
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
        let answered = answer(&chain, Some(chain.hash)).await;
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

/// Spec: SYNC 10.4 step 1 (the header is read by number whatever hash a provider named, as only a header by number
/// shows the hash on the provider's chain; when the header's hash is not that hash, the logs are read by the header's
/// hash in another request)
#[tokio::test]
async fn a_named_hash_off_the_providers_chain_is_not_used() {
    let mut chain = Chain::new(vec![log(BOOK, vec![topics::DEPOSIT], 0, 1)]);
    let fork = B256::repeat_byte(0x55);
    chain.fork = Some(fork);
    let chain = Arc::new(chain);
    let answer = answer(&chain, Some(fork)).await.unwrap();
    assert_eq!(answer.header.hash, chain.hash);
    assert!(answer.logs.iter().all(|log| log.block_hash == chain.hash));
}

/// Spec: SYNC 10.4 (Chaining: the agreed header's parent hash MUST be the expected one, else the block is not taken)
#[tokio::test]
async fn a_block_on_another_parent_is_not_chained() {
    let chain = Arc::new(Chain::new(Vec::new()));
    let config = config();
    let pool = pool(&chain);
    let fetcher = Fetcher {
        pool: &pool,
        config: &config,
        book_start: 1,
        logs_bloom: None,
    };
    let mut asked = request(&chain, Some(chain.hash));
    let at = (90, B256::repeat_byte(0x5a));
    // no provider named the block: nothing is hedged (SYNC.md 10.4)
    let hedge = Hedge::new(watch::channel(HeadsView::default()).1, 0);
    let input = fetcher
        .hedged(&asked, at, Reason::Fetched, &hedge)
        .await
        .unwrap();
    assert_eq!(
        (input.number, input.hash, input.parent_hash, input.time),
        (100, chain.hash, chain.parent, 1_000)
    );
    assert_eq!((input.reason, input.finalized), (Reason::Fetched, at));
    asked.parent = Some(B256::repeat_byte(0x01));
    assert!(matches!(
        fetcher.hedged(&asked, at, Reason::Fetched, &hedge).await,
        Err(FetchError::NotChained { number: 100, .. })
    ));
}

/// Spec: SYNC 3.5 (one block fetched on its own: its header, its logs deduplicated and sorted by logIndex, its senders
/// sorted by transaction hash; providers that list logs in another order or repeat one give the same bytes)
#[test]
fn one_blocks_answer_normalizes_whatever_its_order() {
    let chain = Chain::new(Vec::new());
    let header: Header =
        serde_json::from_value(chain.answer("eth_getBlockByNumber", &json!([]))).unwrap();
    let rpc = |index: u64| -> RpcLog {
        serde_json::from_value(chain.json(&log(BOOK, vec![topics::DEPOSIT], index, 1))).unwrap()
    };
    let senders: BTreeMap<B256, Address> = [(B256::repeat_byte(1), WALLET)].into_iter().collect();
    let one = normalize::block(&header, &[rpc(0), rpc(1)], &senders);
    let other = normalize::block(&header, &[rpc(1), rpc(0), rpc(1)], &senders);
    assert_eq!(one, other);
    // header 80, two counts, two logs of one topic and no data, one sender
    assert_eq!(
        one.len(),
        80 + 4 + 2 * (20 + 1 + 32 + 4 + 8 + 32 + 4 + 32 + 4) + 4 + 32 + 20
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
    let answer = answer(&chain, Some(chain.hash)).await.unwrap();
    assert_eq!(indices(&answer.logs), vec![0, 1]);
    assert_eq!(chain.posts.lock().unwrap().len(), 2);
}

/// Spec: SYNC 10.4 step 1, EVENTS 2.1 ("Creations of a read": a block's kept logs add a strategy only when its broker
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
    let config = DeploymentConfig {
        flip_factory: Some(FLIPS),
        ..config()
    };
    let pool = pool(&chain);
    let fetcher = Fetcher {
        pool: &pool,
        config: &config,
        book_start: 1,
        logs_bloom: None,
    };
    let provider = Provider::new(0, Scripted(Arc::clone(&chain)));
    let request = BlockRequest {
        watched: BTreeSet::from([CLONE]),
        ..request(&chain, Some(chain.hash))
    };
    let answer = fetcher.reading().answer(&provider, &request).await.unwrap();
    assert_eq!(answer.creations, vec![OWN]);
    assert_eq!(indices(&answer.logs), vec![1, 2, 3]);
    assert!(!answer.watched.contains(&LONE));
}

#[path = "block_whole_tests.rs"]
mod whole;
