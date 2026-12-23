//! Tests of the per-block fetch's logs bloom (SYNC.md 10.4, "The logs bloom") against scripted nodes of one block, each
//! giving the header's `logsBloom` of its own: which requests each provider receives, and the block input agreed, with
//! the gate on and off. The chain's bloom is built here from the block's logs, as a node builds it.

use super::*;
use crate::config::{Finality, FinalityTag};
use crate::live::heads::HeadNotice;
use crate::pipeline::instructions::Reason;
use crate::rpc::TransportError;
use crate::rpc::agree::Settings;
use crate::rpc::seal::Seal;
use crate::rpc::ws::NewHead;
use crate::test_support::ManualClock;
use alloy_primitives::address;
use olobook_core::protocol::topics;
use serde_json::json;
use std::sync::{Arc, Mutex};

const NUMBER: u64 = 100;
const HASH: B256 = B256::repeat_byte(0x64);
const PARENT: B256 = B256::repeat_byte(0x63);
const BOOK: Address = address!("0x00000000000000000000000000000000000000b0");
const ROUTER: Address = address!("0x00000000000000000000000000000000000000a0");
const FACTORY: Address = address!("0x00000000000000000000000000000000000000f0");
const CLONE: Address = address!("0x00000000000000000000000000000000000000c1");
const WALLET: Address = address!("0x0000000000000000000000000000000000000077");
const OTHER: Address = address!("0x0000000000000000000000000000000000000078");

/// A log of the block: its emitter, topics, index and transaction (by byte).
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

/// The bloom a node builds from the block's logs: every emitter and topic.
fn bloom_of(logs: &[ChainLog]) -> Bloom {
    let mut bloom = Bloom::ZERO;
    for log in logs {
        bloom.accrue_raw_log(log.address, &log.topics);
    }
    bloom
}

/// One provider's node: the block's logs, the `logsBloom` its header gives (none: the field left out), and every
/// request body it received.
struct Node {
    logs: Vec<ChainLog>,
    bloom: Option<Bloom>,
    /// Whether it refuses every `eth_getLogs` as too big.
    too_big: bool,
    posts: Mutex<Vec<Value>>,
}

impl Node {
    /// A node of the block `logs`, its header's bloom the chain's.
    fn new(logs: Vec<ChainLog>) -> Arc<Node> {
        let bloom = Some(bloom_of(&logs));
        Node::with_bloom(logs, bloom)
    }

    fn with_bloom(logs: Vec<ChainLog>, bloom: Option<Bloom>) -> Arc<Node> {
        Arc::new(Node {
            logs,
            bloom,
            too_big: false,
            posts: Mutex::new(Vec::new()),
        })
    }

    fn json(log: &ChainLog) -> Value {
        json!({ "address": log.address, "topics": log.topics, "data": "0x",
                "blockNumber": format!("{NUMBER:#x}"), "blockHash": HASH,
                "logIndex": format!("{:#x}", log.index), "transactionHash": B256::repeat_byte(log.tx),
                "transactionIndex": format!("{:#x}", log.tx), "removed": false })
    }

    fn answer(&self, method: &str, params: &Value) -> Value {
        match method {
            "eth_getBlockByNumber" => {
                let mut header = json!({ "number": format!("{NUMBER:#x}"), "hash": HASH, "parentHash": PARENT,
                                         "timestamp": "0x3e8", "transactions": ([0, 1, 2].map(B256::repeat_byte)) });
                if let Some(bloom) = self.bloom {
                    header["logsBloom"] = json!(bloom);
                }
                header
            }
            "eth_getLogs" => {
                let hash: B256 = serde_json::from_value(params[0]["blockHash"].clone()).unwrap();
                assert_eq!(hash, HASH);
                let addresses: Vec<Address> =
                    serde_json::from_value(params[0]["address"].clone()).unwrap();
                Value::Array(
                    self.logs
                        .iter()
                        .filter(|log| addresses.contains(&log.address))
                        .map(Node::json)
                        .collect(),
                )
            }
            "eth_getTransactionReceipt" => {
                let tx: B256 = serde_json::from_value(params[0].clone()).unwrap();
                let logs: Vec<Value> = self
                    .logs
                    .iter()
                    .filter(|log| B256::repeat_byte(log.tx) == tx)
                    .map(Node::json)
                    .collect();
                json!({ "transactionHash": tx, "from": WALLET, "blockHash": HASH,
                        "blockNumber": format!("{NUMBER:#x}"), "logs": logs })
            }
            other => panic!("unexpected {other}"),
        }
    }

    /// Each request's `eth_getLogs` calls, by their address lists.
    fn log_asks(&self) -> Vec<Vec<Value>> {
        self.posts
            .lock()
            .unwrap()
            .iter()
            .map(|post| {
                let calls = post
                    .as_array()
                    .cloned()
                    .unwrap_or_else(|| vec![post.clone()]);
                calls
                    .iter()
                    .filter(|call| call["method"] == "eth_getLogs")
                    .map(|call| call["params"][0]["address"].clone())
                    .collect()
            })
            .collect()
    }

    /// The requests it received.
    fn requests(&self) -> usize {
        self.posts.lock().unwrap().len()
    }
}

#[derive(Clone)]
struct Scripted(Arc<Node>);

impl RpcTransport for Scripted {
    async fn post(&self, body: Vec<u8>) -> Result<Vec<u8>, TransportError> {
        let request: Value = serde_json::from_slice(&body).unwrap();
        self.0.posts.lock().unwrap().push(request.clone());
        let answer = |request: &Value| {
            let method = request["method"].as_str().unwrap();
            if self.0.too_big && method == "eth_getLogs" {
                return json!({ "jsonrpc": "2.0", "id": request["id"],
                               "error": { "code": -32_005, "message": "query returned more than 10000 results" } });
            }
            let result = self.0.answer(method, &request["params"]);
            json!({ "jsonrpc": "2.0", "id": request["id"], "result": result })
        };
        let response = match &request {
            Value::Array(batch) => Value::Array(batch.iter().map(answer).collect()),
            single => answer(single),
        };
        Ok(serde_json::to_vec(&response).unwrap())
    }
}

/// The block's header as `provider` pushed it, with the bloom `logs_bloom`.
fn pushed_with(provider: usize, logs_bloom: Option<Bloom>) -> HeadNotice {
    HeadNotice {
        provider,
        head: NewHead {
            number: NUMBER,
            hash: HASH,
            parent_hash: PARENT,
            timestamp: 1_000,
            logs_bloom,
            seal: Seal::Lacking,
        },
        received: tokio::time::Instant::now(),
    }
}

/// The block fetched on its own from `nodes`, `threshold` of them agreeing, on chain `chain_id`, the gate `on` or not;
/// `named` the providers that named the block, each with the bloom its notification gave.
async fn fetch(
    nodes: &[Arc<Node>],
    (threshold, chain_id, on): (usize, u64, bool),
    named: &[(usize, Option<Bloom>)],
) -> BlockInput {
    let settings = Settings {
        threshold,
        quarantine: Duration::from_secs(60),
        max_head_age: u64::MAX,
        max_head_lag: u64::MAX,
        finality: Finality::Tag(FinalityTag::Finalized),
    };
    let providers = nodes
        .iter()
        .enumerate()
        .map(|(index, node)| Provider::new(index, Scripted(Arc::clone(node))))
        .collect();
    let pool = Pool::new(
        providers,
        settings,
        Arc::new(ManualClock::new_for_test(1_000)),
    );
    let config = DeploymentConfig {
        chain_id,
        book: BOOK,
        router: Some(ROUTER),
        broker_factory: Some(FACTORY),
        flip_factory: None,
    };
    let fetcher = Fetcher {
        pool: &pool,
        config: &config,
        book_start: 1,
        logs_bloom: LogsBloom::of(chain_id, on),
    };
    let mut view = HeadsView::default();
    for (provider, bloom) in named {
        view.seen.entry(NUMBER).or_default().insert(*provider, HASH);
        let notice = pushed_with(*provider, *bloom);
        view.pushed
            .entry(NUMBER)
            .or_default()
            .insert(*provider, notice);
    }
    let request = BlockRequest {
        number: NUMBER,
        parent: Some(PARENT),
        hash: view.hash_of(NUMBER),
        bloom: view.bloom_of(NUMBER),
        watched: BTreeSet::new(),
    };
    let hedge = Hedge::new(watch::channel(view).1, 0);
    fetcher
        .hedged(&request, (0, B256::ZERO), Reason::Fetched, &hedge)
        .await
        .unwrap()
}

/// A log of the book, and a log of another contract in another transaction.
fn book_and_other() -> Vec<ChainLog> {
    vec![
        log(BOOK, vec![B256::repeat_byte(0x11)], 0, 1),
        log(OTHER, vec![B256::repeat_byte(0x22)], 1, 2),
    ]
}

fn other_only() -> Vec<ChainLog> {
    vec![log(OTHER, vec![B256::repeat_byte(0x22)], 0, 2)]
}

fn indices(input: &BlockInput) -> Vec<u32> {
    input.logs.iter().map(|log| log.log_index).collect()
}

/// Spec: SYNC 10.4 ("The logs bloom": a block whose agreed header's bloom holds none of step 1's addresses has none of
/// their logs, and they are not asked for: one round trip, the header's; the same input as with them read)
#[tokio::test]
async fn a_block_whose_bloom_holds_none_of_the_addresses_has_its_logs_not_asked_for() {
    let hint = Some(bloom_of(&other_only()));
    let gated = [Node::new(other_only()), Node::new(other_only())];
    let input = fetch(&gated, (2, 4663, true), &[(0, hint)]).await;
    for node in &gated {
        assert_eq!(node.log_asks(), vec![Vec::<Value>::new()]);
    }
    let read = [Node::new(other_only()), Node::new(other_only())];
    let without = fetch(&read, (2, 4663, false), &[(0, hint)]).await;
    assert_eq!(input, without);
    assert!(read.iter().all(|node| node.log_asks()[0].len() == 1));
}

/// Spec: SYNC 10.4 ("The logs bloom": a block whose bloom may hold one of step 1's addresses has its logs read as
/// without the gate, with the header when the hint may hold them too: the same requests and the same input)
#[tokio::test]
async fn a_block_whose_bloom_may_hold_one_has_its_logs_read_as_without_the_gate() {
    let hint = Some(bloom_of(&book_and_other()));
    let gated = [Node::new(book_and_other()), Node::new(book_and_other())];
    let input = fetch(&gated, (2, 4663, true), &[(0, hint)]).await;
    let read = [Node::new(book_and_other()), Node::new(book_and_other())];
    let without = fetch(&read, (2, 4663, false), &[(0, hint)]).await;
    assert_eq!(input, without);
    assert_eq!(indices(&input), vec![0]);
    for (gated, read) in gated.iter().zip(&read) {
        assert_eq!(gated.log_asks(), read.log_asks());
    }
}

/// Spec: SYNC 10.4 ("The logs bloom": the bloom a notification gave is a hint only; one that rules the logs out while
/// the header's may hold them costs one request more, the logs read by the header's hash after it)
#[tokio::test]
async fn a_hint_that_rules_the_logs_out_wrongly_costs_one_request_more() {
    let node = Node::new(book_and_other());
    let input = fetch(
        std::slice::from_ref(&node),
        (1, 4663, true),
        &[(0, Some(Bloom::ZERO))],
    )
    .await;
    assert_eq!(indices(&input), vec![0]);
    let asks = node.log_asks();
    assert!(asks[0].is_empty(), "the header alone first: {asks:?}");
    assert_eq!(asks[1].len(), 1, "then the logs by its hash: {asks:?}");
    let read = Node::new(book_and_other());
    fetch(
        std::slice::from_ref(&read),
        (1, 4663, false),
        &[(0, Some(Bloom::ZERO))],
    )
    .await;
    assert_eq!(node.requests(), read.requests() + 1);
}

/// Spec: SYNC 10.4 ("The logs bloom": with the gate on, the agreed answer's bloom is part of it, 3.5: providers whose
/// blooms differ do not agree, and the next provider is asked, 3.3; a block's logs are never left unread on one
/// provider's bloom)
#[tokio::test]
async fn providers_whose_blooms_differ_do_not_agree() {
    let real = Some(bloom_of(&book_and_other()));
    let nodes = [
        Node::new(book_and_other()),
        Node::with_bloom(book_and_other(), Some(Bloom::ZERO)),
        Node::new(book_and_other()),
    ];
    let input = fetch(
        &nodes,
        (2, 4663, true),
        &[(0, real), (1, Some(Bloom::ZERO))],
    )
    .await;
    assert_eq!(indices(&input), vec![0]);
    assert!(nodes[1].log_asks().iter().all(Vec::is_empty));
    assert!(nodes[2].requests() > 0, "the third provider decided");
    let empty = Some(bloom_of(&other_only()));
    let nodes = [
        Node::new(other_only()),
        Node::with_bloom(other_only(), Some(Bloom::ZERO)),
        Node::new(other_only()),
    ];
    fetch(
        &nodes,
        (2, 8453, true),
        &[(0, empty), (1, Some(Bloom::ZERO))],
    )
    .await;
    assert!(
        nodes[2].requests() > 0,
        "blooms alone differ: the third provider decided"
    );
}

/// Spec: SYNC 10.4 ("The logs bloom": the self-check: a log read that its block's bloom leaves out turns the gate off
/// for the chain for the rest of the process, counted in `olobook_logs_bloom_misses_total`, 9; the logs stand), CONFIG
/// 3.4 (`live.logs_bloom`)
#[test]
fn a_log_its_bloom_leaves_out_turns_the_gate_off_and_is_counted() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let mut router_only = Bloom::ZERO;
    router_only.accrue_raw_log(ROUTER, &[]);
    let lying = Node::with_bloom(book_and_other(), Some(router_only));
    let after = Node::new(other_only());
    let (input, later) = metrics::with_local_recorder(&recorder, || {
        runtime.block_on(async {
            let input = fetch(
                std::slice::from_ref(&lying),
                (1, 4663, true),
                &[(0, Some(router_only))],
            )
            .await;
            let hint = Some(bloom_of(&other_only()));
            let later = fetch(std::slice::from_ref(&after), (1, 4663, true), &[(0, hint)]).await;
            (input, later)
        })
    });
    assert_eq!(indices(&input), vec![0], "the logs read stand");
    assert!(!LogsBloom::of(4663, true).unwrap().active());
    assert!(LogsBloom::of(8453, true).unwrap().active());
    assert_eq!(
        after.log_asks()[0].len(),
        1,
        "the gate off: logs read again"
    );
    assert!(later.logs.is_empty());
    let rendered = handle.render();
    assert!(
        rendered
            .lines()
            .any(|line| line == "olobook_logs_bloom_misses_total{chain=\"4663\"} 1"),
        "{rendered}"
    );
}

/// Spec: SYNC 10.4 ("The logs bloom": each block whose logs are read is checked, one read by its receipts too, 2.3 "A
/// block refused as too big"; a bloom that holds its logs leaves the gate on)
#[tokio::test]
async fn a_block_read_by_its_receipts_is_checked_against_its_bloom() {
    let refusing = |bloom: Bloom| {
        Arc::new(Node {
            logs: book_and_other(),
            bloom: Some(bloom),
            too_big: true,
            posts: Mutex::new(Vec::new()),
        })
    };
    let own = bloom_of(&book_and_other());
    let input = fetch(&[refusing(own)], (1, 4663, true), &[(0, Some(own))]).await;
    assert_eq!(indices(&input), vec![0]);
    assert!(LogsBloom::of(4663, true).unwrap().active());
    let mut router_only = Bloom::ZERO;
    router_only.accrue_raw_log(ROUTER, &[]);
    let named = [(0, Some(router_only))];
    let input = fetch(&[refusing(router_only)], (1, 4663, true), &named).await;
    assert_eq!(indices(&input), vec![0], "the logs read stand");
    assert!(!LogsBloom::of(4663, true).unwrap().active());
}

/// Spec: SYNC 10.4 ("The logs bloom": a clone created in the block has its own logs read as without the gate: the
/// factory's log puts the factory in the bloom; step 1 then asks for the new clone's logs by the same hash, EVENTS 2.1)
#[tokio::test]
async fn a_clone_created_in_the_block_has_its_logs_read_as_without_the_gate() {
    let logs = || {
        vec![
            log(
                CLONE,
                vec![topics::CLONE_INITIALIZED, WALLET.into_word()],
                0,
                1,
            ),
            log(
                FACTORY,
                vec![
                    topics::BROKER_CREATED,
                    WALLET.into_word(),
                    CLONE.into_word(),
                ],
                1,
                1,
            ),
            log(CLONE, vec![topics::PAUSED_SET], 2, 2),
        ]
    };
    let hint = Some(bloom_of(&logs()));
    let gated = Node::new(logs());
    let input = fetch(std::slice::from_ref(&gated), (1, 4663, true), &[(0, hint)]).await;
    let read = Node::new(logs());
    let without = fetch(std::slice::from_ref(&read), (1, 4663, false), &[(0, hint)]).await;
    assert_eq!(input, without);
    assert_eq!(indices(&input), vec![0, 1, 2]);
    assert_eq!(input.creations, vec![CLONE]);
    assert_eq!(gated.log_asks(), read.log_asks());
}

/// Spec: CONFIG 3.4 (`live.logs_bloom` off: every block's logs are read, whatever its bloom), SYNC 10.4 ("The logs
/// bloom": a header with no `logsBloom` has its logs read with the gate on)
#[tokio::test]
async fn without_the_gate_or_a_bloom_every_blocks_logs_are_read() {
    let hint = Some(bloom_of(&other_only()));
    let with = Node::new(other_only());
    let no_field = Node::with_bloom(other_only(), None);
    let a = fetch(std::slice::from_ref(&with), (1, 1, false), &[(0, hint)]).await;
    let b = fetch(std::slice::from_ref(&no_field), (1, 1, false), &[(0, None)]).await;
    assert_eq!(a, b);
    assert_eq!(with.log_asks(), no_field.log_asks());
    assert_eq!(with.log_asks()[0].len(), 1);
    let gated = Node::with_bloom(other_only(), None);
    fetch(std::slice::from_ref(&gated), (1, 8453, true), &[(0, None)]).await;
    assert_eq!(gated.log_asks(), with.log_asks());
}

/// Spec: SYNC 10.3 (a notification's `logsBloom` is kept with the hash its provider named: the per-block fetch's hint,
/// the provider that named the hash's own), 10.4 ("The logs bloom")
#[test]
fn a_notifications_bloom_is_the_hint_of_the_provider_that_named_the_hash() {
    let bloom = bloom_of(&book_and_other());
    let head = NewHead::parse(
        &json!({ "number": "0x64", "hash": HASH, "parentHash": PARENT,
                                       "timestamp": "0x3e8", "logsBloom": bloom }),
    )
    .unwrap();
    assert_eq!(head.logs_bloom, Some(bloom));
    let garbled = NewHead::parse(
        &json!({ "number": "0x64", "hash": HASH, "parentHash": PARENT,
                                          "timestamp": "0x3e8", "logsBloom": "0x12" }),
    )
    .unwrap();
    assert_eq!(garbled.logs_bloom, None);
    let mut view = HeadsView::default();
    view.seen.entry(NUMBER).or_default().insert(1, HASH);
    view.seen.entry(NUMBER).or_default().insert(2, HASH);
    for (provider, bloom) in [(1, None), (2, Some(bloom))] {
        let pushed = view.pushed.entry(NUMBER).or_default();
        pushed.insert(provider, pushed_with(provider, bloom));
    }
    assert_eq!(
        view.bloom_of(NUMBER),
        None,
        "provider 1's hash came with none"
    );
    assert_eq!(view.bloom_by(2, NUMBER), Some(bloom));
}
