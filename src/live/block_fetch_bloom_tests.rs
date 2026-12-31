//! Tests of what a block costs (SYNC.md 10.4, "Pushed headers", "The logs bloom", "A block replaced meanwhile") against
//! scripted nodes of one block: which requests each provider receives, and the block input, by the pushes of its header
//! and the bloom in them, with the gate on and off. The chain's bloom is built here from the block's logs, as a node
//! builds it.

use super::*;
use crate::config::{Finality, FinalityTag};
use crate::live::heads::HeadNotice;
use crate::pipeline::instructions::{self, Instruction};
use crate::rpc::TransportError;
use crate::rpc::agree::Settings;
use crate::rpc::seal::Seal;
use crate::rpc::ws::NewHead;
use crate::test_support::ManualClock;
use alloy_primitives::address;
use olobook_core::protocol::topics;
use olobook_core::state::Sources;
use serde_json::json;
use std::sync::{Arc, Mutex};

const NUMBER: u64 = 100;
const HASH: B256 = B256::repeat_byte(0x64);
const PARENT: B256 = B256::repeat_byte(0x63);
const BOOK: Address = address!("0x00000000000000000000000000000000000000b0");
const ROUTER: Address = address!("0x00000000000000000000000000000000000000a0");
const FACTORY: Address = address!("0x00000000000000000000000000000000000000f0");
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

/// One provider's node: the block's logs, and every request body it received.
struct Node {
    logs: Vec<ChainLog>,
    /// Whether it refuses every `eth_getLogs` as too big.
    too_big: bool,
    /// The hash of the block that replaced the one of `HASH`, whose logs it no longer knows.
    replaced: Option<B256>,
    /// Whether it knows no block's logs.
    unknown: bool,
    posts: Mutex<Vec<Value>>,
}

/// The hash of the block that replaced it.
const REPLACED: B256 = B256::repeat_byte(0xf0);

impl Node {
    fn new(logs: Vec<ChainLog>) -> Arc<Node> {
        Arc::new(Node {
            logs,
            too_big: false,
            replaced: None,
            unknown: false,
            posts: Mutex::new(Vec::new()),
        })
    }

    /// The hash of the block of the number.
    fn hash(&self) -> B256 {
        self.replaced.unwrap_or(HASH)
    }

    fn json(&self, log: &ChainLog) -> Value {
        json!({ "address": log.address, "topics": log.topics, "data": "0x",
                "blockNumber": format!("{NUMBER:#x}"), "blockHash": self.hash(),
                "logIndex": format!("{:#x}", log.index), "transactionHash": B256::repeat_byte(log.tx),
                "transactionIndex": format!("{:#x}", log.tx), "removed": false })
    }

    fn answer(&self, method: &str, params: &Value) -> Value {
        match method {
            "eth_getBlockByNumber" => {
                json!({ "number": format!("{NUMBER:#x}"), "hash": self.hash(), "parentHash": PARENT,
                        "timestamp": "0x3e8", "transactions": ([0, 1, 2].map(B256::repeat_byte)) })
            }
            "eth_getLogs" => {
                let hash: B256 = serde_json::from_value(params[0]["blockHash"].clone()).unwrap();
                assert_eq!(hash, self.hash());
                let addresses: Vec<Address> =
                    serde_json::from_value(params[0]["address"].clone()).unwrap();
                Value::Array(
                    self.logs
                        .iter()
                        .filter(|log| addresses.contains(&log.address))
                        .map(|log| self.json(log))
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
                json!({ "transactionHash": tx, "from": WALLET, "blockHash": self.hash(),
                        "blockNumber": format!("{NUMBER:#x}"), "logs": logs })
            }
            other => panic!("unexpected {other}"),
        }
    }

    /// The calls it received, by their methods' last words.
    fn asked(&self) -> Vec<String> {
        let posts = self.posts.lock().unwrap();
        (posts.iter())
            .flat_map(|post| post.as_array().unwrap())
            .map(|call| call["method"].as_str().unwrap().replace("eth_get", ""))
            .collect()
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
            let logs_of = &request["params"][0]["blockHash"];
            let replaced = self.0.replaced.is_some() && *logs_of == json!(HASH);
            if method == "eth_getLogs" && (self.0.unknown || replaced) {
                return json!({ "jsonrpc": "2.0", "id": request["id"],
                               "error": { "code": -32_000, "message": "unknown block" } });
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

/// The block's header as a push gives it, proven, with the bloom `logs_bloom`.
fn head(logs_bloom: Bloom) -> NewHead {
    NewHead {
        number: NUMBER,
        hash: HASH,
        parent_hash: PARENT,
        timestamp: 1_000,
        logs_bloom: Some(logs_bloom),
        seal: Seal::Proven,
    }
}

fn pool(nodes: &[Arc<Node>], threshold: usize) -> Pool<Scripted> {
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
    let clock = Arc::new(ManualClock::new_for_test(1_000));
    Pool::new(providers, settings, clock)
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

/// What the head trigger knows once `pushes`, each a provider and the header it pushed, came.
fn view(pushes: &[(usize, NewHead)]) -> HeadsView {
    let mut view = HeadsView::default();
    for (provider, head) in pushes {
        let named = view.seen.entry(NUMBER).or_default();
        named.insert(*provider, head.hash);
        let notice = HeadNotice {
            provider: *provider,
            head: *head,
            received: tokio::time::Instant::now(),
        };
        view.pushes.entry(*provider).or_default().push(notice);
    }
    view
}

/// The block fetched from `nodes`, two of them agreeing (one, of one), on chain `chain_id`, the gate `on` or not, its
/// header pushed by `pushes`.
async fn fetch(
    nodes: &[Arc<Node>],
    gate: (u64, bool),
    pushes: &[(usize, NewHead)],
) -> Result<BlockInput, FetchError> {
    fetch_with((&contracts(), Created::default()), nodes, gate, pushes).await
}

/// [`fetch`], of these contracts and with `watched` registered below the block.
async fn fetch_with(
    (contracts, watched): (&Contracts, Created),
    nodes: &[Arc<Node>],
    (chain_id, on): (u64, bool),
    pushes: &[(usize, NewHead)],
) -> Result<BlockInput, FetchError> {
    let pool = pool(nodes, nodes.len().min(2));
    let fetcher = Fetcher {
        pool: &pool,
        contracts,
        book_start: 1,
        logs_bloom: LogsBloom::of(chain_id, on),
        push_headers: true,
    };
    let request = BlockRequest {
        number: NUMBER,
        parent: Some(PARENT),
        watched,
    };
    let hedge = Hedge::new(watch::channel(view(pushes)).1, 0);
    fetcher.block(&request, (0, B256::ZERO), &hedge).await
}

/// A log of the book, and a log of another contract in another transaction.
fn book_and_other() -> Vec<ChainLog> {
    vec![
        log(BOOK, vec![topics::DEPOSIT], 0, 1),
        log(OTHER, vec![B256::repeat_byte(0x22)], 1, 2),
    ]
}

fn other_only() -> Vec<ChainLog> {
    vec![log(OTHER, vec![B256::repeat_byte(0x22)], 0, 2)]
}

fn indices(input: &BlockInput) -> Vec<u32> {
    input.logs.iter().map(|log| log.log_index).collect()
}

/// Spec: SYNC 10.4 ("Pushed headers", "The logs bloom", the requests a block costs, of three providers with a threshold
/// of two): none when its header was pushed and its bloom rules its logs out; one of each provider asked, those that
/// pushed it, when the bloom may hold them or the gate is off; one more of each for a header no provider pushed; one
/// more of each, its receipts, for a block with logs. The input is the same by every way.
#[tokio::test]
async fn what_a_block_costs() {
    let nodes = |logs: fn() -> Vec<ChainLog>| [(); 3].map(|()| Node::new(logs()));
    let asked = |nodes: &[Arc<Node>]| nodes.iter().map(|node| node.asked()).collect::<Vec<_>>();
    let none: [&str; 0] = [];
    let empty = head(bloom_of(&other_only()));
    let pushed = [(0, empty), (2, empty)];

    let ruled_out = nodes(other_only);
    let input = fetch(&ruled_out, (4663, true), &pushed).await.unwrap();
    assert_eq!(asked(&ruled_out), [none, none, none]);
    assert_eq!((input.reason, input.logs.len()), (Reason::Pushed, 0));

    let without = nodes(other_only);
    let read = fetch(&without, (4663, false), &pushed).await.unwrap();
    assert_eq!(asked(&without), [vec!["Logs"], vec![], vec!["Logs"]]);
    assert_eq!(read.reason, Reason::Fetched);
    let same = |input: &BlockInput| BlockInput {
        reason: Reason::Fetched,
        ..input.clone()
    };
    assert_eq!(same(&input), read);

    // no provider pushed it: the header first, which gives no hash here, so that its logs are read
    let unpushed = nodes(other_only);
    let input = fetch(&unpushed, (4663, true), &[]).await.unwrap();
    let both = ["BlockByNumber", "Logs"];
    assert_eq!(asked(&unpushed), [both.to_vec(), both.to_vec(), vec![]]);
    assert_eq!(input, read);

    let holding = head(bloom_of(&book_and_other()));
    let logged = nodes(book_and_other);
    let input = fetch(&logged, (4663, true), &[(0, holding), (1, holding)])
        .await
        .unwrap();
    assert_eq!(indices(&input), vec![0]);
    let both = ["Logs", "TransactionReceipt"];
    assert_eq!(asked(&logged), [both.to_vec(), both.to_vec(), vec![]]);
}

/// Spec: SYNC 10.4 ("The logs bloom": a block has its logs asked for only when its bloom may hold a contract read and an
/// event of its kind, the clones registered below the block and every router listed among them; "Discovery in flight":
/// a block ruled out says what it was ruled out with)
#[tokio::test]
async fn a_blocks_logs_are_asked_for_by_address_and_event() {
    const CLONE: Address = address!("0x00000000000000000000000000000000000000c1");
    const ADDED: Address = address!("0x00000000000000000000000000000000000000a1");
    let foreign = B256::repeat_byte(0x5a);
    let clone = Created {
        clones: [CLONE].into(),
        ..Created::default()
    };
    let mut added = contracts();
    added.sources.routers.push(ADDED);
    let (listed, none) = (contracts(), Created::default());
    let one = |address: Address, event: B256| vec![log(address, vec![event], 0, 1)];
    let mut apart = one(BOOK, foreign);
    apart.extend(one(OTHER, topics::DEPOSIT));
    let cases = [
        (
            "the book's",
            &listed,
            &none,
            one(BOOK, topics::DEPOSIT),
            true,
        ),
        (
            "another event of it",
            &listed,
            &none,
            one(BOOK, foreign),
            false,
        ),
        (
            "its event elsewhere",
            &listed,
            &none,
            one(OTHER, topics::DEPOSIT),
            false,
        ),
        ("a bloom cannot tell", &listed, &none, apart, true),
        (
            "a clone's",
            &listed,
            &clone,
            one(CLONE, topics::PAUSED_SET),
            true,
        ),
        (
            "not known yet",
            &listed,
            &none,
            one(CLONE, topics::PAUSED_SET),
            false,
        ),
        (
            "a router's added",
            &added,
            &none,
            one(ADDED, topics::SWEPT),
            true,
        ),
        (
            "not listed",
            &listed,
            &none,
            one(ADDED, topics::SWEPT),
            false,
        ),
    ];
    for (what, contracts, watched, logs, asked) in cases {
        let pushed = [(0, head(bloom_of(&logs)))];
        let node = Node::new(logs);
        let of = (contracts, watched.clone());
        let input = fetch_with(of, std::slice::from_ref(&node), (4663, true), &pushed)
            .await
            .unwrap();
        assert_eq!(!node.asked().is_empty(), asked, "{what}");
        let reason = [Reason::Pushed, Reason::Fetched][usize::from(asked)];
        assert_eq!((input.reason, &input.watched), (reason, watched), "{what}");
    }
}

/// Spec: SYNC 10.4 (step 1, "Pushed headers": a header pushed alike that does not rest on the expected parent is not
/// taken: the block's is read over HTTP, and is the block when it does)
#[tokio::test]
async fn a_pushed_header_on_another_parent_is_read_over_http() {
    let nodes = [(); 3].map(|()| Node::new(other_only()));
    let left = NewHead {
        parent_hash: B256::repeat_byte(0xee),
        hash: B256::repeat_byte(0xef),
        ..head(bloom_of(&other_only()))
    };
    let taken = fetch(&nodes, (4663, true), &[(0, left), (1, left)]).await;
    let input = taken.unwrap();
    assert_eq!((input.hash, input.parent_hash), (HASH, PARENT));
    let asked = nodes.each_ref().map(|node| node.asked());
    let both = ["BlockByNumber", "Logs"];
    assert_eq!(asked, [both.to_vec(), both.to_vec(), vec![]]);
}

/// A node whose block of `HASH`, with logs, was replaced by that of `hash`.
fn replaced(hash: B256) -> Arc<Node> {
    let mut node = Node::new(book_and_other());
    Arc::get_mut(&mut node).unwrap().replaced = Some(hash);
    node
}

/// Spec: SYNC 10.4 ("A block replaced meanwhile": when no provider has the header's block any more, the header is read
/// over HTTP, and the block taken from it when it is another's), 2.5 (Not found)
#[tokio::test(start_paused = true)]
async fn a_block_replaced_between_its_push_and_its_logs_is_taken_from_the_new_header() {
    let holding = head(bloom_of(&book_and_other()));
    let nodes = [REPLACED; 3].map(replaced);
    let input = fetch(&nodes, (4663, true), &[(0, holding), (1, holding)])
        .await
        .unwrap();
    assert_eq!((input.hash, indices(&input)), (REPLACED, vec![0]));
}

/// Spec: SYNC 10.4 ("A block replaced meanwhile": when the header cannot be read, that read's failure stands), 3.6 (a
/// disagreement about the head, on two branches or more, is tried again, where too few answers pause the deployment)
#[tokio::test(start_paused = true)]
async fn a_block_replaced_by_another_at_each_provider_is_a_disagreement() {
    let holding = head(bloom_of(&book_and_other()));
    let nodes = [REPLACED, B256::repeat_byte(0xf1), B256::repeat_byte(0xf2)].map(replaced);
    let fetched = fetch(&nodes, (4663, true), &[(0, holding), (1, holding)]).await;
    assert!(
        matches!(
            fetched,
            Err(FetchError::Agree(AgreeError::Disagreement { .. }))
        ),
        "{fetched:?}"
    );
}

/// Spec: SYNC 10.4 ("A block replaced meanwhile": when the header is still the same block's, the failure of its logs
/// stands, 3.6)
#[tokio::test(start_paused = true)]
async fn logs_no_provider_gives_of_a_block_still_there_fail_the_fetch() {
    let mut node = Node::new(book_and_other());
    Arc::get_mut(&mut node).unwrap().unknown = true;
    let holding = head(bloom_of(&book_and_other()));
    let fetched = fetch(&[node], (4663, true), &[(0, holding)]).await;
    assert!(
        matches!(
            fetched,
            Err(FetchError::Agree(AgreeError::Unavailable { .. }))
        ),
        "{fetched:?}"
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
    let after = Node::new(other_only());
    let input = metrics::with_local_recorder(&recorder, || {
        runtime.block_on(async {
            let lying = Node::new(book_and_other());
            let input = fetch(&[lying], (4663, true), &[(0, head(router_only()))]).await;
            let ruled_out = head(bloom_of(&other_only()));
            fetch(
                std::slice::from_ref(&after),
                (4663, true),
                &[(0, ruled_out)],
            )
            .await
            .unwrap();
            input.unwrap()
        })
    });
    assert_eq!(indices(&input), vec![0], "the logs read stand");
    assert!(!LogsBloom::of(4663, true).unwrap().active());
    assert!(LogsBloom::of(8453, true).unwrap().active());
    assert_eq!(after.asked(), ["Logs"], "the gate off: logs read again");
    assert_eq!(misses(&handle.render(), 4663), 1);
}

/// The bloom of a block with a log of the router alone.
fn router_only() -> Bloom {
    bloom_of(&[log(ROUTER, vec![topics::SWEPT], 0, 1)])
}

/// `olobook_logs_bloom_misses_total` of chain `chain_id` in `rendered`.
fn misses(rendered: &str, chain_id: u64) -> u32 {
    let series = format!("olobook_logs_bloom_misses_total{{chain=\"{chain_id}\"}} ");
    let value = rendered.lines().find_map(|line| line.strip_prefix(&series));
    value.map_or(0, |value| value.parse().unwrap())
}

/// Spec: SYNC 10.4 ("The logs bloom": each block whose logs are read is checked, one read by its receipts too, 2.3 "A
/// block refused as too big"; a bloom that holds its logs leaves the gate on)
#[tokio::test]
async fn a_block_read_by_its_receipts_is_checked_against_its_bloom() {
    let refusing = || {
        let mut node = Node::new(book_and_other());
        Arc::get_mut(&mut node).unwrap().too_big = true;
        [node]
    };
    let own = [(0, head(bloom_of(&book_and_other())))];
    let input = fetch(&refusing(), (4663, true), &own).await.unwrap();
    assert_eq!(indices(&input), vec![0]);
    assert!(LogsBloom::of(4663, true).unwrap().active());
    let lying = [(0, head(router_only()))];
    let input = fetch(&refusing(), (4663, true), &lying).await.unwrap();
    assert_eq!(indices(&input), vec![0], "the logs read stand");
    assert!(!LogsBloom::of(4663, true).unwrap().active());
}

/// Spec: SYNC 10.4 ("The logs bloom": the bloom is the header's only when the header is proven, one read over HTTP too:
/// a real header of Robinhood Chain, whose bloom rules out an address that logged nothing in its block)
#[test]
fn a_header_read_over_http_has_its_bloom_when_it_is_proven() {
    let text = include_str!("../../tests/fixtures/pushed-heads/robinhood.json");
    let mut header: Value = serde_json::from_str(text).unwrap();
    header["transactions"] = json!([]);
    let read = NewHead::parse(&header).unwrap();
    assert!(read.bloom().is_some_and(|bloom| !bloom::may_hold(
        &bloom,
        &plan::emitters(&contracts(), &Created::default())
    )));
    header["logsBloom"] = json!(Bloom::ZERO);
    assert_eq!(NewHead::parse(&header).unwrap().bloom(), None, "another");
    header["logsBloom"] = json!("0x12");
    assert_eq!(NewHead::parse(&header).unwrap().bloom(), None, "garbled");
}

/// What a subscriber writes, kept.
#[derive(Clone, Default)]
struct Kept(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Kept {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The check of a block taken with no request, against a node of the block with `logs`: the instruction sent, the
/// metrics, what the node was asked, and the fields of each line logged.
fn checked(
    logs: Vec<ChainLog>,
    chain_id: u64,
) -> (Option<Instruction>, String, Vec<String>, Vec<Value>) {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap();
    let node = Node::new(logs);
    let check = || {
        runtime.block_on(async {
            let pushed = [(0, head(Bloom::ZERO))];
            let taken = fetch(&[Node::new(Vec::new())], (chain_id, true), &pushed)
                .await
                .unwrap();
            assert_eq!(taken.reason, Reason::Pushed);
            let (queue, mut instructions) = instructions::queue(4);
            let start = tokio::time::Instant::now();
            bloom::check(
                (
                    Arc::new(pool(std::slice::from_ref(&node), 1)),
                    contracts(),
                    1,
                ),
                (LogsBloom::of(chain_id, true).unwrap(), taken),
                (watch::channel(view(&pushed)).1, queue),
            )
            .await;
            assert_eq!(start.elapsed(), Duration::from_secs(2), "2 s later");
            instructions.try_recv()
        })
    };
    let kept = Kept::default();
    let writer = kept.clone();
    let subscriber = tracing_subscriber::fmt()
        .json()
        .with_writer(move || writer.clone())
        .finish();
    let sent = metrics::with_local_recorder(&recorder, || {
        tracing::subscriber::with_default(subscriber, check)
    });
    let text = String::from_utf8(kept.0.lock().unwrap().clone()).unwrap();
    let lines = (text.lines())
        .map(|line| serde_json::from_str::<Value>(line).unwrap()["fields"].take())
        .collect();
    (sent, handle.render(), node.asked(), lines)
}

/// Spec: SYNC 10.4 ("The logs bloom": one in 1,000 of the blocks taken with no request has its logs read all the same,
/// 2 s later; one without logs says nothing; one with logs is a log the state lacks: the gate off, counted, 9, and the
/// deployment paused, 10.2)
#[test]
fn a_ruled_out_block_found_with_logs_pauses_the_deployment() {
    assert!(bloom::sampled(3_000) && !bloom::sampled(3_100) && !bloom::sampled(2_999));
    let (sent, rendered, asked, lines) = checked(other_only(), 4663);
    assert_eq!((sent, misses(&rendered, 4663)), (None, 0));
    assert_eq!((asked, lines), (vec!["Logs".to_owned()], Vec::new()));
    assert!(LogsBloom::of(4663, true).unwrap().active());
    // the token's `Transfer` of a deposit comes before the book's `Deposit`, which is the log to name
    let paid = vec![topics::TRANSFER, WALLET.into_word(), BOOK.into_word()];
    let deposit = vec![
        log(OTHER, paid, 0, 1),
        log(BOOK, vec![topics::DEPOSIT], 1, 1),
    ];
    let (sent, rendered, _, lines) = checked(deposit, 4663);
    let block = (NUMBER, HASH);
    assert_eq!(sent, Some(Instruction::Missed { block }));
    assert_eq!(misses(&rendered, 4663), 1);
    assert!(!LogsBloom::of(4663, true).unwrap().active());
    let [line] = lines.as_slice() else {
        panic!("{lines:?}");
    };
    assert_eq!(line["emitter"], json!(BOOK.to_string()));
    assert_eq!(line["topic0"], json!(topics::DEPOSIT));
}
