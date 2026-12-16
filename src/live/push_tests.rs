//! Tests of the blocks taken from pushed headers (SYNC.md 10.4, "Pushed blocks"): what a block's pushes make of it, the
//! wait for them on tokio's paused clock, against scripted nodes of one block whose requests are counted, what is
//! inconsistent in them, and a block read over HTTP after it was taken.

use super::*;
use crate::config::{Finality, FinalityTag};
use crate::pipeline::instructions;
use crate::rpc::agree::Settings;
use crate::rpc::{Provider, TransportError};
use crate::test_support::ManualClock;
use alloy_primitives::{Bloom, address};
use serde_json::{Value, json};

/// A block whose number is a multiple of 100.
const NUMBER: u64 = 200;
const HASH: B256 = B256::repeat_byte(0xc8);
const PARENT: B256 = B256::repeat_byte(0xc7);
const BOOK: Address = address!("0x00000000000000000000000000000000000000b0");
const CLONE: Address = address!("0x00000000000000000000000000000000000000c1");
const WALLET: Address = address!("0x0000000000000000000000000000000000000077");
const FZ: (u64, B256) = (150, B256::repeat_byte(0x96));

/// The block's header as a push gives it, proven, its bloom holding no log.
fn head() -> NewHead {
    NewHead {
        number: NUMBER,
        hash: HASH,
        parent_hash: PARENT,
        timestamp: 1_000,
        logs_bloom: Some(Bloom::ZERO),
        seal: Seal::Proven,
    }
}

/// The header of the block before it.
fn before() -> NewHead {
    NewHead {
        number: NUMBER - 1,
        hash: PARENT,
        parent_hash: B256::repeat_byte(0xc6),
        ..head()
    }
}

/// `head` pushed by `provider`, `ms` after `start`.
fn push(start: Instant, provider: usize, head: NewHead, ms: u64) -> HeadNotice {
    HeadNotice {
        provider,
        head,
        received: start + Duration::from_millis(ms),
    }
}

fn view(notices: &[HeadNotice]) -> HeadsView {
    let mut view = HeadsView::default();
    for notice in notices {
        let (number, provider) = (notice.head.number, notice.provider);
        let named = view.seen.entry(number).or_default();
        named.insert(provider, notice.head.hash);
        let pushed = view.pushed.entry(number).or_default();
        pushed.insert(provider, *notice);
    }
    view
}

fn request() -> BlockRequest {
    BlockRequest {
        number: NUMBER,
        parent: Some(PARENT),
        hash: Some(HASH),
        bloom: None,
        watched: [CLONE].into(),
    }
}

/// What the pushes of the block before, by providers 0 and 1 a moment apart, and then `pushes` make of it: three
/// healthy providers, two of which must have pushed it alike.
fn of(pushes: &[HeadNotice], start: Instant) -> Verdict {
    let mut all = vec![push(start, 0, before(), 0), push(start, 1, before(), 5)];
    all.extend(pushes);
    verdict(&view(&all), (&[0, 1, 2], 2), &request(), &[BOOK, CLONE])
}

/// Spec: SYNC 10.4 ("Pushed blocks": a block is taken from its pushes when `rpc_threshold` healthy providers pushed it
/// alike, its parent is the block before it and its bloom holds none of the addresses)
#[test]
fn a_block_enough_providers_pushed_alike_is_taken() {
    let start = Instant::now();
    let (one, two) = (push(start, 0, head(), 100), push(start, 1, head(), 105));
    assert_eq!(of(&[one, two], start), Verdict::Take(Box::new(head())));
    assert_eq!(
        of(&[push(start, 2, head(), 300), one], start),
        Verdict::Take(Box::new(head())),
        "any two"
    );
    assert!(matches!(of(&[one], start), Verdict::Wait(_)));
    let three = verdict(
        &view(&[one, two]),
        (&[0, 1, 2], 3),
        &request(),
        &[BOOK, CLONE],
    );
    assert_eq!(three, Verdict::Read, "a threshold of 3");
}

/// Spec: SYNC 10.4 ("Pushed blocks": the other pushes are waited for up to 50 ms after the first, while the block
/// before had enough of them within as long; otherwise it is read at once)
#[test]
fn a_lone_push_is_waited_on_only_while_pushes_come_in_time() {
    let start = Instant::now();
    let lone = |late: &[HeadNotice]| {
        let mut all = late.to_vec();
        all.push(push(start, 0, head(), 1_000));
        verdict(&view(&all), (&[0, 1, 2], 2), &request(), &[BOOK, CLONE])
    };
    let first = push(start, 0, before(), 0);
    let until = Verdict::Wait(start + Duration::from_millis(1_050));
    assert_eq!(lone(&[first, push(start, 1, before(), 50)]), until);
    assert_eq!(lone(&[first, push(start, 1, before(), 51)]), Verdict::Read);
    assert_eq!(lone(&[first]), Verdict::Read);
    assert_eq!(lone(&[]), Verdict::Read);
}

/// Spec: SYNC 10.4 ("Pushed blocks": a block whose bloom may hold one of the addresses its logs are asked for is read
/// over HTTP, at its first push)
#[test]
fn a_block_that_may_hold_the_deployments_logs_is_read() {
    let start = Instant::now();
    for (emitter, read) in [(BOOK, true), (CLONE, true), (WALLET, false)] {
        let mut bloom = Bloom::ZERO;
        bloom.accrue_raw_log(emitter, &[]);
        let head = NewHead {
            logs_bloom: Some(bloom),
            ..head()
        };
        let first = push(start, 0, head, 100);
        let both = of(&[first, push(start, 1, head, 101)], start);
        let expected = if read {
            Verdict::Read
        } else {
            Verdict::Take(Box::new(head))
        };
        assert_eq!(both, expected, "{emitter}");
        assert_eq!(of(&[first], start) == Verdict::Read, read, "{emitter}");
    }
}

/// Spec: SYNC 10.4 ("Pushed blocks": a fork, providers naming different hashes at one number, is read over HTTP)
#[test]
fn a_fork_is_read() {
    let start = Instant::now();
    let other = NewHead {
        hash: B256::repeat_byte(0xf0),
        ..head()
    };
    let mut pushes = vec![push(start, 0, head(), 100), push(start, 1, other, 101)];
    assert_eq!(of(&pushes, start), Verdict::Read);
    pushes = vec![
        push(start, 0, head(), 100),
        push(start, 1, head(), 101),
        push(start, 2, other, 102),
    ];
    assert_eq!(of(&pushes, start), Verdict::Read, "two of three alike");
    pushes[2].head.seal = Seal::Lacking;
    assert_eq!(
        of(&pushes, start),
        Verdict::Read,
        "a header that lacks a field"
    );
}

/// Spec: SYNC 10.4 ("Pushed blocks": only a block whose parent is the block before it, as the deployment holds it, is
/// taken; a gap or a block out of order is read over HTTP)
#[test]
fn a_block_that_does_not_rest_on_the_one_before_is_read() {
    let start = Instant::now();
    let pushes = view(&[
        push(start, 0, before(), 0),
        push(start, 1, before(), 5),
        push(start, 0, head(), 100),
        push(start, 1, head(), 101),
    ]);
    let on = |parent: Option<B256>| {
        let request = BlockRequest {
            parent,
            ..request()
        };
        verdict(&pushes, (&[0, 1, 2], 2), &request, &[BOOK, CLONE])
    };
    assert_eq!(on(Some(PARENT)), Verdict::Take(Box::new(head())));
    assert_eq!(on(None), Verdict::Read);
    assert_eq!(on(Some(B256::repeat_byte(0xf0))), Verdict::Read);
}

/// Spec: SYNC 10.4 ("Pushed blocks": a header counts when its fields give the hash it states, from a healthy provider)
#[test]
fn only_proven_headers_of_healthy_providers_count() {
    let start = Instant::now();
    let sealed = |seal: Seal| NewHead { seal, ..head() };
    let first = push(start, 0, head(), 100);
    for seal in [Seal::Lacking, Seal::Broken] {
        let pushes = [first, push(start, 1, sealed(seal), 101)];
        assert!(matches!(of(&pushes, start), Verdict::Wait(_)), "{seal:?}");
        let none = [
            push(start, 0, sealed(seal), 100),
            push(start, 1, sealed(seal), 101),
        ];
        assert_eq!(of(&none, start), Verdict::Read, "{seal:?}");
    }
    let pushes = view(&[first, push(start, 1, head(), 101)]);
    let healthy = |healthy: &[usize]| verdict(&pushes, (healthy, 2), &request(), &[BOOK, CLONE]);
    assert_eq!(healthy(&[0, 1]), Verdict::Take(Box::new(head())));
    assert_eq!(healthy(&[0, 2]), Verdict::Read, "provider 1 quarantined");
    assert_eq!(healthy(&[2]), Verdict::Read);
}

/// Spec: SYNC 10.4 ("Pushed blocks": inconsistent, a header whose fields do not give the hash it states, or two
/// providers' headers of one hash that differ; providers naming different hashes at one number, a reorg, are not)
#[test]
fn a_broken_hash_or_differing_fields_are_inconsistent_and_a_reorg_is_not() {
    let start = Instant::now();
    let seen = view(&[push(start, 0, head(), 0)]);
    let reason = |provider: usize, head: NewHead| {
        inconsistency(&seen, &push(start, provider, head, 1)).map(|(reason, _)| reason)
    };
    let mut bloom = Bloom::ZERO;
    bloom.accrue_raw_log(BOOK, &[]);
    let other = NewHead {
        seal: Seal::Lacking,
        ..head()
    };
    assert_eq!(reason(1, head()), None);
    assert_eq!(reason(1, other), None);
    let broken = NewHead {
        seal: Seal::Broken,
        ..head()
    };
    assert_eq!(reason(1, broken), Some("hash"));
    for head in [
        NewHead {
            parent_hash: B256::ZERO,
            ..other
        },
        NewHead {
            timestamp: 1_001,
            ..other
        },
        NewHead {
            logs_bloom: Some(bloom),
            ..other
        },
    ] {
        assert_eq!(reason(1, head), Some("fields"), "{head:?}");
        assert_eq!(reason(0, head), None, "its own earlier push");
    }
    let without = NewHead {
        logs_bloom: None,
        ..other
    };
    assert_eq!(reason(1, without), None, "no bloom to compare");
    let reorg = NewHead {
        hash: B256::repeat_byte(0xf0),
        parent_hash: B256::repeat_byte(0xf1),
        ..head()
    };
    assert_eq!(reason(1, reorg), None);
}

/// One provider's node of the block, `time` its header's, `logs` whether the book logged in it; every request body it
/// received.
#[derive(Clone)]
struct Node {
    hash: B256,
    time: u64,
    logs: bool,
    posts: Arc<Mutex<Vec<Value>>>,
}

impl Node {
    fn new() -> Node {
        Node {
            hash: HASH,
            time: 1_000,
            logs: false,
            posts: Arc::default(),
        }
    }

    fn answer(&self, request: &Value) -> Value {
        let log = json!({ "address": BOOK, "topics": [B256::repeat_byte(0x11)], "data": "0x",
                          "blockNumber": format!("{NUMBER:#x}"), "blockHash": self.hash, "logIndex": "0x0",
                          "transactionHash": B256::repeat_byte(1), "transactionIndex": "0x0", "removed": false });
        let logs = if self.logs { vec![log] } else { Vec::new() };
        let result = match request["method"].as_str().unwrap() {
            "eth_getBlockByNumber" => {
                json!({ "number": format!("{NUMBER:#x}"), "hash": self.hash, "parentHash": PARENT,
                        "timestamp": format!("{:#x}", self.time), "logsBloom": Bloom::ZERO })
            }
            "eth_getLogs" => json!(logs),
            "eth_getTransactionReceipt" => {
                json!({ "transactionHash": B256::repeat_byte(1), "from": WALLET, "blockHash": self.hash,
                        "blockNumber": format!("{NUMBER:#x}"), "logs": logs })
            }
            other => panic!("unexpected {other}"),
        };
        json!({ "jsonrpc": "2.0", "id": request["id"], "result": result })
    }

    /// How many times `method` was asked.
    fn asked(&self, method: &str) -> usize {
        let posts = self.posts.lock().unwrap();
        let calls = posts.iter().flat_map(|post| post.as_array().unwrap());
        calls.filter(|call| call["method"] == method).count()
    }
}

impl RpcTransport for Node {
    async fn post(&self, body: Vec<u8>) -> Result<Vec<u8>, TransportError> {
        let request: Value = serde_json::from_slice(&body).unwrap();
        self.posts.lock().unwrap().push(request.clone());
        let calls = request.as_array().unwrap();
        let answers: Vec<Value> = calls.iter().map(|call| self.answer(call)).collect();
        Ok(serde_json::to_vec(&answers).unwrap())
    }
}

fn pool(nodes: &[Node]) -> Arc<Pool<Node>> {
    let settings = Settings {
        threshold: nodes.len(),
        quarantine: Duration::from_secs(60),
        max_head_age: u64::MAX,
        max_head_lag: u64::MAX,
        finality: Finality::Tag(FinalityTag::Finalized),
    };
    let providers = nodes
        .iter()
        .enumerate()
        .map(|(index, node)| Provider::new(index, node.clone()))
        .collect();
    let clock = Arc::new(ManualClock::new_for_test(1_000));
    Arc::new(Pool::new(providers, settings, clock))
}

fn config(chain_id: u64) -> DeploymentConfig {
    DeploymentConfig {
        chain_id,
        book: BOOK,
        router: None,
        broker_factory: None,
        flip_factory: None,
    }
}

/// The block taken from its pushes on chain `chain_id`, two nodes' pool agreeing, its logs bloom's gate `on`: provider
/// 0 pushed it now, after both pushed the block before it at once; `also` sends the view it changes to.
async fn take(
    chain_id: u64,
    on: bool,
    also: Option<(u64, HeadNotice)>,
) -> (Option<BlockInput>, Duration, usize) {
    let nodes = [Node::new(), Node::new()];
    let (rpc, config) = (pool(&nodes), config(chain_id));
    let fetcher = Fetcher {
        pool: &rpc,
        config: &config,
        book_start: 1,
        logs_bloom: LogsBloom::of(chain_id, on),
    };
    let start = Instant::now();
    let mut pushes = vec![
        push(start, 0, before(), 0),
        push(start, 1, before(), 0),
        push(start, 0, head(), 0),
    ];
    let (sender, receiver) = watch::channel(view(&pushes));
    let later = async {
        if let Some((ms, notice)) = also {
            tokio::time::sleep(Duration::from_millis(ms)).await;
            pushes.push(notice);
            sender.send_replace(view(&pushes));
        }
        // the trigger holds the view's sender on
        std::future::pending::<()>().await;
    };
    let pushed = Pushes::of(chain_id, true).unwrap();
    let request = request();
    let taken = tokio::select! {
        taken = taken(pushed, &fetcher, &request, (FZ, receiver)) => taken,
        () = later => unreachable!(),
    };
    let posts = nodes.iter().map(|node| node.posts.lock().unwrap().len());
    (taken, start.elapsed(), posts.sum())
}

/// Spec: SYNC 10.4 ("Pushed blocks": the block's input, with no log, as soon as enough providers pushed it, and no
/// request; none once 50 ms passed since its first push), 4.1 (the `Fz` it rests on)
#[tokio::test(start_paused = true)]
async fn a_block_is_taken_at_its_second_push_with_no_request() {
    let second = push(Instant::now(), 1, head(), 20);
    let (input, took, requests) = take(4663, true, Some((20, second))).await;
    let expected = BlockInput {
        number: NUMBER,
        hash: HASH,
        parent_hash: PARENT,
        time: 1_000,
        logs: Vec::new(),
        senders: BTreeMap::new(),
        reason: Reason::Pushed,
        finalized: FZ,
        watched: [CLONE].into(),
        creations: Vec::new(),
    };
    assert_eq!(input, Some(expected));
    assert_eq!((took, requests), (Duration::from_millis(20), 0));
    let (input, took, requests) = take(4663, true, None).await;
    assert_eq!(input, None);
    assert_eq!((took, requests), (Duration::from_millis(50), 0));
    // a fork ends the wait
    let other = NewHead {
        hash: B256::repeat_byte(0xf0),
        ..head()
    };
    let fork = push(Instant::now(), 1, other, 10);
    let (input, took, _) = take(4663, true, Some((10, fork))).await;
    assert_eq!((input, took), (None, Duration::from_millis(10)));
}

/// Spec: SYNC 10.4 ("Pushed blocks": no block is taken once something inconsistent was found on its chain, nor while
/// the logs bloom's gate is off), CONFIG 3.4 (`live.push_empty_blocks` needs `live.logs_bloom`)
#[tokio::test(start_paused = true)]
async fn no_block_is_taken_once_the_pushes_or_the_bloom_are_off() {
    let second = || Some((20, push(Instant::now(), 1, head(), 20)));
    let none = |taken: (Option<BlockInput>, Duration, usize)| (taken.0, taken.1);
    let at_once = (None, Duration::ZERO);
    assert_eq!(none(take(4663, false, second()).await), at_once);
    assert!(take(4663, true, second()).await.0.is_some());
    LogsBloom::of(4663, true).unwrap().turn_off();
    assert_eq!(none(take(4663, true, second()).await), at_once);
    assert!(take(8453, true, second()).await.0.is_some());
    let pushes = Pushes::of(8453, true).unwrap();
    assert!(pushes.active());
    pushes.inconsistent("hash", NUMBER, "a test");
    assert!(!pushes.active());
    assert_eq!(none(take(8453, true, second()).await), at_once);
    assert!(take(1, true, second()).await.0.is_some());
    assert_eq!(Pushes::of(1, false), None);
}

/// The block taken from pushes, checked against `node`: the instruction sent, the metric's rendering, and how long the
/// check took to ask.
fn checked(node: &Node, chain_id: u64) -> (Option<Instruction>, String) {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap();
    let taken = BlockInput {
        number: NUMBER,
        hash: HASH,
        parent_hash: PARENT,
        time: 1_000,
        logs: Vec::new(),
        senders: BTreeMap::new(),
        reason: Reason::Pushed,
        finalized: FZ,
        watched: BTreeSet::new(),
        creations: Vec::new(),
    };
    let sent = metrics::with_local_recorder(&recorder, || {
        runtime.block_on(async {
            let (queue, mut instructions) = instructions::queue(4);
            let start = Instant::now();
            // the push it was taken from, whose bloom excluded its logs
            let (_sender, view) = watch::channel(view(&[push(start, 0, head(), 0)]));
            check(
                (pool(std::slice::from_ref(node)), config(chain_id), 1),
                (Pushes::of(chain_id, true).unwrap(), taken),
                (view, queue),
            )
            .await;
            assert_eq!(start.elapsed(), CHECK_AFTER, "asked 2 s later");
            instructions.try_recv()
        })
    });
    (sent, handle.render())
}

fn counted(rendered: &str, chain_id: u64, reason: &str) -> bool {
    let series =
        format!("olobook_push_inconsistencies_total{{chain=\"{chain_id}\",reason=\"{reason}\"}} 1");
    rendered.lines().any(|line| line == series)
}

/// Spec: SYNC 10.4 ("Pushed blocks": one in 100 is read over HTTP after it was taken, its logs whatever its bloom; a
/// block with no log, or another hash at its number, a reorg, is not inconsistent)
#[test]
fn a_checked_block_with_no_log_or_replaced_is_not_inconsistent() {
    assert!(sampled(100) && sampled(200) && !sampled(199) && !sampled(201));
    let same = Node::new();
    let replaced = Node {
        hash: B256::repeat_byte(0xf0),
        time: 2_000,
        logs: true,
        ..Node::new()
    };
    for node in [same, replaced] {
        let (sent, rendered) = checked(&node, 4663);
        assert_eq!(sent, None);
        assert!(!rendered.contains("inconsistencies"), "{rendered}");
        assert!(node.asked("eth_getLogs") > 0, "whatever its bloom");
        assert!(Pushes::of(4663, true).unwrap().active());
    }
}

/// Spec: SYNC 10.4 ("Pushed blocks": a checked block with logs: the state lacks them, and the task pauses; neither
/// pushes nor blooms are gone by on the chain any more), 9 (`olobook_push_inconsistencies_total{reason="logs"}`)
#[test]
fn a_checked_block_with_logs_pauses_the_deployment() {
    let node = Node {
        logs: true,
        ..Node::new()
    };
    let (sent, rendered) = checked(&node, 4663);
    let missed = Instruction::Missed {
        block: (NUMBER, HASH),
    };
    assert_eq!(sent, Some(missed));
    assert!(counted(&rendered, 4663, "logs"), "{rendered}");
    assert!(!Pushes::of(4663, true).unwrap().active());
    assert!(!LogsBloom::of(4663, true).unwrap().active());
}

/// Spec: SYNC 10.4 ("Pushed blocks": a checked block with another parent or time is inconsistent: the chain's pushes
/// are off, and nothing pauses: its header was proven by its hash), 9 (`reason="header"`)
#[test]
fn a_checked_block_with_another_time_turns_the_pushes_off() {
    let node = Node {
        time: 1_001,
        ..Node::new()
    };
    let (sent, rendered) = checked(&node, 8453);
    assert_eq!(sent, None);
    assert!(counted(&rendered, 8453, "header"), "{rendered}");
    assert!(!Pushes::of(8453, true).unwrap().active());
    assert!(LogsBloom::of(8453, true).unwrap().active());
}
