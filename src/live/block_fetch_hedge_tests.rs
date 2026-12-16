//! Tests of the per-block fetch's hedged asks (SYNC.md 10.4, "Hedged asks"; 2.5, "Not found") against nodes that hold
//! an empty block, lack it or never answer, on tokio's paused clock: which provider gives the block, and how many
//! batches each received.

use super::*;
use crate::config::{Finality, FinalityTag};
use crate::pipeline::instructions::Reason;
use crate::rpc::TransportError;
use crate::rpc::agree::Settings;
use crate::test_support::ManualClock;
use alloy_primitives::address;
use serde_json::json;
use std::sync::{Arc, Mutex};

const NUMBER: u64 = 100;
const PARENT: B256 = B256::repeat_byte(0x63);

/// What one node does with the block.
#[derive(Clone, Copy)]
enum Node {
    /// Has it, with this hash: its header, and no log.
    Has(B256),
    /// Has its header with this hash, but answers its logs as an unknown block.
    NoLogs(B256),
    /// Does not have it: a null header, and an unknown block for its logs.
    Lacks,
    /// Never answers.
    Holds,
    /// Answers its first request with a header not found as an error, and never answers again.
    ErrsThenHolds,
}

#[derive(Clone)]
struct Scripted {
    node: Node,
    /// Every request body received.
    posts: Arc<Mutex<Vec<Value>>>,
}

fn error(request: &Value, message: &str) -> Value {
    json!({ "jsonrpc": "2.0", "id": request["id"], "error": { "code": -32000, "message": message } })
}

fn unknown(request: &Value) -> Value {
    error(request, "unknown block")
}

impl Scripted {
    fn answer(&self, request: &Value) -> Value {
        let result =
            |result: Value| json!({ "jsonrpc": "2.0", "id": request["id"], "result": result });
        let header = |hash: B256| {
            let number = format!("{NUMBER:#x}");
            json!({ "number": number, "hash": hash, "parentHash": PARENT, "timestamp": "0x3e8" })
        };
        match (self.node, request["method"].as_str().unwrap()) {
            (Node::Has(hash) | Node::NoLogs(hash), "eth_getBlockByNumber") => result(header(hash)),
            (Node::Has(hash), "eth_getLogs") => {
                let asked: B256 =
                    serde_json::from_value(request["params"][0]["blockHash"].clone()).unwrap();
                if asked == hash {
                    result(json!([]))
                } else {
                    unknown(request)
                }
            }
            (Node::Lacks, "eth_getBlockByNumber") => result(Value::Null),
            (Node::NoLogs(_) | Node::Lacks, "eth_getLogs") => unknown(request),
            (Node::ErrsThenHolds, _) => error(request, "header not found"),
            (_, other) => panic!("unexpected {other}"),
        }
    }
}

impl RpcTransport for Scripted {
    async fn post(&self, body: Vec<u8>) -> Result<Vec<u8>, TransportError> {
        let request: Value = serde_json::from_slice(&body).unwrap();
        self.posts.lock().unwrap().push(request.clone());
        let later = self.posts.lock().unwrap().len() > 1;
        if matches!(self.node, Node::Holds) || (matches!(self.node, Node::ErrsThenHolds) && later) {
            std::future::pending::<()>().await;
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

struct Rig {
    pool: Pool<Scripted>,
    posts: Vec<Arc<Mutex<Vec<Value>>>>,
    config: DeploymentConfig,
}

impl Rig {
    fn new(nodes: &[Node]) -> Rig {
        let settings = Settings {
            threshold: 1,
            quarantine: Duration::from_secs(60),
            max_head_age: u64::MAX,
            max_head_lag: u64::MAX,
            finality: Finality::Tag(FinalityTag::Finalized),
        };
        let posts: Vec<_> = nodes
            .iter()
            .map(|_| Arc::new(Mutex::new(Vec::new())))
            .collect();
        let providers = nodes
            .iter()
            .zip(&posts)
            .enumerate()
            .map(|(index, (node, posts))| {
                Provider::new(
                    index,
                    Scripted {
                        node: *node,
                        posts: Arc::clone(posts),
                    },
                )
            })
            .collect();
        Rig {
            pool: Pool::new(
                providers,
                settings,
                Arc::new(ManualClock::new_for_test(1_000)),
            ),
            posts,
            config: DeploymentConfig {
                chain_id: 56,
                book: address!("0x00000000000000000000000000000000000000b0"),
                router: None,
                broker_factory: None,
                flip_factory: None,
            },
        }
    }

    fn fetcher(&self) -> Fetcher<'_, Scripted> {
        Fetcher {
            pool: &self.pool,
            config: &self.config,
            book_start: 1,
            logs_bloom: None,
        }
    }

    /// The batches provider `index` received.
    fn batches(&self, index: usize) -> usize {
        self.posts[index].lock().unwrap().len()
    }
}

/// The head trigger's view: each provider's named number and hash.
fn view(named: &[(usize, u64, B256)]) -> watch::Receiver<HeadsView> {
    let mut view = HeadsView::default();
    for (provider, number, hash) in named {
        view.seen
            .entry(*number)
            .or_default()
            .insert(*provider, *hash);
    }
    watch::channel(view).1
}

fn request(view: &watch::Receiver<HeadsView>) -> BlockRequest {
    BlockRequest {
        number: NUMBER,
        parent: Some(PARENT),
        hash: view.borrow().hash_of(NUMBER),
        bloom: None,
        watched: BTreeSet::new(),
    }
}

/// The block fetched for the live mode with `delay` milliseconds (0 turns the trigger by time off), unless it is not
/// fetched within a minute of the paused clock.
async fn hedged(rig: &Rig, view: watch::Receiver<HeadsView>, delay: u32) -> Option<BlockInput> {
    let (hedge, request, fetcher) = (
        Hedge::new(view.clone(), delay),
        request(&view),
        rig.fetcher(),
    );
    let fetched = fetcher.hedged(&request, (0, B256::ZERO), Reason::Fetched, &hedge);
    tokio::time::timeout(Duration::from_secs(60), fetched)
        .await
        .ok()
        .map(Result::unwrap)
}

/// Spec: SYNC 2.5 (Not found: a null header also asks, at once, a provider that has named the block), 10.4 (Hedged
/// asks: from the header and logs read in one batch by the named hash)
#[tokio::test(start_paused = true)]
async fn a_header_not_found_asks_a_provider_that_has_named_the_block() {
    let hash = B256::repeat_byte(0x64);
    let rig = Rig::new(&[Node::Lacks, Node::Has(hash)]);
    let input = hedged(&rig, view(&[(1, NUMBER, hash)]), 0).await.unwrap();
    assert_eq!(input.hash, hash);
    assert_eq!(
        rig.batches(1),
        1,
        "provider 1 gave the block in one round trip"
    );
    assert_eq!(rig.batches(0), 1, "asked before provider 0's retry");
}

/// Spec: SYNC 10.4 (Hedged asks: a provider has named `N` when it named a higher number; a header asked without a
/// named hash and not found asks it at once), 2.5
#[tokio::test(start_paused = true)]
async fn a_gaps_header_not_found_asks_a_provider_that_named_a_higher_number() {
    let hash = B256::repeat_byte(0x64);
    let rig = Rig::new(&[Node::Lacks, Node::Has(hash)]);
    let input = hedged(&rig, view(&[(1, NUMBER + 1, B256::repeat_byte(0x65))]), 0)
        .await
        .unwrap();
    assert_eq!(input.hash, hash);
    assert_eq!(rig.batches(0), 1, "asked before provider 0's retry");
}

/// Spec: SYNC 10.4 (Hedged asks: logs not found by the header's hash ask a provider that has named the block at
/// once), 2.5 (an unknown block is not found)
#[tokio::test(start_paused = true)]
async fn logs_not_found_ask_a_provider_that_has_named_the_block() {
    let hash = B256::repeat_byte(0x64);
    let rig = Rig::new(&[Node::NoLogs(hash), Node::Has(hash)]);
    let input = hedged(&rig, view(&[(1, NUMBER + 1, B256::repeat_byte(0x65))]), 0)
        .await
        .unwrap();
    assert_eq!(input.hash, hash);
    assert_eq!(
        rig.batches(1),
        2,
        "provider 1: its header, then its logs by the header's hash"
    );
    assert_eq!(
        rig.batches(0),
        2,
        "asked before provider 0's retry of its logs"
    );
}

/// Spec: SYNC 10.4 (a provider that named a hash for `N` itself is asked with its own, so a hedged ask still reads the
/// logs with the header, in one round trip)
#[tokio::test(start_paused = true)]
async fn a_provider_is_asked_with_the_hash_it_named() {
    let (first, own) = (B256::repeat_byte(0x64), B256::repeat_byte(0x66));
    let rig = Rig::new(&[Node::Holds, Node::Has(own)]);
    let input = hedged(&rig, view(&[(0, NUMBER, first), (1, NUMBER, own)]), 1_000)
        .await
        .unwrap();
    assert_eq!(input.hash, own);
    assert_eq!(rig.batches(1), 1);
}

/// Spec: CONFIG 3.4 (`live.fetch_hedge_ms`: 0 turns the trigger by time off), SYNC 10.4 (Hedged asks)
#[test]
fn a_zero_fetch_hedge_ms_turns_the_trigger_by_time_off() {
    let named = view(&[]);
    assert_eq!(Hedge::new(named.clone(), 0).delay, None);
    assert_eq!(
        Hedge::new(named.clone(), 1_000).delay,
        Some(Duration::from_millis(1_000))
    );
    assert!(Hedge::new(named.clone(), 1_000).counted);
    assert!(!Hedge::new(named, 1_000).uncounted().counted);
}

/// Spec: SYNC 2.5 (Not found: a header not found as an error is not found too), 10.4 (Hedged asks: the first such
/// answer asks a provider that has named the block at once, from the header and logs read in one batch)
#[tokio::test(start_paused = true)]
async fn a_header_not_found_as_an_error_asks_a_provider_that_has_named_the_block() {
    let hash = B256::repeat_byte(0x64);
    let rig = Rig::new(&[Node::ErrsThenHolds, Node::Has(hash)]);
    let input = hedged(&rig, view(&[(1, NUMBER, hash)]), 0).await;
    assert_eq!(input.map(|input| input.hash), Some(hash));
}

/// The counters incremented on this thread while it is the local recorder, each as its name and labels.
#[derive(Default)]
struct Counters(Arc<Mutex<Vec<String>>>);

struct Hit(String, Arc<Mutex<Vec<String>>>);

impl metrics::CounterFn for Hit {
    fn increment(&self, _: u64) {
        self.1.lock().unwrap().push(self.0.clone());
    }

    fn absolute(&self, _: u64) {}
}

impl metrics::Recorder for Counters {
    fn describe_counter(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }

    fn describe_gauge(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }

    fn describe_histogram(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }

    fn register_counter(&self, key: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Counter {
        let labels: Vec<String> = (key.labels())
            .map(|label| format!("{}={}", label.key(), label.value()))
            .collect();
        let name = format!("{}{{{}}}", key.name(), labels.join(","));
        metrics::Counter::from_arc(Arc::new(Hit(name, Arc::clone(&self.0))))
    }

    fn register_gauge(&self, _: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Gauge {
        metrics::Gauge::noop()
    }

    fn register_histogram(
        &self,
        _: &metrics::Key,
        _: &metrics::Metadata<'_>,
    ) -> metrics::Histogram {
        metrics::Histogram::noop()
    }
}

/// Spec: SYNC 9 (`olobook_fetch_hedges_total`: the writer counts its hedged asks), 7.8 (a planned handover's successor
/// does not count its preparation's)
#[test]
fn only_a_counted_hedges_asks_are_counted() {
    let hash = B256::repeat_byte(0x64);
    for counted in [true, false] {
        let counters = Counters::default();
        let rig = Rig::new(&[Node::Holds, Node::Has(hash)]);
        let named = view(&[(1, NUMBER, hash)]);
        let hedge = Hedge::new(named.clone(), 1_000);
        let hedge = if counted { hedge } else { hedge.uncounted() };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        metrics::with_local_recorder(&counters, || {
            runtime.block_on(async {
                let (request, fetcher) = (request(&named), rig.fetcher());
                let fetched = fetcher.hedged(&request, (0, B256::ZERO), Reason::Fetched, &hedge);
                assert_eq!(fetched.await.unwrap().hash, hash);
            });
        });
        let hits = counters.0.lock().unwrap().clone();
        let hedges = (hits.iter())
            .filter(|hit| hit.starts_with("olobook_fetch_hedges_total{"))
            .count();
        assert_eq!(hedges, usize::from(counted), "counted {counted}: {hits:?}");
    }
}
