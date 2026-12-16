//! Tests of the head trigger (SYNC.md 10.3, 9) against local WebSocket endpoints and scripted HTTP providers.

use super::*;
use crate::rpc::agree::Settings;
use crate::rpc::{Provider, TransportError};
use crate::test_support::ManualClock;
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio_tungstenite::tungstenite::Message;

/// The `logsBloom` every notification of [`endpoint`] gives.
const NOTIFIED_BLOOM: Bloom = Bloom::repeat_byte(0x21);

/// A local WebSocket endpoint of chain 56 that sends the head numbers of `heads` once subscribed.
async fn endpoint(heads: Vec<u64>) -> String {
    let head = |number: u64| {
        json!({ "number": format!("{number:#x}"), "hash": B256::repeat_byte(7),
                "parentHash": B256::repeat_byte(6), "timestamp": "0x64", "logsBloom": NOTIFIED_BLOOM })
    };
    endpoint_of(heads.into_iter().map(head).collect()).await
}

/// A local WebSocket endpoint of chain 56 that sends the headers `heads` once subscribed.
async fn endpoint_of(heads: Vec<Value>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
        while let Some(Ok(Message::Text(text))) = socket.next().await {
            let request: Value = serde_json::from_str(&text).unwrap();
            let result = match request["method"].as_str().unwrap() {
                "eth_chainId" => json!("0x38"),
                _ => json!("0xa1"),
            };
            let answer = json!({ "jsonrpc": "2.0", "id": request["id"], "result": result });
            socket
                .send(Message::text(answer.to_string()))
                .await
                .unwrap();
            if request["method"] == "eth_subscribe" {
                for head in &heads {
                    let note = json!({ "jsonrpc": "2.0", "method": "eth_subscription",
                                       "params": { "subscription": "0xa1", "result": head } });
                    socket.send(Message::text(note.to_string())).await.unwrap();
                }
            }
        }
    });
    url
}

/// An HTTP provider whose latest block is `latest`, with the byte `hash` as its hash, at the time `time`.
struct Latest {
    latest: u64,
    hash: u8,
    time: u64,
}

impl RpcTransport for Latest {
    async fn post(&self, body: Vec<u8>) -> Result<Vec<u8>, TransportError> {
        let request: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(request["params"][0], "latest");
        let header = json!({ "number": format!("{:#x}", self.latest), "hash": B256::repeat_byte(self.hash),
                             "parentHash": B256::ZERO, "timestamp": format!("{:#x}", self.time) });
        Ok(
            serde_json::to_vec(&json!({ "jsonrpc": "2.0", "id": request["id"], "result": header }))
                .unwrap(),
        )
    }
}

fn pool(providers: Vec<Latest>, threshold: usize) -> Arc<Pool<Latest>> {
    let settings = Settings {
        threshold,
        quarantine: Duration::from_secs(60),
        max_head_age: 30,
        max_head_lag: 20,
        finality: crate::config::Finality::Tag(crate::config::FinalityTag::Finalized),
    };
    let providers = providers
        .into_iter()
        .enumerate()
        .map(|(index, latest)| Provider::new(index, latest))
        .collect();
    Arc::new(Pool::new(
        providers,
        settings,
        Arc::new(ManualClock::new_for_test(1_000)),
    ))
}

fn chain(rpc_ws: &str) -> ChainConfig {
    let text = format!(
        "[database]\nurl = \"postgres://h/d\"\n[[chains]]\nchain_id = 56\nname = \"bsc\"\n\
         rpc_http = [\"http://a\", \"http://b\"]\nrpc_ws = {rpc_ws}\n[chains.fetch]\npoll_ms = 100\n\
         [chains.book]\naddress = \"0x{}\"\nstart_block = 1\n",
        "11".repeat(20)
    );
    crate::config::parse(&text, &std::collections::BTreeMap::<String, String>::new())
        .unwrap()
        .chains
        .remove(0)
}

async fn known(heads: &Heads, number: u64) -> HeadsView {
    let mut view = heads.view();
    tokio::time::timeout(
        Duration::from_secs(10),
        view.wait_for(|view| view.known == Some(number)),
    )
    .await
    .expect("the head in time")
    .unwrap()
    .clone()
}

/// Spec: SYNC 10.3 (each provider's notifications are kept per provider, each number with the hash it named and the
/// `logsBloom` it gave; the highest number any names is the known head)
#[tokio::test]
async fn a_providers_head_moves_the_known_head() {
    let url = endpoint(vec![5, 7]).await;
    let cancel = CancellationToken::new();
    let rpc = pool(Vec::new(), 1);
    let heads = spawn(rpc, &chain(&format!("[\"\", \"{url}\"]")), &cancel);
    let view = known(&heads, 7).await;
    let named = |number: u64| view.seen.get(&number).and_then(|by| by.get(&1)).copied();
    // the endpoint names the hash 0x07.. for every number
    let hash = Some(B256::repeat_byte(7));
    assert_eq!(
        (view.known, named(5), named(7), view.hash_of(7)),
        (Some(7), hash, hash, hash)
    );
    assert_eq!(
        (view.bloom_by(1, 7), view.bloom_of(7)),
        (Some(NOTIFIED_BLOOM), Some(NOTIFIED_BLOOM))
    );
    cancel.cancel();
}

/// Spec: SYNC 9 (`olobook_ws_connected{provider}` exists only for the providers with a WebSocket in `rpc_ws`; one
/// whose entry is `""` has no series)
#[tokio::test]
async fn only_providers_with_a_websocket_report_its_connection() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new()
        .install_recorder()
        .unwrap();
    let url = endpoint(vec![3]).await;
    let cancel = CancellationToken::new();
    let rpc = pool(Vec::new(), 1);
    let heads = spawn(rpc, &chain(&format!("[\"{url}\", \"\"]")), &cancel);
    known(&heads, 3).await;
    let rendered = recorder.render();
    let series: Vec<&str> = rendered
        .lines()
        .filter(|line| line.starts_with("olobook_ws_connected{"))
        .collect();
    assert_eq!(
        series,
        vec!["olobook_ws_connected{chain=\"56\",provider=\"0\"} 1"]
    );
    cancel.cancel();
}

/// Spec: SYNC 10.3 (No WebSocket: while none is connected and the live mode runs, the latest header of the first T
/// healthy providers is read every `fetch.poll_ms`; the lowest number among them is a head, each provider's hash is
/// kept as a notification's)
#[tokio::test]
async fn without_a_websocket_the_live_mode_polls_the_head() {
    let cancel = CancellationToken::new();
    let rpc = pool(
        vec![
            Latest {
                latest: 9,
                hash: 9,
                time: 1_000,
            },
            Latest {
                latest: 10,
                hash: 10,
                time: 1_000,
            },
        ],
        2,
    );
    let heads = spawn(rpc, &chain("[]"), &cancel);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        heads.view().borrow().known,
        None,
        "no poll before the live mode"
    );
    heads.poll_while_live(true);
    let mut view = heads.view();
    let view = tokio::time::timeout(
        Duration::from_secs(10),
        view.wait_for(|view| view.seen.contains_key(&10)),
    )
    .await
    .unwrap()
    .unwrap()
    .clone();
    assert_eq!(view.known, Some(9));
    assert_eq!(
        view.seen.get(&10).and_then(|by| by.get(&1)),
        Some(&B256::repeat_byte(10))
    );
    cancel.cancel();
}

/// A provider that never answers; it says when it was asked.
struct Hanging(Arc<tokio::sync::Notify>);

impl RpcTransport for Hanging {
    async fn post(&self, _body: Vec<u8>) -> Result<Vec<u8>, TransportError> {
        self.0.notify_one();
        std::future::pending().await
    }
}

/// Spec: SYNC 7.6 (at the shutdown a read in flight is abandoned, the head poll's too: the trigger's task ends), 10.3
#[tokio::test]
async fn a_head_poll_in_flight_ends_at_the_shutdown() {
    let asked = Arc::new(tokio::sync::Notify::new());
    let settings = Settings {
        threshold: 1,
        quarantine: Duration::from_secs(60),
        max_head_age: 30,
        max_head_lag: 20,
        finality: crate::config::Finality::Tag(crate::config::FinalityTag::Finalized),
    };
    let rpc = Arc::new(Pool::new(
        vec![Provider::new(0, Hanging(Arc::clone(&asked)))],
        settings,
        Arc::new(ManualClock::new_for_test(1_000)),
    ));
    let cancel = CancellationToken::new();
    let heads = spawn(Arc::clone(&rpc), &chain("[]"), &cancel);
    heads.poll_while_live(true);
    tokio::time::timeout(Duration::from_secs(5), asked.notified())
        .await
        .expect("a poll in flight");
    cancel.cancel();
    // the task held the other reference to the providers
    let start = std::time::Instant::now();
    while Arc::strong_count(&rpc) > 1 {
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "the trigger still runs"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Spec: SYNC 10.1, 10.3 (at an entry into the live mode a known head more than `live.max_lag_blocks` above the round's
/// head is set back to it, the first notices above it forgotten; one within reach stays), 9
#[tokio::test]
async fn a_known_head_far_above_the_rounds_is_set_back() {
    let cancel = CancellationToken::new();
    let rpc = pool(
        vec![Latest {
            latest: 9,
            hash: 9,
            time: 1_000,
        }],
        1,
    );
    let heads = spawn(rpc, &chain("[]"), &cancel);
    let now = std::time::Instant::now();
    crate::metrics::head_seen_at(&heads.label, 15, now);
    crate::metrics::head_seen_at(&heads.label, 1_000, now);
    heads.known.send_modify(|view| view.known = Some(24));
    heads.reset_known(20, 5);
    assert_eq!(heads.view().borrow().known, Some(24), "within reach");
    heads.known.send_modify(|view| view.known = Some(1_000));
    heads.reset_known(20, 5);
    assert_eq!(heads.view().borrow().known, Some(20));
    assert_eq!(
        crate::metrics::first_seen(&heads.label, 16),
        None,
        "forgotten"
    );
    assert_eq!(
        crate::metrics::first_seen(&heads.label, 15),
        Some(now),
        "kept"
    );
    cancel.cancel();
}

/// Spec: SYNC 10.4 (Hedged asks: a provider has named `N` when its own notifications named `N` or a higher number; a
/// provider that named a hash for `N` is asked with its own)
#[test]
fn a_provider_has_named_a_block_at_or_below_its_own_heads() {
    let (h100, h101) = (B256::repeat_byte(0x64), B256::repeat_byte(0x65));
    let mut view = HeadsView::default();
    view.seen.entry(100).or_default().insert(0, h100);
    view.seen.entry(101).or_default().insert(1, h101);
    assert_eq!(
        [
            (0, 99),
            (0, 100),
            (0, 101),
            (1, 100),
            (1, 101),
            (1, 102),
            (2, 100)
        ]
        .map(|(provider, number)| view.has_named(provider, number)),
        [true, true, false, true, true, false, false]
    );
    assert_eq!(
        (
            view.hash_by(0, 100),
            view.hash_by(1, 100),
            view.hash_by(1, 101)
        ),
        (Some(h100), None, Some(h101))
    );
}

/// Robinhood Chain's head the fixture holds (tests/fixtures/pushed-heads), its number.
fn real_head() -> (Value, u64) {
    let text = include_str!("../../tests/fixtures/pushed-heads/robinhood.json");
    let head: Value = serde_json::from_str(text).unwrap();
    let number = NewHead::parse(&head).unwrap().number;
    (head, number)
}

/// What providers 0 and 1 pushing `heads` count of `olobook_push_inconsistencies_total` on chain 56, and whether its
/// blocks are still taken from pushes, with `live.push_empty_blocks` `on`.
fn inconsistencies(heads: [Vec<Value>; 2], number: u64, on: bool) -> (Vec<String>, bool) {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    metrics::with_local_recorder(&recorder, || {
        runtime.block_on(async {
            let [a, b] = heads;
            let urls = (endpoint_of(a).await, endpoint_of(b).await);
            let mut chain = chain(&format!("[\"{}\", \"{}\"]", urls.0, urls.1));
            chain.live.push_empty_blocks = on;
            let cancel = CancellationToken::new();
            let trigger = spawn(pool(Vec::new(), 1), &chain, &cancel);
            let mut view = trigger.view();
            let both = view.wait_for(|view| {
                let pushed = view.pushed.get(&number);
                pushed.is_some_and(|pushed| pushed.len() == 2)
            });
            let in_time = tokio::time::timeout(Duration::from_secs(10), both).await;
            drop(in_time.expect("both pushes in time").unwrap());
            cancel.cancel();
        });
    });
    let rendered = handle.render();
    let lines = (rendered.lines())
        .filter(|line| line.starts_with("olobook_push_inconsistencies_total"))
        .map(ToOwned::to_owned)
        .collect();
    (lines, Pushes::of(56, true).unwrap().active())
}

/// Spec: SYNC 10.4 ("Pushed blocks": a pushed header whose fields do not give the hash it states is inconsistent: the
/// chain's blocks are taken from pushes no more; counted once, 9); the header Robinhood Chain's own
#[test]
fn an_inconsistent_push_turns_the_chains_pushes_off() {
    let (real, number) = real_head();
    let mut zeroed = real.clone();
    zeroed["logsBloom"] = json!(Bloom::ZERO);
    assert_eq!(
        inconsistencies([vec![real.clone()], vec![zeroed.clone()]], number, false),
        (Vec::new(), true),
        "without live.push_empty_blocks"
    );
    let counted = "olobook_push_inconsistencies_total{chain=\"56\",reason=\"hash\"} 1".to_owned();
    assert_eq!(
        inconsistencies([vec![real], vec![zeroed.clone(), zeroed]], number, true),
        (vec![counted], false)
    );
}

/// Spec: SYNC 10.4 ("Pushed blocks": providers that name different hashes at one number, a reorg, are not inconsistent)
#[test]
fn a_reorg_among_the_pushes_is_not_inconsistent() {
    let (real, number) = real_head();
    let mut other = real.clone();
    other["hash"] = json!(B256::repeat_byte(0xf0));
    other["stateRoot"] = Value::Null;
    assert_eq!(
        inconsistencies([vec![real], vec![other]], number, true),
        (Vec::new(), true)
    );
}
