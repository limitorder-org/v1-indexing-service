//! Tests of the head trigger (SYNC.md 10.3, 9) against local WebSocket endpoints and scripted HTTP providers.

use super::*;
use crate::rpc::agree::Settings;
use crate::rpc::{Provider, TransportError};
use crate::test_support::ManualClock;
use alloy_primitives::Bloom;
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
    closing(heads, std::future::pending()).await
}

/// [`endpoint_of`], which takes one connection and closes it once `closes`.
async fn closing(heads: Vec<Value>, closes: impl Future<Output = ()> + Send + 'static) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let serve = async move {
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
    };
    tokio::spawn(async move {
        tokio::select! {
            () = serve => {}
            () = closes => {}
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

/// Provider 0 of `heads`, which has no WebSocket, taken to have pushed the blocks `numbers`, block `n` hashed `n`; the
/// trigger's task has looked at its connections by then.
pub(crate) async fn push(heads: &Heads, numbers: std::ops::RangeInclusive<u8>) {
    tokio::task::yield_now().await;
    heads.known.send_modify(|view| {
        for number in numbers {
            let head = NewHead {
                number: u64::from(number),
                hash: B256::repeat_byte(number),
                parent_hash: B256::repeat_byte(number - 1),
                timestamp: 1_000,
                logs_bloom: None,
                seal: crate::rpc::seal::Seal::Proven,
            };
            let received = Instant::now();
            view.pushes.entry(0).or_default().push(HeadNotice {
                provider: 0,
                head,
                received,
            });
        }
    });
}

/// The blocks up to 20 whose push by provider 0 of `heads` stands.
pub(crate) fn stand(heads: &Heads) -> Vec<u64> {
    let view = heads.view.borrow();
    (0..=20)
        .filter(|number| view.pushes.get(&0).and_then(|p| p.at(*number)).is_some())
        .collect()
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
/// header it gave; its latest names the known head)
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
    assert_eq!((view.known, named(5), named(7)), (Some(7), hash, hash));
    let pushed = view.pushes.get(&1).and_then(|pushes| pushes.at(7)).unwrap();
    assert_eq!(pushed.head.logs_bloom, Some(NOTIFIED_BLOOM));
    assert_eq!(view.connected, BTreeSet::from([1]));
    cancel.cancel();
}

/// Spec: SYNC 10.4 ("Pushed headers": the end of a provider's connection ends its pushes, and no other's), 10.3 (the
/// hashes it named are kept)
#[tokio::test]
async fn the_pushes_of_a_connection_that_ended_stand_no_longer() {
    let (close, closed) = tokio::sync::oneshot::channel();
    let head = |hash: u8| {
        json!({ "number": "0x7", "hash": B256::repeat_byte(hash), "parentHash": B256::repeat_byte(6),
                "timestamp": "0x64" })
    };
    let one = closing(vec![head(7)], async { closed.await.unwrap() }).await;
    let other = endpoint_of(vec![head(8)]).await;
    let cancel = CancellationToken::new();
    let rpc = pool(Vec::new(), 1);
    let heads = spawn(rpc, &chain(&format!("[\"{one}\", \"{other}\"]")), &cancel);
    let mut view = heads.view();
    let mut pushed_by = async |providers: &[usize]| {
        let same = |view: &HeadsView| view.pushes.keys().eq(providers);
        let seen = view.wait_for(same);
        let seen = tokio::time::timeout(Duration::from_secs(10), seen).await;
        seen.expect("in time").unwrap().clone()
    };
    pushed_by(&[0, 1]).await;
    close.send(()).unwrap();
    let after = pushed_by(&[1]).await;
    assert_eq!(after.connected, BTreeSet::from([1]));
    let named = [(0, B256::repeat_byte(7)), (1, B256::repeat_byte(8))];
    assert_eq!(after.seen.get(&7), Some(&BTreeMap::from(named)));
    cancel.cancel();
}

/// Spec: SYNC 4.3 step 5, 10.4 ("Pushed headers": a rollback to `Y` ends every provider's pushes above `Y`)
#[tokio::test]
async fn a_rollback_ends_every_providers_pushes_above_its_target() {
    let head = |number: u8| {
        json!({ "number": format!("{number:#x}"), "hash": B256::repeat_byte(number),
                "parentHash": B256::repeat_byte(number - 1), "timestamp": "0x64" })
    };
    let urls = [
        endpoint_of(vec![head(5), head(6), head(7)]).await,
        endpoint_of(vec![head(6), head(7)]).await,
    ];
    let cancel = CancellationToken::new();
    let rpc = pool(Vec::new(), 1);
    let heads = spawn(rpc, &chain(&format!("{urls:?}")), &cancel);
    let stand = |view: &HeadsView, number: u64| {
        let at = |pushes: &Pushes| pushes.at(number).is_some();
        (view.pushes.values().filter(|pushes| at(pushes))).count()
    };
    let mut view = heads.view();
    let both = view.wait_for(|view| stand(view, 7) == 2);
    drop(
        tokio::time::timeout(Duration::from_secs(10), both)
            .await
            .expect("in time"),
    );
    heads.rolled_back(5);
    let after = heads.view().borrow().clone();
    assert_eq!([5, 6, 7].map(|number| stand(&after, number)), [1, 0, 0]);
    assert_eq!(after.known, Some(7), "still the known head");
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

/// Spec: SYNC 10.3 (No WebSocket: a notification ends the head poll's read in flight, however long a provider takes for
/// it)
#[tokio::test]
async fn a_push_does_not_wait_for_a_head_poll_in_flight() {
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
    let url = endpoint(vec![12]).await;
    let heads = spawn(rpc, &chain(&format!("[\"{url}\", \"\"]")), &cancel);
    heads.poll_while_live(true);
    asked.notified().await;
    known(&heads, 12).await;
    cancel.cancel();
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

/// The head trigger's notices alone, with neither connections nor providers.
fn follow() -> Follow<Latest> {
    Follow {
        rpc: pool(Vec::new(), 1),
        label: "none".to_owned(),
        view: Arc::new(watch::channel(HeadsView::default()).0),
        wake: Arc::default(),
    }
}

/// `provider` pushes block `number`.
fn pushes(follow: &Follow<Latest>, provider: usize, number: u64) -> Option<u64> {
    follow.notice(HeadNotice {
        provider,
        head: NewHead {
            number,
            hash: B256::repeat_byte(1),
            parent_hash: B256::ZERO,
            timestamp: 1_000,
            logs_bloom: None,
            seal: crate::rpc::seal::Seal::Lacking,
        },
        received: Instant::now(),
    });
    follow.view.borrow().known
}

/// Spec: SYNC 10.3 (The known head: the highest of the providers' heads, each the number its latest notification names:
/// it falls once they all have moved to a lower one, after a reorg; a rollback, which ends their pushes, leaves it),
/// 10.1 (one set back at an entry into the live mode forgets the provider that named it)
#[test]
fn the_known_head_is_the_highest_of_the_providers_heads() {
    let follow = follow();
    let named = |provider, number| pushes(&follow, provider, number);
    assert_eq!([named(0, 7), named(1, 6), named(1, 7)], [Some(7); 3]);
    assert_eq!(named(0, 6), Some(7), "provider 1 is still there");
    assert_eq!(named(1, 6), Some(6), "both are on the lower head");
    assert_eq!([named(0, 7), named(1, 5)], [Some(7); 2]);

    let heads = Heads {
        view: follow.view.subscribe(),
        known: Arc::clone(&follow.view),
        label: "none".to_owned(),
        wake: Arc::default(),
        polling: Arc::new(watch::channel(false).0),
    };
    heads.rolled_back(4);
    assert_eq!(named(1, 6), Some(7), "0's head, though its push has ended");
    assert_eq!(named(0, 1_000), Some(1_000));
    heads.reset_known(7, 5);
    assert_eq!(heads.view().borrow().known, Some(7));
    assert_eq!(named(1, 8), Some(8), "0's number no longer counts");
}

/// Spec: SYNC 10.3 (No WebSocket: a WebSocket that is connected and has named no head yet leaves the head to the poll,
/// for one may have come before its subscription; the poll ends with the first head it names)
#[tokio::test]
async fn the_poll_goes_on_until_a_websocket_names_a_head() {
    let at_9 = || {
        let latest = Latest {
            latest: 9,
            hash: 9,
            time: 1_000,
        };
        pool(vec![latest], 1)
    };
    let cancel = CancellationToken::new();
    let silent = endpoint(Vec::new()).await;
    let heads = spawn(at_9(), &chain(&format!("[\"{silent}\", \"\"]")), &cancel);
    let mut view = heads.view();
    let up = view.wait_for(|view| !view.connected.is_empty());
    drop(
        tokio::time::timeout(Duration::from_secs(10), up)
            .await
            .expect("up"),
    );
    heads.poll_while_live(true);
    known(&heads, 9).await;

    let naming = endpoint(vec![12]).await;
    let heads = spawn(at_9(), &chain(&format!("[\"{naming}\", \"\"]")), &cancel);
    known(&heads, 12).await;
    heads.poll_while_live(true);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(heads.view().borrow().known, Some(12), "no poll's");
    cancel.cancel();
}

/// Spec: SYNC 10.4 (Hedged asks: a provider has named `N` when its own notifications named `N` or a higher number)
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
}
