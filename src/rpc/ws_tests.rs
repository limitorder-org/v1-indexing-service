//! Tests of one provider's WebSocket (SYNC.md 10.3, 3.2) against a local WebSocket server that answers `eth_chainId`
//! and `eth_subscribe` and sends the heads a test gives it.

use super::*;
use std::sync::Mutex as StdMutex;

/// A local endpoint: its chain id, and the head numbers each connection sends once subscribed (by connection, from
/// 0; a connection with none stays silent). Every request it receives, with its connection's index.
struct Server {
    url: String,
    requests: Arc<StdMutex<Vec<(usize, Value)>>>,
}

fn head(number: u64) -> Value {
    json!({ "number": format!("{number:#x}"), "hash": B256::repeat_byte(u8::try_from(number).unwrap()),
            "parentHash": B256::repeat_byte(u8::try_from(number - 1).unwrap()), "timestamp": "0x64",
            "miner": "0x0000000000000000000000000000000000000000" })
}

async fn server(chain_id: u64, sends: Vec<Vec<u64>>) -> Server {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let requests = Arc::new(StdMutex::new(Vec::new()));
    let log = Arc::clone(&requests);
    tokio::spawn(async move {
        for index in 0_usize..64 {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            let heads = sends.get(index).cloned().unwrap_or_default();
            let log = Arc::clone(&log);
            tokio::spawn(async move {
                while let Some(Ok(Message::Text(text))) = socket.next().await {
                    let request: Value = serde_json::from_str(&text).unwrap();
                    log.lock().unwrap().push((index, request.clone()));
                    let id = request["id"].clone();
                    let answer = match request["method"].as_str().unwrap() {
                        "eth_chainId" => {
                            json!({ "jsonrpc": "2.0", "id": id, "result": format!("{chain_id:#x}") })
                        }
                        "eth_subscribe" => json!({ "jsonrpc": "2.0", "id": id, "result": "0xa1" }),
                        _ => json!({ "jsonrpc": "2.0", "id": id, "result": true }),
                    };
                    socket
                        .send(Message::text(answer.to_string()))
                        .await
                        .unwrap();
                    if request["method"] == "eth_subscribe" {
                        for number in &heads {
                            let note = json!({ "jsonrpc": "2.0", "method": "eth_subscription",
                                               "params": { "subscription": "0xa1", "result": head(*number) } });
                            socket.send(Message::text(note.to_string())).await.unwrap();
                        }
                    }
                }
            });
        }
    });
    Server { url, requests }
}

fn endpoint(url: &str, chain_id: u64, silence_ms: u64) -> Endpoint {
    Endpoint {
        provider: 0,
        url: url.to_owned(),
        chain_id,
        silence: Duration::from_millis(silence_ms),
        label: "test".to_owned(),
    }
}

async fn next(subscription: &mut Subscription) -> Notification {
    tokio::time::timeout(Duration::from_secs(10), subscription.next())
        .await
        .expect("a notification in time")
        .expect("the connection runs")
}

/// Spec: SYNC 10.3 (each provider's connection checks `eth_chainId` and sends `eth_subscribe("newHeads")`; each
/// notification's number, hash, parent hash and time are kept)
#[tokio::test]
async fn a_head_reaches_its_subscriber() {
    let server = server(56, vec![vec![7]]).await;
    let cancel = CancellationToken::new();
    let connection = Connection::spawn(endpoint(&server.url, 56, 30_000), cancel.clone());
    let mut heads = connection.subscribe(json!(["newHeads"]), 8);
    let note = next(&mut heads).await;
    assert_eq!(
        NewHead::parse(&note.result),
        Some(NewHead {
            number: 7,
            hash: B256::repeat_byte(7),
            parent_hash: B256::repeat_byte(6),
            timestamp: 100,
            logs_bloom: None,
            seal: Seal::Lacking,
        })
    );
    let methods: Vec<(usize, String)> = server
        .requests
        .lock()
        .unwrap()
        .iter()
        .map(|(connection, request)| (*connection, request["method"].as_str().unwrap().to_owned()))
        .collect();
    // one connection, the first: its chain id checked, then its one subscription
    let first = |method: &str| (0, method.to_owned());
    assert_eq!(methods, vec![first("eth_chainId"), first("eth_subscribe")]);
    assert_eq!(*connection.link().borrow(), Link::Up);
    cancel.cancel();
}

/// Spec: SYNC 3.2 ("Two sides": an `eth_chainId` other than the configured one, read at each connect, closes the
/// connection until the process restarts)
#[tokio::test]
async fn another_chains_endpoint_closes_until_restart() {
    let server = server(1, vec![vec![7]]).await;
    let cancel = CancellationToken::new();
    let connection = Connection::spawn(endpoint(&server.url, 56, 30_000), cancel.clone());
    let mut link = connection.link();
    tokio::time::timeout(
        Duration::from_secs(10),
        link.wait_for(|link| *link == Link::WrongChain),
    )
    .await
    .unwrap()
    .unwrap();
    // longer than the first backoff steps: no other connection is made
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let requests = server.requests.lock().unwrap().clone();
    assert_eq!(requests.len(), 1, "{requests:?}");
    cancel.cancel();
}

/// Spec: SYNC 10.3 (a connection stops with the task, or for good on another chain, 3.2: its subscriptions end with it,
/// so the tasks reading them end too)
#[tokio::test]
async fn a_stopped_connection_ends_its_subscriptions() {
    let ours = server(56, vec![vec![]]).await;
    let cancel = CancellationToken::new();
    let connection = Connection::spawn(endpoint(&ours.url, 56, 30_000), cancel.clone());
    let mut heads = connection.subscribe(json!(["newHeads"]), 8);
    cancel.cancel();
    let ended = tokio::time::timeout(Duration::from_secs(5), heads.next())
        .await
        .expect("an end in time");
    assert!(ended.is_none(), "cancelled");
    let other = server(1, vec![vec![]]).await;
    let connection = Connection::spawn(endpoint(&other.url, 56, 30_000), CancellationToken::new());
    let mut heads = connection.subscribe(json!(["newHeads"]), 8);
    let ended = tokio::time::timeout(Duration::from_secs(5), heads.next())
        .await
        .expect("an end in time");
    assert!(ended.is_none(), "another chain");
}

/// Spec: SYNC 10.3 (a connection silent for `live.ws_silence_ms` is closed and reconnected after the backoff of 2.5;
/// every subscription is sent again at the reconnect, and its notifications come on the new connection)
#[tokio::test]
async fn a_silent_connection_is_reconnected_and_subscribed_again() {
    let server = server(56, vec![vec![], vec![9]]).await;
    let cancel = CancellationToken::new();
    let connection = Connection::spawn(endpoint(&server.url, 56, 500), cancel.clone());
    let mut heads = connection.subscribe(json!(["newHeads"]), 8);
    // the first connection sends no head: block 9 is the second's
    let note = next(&mut heads).await;
    assert_eq!(
        NewHead::parse(&note.result).map(|head| head.number),
        Some(9)
    );
    let subscribes: Vec<usize> = server
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, request)| request["method"] == "eth_subscribe")
        .map(|(connection, _)| *connection)
        .collect();
    assert_eq!(subscribes, vec![0, 1]);
    cancel.cancel();
}

/// Spec: SYNC 10.3 (a connection silent for `live.ws_silence_ms` is closed, one whose `eth_chainId` goes unanswered
/// too, and the next is made after the backoff of 2.5)
#[tokio::test]
async fn an_unanswered_chain_id_is_silence() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        for index in 0_usize..2 {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            tokio::spawn(async move {
                while let Some(Ok(Message::Text(text))) = socket.next().await {
                    // the first connection answers nothing
                    if index == 0 {
                        continue;
                    }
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
                        let note = json!({ "jsonrpc": "2.0", "method": "eth_subscription",
                                           "params": { "subscription": "0xa1", "result": head(7) } });
                        socket.send(Message::text(note.to_string())).await.unwrap();
                    }
                }
            });
        }
    });
    let cancel = CancellationToken::new();
    let started = Instant::now();
    let connection = Connection::spawn(endpoint(&url, 56, 500), cancel.clone());
    let mut heads = connection.subscribe(json!(["newHeads"]), 8);
    let note = next(&mut heads).await;
    assert_eq!(
        NewHead::parse(&note.result).map(|head| head.number),
        Some(7)
    );
    // the silence (0.5 s) and the first backoff (under 0.25 s), not the handshake's 30 s
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "{:?}",
        started.elapsed()
    );
    cancel.cancel();
}

/// Spec: SYNC 10.3 (subscriptions by their parameters: one asked for while connected is sent at once; one dropped is
/// unsubscribed)
#[tokio::test]
async fn subscriptions_are_sent_and_dropped_while_connected() {
    let server = server(56, vec![vec![]]).await;
    let cancel = CancellationToken::new();
    let connection = Connection::spawn(endpoint(&server.url, 56, 30_000), cancel.clone());
    let mut link = connection.link();
    tokio::time::timeout(
        Duration::from_secs(10),
        link.wait_for(|link| matches!(link, Link::Up)),
    )
    .await
    .unwrap()
    .unwrap();
    let logs = connection.subscribe(json!(["logs", { "address": [] }]), 8);
    let sent = |method: &str| {
        server
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, request)| request["method"] == method)
            .count()
    };
    for _ in 0..200 {
        if sent("eth_subscribe") == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    drop(logs);
    for _ in 0..200 {
        if sent("eth_unsubscribe") == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let requests = server.requests.lock().unwrap().clone();
    let subscribe = requests
        .iter()
        .find(|(_, request)| request["method"] == "eth_subscribe")
        .map(|(_, request)| request["params"].clone());
    assert_eq!(subscribe, Some(json!(["logs", { "address": [] }])));
    let unsubscribe = requests
        .iter()
        .find(|(_, request)| request["method"] == "eth_unsubscribe")
        .map(|(_, request)| request["params"].clone());
    assert_eq!(unsubscribe, Some(json!(["0xa1"])));
    cancel.cancel();
}

/// Spec: SYNC 10.3 (a connection is up once its subscriptions are answered: one whose `eth_subscribe` is refused is not
/// up, so the head poll stands in, and it is closed and connected again after the backoff, asking again; the backoff
/// starts over only after a connection was up), 2.5
#[tokio::test]
async fn a_refused_subscription_leaves_the_connection_down() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let subscribes = Arc::new(StdMutex::new(0_u32));
    let counted = Arc::clone(&subscribes);
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            let counted = Arc::clone(&counted);
            tokio::spawn(async move {
                while let Some(Ok(Message::Text(text))) = socket.next().await {
                    let request: Value = serde_json::from_str(&text).unwrap();
                    let answer = if request["method"] == "eth_subscribe" {
                        *counted.lock().unwrap() += 1;
                        json!({ "jsonrpc": "2.0", "id": request["id"],
                                "error": { "code": -32601, "message": "not served" } })
                    } else {
                        json!({ "jsonrpc": "2.0", "id": request["id"], "result": "0x38" })
                    };
                    if socket
                        .send(Message::text(answer.to_string()))
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
            });
        }
    });
    let cancel = CancellationToken::new();
    let connection = Connection::spawn(endpoint(&url, 56, 30_000), cancel.clone());
    let _heads = connection.subscribe(json!(["newHeads"]), 8);
    let mut link = connection.link();
    let up = tokio::time::timeout(
        Duration::from_millis(1_500),
        link.wait_for(|link| matches!(link, Link::Up)),
    )
    .await;
    assert!(up.is_err(), "never up");
    // SYNC 2.5: tries after 125 to 250 ms, then 250 to 500, then 500 to 1,000: at most 4 in 1.5 s, the backoff never
    // starting over without a connection that was up
    let asked = *subscribes.lock().unwrap();
    assert!((2..=4).contains(&asked), "{asked} subscriptions");
    cancel.cancel();
}

/// Spec: SYNC 10.3 (a connection that stopped for good keeps no subscription: one asked for after it stopped ends at
/// once)
#[tokio::test]
async fn a_subscription_after_the_stop_ends_at_once() {
    let ours = server(56, vec![vec![]]).await;
    let cancel = CancellationToken::new();
    cancel.cancel();
    let connection = Connection::spawn(endpoint(&ours.url, 56, 30_000), cancel);
    let mut link = connection.link();
    tokio::time::timeout(
        Duration::from_secs(5),
        link.wait_for(|link| *link == Link::Down),
    )
    .await
    .unwrap()
    .unwrap();
    // the stop is marked as its task ends, just after the link goes down
    tokio::time::sleep(Duration::from_millis(100)).await;
    let mut heads = connection.subscribe(json!(["newHeads"]), 8);
    let ended = tokio::time::timeout(Duration::from_secs(5), heads.next())
        .await
        .expect("an end in time");
    assert!(ended.is_none());
}

/// Spec: SYNC 10.3 (a closed connection is reconnected after the backoff of 2.5, which starts over only after a
/// connection was up: one lost after it was up waits the first backoff again, however long the ones before it grew),
/// 2.5 (`min(15 s, 250 ms × 2^n) × uniform[0.5, 1)`)
#[tokio::test]
async fn a_connection_lost_after_it_was_up_reconnects_after_the_first_backoff() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        for index in 0_usize..64 {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            tokio::spawn(async move {
                while let Some(Ok(Message::Text(text))) = socket.next().await {
                    let request: Value = serde_json::from_str(&text).unwrap();
                    let subscribe = request["method"] == "eth_subscribe";
                    // the first three connections refuse the subscription; the fourth answers it
                    let answer = match (subscribe, index) {
                        (true, 0..=2) => json!({ "jsonrpc": "2.0", "id": request["id"],
                                                 "error": { "code": -32601, "message": "not served" } }),
                        (true, _) => {
                            json!({ "jsonrpc": "2.0", "id": request["id"], "result": "0xa1" })
                        }
                        (false, _) => {
                            json!({ "jsonrpc": "2.0", "id": request["id"], "result": "0x38" })
                        }
                    };
                    if socket
                        .send(Message::text(answer.to_string()))
                        .await
                        .is_err()
                    {
                        return;
                    }
                    // the fourth, up, is dropped a moment later
                    if subscribe && index == 3 {
                        tokio::time::sleep(Duration::from_millis(300)).await;
                        return;
                    }
                }
            });
        }
    });
    let cancel = CancellationToken::new();
    let started = Instant::now();
    let connection = Connection::spawn(endpoint(&url, 56, 30_000), cancel.clone());
    let _heads = connection.subscribe(json!(["newHeads"]), 8);
    let mut link = connection.link();
    let wait_for = async |link: &mut watch::Receiver<Link>, wanted: fn(&Link) -> bool| {
        tokio::time::timeout(Duration::from_secs(10), link.wait_for(wanted))
            .await
            .expect("in time")
            .expect("the connection runs");
    };
    wait_for(&mut link, |link| matches!(link, Link::Up)).await;
    // three refusals waited at least 125, 250 and 500 ms: the backoff grew
    assert!(
        started.elapsed() >= Duration::from_millis(875),
        "{:?}",
        started.elapsed()
    );
    wait_for(&mut link, |link| *link == Link::Down).await;
    let lost = Instant::now();
    wait_for(&mut link, |link| *link == Link::Connecting).await;
    // the first backoff again, 125 to 250 ms, with room for a loaded machine; the grown one would be 1 to 2 s
    let waited = lost.elapsed();
    assert!(
        waited >= Duration::from_millis(100) && waited < Duration::from_millis(1_000),
        "{waited:?}"
    );
    cancel.cancel();
}

/// Spec: SYNC 10.3 (a connection is up once its subscriptions are answered, and one silent for `live.ws_silence_ms` is
/// closed and connected again: a subscription asked while the connection is up and left unanswered that long is a
/// silence, though heads keep coming)
#[tokio::test]
async fn an_unanswered_subscription_closes_the_connection() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let connections = Arc::new(StdMutex::new(0_u32));
    let counted = Arc::clone(&connections);
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            *counted.lock().unwrap() += 1;
            tokio::spawn(async move {
                let mut subscribed = 0_u32;
                let mut tick = tokio::time::interval(Duration::from_millis(100));
                loop {
                    let text = tokio::select! {
                        message = socket.next() => match message {
                            Some(Ok(Message::Text(text))) => text,
                            _ => return,
                        },
                        _ = tick.tick() => {
                            let note = json!({ "jsonrpc": "2.0", "method": "eth_subscription",
                                               "params": { "subscription": "0xa1", "result": head(2) } });
                            if socket.send(Message::text(note.to_string())).await.is_err() {
                                return;
                            }
                            continue;
                        }
                    };
                    let request: Value = serde_json::from_str(&text).unwrap();
                    let answer = match request["method"].as_str().unwrap() {
                        "eth_subscribe" if subscribed > 0 => continue,
                        "eth_subscribe" => {
                            subscribed += 1;
                            json!({ "jsonrpc": "2.0", "id": request["id"], "result": "0xa1" })
                        }
                        _ => json!({ "jsonrpc": "2.0", "id": request["id"], "result": "0x38" }),
                    };
                    if socket
                        .send(Message::text(answer.to_string()))
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
            });
        }
    });
    let cancel = CancellationToken::new();
    let connection = Connection::spawn(endpoint(&url, 56, 500), cancel.clone());
    let _heads = connection.subscribe(json!(["newHeads"]), 64);
    let mut link = connection.link();
    tokio::time::timeout(
        Duration::from_secs(5),
        link.wait_for(|link| matches!(link, Link::Up)),
    )
    .await
    .expect("up")
    .expect("the connection runs");
    let _logs = connection.subscribe(json!(["logs", {}]), 64);
    tokio::time::timeout(
        Duration::from_secs(5),
        link.wait_for(|link| !matches!(link, Link::Up)),
    )
    .await
    .expect("closed while heads still come")
    .expect("the connection runs");
    assert!(*connections.lock().unwrap() >= 1);
    cancel.cancel();
}
