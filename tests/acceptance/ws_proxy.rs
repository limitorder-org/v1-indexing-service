//! The WebSocket fault proxy's own checks (ACCEPTANCE.md 1, "Providers"): what a client behind it receives from the
//! anvil node, with no order and with an order, and that an order acts on its own proxy alone. The client subscribes as
//! a provider's connection does (`newHeads`); every expected value is the chain's own: the blocks' numbers.

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::{self, Message};

use crate::support::anvil::{Anvil, Fixture, quantity};
use crate::support::ws_proxy::{WsProxy, ws_of};

/// What the client received, in order.
#[derive(Clone, Debug, PartialEq)]
enum Got {
    Answer { id: u64, result: Value },
    Header(u64),
    Closed,
}

/// A client of a proxy, stopped on `Drop`.
struct Subscriber {
    got: Arc<Mutex<Vec<Got>>>,
    outbox: mpsc::Sender<Message>,
    task: JoinHandle<()>,
}

impl Subscriber {
    /// Connects to `url` and subscribes to `newHeads` (request 1).
    async fn subscribed(url: &str) -> Subscriber {
        let subscriber = Subscriber::connect(url).await.unwrap();
        subscriber
            .send(1, "eth_subscribe", json!(["newHeads"]))
            .await;
        subscriber
            .until("the subscription answered", |got| !answers(got).is_empty())
            .await;
        subscriber
    }

    async fn connect(url: &str) -> Result<Subscriber, tungstenite::Error> {
        let (socket, _) = tokio_tungstenite::connect_async(url).await?;
        let got = Arc::new(Mutex::new(Vec::new()));
        let (outbox, inbox) = mpsc::channel(16);
        let task = tokio::spawn(receive(socket, inbox, Arc::clone(&got)));
        Ok(Subscriber { got, outbox, task })
    }

    async fn send(&self, id: u64, method: &str, params: Value) {
        let request = json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params });
        self.outbox
            .send(Message::text(request.to_string()))
            .await
            .unwrap();
    }

    fn got(&self) -> Vec<Got> {
        self.got.lock().unwrap().clone()
    }

    /// The headers received, in order.
    fn headers(&self) -> Vec<u64> {
        headers(&self.got())
    }

    async fn until(&self, what: &str, done: impl Fn(&[Got]) -> bool) {
        for _ in 0..600 {
            if done(&self.got()) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("the client never saw {what}: {:?}", self.got());
    }
}

impl Drop for Subscriber {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn receive(
    mut socket: tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    mut inbox: mpsc::Receiver<Message>,
    got: Arc<Mutex<Vec<Got>>>,
) {
    loop {
        let message = tokio::select! {
            Some(request) = inbox.recv() => {
                socket.send(request).await.unwrap();
                continue;
            }
            message = socket.next() => message,
        };
        let event = match message {
            Some(Ok(Message::Text(text))) => {
                let value: Value = serde_json::from_str(text.as_str()).unwrap();
                match value.pointer("/params/result") {
                    Some(result) => Got::Header(quantity(result["number"].as_str().unwrap())),
                    None => Got::Answer {
                        id: value["id"].as_u64().unwrap(),
                        result: value["result"].clone(),
                    },
                }
            }
            Some(Ok(Message::Close(_)) | Err(_)) | None => Got::Closed,
            Some(Ok(_)) => continue,
        };
        let closed = matches!(event, Got::Closed);
        got.lock().unwrap().push(event);
        if closed {
            return;
        }
    }
}

fn answers(got: &[Got]) -> Vec<(u64, Value)> {
    got.iter()
        .filter_map(|g| match g {
            Got::Answer { id, result } => Some((*id, result.clone())),
            Got::Header(_) | Got::Closed => None,
        })
        .collect()
}

fn headers(got: &[Got]) -> Vec<u64> {
    got.iter()
        .filter_map(|g| match g {
            Got::Header(number) => Some(*number),
            Got::Answer { .. } | Got::Closed => None,
        })
        .collect()
}

/// The chain with automine off: each block is mined by the test.
async fn chain(fixture: &Fixture) -> Option<Anvil> {
    let anvil = Anvil::start(fixture).await?;
    anvil.automine(false).await;
    Some(anvil)
}

/// Mines the next block; its number.
async fn mine(anvil: &Anvil) -> u64 {
    anvil.mine(1).await;
    anvil.head().await
}

/// Waits until block `last`'s header reached the client, then a little longer for anything else in flight.
async fn settled(client: &Subscriber, last: u64) {
    client
        .until(&format!("block {last}'s header"), |got| {
            headers(got).contains(&last)
        })
        .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
}

/// Spec: ACCEPTANCE 1 (Providers: each proxy passes `eth_subscribe` notifications through: every header the node sends
/// reaches its client once, and the answers to its requests pass)
#[tokio::test]
async fn the_proxy_passes_answers_and_every_header_once() {
    let fixture = Fixture::load();
    let Some(anvil) = chain(&fixture).await else {
        return;
    };
    let proxy = WsProxy::start(&ws_of(&anvil.url)).await;
    let client = Subscriber::subscribed(&proxy.url).await;
    let n = mine(&anvil).await;
    let last = mine(&anvil).await;
    settled(&client, last).await;
    assert_eq!((client.headers(), last), (vec![n, n + 1], n + 1));
    // the subscription's answer passed: its id
    let ids = answers(&client.got());
    assert_eq!(ids.len(), 1, "{ids:?}");
    assert!(ids[0].1.is_string(), "{ids:?}");
}

/// Spec: ACCEPTANCE 1 (Providers: on the script's order and for its own provider alone, a proxy keeps a named block's
/// header back until told to let it pass)
#[tokio::test]
async fn a_header_kept_back_acts_on_its_own_proxy_alone() {
    let fixture = Fixture::load();
    let Some(anvil) = chain(&fixture).await else {
        return;
    };
    let (faulty, plain) = (
        WsProxy::start(&ws_of(&anvil.url)).await,
        WsProxy::start(&ws_of(&anvil.url)).await,
    );
    let (a, b) = (
        Subscriber::subscribed(&faulty.url).await,
        Subscriber::subscribed(&plain.url).await,
    );
    let n = anvil.head().await + 1;
    faulty.hold_header(n + 1);
    assert_eq!(mine(&anvil).await, n);
    mine(&anvil).await;
    let last = mine(&anvil).await;
    settled(&a, last).await;
    settled(&b, last).await;
    // the faulty proxy's client: every header but block n + 1's; the other's, every one
    assert_eq!(
        (a.headers(), b.headers()),
        (vec![n, last], vec![n, n + 1, last])
    );
    faulty.let_header_pass();
    let kept = |got: &[Got]| headers(got).contains(&(n + 1));
    a.until("the header kept back", kept).await;
    assert_eq!(a.headers(), vec![n, last, n + 1]);
}
