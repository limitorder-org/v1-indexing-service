//! A scripted `newHeads` source per provider (SYNC.md 10.3; ARCHITECTURE.md, "Code layout": support/heads.rs): a local
//! WebSocket endpoint that answers `eth_chainId` with its chain id and `eth_subscribe` with a subscription of its own
//! id, and sends the header of each block a test gives it to every `newHeads` subscription of every connection. A test
//! can make it silent (it sends nothing and answers nothing), close its connections, or refuse new ones.

use std::collections::BTreeSet;

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message;

use super::fake_chain::StreamBlock;

/// What the source sends its connections.
#[derive(Clone, Debug)]
enum Order {
    /// A block's header.
    Head(Value),
    Close,
}

struct Inner {
    silent: AtomicBool,
    refusing: AtomicBool,
    connections: AtomicUsize,
    subscribes: AtomicUsize,
    orders: broadcast::Sender<Order>,
}

/// One provider's scripted WebSocket; its clones share it.
#[derive(Clone)]
pub(crate) struct HeadSource {
    /// Its `ws://` URL.
    pub(crate) url: String,
    inner: Arc<Inner>,
}

impl HeadSource {
    /// A source of chain `chain_id` on a free local port.
    pub(crate) async fn start(chain_id: u64) -> HeadSource {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let (orders, _) = broadcast::channel(1024);
        let inner = Arc::new(Inner {
            silent: AtomicBool::new(false),
            refusing: AtomicBool::new(false),
            connections: AtomicUsize::new(0),
            subscribes: AtomicUsize::new(0),
            orders,
        });
        let shared = Arc::clone(&inner);
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                if shared.refusing.load(Ordering::SeqCst) {
                    drop(stream);
                    continue;
                }
                let Ok(socket) = tokio_tungstenite::accept_async(stream).await else {
                    continue;
                };
                shared.connections.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(serve(socket, Arc::clone(&shared), chain_id));
            }
        });
        HeadSource { url, inner }
    }

    /// Sends `block`'s header to every subscribed connection.
    pub(crate) fn send(&self, block: &StreamBlock) {
        let head = json!({ "number": format!("{:#x}", block.number), "hash": block.hash,
                           "parentHash": block.parent_hash, "timestamp": format!("{:#x}", block.time) });
        // no connection subscribed yet: nothing to send to
        drop(self.inner.orders.send(Order::Head(head)));
    }

    /// Sends the header `head` to every subscribed connection.
    pub(crate) fn send_head(&self, head: Value) {
        // no connection subscribed yet: nothing to send to
        drop(self.inner.orders.send(Order::Head(head)));
    }

    /// Stops answering and sending (`true`), or goes on.
    pub(crate) fn set_silent(&self, silent: bool) {
        self.inner.silent.store(silent, Ordering::SeqCst);
    }

    /// Closes every connection; refuses new ones while `refuse`.
    pub(crate) fn close(&self, refuse: bool) {
        self.inner.refusing.store(refuse, Ordering::SeqCst);
        drop(self.inner.orders.send(Order::Close));
    }

    /// How many connections it accepted.
    pub(crate) fn connections(&self) -> usize {
        self.inner.connections.load(Ordering::SeqCst)
    }

    /// How many subscriptions it answered.
    pub(crate) fn subscribes(&self) -> usize {
        self.inner.subscribes.load(Ordering::SeqCst)
    }
}

async fn serve(
    socket: tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
    inner: Arc<Inner>,
    chain_id: u64,
) {
    let (mut sink, mut stream) = socket.split();
    let mut orders = inner.orders.subscribe();
    // each `newHeads` subscription by its id
    let mut subscriptions: BTreeSet<String> = BTreeSet::new();
    let mut next = 1u64;
    loop {
        tokio::select! {
            message = stream.next() => {
                let Some(Ok(Message::Text(text))) = message else { return };
                if inner.silent.load(Ordering::SeqCst) {
                    continue;
                }
                let request: Value = serde_json::from_str(&text).unwrap();
                let id = request["id"].clone();
                let result = match request["method"].as_str() {
                    Some("eth_chainId") => json!(format!("{chain_id:#x}")),
                    Some("eth_subscribe") => {
                        inner.subscribes.fetch_add(1, Ordering::SeqCst);
                        let id = format!("{next:#x}");
                        next += 1;
                        if request["params"][0] == "newHeads" {
                            subscriptions.insert(id.clone());
                        }
                        json!(id)
                    }
                    Some("eth_unsubscribe") => {
                        json!(subscriptions.remove(request["params"][0].as_str().unwrap_or_default()))
                    }
                    _ => json!(true),
                };
                let answer = json!({ "jsonrpc": "2.0", "id": id, "result": result });
                if sink.send(Message::text(answer.to_string())).await.is_err() {
                    return;
                }
            }
            order = orders.recv() => match order {
                Ok(Order::Head(head)) if !inner.silent.load(Ordering::SeqCst) => {
                    for id in &subscriptions {
                        let note = json!({ "jsonrpc": "2.0", "method": "eth_subscription",
                                           "params": { "subscription": id, "result": head } });
                        if sink.send(Message::text(note.to_string())).await.is_err() {
                            return;
                        }
                    }
                }
                Ok(Order::Head(_)) | Err(broadcast::error::RecvError::Lagged(_)) => {}
                Ok(Order::Close) | Err(broadcast::error::RecvError::Closed) => {
                    drop(sink.close().await);
                    return;
                }
            },
        }
    }
}
