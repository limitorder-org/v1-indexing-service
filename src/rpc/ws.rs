//! One provider's WebSocket (SYNC.md 10.3, 3.1, 3.2; CONFIG.md 3.4 `rpc_ws`): one connection per provider with an
//! `rpc_ws` entry, whose subscriptions are asked for by their `eth_subscribe` parameters (the head trigger's
//! `newHeads`). At each connect its `eth_chainId` is checked: another chain's closes it until the process restarts
//! (3.2, "Two sides"); every subscription is then sent again. A connection silent for `live.ws_silence_ms` is closed,
//! and a closed one reconnected after the backoff of 2.5. Its state is `olobook_ws_connected`, its reconnects
//! `olobook_ws_reconnects_total` (SYNC.md 9). A notification is data only as SYNC.md 10.4, "Pushed headers", says
//! (10.3): the subscriber decides what it is worth. The URL may hold a key: it is never logged (CONFIG.md 1).

use alloy_primitives::{B256, Bloom, U64};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use tokio::sync::{Notify, mpsc, watch};
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;

use super::seal::{self, Seal};
use crate::backoff;

/// A connection's handshake and each answer it waits for must come within this (CONTRIBUTING.md R24: a timeout on
/// every network call).
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// The request id of the chain id check; subscriptions take the ids after it.
const CHAIN_ID_REQUEST: u64 = 1;

/// One provider's WebSocket endpoint (CONFIG.md 3.4).
#[derive(Clone, Debug)]
pub struct Endpoint {
    /// The provider's index in `rpc_http` (CONFIG.md 1: never its URL).
    pub provider: usize,
    /// Its `rpc_ws` entry, a secret.
    pub url: String,
    /// The configured chain id (SYNC.md 3.2).
    pub chain_id: u64,
    /// `live.ws_silence_ms`.
    pub silence: Duration,
    /// The deployment's chain, the label of its metrics (SYNC.md 9).
    pub label: String,
}

/// A connection's state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Link {
    /// Connecting, or waiting for its subscriptions' answers.
    Connecting,
    /// Connected and subscribed (`olobook_ws_connected` 1).
    Up,
    /// Closed, to be reconnected after the backoff.
    Down,
    /// Another chain's endpoint: closed until the process restarts (SYNC.md 3.2).
    WrongChain,
}

/// A notification of one subscription.
#[derive(Clone, Debug, PartialEq)]
pub struct Notification {
    /// When it was received.
    pub received: Instant,
    /// Its `params.result`.
    pub result: Value,
}

/// A subscription that the connection keeps.
struct Wanted {
    params: Value,
    sender: mpsc::Sender<Notification>,
}

struct Inner {
    link: watch::Sender<Link>,
    wanted: Mutex<BTreeMap<u64, Wanted>>,
    /// The connection stopped for good; set, and read, under `wanted`'s lock, so that no subscription comes after the
    /// last ones ended.
    stopped: AtomicBool,
    changed: Notify,
    next_id: AtomicU64,
}

impl Inner {
    fn wanted(&self) -> std::sync::MutexGuard<'_, BTreeMap<u64, Wanted>> {
        self.wanted.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// One provider's WebSocket connection; its clones share it. The connection stops when `cancel` fires.
#[derive(Clone)]
pub struct Connection {
    provider: usize,
    inner: Arc<Inner>,
}

impl std::fmt::Debug for Connection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Connection")
            .field("provider", &self.provider)
            .finish_non_exhaustive()
    }
}

/// The notifications of one subscription; dropping it unsubscribes.
#[derive(Debug)]
pub struct Subscription {
    id: u64,
    receiver: mpsc::Receiver<Notification>,
    inner: std::sync::Weak<Inner>,
}

impl Subscription {
    /// The next notification; none once the connection has stopped for good.
    pub async fn next(&mut self) -> Option<Notification> {
        self.receiver.recv().await
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.upgrade() {
            inner.wanted().remove(&self.id);
            inner.changed.notify_one();
        }
    }
}

impl Connection {
    /// Starts the connection to `endpoint`; it connects, reconnects and keeps its subscriptions until `cancel` fires.
    pub fn spawn(endpoint: Endpoint, cancel: CancellationToken) -> Connection {
        let (link, _) = watch::channel(Link::Connecting);
        let inner = Arc::new(Inner {
            link,
            wanted: Mutex::new(BTreeMap::new()),
            stopped: AtomicBool::new(false),
            changed: Notify::new(),
            next_id: AtomicU64::new(1),
        });
        let connection = Connection {
            provider: endpoint.provider,
            inner: Arc::clone(&inner),
        };
        tokio::spawn(async move {
            run(endpoint, &inner, cancel).await;
            // the connection stopped for good: every subscription ends, and the tasks reading them with it; one asked
            // for after this ends at once
            let mut wanted = inner.wanted();
            inner.stopped.store(true, Ordering::Relaxed);
            wanted.clear();
        });
        connection
    }

    /// The provider's index in `rpc_http`.
    pub fn provider(&self) -> usize {
        self.provider
    }

    /// The connection's state, as it changes.
    pub fn link(&self) -> watch::Receiver<Link> {
        self.inner.link.subscribe()
    }

    /// Subscribes with `eth_subscribe(params)` now when connected, and again at every reconnect, until the returned
    /// subscription is dropped. At most `capacity` notifications wait; one more is dropped with a warning (a subscriber
    /// that falls behind loses notifications, never the connection).
    pub fn subscribe(&self, params: Value, capacity: usize) -> Subscription {
        let (sender, receiver) = mpsc::channel(capacity.max(1));
        let id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
        let mut wanted = self.inner.wanted();
        // a connection that stopped for good keeps no subscription: the sender goes, and the subscription ends
        if !self.inner.stopped.load(Ordering::Relaxed) {
            wanted.insert(id, Wanted { params, sender });
        }
        drop(wanted);
        self.inner.changed.notify_one();
        Subscription {
            id,
            receiver,
            inner: Arc::downgrade(&self.inner),
        }
    }
}

/// A `newHeads` notification's header (SYNC.md 10.3: its number, hash, parent hash and time).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NewHead {
    /// Its number.
    pub number: u64,
    /// Its hash.
    pub hash: B256,
    /// Its parent's hash.
    pub parent_hash: B256,
    /// Its time, unix seconds.
    pub timestamp: u64,
    /// Its `logsBloom`, when it has one that decodes.
    pub logs_bloom: Option<Bloom>,
    /// What its fields say of its hash (SYNC.md 10.4, "Pushed headers").
    pub seal: Seal,
}

impl NewHead {
    /// The header a `newHeads` notification's result carries, or an `eth_getBlockByNumber` answer; none when it is not
    /// one.
    pub fn parse(result: &Value) -> Option<NewHead> {
        let field = |name: &str| result.get(name).cloned();
        let number: U64 = serde_json::from_value(field("number")?).ok()?;
        let timestamp: U64 = serde_json::from_value(field("timestamp")?).ok()?;
        let hash: B256 = serde_json::from_value(field("hash")?).ok()?;
        Some(NewHead {
            number: number.to(),
            hash,
            parent_hash: serde_json::from_value(field("parentHash")?).ok()?,
            timestamp: timestamp.to(),
            logs_bloom: field("logsBloom").and_then(|bloom| serde_json::from_value(bloom).ok()),
            seal: seal::of(result, hash),
        })
    }

    /// Whether its fields give its hash, so that each of them is the block's (SYNC.md 10.4, "Pushed headers").
    pub fn proven(&self) -> bool {
        self.seal == Seal::Proven
    }

    /// The block's `logsBloom`; none unless it is proven to be.
    pub fn bloom(&self) -> Option<Bloom> {
        self.logs_bloom.filter(|_| self.proven())
    }
}

/// Why a connection ended.
#[derive(Debug)]
enum Closed {
    /// `cancel` fired.
    Cancelled,
    /// Another chain's endpoint.
    WrongChain(u64),
    /// Dropped, silent, refused or failed: reconnect.
    Lost(String),
}

/// The connection's life: connect, run, reconnect after the backoff, until `cancel` or another chain.
async fn run(endpoint: Endpoint, inner: &Inner, cancel: CancellationToken) {
    let mut attempt: u32 = 0;
    loop {
        inner.link.send_replace(Link::Connecting);
        let mut was_up = false;
        let closed = session(&endpoint, inner, &mut was_up, &cancel).await;
        crate::metrics::ws_connected(&endpoint.label, endpoint.provider, false);
        match closed {
            Closed::Cancelled => {
                inner.link.send_replace(Link::Down);
                return;
            }
            Closed::WrongChain(id) => {
                tracing::error!(
                    chain = endpoint.label,
                    provider = endpoint.provider,
                    answered = id,
                    expected = endpoint.chain_id,
                    alert = "rpc_ws_chain_id",
                    "rpc_ws: another chain's endpoint, closed until restart"
                );
                inner.link.send_replace(Link::WrongChain);
                return;
            }
            Closed::Lost(why) => {
                tracing::warn!(
                    chain = endpoint.label,
                    provider = endpoint.provider,
                    why,
                    attempt,
                    "rpc_ws: connection lost"
                );
                inner.link.send_replace(Link::Down);
            }
        }
        if was_up {
            // it was up, its subscriptions answered: the backoff starts over; a connection that never was, a
            // subscription refused, keeps backing off (SYNC.md 10.3)
            attempt = 0;
        }
        tokio::select! {
            () = cancel.cancelled() => return,
            () = tokio::time::sleep(backoff::delay(attempt)) => {}
        }
        // the backoff caps at 15 s long before u32::MAX attempts
        attempt = attempt.saturating_add(1);
        crate::metrics::ws_reconnect(&endpoint.label, endpoint.provider);
    }
}

type Socket =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// What one connection has sent: subscriptions asked for by request id, and those the provider answered.
#[derive(Default)]
struct Sent {
    /// Request id → local subscription id, and when it was asked.
    asked: BTreeMap<u64, (u64, Instant)>,
    /// The provider's subscription id → local subscription id.
    live: BTreeMap<String, u64>,
    /// Local id → the provider's subscription id, once answered.
    by_local: BTreeMap<u64, Option<String>>,
    next_request: u64,
}

/// One connection, until it closes.
async fn session(
    endpoint: &Endpoint,
    inner: &Inner,
    was_up: &mut bool,
    cancel: &CancellationToken,
) -> Closed {
    let connected = tokio::select! {
        () = cancel.cancelled() => return Closed::Cancelled,
        connected = tokio::time::timeout(CONNECT_TIMEOUT, tokio_tungstenite::connect_async(endpoint.url.as_str())) => connected,
    };
    let mut socket = match connected {
        Ok(Ok((socket, _))) => socket,
        Ok(Err(error)) => return Closed::Lost(error.to_string()),
        Err(_) => return Closed::Lost("connect timed out".to_owned()),
    };
    match chain_id(&mut socket, endpoint.silence, cancel).await {
        Ok(id) if id == endpoint.chain_id => {}
        Ok(id) => return Closed::WrongChain(id),
        Err(closed) => return closed,
    }
    let mut sent = Sent {
        // a constant far below u64::MAX: the subscriptions' request ids follow the chain id check's
        next_request: CHAIN_ID_REQUEST.saturating_add(1),
        ..Sent::default()
    };
    let mut up = false;
    loop {
        if let Err(closed) = sync_subscriptions(&mut socket, inner, &mut sent).await {
            return closed;
        }
        if !up && sent.asked.is_empty() {
            up = true;
            *was_up = true;
            inner.link.send_replace(Link::Up);
            crate::metrics::ws_connected(&endpoint.label, endpoint.provider, true);
        }
        let message = tokio::select! {
            () = cancel.cancelled() => return Closed::Cancelled,
            () = inner.changed.notified() => continue,
            next = tokio::time::timeout(endpoint.silence, socket.next()) => next,
        };
        let text = match message {
            Err(_) => return Closed::Lost("silent".to_owned()),
            Ok(None) => return Closed::Lost("closed".to_owned()),
            Ok(Some(Err(error))) => return Closed::Lost(error.to_string()),
            Ok(Some(Ok(Message::Close(_)))) => {
                return Closed::Lost("closed by the provider".to_owned());
            }
            Ok(Some(Ok(Message::Text(text)))) => text,
            Ok(Some(Ok(_))) => continue,
        };
        let Ok(value) = serde_json::from_str::<Value>(&text) else {
            continue;
        };
        if received(endpoint, inner, &mut sent, &value).is_err() {
            // SYNC.md 10.3: not connected while a subscription is refused; the next connect asks again
            return Closed::Lost("a subscription was refused".to_owned());
        }
        // SYNC.md 10.3: a subscription unanswered for as long as a silence is one
        if sent
            .asked
            .values()
            .any(|(_, at)| at.elapsed() >= endpoint.silence)
        {
            return Closed::Lost("a subscription was not answered".to_owned());
        }
    }
}

/// Asks `eth_chainId` and waits for its answer, skipping anything else. A connection that answers nothing for
/// `silence` is silent (SYNC.md 10.3), so the wait ends there, or at the handshake's timeout if that comes first.
async fn chain_id(
    socket: &mut Socket,
    silence: Duration,
    cancel: &CancellationToken,
) -> Result<u64, Closed> {
    let request =
        json!({ "jsonrpc": "2.0", "id": CHAIN_ID_REQUEST, "method": "eth_chainId", "params": [] });
    send(socket, &request).await?;
    let deadline = Instant::now()
        .checked_add(silence.min(CONNECT_TIMEOUT))
        .unwrap_or_else(Instant::now);
    loop {
        let message = tokio::select! {
            () = cancel.cancelled() => return Err(Closed::Cancelled),
            next = tokio::time::timeout_at(deadline, socket.next()) => next,
        };
        let text = match message {
            Err(_) => return Err(Closed::Lost("silent".to_owned())),
            Ok(None | Some(Ok(Message::Close(_)))) => {
                return Err(Closed::Lost("closed before eth_chainId".to_owned()));
            }
            Ok(Some(Err(error))) => return Err(Closed::Lost(error.to_string())),
            Ok(Some(Ok(Message::Text(text)))) => text,
            Ok(Some(Ok(_))) => continue,
        };
        let Ok(value) = serde_json::from_str::<Value>(&text) else {
            continue;
        };
        if value.get("id").and_then(Value::as_u64) != Some(CHAIN_ID_REQUEST) {
            continue;
        }
        let id: Option<U64> = value
            .get("result")
            .and_then(|result| serde_json::from_value(result.clone()).ok());
        return id
            .map(|id| id.to::<u64>())
            .ok_or_else(|| Closed::Lost("eth_chainId gave no chain id".to_owned()));
    }
}

async fn send(socket: &mut Socket, request: &Value) -> Result<(), Closed> {
    match tokio::time::timeout(
        CONNECT_TIMEOUT,
        socket.send(Message::text(request.to_string())),
    )
    .await
    {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => Err(Closed::Lost(error.to_string())),
        Err(_) => Err(Closed::Lost("send timed out".to_owned())),
    }
}

/// Sends `eth_subscribe` for every subscription wanted and not yet sent on this connection, and `eth_unsubscribe` for
/// every one sent and no longer wanted.
async fn sync_subscriptions(
    socket: &mut Socket,
    inner: &Inner,
    sent: &mut Sent,
) -> Result<(), Closed> {
    let (new, gone): (Vec<(u64, Value)>, Vec<String>) = {
        let wanted = inner.wanted();
        let new = wanted
            .iter()
            .filter(|(id, _)| !sent.by_local.contains_key(id))
            .map(|(id, wanted)| (*id, wanted.params.clone()))
            .collect();
        let gone_ids: Vec<u64> = sent
            .by_local
            .keys()
            .filter(|id| !wanted.contains_key(id))
            .copied()
            .collect();
        let mut gone = Vec::new();
        for id in gone_ids {
            if let Some(Some(server)) = sent.by_local.remove(&id) {
                sent.live.remove(&server);
                gone.push(server);
            }
            sent.asked.retain(|_, (local, _)| *local != id);
        }
        (new, gone)
    };
    for (local, params) in new {
        let request = sent.next_request;
        sent.next_request = request.saturating_add(1); // a request count: far below u64::MAX
        sent.asked.insert(request, (local, Instant::now()));
        sent.by_local.insert(local, None);
        let message =
            json!({ "jsonrpc": "2.0", "id": request, "method": "eth_subscribe", "params": params });
        send(socket, &message).await?;
    }
    for server in gone {
        let request = sent.next_request;
        // a request count: far below u64::MAX
        sent.next_request = request.saturating_add(1);
        let message = json!({ "jsonrpc": "2.0", "id": request, "method": "eth_unsubscribe", "params": [server] });
        send(socket, &message).await?;
    }
    Ok(())
}

/// A subscription the provider refused (an `eth_subscribe` answered with an error).
#[derive(Debug)]
struct Refused;

/// A message received: a subscription's answer, or a notification passed to its subscriber.
/// A refused subscription is an error: the connection is not up without it (SYNC.md 10.3).
fn received(
    endpoint: &Endpoint,
    inner: &Inner,
    sent: &mut Sent,
    value: &Value,
) -> Result<(), Refused> {
    if let Some(request) = value.get("id").and_then(Value::as_u64) {
        let Some((local, _)) = sent.asked.remove(&request) else {
            return Ok(());
        };
        match value.get("result").and_then(Value::as_str) {
            Some(server) => {
                sent.live.insert(server.to_owned(), local);
                sent.by_local.insert(local, Some(server.to_owned()));
            }
            None => {
                tracing::warn!(
                    chain = endpoint.label,
                    provider = endpoint.provider,
                    error = %value.get("error").cloned().unwrap_or(serde_json::Value::Null),
                    "rpc_ws: a subscription was refused"
                );
                return Err(Refused);
            }
        }
        return Ok(());
    }
    if value.get("method").and_then(Value::as_str) != Some("eth_subscription") {
        return Ok(());
    }
    let params = value.get("params");
    let Some(server) = params
        .and_then(|params| params.get("subscription"))
        .and_then(Value::as_str)
    else {
        return Ok(());
    };
    let Some(local) = sent.live.get(server).copied() else {
        return Ok(());
    };
    let notification = Notification {
        received: Instant::now(),
        result: params
            .and_then(|params| params.get("result"))
            .cloned()
            .unwrap_or(Value::Null),
    };
    let wanted = inner.wanted();
    if let Some(wanted) = wanted.get(&local)
        && let Err(error) = wanted.sender.try_send(notification)
    {
        let kind = wanted
            .params
            .get(0)
            .cloned()
            .unwrap_or(serde_json::Value::Null);
        tracing::warn!(chain = endpoint.label, provider = endpoint.provider, subscription = %kind, %error, "rpc_ws: a notification was dropped");
    }
    Ok(())
}

#[cfg(test)]
#[path = "ws_tests.rs"]
mod tests;
