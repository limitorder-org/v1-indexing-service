//! A WebSocket fault proxy (ACCEPTANCE.md 1, "Providers"; 6, L9): one per provider, in front of the anvil node's
//! WebSocket endpoint, on a loopback port. It passes every message both ways: the client's requests and the node's
//! answers and `eth_subscription` notifications. On the script's order, and for its own clients alone, it drops every
//! header of a named block, so that the provider never names that block (SYNC.md 10.3). An order names a block, never a
//! time, so a script replays the same fault.

use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpStream;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;

/// The upstream's handshake must come within this.
const CONNECT: Duration = Duration::from_secs(10);

struct Shared {
    upstream: String,
    /// The block numbers whose headers are dropped.
    dropped: Mutex<BTreeSet<u64>>,
}

/// The proxy; it stops, closing its connections, when dropped.
pub(crate) struct WsProxy {
    /// Its URL (`ws://127.0.0.1:<port>`).
    pub(crate) url: String,
    shared: Arc<Shared>,
    stop: CancellationToken,
}

/// The WebSocket endpoint of a node whose JSON-RPC is `http`: anvil serves both on one port.
pub(crate) fn ws_of(http: &str) -> String {
    http.replacen("http", "ws", 1)
}

impl WsProxy {
    /// A proxy of the WebSocket endpoint `upstream`.
    pub(crate) async fn start(upstream: &str) -> WsProxy {
        let stop = CancellationToken::new();
        let shared = Arc::new(Shared {
            upstream: upstream.to_owned(),
            dropped: Mutex::new(BTreeSet::new()),
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let accepting = Arc::clone(&shared);
        let stopped = stop.clone();
        tokio::spawn(async move {
            loop {
                let (stream, _) = tokio::select! {
                    () = stopped.cancelled() => return,
                    accepted = listener.accept() => accepted.unwrap(),
                };
                tokio::spawn(serve(Arc::clone(&accepting), stream, stopped.clone()));
            }
        });
        WsProxy { url, shared, stop }
    }

    /// From now on, every header of block `number` is dropped.
    pub(crate) fn drop_header(&self, number: u64) {
        self.shared.dropped.lock().unwrap().insert(number);
    }
}

impl Drop for WsProxy {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

/// Serves one accepted connection, linked to an upstream connection of its own, until either side goes or the proxy
/// stops.
async fn serve(shared: Arc<Shared>, stream: TcpStream, stop: CancellationToken) {
    let Ok(mut client) = tokio_tungstenite::accept_async(stream).await else {
        return;
    };
    let connected =
        tokio::time::timeout(CONNECT, tokio_tungstenite::connect_async(&shared.upstream)).await;
    let Ok(Ok((mut upstream, _))) = connected else {
        return;
    };
    loop {
        let go_on = tokio::select! {
            () = stop.cancelled() => false,
            message = client.next() => forward(message, &mut upstream).await,
            message = upstream.next() => match message {
                Some(Ok(message)) if dropped(&shared, &message) => true,
                message => forward(message, &mut client).await,
            },
        };
        if !go_on {
            break;
        }
    }
}

/// Passes `message` on to `to`; false once its side is gone or closing.
async fn forward(
    message: Option<Result<Message, tokio_tungstenite::tungstenite::Error>>,
    to: &mut WebSocketStream<impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>,
) -> bool {
    let Some(Ok(message)) = message else {
        return false;
    };
    if let Message::Close(_) = message {
        return false;
    }
    to.send(message).await.is_ok()
}

/// Whether `message` is a header the script ordered dropped: a notification whose result has a `parentHash`.
fn dropped(shared: &Shared, message: &Message) -> bool {
    let Some(parsed) =
        (message.to_text().ok()).and_then(|text| serde_json::from_str::<Value>(text).ok())
    else {
        return false;
    };
    let Some(result) = parsed
        .pointer("/params/result")
        .filter(|r| r.get("parentHash").is_some())
    else {
        return false;
    };
    let number = (result["number"].as_str())
        .and_then(|n| u64::from_str_radix(n.trim_start_matches("0x"), 16).ok());
    number.is_some_and(|number| shared.dropped.lock().unwrap().contains(&number))
}
