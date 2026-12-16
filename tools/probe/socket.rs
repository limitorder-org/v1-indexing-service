//! A provider's WebSocket, probed (VERIFICATION.md 7): its chain id (SYNC.md 3.2, "Two sides"); heads.rs watches the
//! heads it sends. Unlike the service's connection (src/rpc/ws.rs), which reconnects and keeps no refusal's words, this
//! one asks once and keeps every answer, so that a refusal's code and message are the evidence. It sends only
//! `eth_chainId`, `web3_clientVersion` and `eth_subscribe`.

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::time::Duration;
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::Message;

use super::report::{Finding, Verdict};

/// The handshake and each answer must come within this (CONTRIBUTING.md R24; SYNC.md 2.5's 30 s).
const ANSWER: Duration = Duration::from_secs(30);
/// At most this many notifications wait to be read; more are counted and dropped.
const KEPT: usize = 100_000;

/// A JSON-RPC answer: its result, or its error's code and message (and data, when it has one).
pub(crate) type Answer = Result<Value, String>;

/// One notification: its subscription's id, its result, and when it came.
pub(crate) struct Notified {
    pub(crate) subscription: String,
    pub(crate) result: Value,
    pub(crate) at: Instant,
}

type Stream =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// One connection to a provider's WebSocket.
pub(crate) struct Socket {
    stream: Stream,
    next: u64,
    notified: VecDeque<Notified>,
    dropped: u64,
}

impl Socket {
    /// Connects to `url`, a secret: an error names no part of it.
    pub(crate) async fn open(url: &str) -> Result<Socket, String> {
        match tokio::time::timeout(ANSWER, tokio_tungstenite::connect_async(url)).await {
            Ok(Ok((stream, _))) => Ok(Socket {
                stream,
                next: 1,
                notified: VecDeque::new(),
                dropped: 0,
            }),
            Ok(Err(error)) => Err(format!("connect: {error}")),
            Err(_) => Err("connect: no handshake within 30 s".to_owned()),
        }
    }

    /// Sends `method(params)` and waits for its answer, keeping the notifications that come meanwhile.
    pub(crate) async fn ask(&mut self, method: &str, params: Value) -> Result<Answer, String> {
        let id = self.next;
        self.next = self.next.saturating_add(1); // a request count, far below u64::MAX
        let request = json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params });
        match tokio::time::timeout(ANSWER, self.stream.send(Message::text(request.to_string())))
            .await
        {
            Ok(Ok(())) => {}
            Ok(Err(error)) => return Err(format!("{method}: send: {error}")),
            Err(_) => return Err(format!("{method}: send timed out")),
        }
        let deadline = Instant::now() + ANSWER;
        loop {
            let Some(message) = self.receive(deadline).await? else {
                return Err(format!("{method}: no answer within 30 s"));
            };
            if message.get("id").and_then(Value::as_u64) == Some(id) {
                return Ok(answer(&message));
            }
        }
    }

    /// The next notification, waiting until `until` at most.
    pub(crate) async fn notification(
        &mut self,
        until: Instant,
    ) -> Result<Option<Notified>, String> {
        while self.notified.is_empty() {
            if self.receive(until).await?.is_none() {
                return Ok(None);
            }
        }
        Ok(self.notified.pop_front())
    }

    /// The notifications dropped for want of room.
    pub(crate) fn dropped(&self) -> u64 {
        self.dropped
    }

    /// Reads one message until `until`: a notification is kept and returned too; none at `until`.
    async fn receive(&mut self, until: Instant) -> Result<Option<Value>, String> {
        loop {
            let message = match tokio::time::timeout_at(until, self.stream.next()).await {
                Err(_) => return Ok(None),
                Ok(None | Some(Ok(Message::Close(_)))) => {
                    return Err("the provider closed the connection".to_owned());
                }
                Ok(Some(Err(error))) => return Err(format!("read: {error}")),
                Ok(Some(Ok(Message::Text(text)))) => text,
                Ok(Some(Ok(_))) => continue,
            };
            let Ok(value) = serde_json::from_str::<Value>(&message) else {
                continue;
            };
            if value.get("method").and_then(Value::as_str) == Some("eth_subscription") {
                let params = value.get("params");
                let subscription = params
                    .and_then(|p| p.get("subscription"))
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned();
                let result = params
                    .and_then(|p| p.get("result"))
                    .cloned()
                    .unwrap_or(Value::Null);
                if self.notified.len() < KEPT {
                    self.notified.push_back(Notified {
                        subscription,
                        result,
                        at: Instant::now(),
                    });
                } else {
                    self.dropped = self.dropped.saturating_add(1); // a count of notifications, far below u64::MAX
                }
            }
            return Ok(Some(value));
        }
    }

    /// Closes the connection; a failure to close says nothing about the provider.
    pub(crate) async fn close(mut self) {
        drop(tokio::time::timeout(ANSWER, self.stream.close(None)).await);
    }
}

/// A JSON-RPC response's result, or its error as text: `code message data`.
pub(crate) fn answer(response: &Value) -> Answer {
    match response.get("error").filter(|error| !error.is_null()) {
        Some(error) => {
            let code = error
                .get("code")
                .and_then(Value::as_i64)
                .unwrap_or_default();
            let message = error
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let data = error
                .get("data")
                .map(|data| format!(" {data}"))
                .unwrap_or_default();
            Err(format!("{code} {message}{data}"))
        }
        None => Ok(response.get("result").cloned().unwrap_or(Value::Null)),
    }
}

/// The WebSocket's `eth_chainId` and `web3_clientVersion`: the first a finding, the second a fingerprint.
pub(crate) async fn identity(
    provider: usize,
    url: &str,
    chain_id: u64,
) -> (Finding, Option<String>) {
    let check = "ws chain id";
    let mut socket = match Socket::open(url).await {
        Ok(socket) => socket,
        Err(why) => {
            return (
                Finding::new(Some(provider), check, Verdict::Fail, why),
                None,
            );
        }
    };
    let id = socket.ask("eth_chainId", json!([])).await;
    let version = match socket.ask("web3_clientVersion", json!([])).await {
        Ok(Ok(version)) => version
            .as_str()
            .map_or_else(|| version.to_string(), str::to_owned),
        Ok(Err(error)) => format!("error {error}"),
        Err(why) => why,
    };
    socket.close().await;
    let parsed = |value: &Value| {
        value
            .as_str()
            .and_then(|text| u64::from_str_radix(text.trim_start_matches("0x"), 16).ok())
    };
    let finding = match id {
        Ok(Ok(value)) if parsed(&value) == Some(chain_id) => Finding::new(
            Some(provider),
            check,
            Verdict::Pass,
            format!("eth_chainId {chain_id}"),
        ),
        Ok(Ok(value)) => Finding::new(
            Some(provider),
            check,
            Verdict::Fail,
            format!(
                "eth_chainId answered {value}, not {chain_id}: the service closes this WebSocket (SYNC.md 3.2)"
            ),
        ),
        Ok(Err(error)) => Finding::new(
            Some(provider),
            check,
            Verdict::Fail,
            format!("eth_chainId: error {error}"),
        ),
        Err(why) => Finding::new(Some(provider), check, Verdict::Fail, why),
    };
    (finding, Some(version))
}
