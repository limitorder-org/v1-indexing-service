//! A provider that records its `eth_getLogs` by block number (the range and the addresses of each) and can fail one
//! chosen request with a fatal JSON-RPC error (−32602, SYNC.md 2.5: the provider's answer fails at once) or leave
//! chosen requests unanswered, for the tests of ranges read ahead (SYNC.md 2.1) and of the shutdown (7.6).

use alloy_primitives::Address;
use olobook_indexer::rpc::{HttpTransport, RpcTransport, TransportError};
use serde_json::{Value, json};
use std::sync::Mutex;

use super::anvil::quantity;

/// One recorded `eth_getLogs` by number.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LogsRequest {
    pub(crate) from: u64,
    pub(crate) to: u64,
    pub(crate) addresses: Vec<Address>,
}

type Predicate = Box<dyn Fn(&LogsRequest) -> bool + Send + Sync>;

/// The recording provider.
pub(crate) struct Recording {
    inner: HttpTransport,
    pub(crate) requests: Mutex<Vec<LogsRequest>>,
    fail: Mutex<Option<Predicate>>,
    stall: Mutex<Option<Predicate>>,
}

impl Recording {
    pub(crate) fn new(inner: HttpTransport) -> Self {
        Recording {
            inner,
            requests: Mutex::new(Vec::new()),
            fail: Mutex::new(None),
            stall: Mutex::new(None),
        }
    }

    /// Every request `when` matches is never answered (a provider that hangs).
    pub(crate) fn stall(&self, when: impl Fn(&LogsRequest) -> bool + Send + Sync + 'static) {
        *self.stall.lock().unwrap() = Some(Box::new(when));
    }

    /// The first request `when` matches fails; the others are answered.
    pub(crate) fn fail_once(&self, when: impl Fn(&LogsRequest) -> bool + Send + Sync + 'static) {
        *self.fail.lock().unwrap() = Some(Box::new(when));
    }

    pub(crate) fn recorded(&self) -> Vec<LogsRequest> {
        self.requests.lock().unwrap().clone()
    }
}

fn logs_request(request: &Value) -> Option<LogsRequest> {
    if request["method"] != "eth_getLogs" {
        return None;
    }
    let filter = &request["params"][0];
    let (from, to) = (filter.get("fromBlock")?, filter.get("toBlock")?);
    let addresses = match &filter["address"] {
        Value::Array(list) => list
            .iter()
            .map(|a| a.as_str().unwrap().parse().unwrap())
            .collect(),
        Value::String(one) => vec![one.parse().unwrap()],
        _ => Vec::new(),
    };
    Some(LogsRequest {
        from: quantity(from.as_str().unwrap()),
        to: quantity(to.as_str().unwrap()),
        addresses,
    })
}

impl RpcTransport for Recording {
    async fn post(&self, body: Vec<u8>) -> Result<Vec<u8>, TransportError> {
        let request: Value = serde_json::from_slice(&body).unwrap();
        if let Some(logs) = logs_request(&request) {
            self.requests.lock().unwrap().push(logs.clone());
            let stalled = self
                .stall
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|when| when(&logs));
            if stalled {
                std::future::pending::<()>().await;
            }
            let mut fail = self.fail.lock().unwrap();
            if fail.as_ref().is_some_and(|when| when(&logs)) {
                *fail = None;
                let error = json!({ "jsonrpc": "2.0", "id": request["id"],
                    "error": { "code": -32_602, "message": "invalid params" } });
                return Ok(serde_json::to_vec(&error).unwrap());
            }
        }
        self.inner.post(body).await
    }
}

/// A recording provider the test keeps a handle on while the pool owns this one.
#[derive(Clone)]
pub(crate) struct Shared(pub(crate) std::sync::Arc<Recording>);

impl Shared {
    pub(crate) fn new(inner: HttpTransport) -> Self {
        Shared(std::sync::Arc::new(Recording::new(inner)))
    }
}

impl RpcTransport for Shared {
    async fn post(&self, body: Vec<u8>) -> Result<Vec<u8>, TransportError> {
        self.0.post(body).await
    }
}
