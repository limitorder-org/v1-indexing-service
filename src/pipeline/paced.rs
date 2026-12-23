//! A provider of tokens for the tests of `metadata.rs` and `pending.rs` (SYNC.md 5.3): token `n`, at the address of `n`
//! in every byte, has the symbol `Sn`, the name `Nn` and `n` decimals, answered as the test says, at once, late, never
//! or with an error. It keeps when each call came, by tokio's clock, and the block it was pinned by.

use alloy_primitives::{Address, B256, Bytes};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

use crate::config::Finality;
use crate::rpc::agree::{Pool, Settings};
use crate::rpc::{Provider, RpcTransport, TransportError};
use crate::test_support::ManualClock;

/// How a call is answered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Says {
    /// With the token's value, after this long.
    After(Duration),
    /// Never.
    Never,
    /// At once, with an error that is no failure in execution.
    Fails,
}

/// At once.
pub(super) const NOW: Says = Says::After(Duration::ZERO);

/// How token `n`'s call of a field is answered.
type Answers = Box<dyn Fn(u8, &'static str) -> Says + Send>;

/// One call taken.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Asked {
    /// Milliseconds since the provider was made.
    pub(super) at: u128,
    /// The token.
    pub(super) token: u8,
    /// `symbol`, `name` or `decimals`.
    pub(super) field: &'static str,
    /// The hash of the block it reads at.
    pub(super) block: B256,
}

struct Inner {
    answers: Mutex<Answers>,
    headers: Mutex<bool>,
    asked: Mutex<Vec<Asked>>,
    start: Instant,
}

/// The provider: its clones are one.
#[derive(Clone)]
pub(super) struct Paced(Arc<Inner>);

/// Token `n`'s address.
pub(super) const fn token(n: u8) -> Address {
    Address::repeat_byte(n)
}

/// Block `number`'s hash, for a number below 256.
pub(super) fn hash(number: u64) -> B256 {
    B256::repeat_byte(u8::try_from(number).unwrap())
}

impl Paced {
    /// A provider that answers as `answers` says.
    pub(super) fn new(answers: impl Fn(u8, &'static str) -> Says + Send + 'static) -> Paced {
        Paced(Arc::new(Inner {
            answers: Mutex::new(Box::new(answers)),
            headers: Mutex::new(true),
            asked: Mutex::new(Vec::new()),
            start: Instant::now(),
        }))
    }

    /// Answers as `answers` says from now on.
    pub(super) fn answer(&self, answers: impl Fn(u8, &'static str) -> Says + Send + 'static) {
        *self.0.answers.lock().unwrap() = Box::new(answers);
    }

    /// Reads of a header are answered from now on, or fail.
    pub(super) fn serve_headers(&self, serve: bool) {
        *self.0.headers.lock().unwrap() = serve;
    }

    /// Every call taken so far.
    pub(super) fn asked(&self) -> Vec<Asked> {
        self.0.asked.lock().unwrap().clone()
    }

    /// When token `n`'s decimals were asked.
    pub(super) fn tries(&self, n: u8) -> Vec<u128> {
        (self.asked().iter())
            .filter(|asked| asked.token == n && asked.field == "decimals")
            .map(|asked| asked.at)
            .collect()
    }
}

/// `nodes` as a deployment's providers, `threshold` of whom agree.
pub(super) fn pool(nodes: &[Paced], threshold: usize) -> (Arc<Pool<Paced>>, Arc<ManualClock>) {
    let clock = Arc::new(ManualClock::new_for_test(1_000));
    let settings = Settings {
        threshold,
        quarantine: Duration::from_secs(60),
        max_head_age: u64::MAX,
        max_head_lag: u64::MAX,
        finality: Finality::Depth(64),
    };
    let providers = (nodes.iter().enumerate())
        .map(|(index, node)| Provider::new(index, node.clone()))
        .collect();
    let pool = Pool::new(
        providers,
        settings,
        Arc::clone(&clock) as Arc<dyn crate::clock::Clock>,
    );
    (Arc::new(pool), clock)
}

/// The three calls' selectors.
const FIELDS: [([u8; 4], &str); 3] = [
    ([0x95, 0xd8, 0x9b, 0x41], "symbol"),
    ([0x06, 0xfd, 0xde, 0x03], "name"),
    ([0x31, 0x3c, 0xe5, 0x67], "decimals"),
];

/// Token `n`'s `field`, ABI-encoded: a text as a bytes32.
fn value(n: u8, field: &str) -> Bytes {
    let mut word = [0_u8; 32];
    match field {
        "decimals" => word[31] = n,
        text => {
            let text = format!("{}{n}", text[..1].to_uppercase());
            word[..text.len()].copy_from_slice(text.as_bytes());
        }
    }
    Bytes::from(word.to_vec())
}

impl RpcTransport for Paced {
    async fn post(&self, body: Vec<u8>) -> Result<Vec<u8>, TransportError> {
        let request: Value = serde_json::from_slice(&body).unwrap();
        let (id, params) = (&request["id"], &request["params"]);
        let failure = json!({ "jsonrpc": "2.0", "id": id,
                              "error": { "code": -32_000, "message": "header not found" } });
        let answer = if request["method"] == "eth_getBlockByNumber" {
            if *self.0.headers.lock().unwrap() {
                let number = params[0].as_str().unwrap().trim_start_matches("0x");
                let number = u64::from_str_radix(number, 16).unwrap();
                json!({ "jsonrpc": "2.0", "id": id, "result": {
                    "number": format!("{number:#x}"), "hash": hash(number),
                    "parentHash": hash(number - 1), "timestamp": "0x1" } })
            } else {
                failure
            }
        } else {
            let to: Address = serde_json::from_value(params[0]["to"].clone()).unwrap();
            let data: Bytes = serde_json::from_value(params[0]["data"].clone()).unwrap();
            let (token, field) = (
                to[0],
                FIELDS
                    .iter()
                    .find(|(selector, _)| data.as_ref() == selector)
                    .unwrap()
                    .1,
            );
            self.0.asked.lock().unwrap().push(Asked {
                at: self.0.start.elapsed().as_millis(),
                token,
                field,
                block: serde_json::from_value(params[1]["blockHash"].clone()).unwrap(),
            });
            let says = self.0.answers.lock().unwrap()(token, field);
            match says {
                Says::After(delay) => {
                    tokio::time::sleep(delay).await;
                    json!({ "jsonrpc": "2.0", "id": id, "result": value(token, field) })
                }
                Says::Never => std::future::pending().await,
                Says::Fails => failure,
            }
        };
        Ok(serde_json::to_vec(&answer).unwrap())
    }
}
