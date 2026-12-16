//! A subscriber of a process's stream that keeps what it is told (API.md 4.1 to 4.3), for the live tests to compare
//! (VERIFICATION.md 8; ACCEPTANCE.md 6): every block message as sent, every `rollback` and `finalized`, every close,
//! and every snapshot it loads. It starts from the process's snapshot and loads it again whenever the stream closes
//! (a writer's stop, 1012; a reload, 4410).

use alloy_primitives::B256;
use futures_util::StreamExt;
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;

/// What the stream told it, in order.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Heard {
    /// A snapshot loaded: its block, full hash and generation.
    Loaded {
        block: u64,
        full: B256,
        generation: i64,
    },
    /// A block message, whole.
    Block { number: u64, message: Value },
    /// A `rollback` to this block.
    Rollback { to: u64 },
    /// A `finalized` at this block.
    Finalized { block: u64 },
    /// The stream closed with this code (0: dropped without a close frame).
    Closed(u16),
}

/// The subscriber, stopped on `Drop`.
pub(crate) struct Recorder {
    heard: Arc<Mutex<Vec<Heard>>>,
    task: JoinHandle<()>,
}

impl Recorder {
    /// Starts following the process at `base`, its chain at `/v1/{chain}`.
    pub(crate) fn start(base: &str, chain: u64) -> Recorder {
        let heard = Arc::new(Mutex::new(Vec::new()));
        let task = tokio::spawn(follow(format!("{base}/v1/{chain}"), Arc::clone(&heard)));
        Recorder { heard, task }
    }

    /// Everything heard so far.
    pub(crate) fn heard(&self) -> Vec<Heard> {
        self.heard.lock().unwrap().clone()
    }

    /// Waits until it has loaded a snapshot.
    pub(crate) async fn loaded(&self) {
        for _ in 0..1_200 {
            if self
                .heard()
                .iter()
                .any(|h| matches!(h, Heard::Loaded { .. }))
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("no snapshot loaded: {:?}", self.heard());
    }

    /// The block messages that stand: each block's last message, less those a rollback undid and those a reload
    /// voided (every block above the last `finalized` before it: the snapshot loaded again holds them).
    pub(crate) fn standing(&self) -> BTreeMap<u64, Value> {
        standing(&self.heard())
    }
}

impl Drop for Recorder {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub(crate) fn standing(heard: &[Heard]) -> BTreeMap<u64, Value> {
    let mut blocks = BTreeMap::new();
    let mut finalized = 0;
    let mut loaded = false;
    for event in heard {
        match event {
            Heard::Block { number, message } => {
                blocks.insert(*number, message.clone());
            }
            Heard::Rollback { to } => blocks.retain(|number, _| number <= to),
            Heard::Finalized { block } => finalized = *block,
            Heard::Loaded { .. } => {
                if loaded {
                    blocks.retain(|number, _| *number <= finalized);
                }
                loaded = true;
            }
            Heard::Closed(_) => {}
        }
    }
    blocks
}

fn record(heard: &Mutex<Vec<Heard>>, event: Heard) {
    heard.lock().unwrap().push(event);
}

/// The chain's snapshot: its block, hash, full hash and generation (API.md 4.1's headers).
async fn snapshot(chain: &str) -> Option<(u64, String, B256, i64)> {
    let response = reqwest::get(format!("{chain}/snapshot")).await.ok()?;
    if response.status().as_u16() != 200 {
        return None;
    }
    let header = |name: &str| response.headers()[name].to_str().unwrap().to_owned();
    Some((
        header("x-olobook-block").parse().unwrap(),
        header("x-olobook-block-hash"),
        header("x-olobook-full-hash").parse().unwrap(),
        header("x-olobook-generation").parse().unwrap(),
    ))
}

async fn follow(chain: String, heard: Arc<Mutex<Vec<Heard>>>) {
    loop {
        let Some((block, hash, full, generation)) = snapshot(&chain).await else {
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        };
        record(
            &heard,
            Heard::Loaded {
                block,
                full,
                generation,
            },
        );
        let url = format!(
            "{}/stream?after={block}&hash={hash}&generation={generation}",
            chain.replacen("http", "ws", 1)
        );
        let Ok((mut socket, _)) = tokio_tungstenite::connect_async(url).await else {
            record(&heard, Heard::Closed(0));
            continue;
        };
        loop {
            let text = match socket.next().await {
                Some(Ok(Message::Text(text))) => text,
                Some(Ok(Message::Close(close))) => {
                    record(
                        &heard,
                        Heard::Closed(close.map_or(0, |c| u16::from(c.code))),
                    );
                    break;
                }
                Some(Ok(_)) => continue,
                Some(Err(_)) | None => {
                    record(&heard, Heard::Closed(0));
                    break;
                }
            };
            let message: Value = serde_json::from_str(text.as_str()).unwrap();
            let event = match message["type"].as_str() {
                Some("block") => Heard::Block {
                    number: message["number"].as_u64().unwrap(),
                    message,
                },
                Some("rollback") => Heard::Rollback {
                    to: message["toBlock"].as_u64().unwrap(),
                },
                Some("finalized") => Heard::Finalized {
                    block: message["block"].as_u64().unwrap(),
                },
                Some(_) | None => continue,
            };
            record(&heard, event);
        }
    }
}
