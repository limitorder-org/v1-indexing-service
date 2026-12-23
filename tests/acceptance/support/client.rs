//! A thick client (ACCEPTANCE.md 5, `K`; API.md 4.1): it loads a process's snapshot, follows its stream from the
//! snapshot's block and applies every message with olobook-core as a follower does (`Served::apply`, which checks the
//! message's book and full hash against its own), reloading the snapshot when the stream closes. It records what it
//! saw, for the scenarios to compare. A moving client (scenario H, ACCEPTANCE.md 7) resumes instead after a close with
//! 1012 or a dropped connection, from its last applied block, at a second process: as a load balancer that took the
//! first out of rotation would send it.

use alloy_primitives::B256;
use futures_util::StreamExt;
use olobook_core::state::{DeploymentConfig, DeploymentState};
use olobook_indexer::view::served::Served;
use olobook_indexer::view::wire::{self, Incoming};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;

/// What the client saw, in order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Seen {
    /// A snapshot loaded at its block, its book hash.
    Loaded { block: u64, book: B256 },
    /// A block applied, its hashes the message's.
    Block { number: u64, book: B256, full: B256 },
    /// A `rollback` applied.
    Rollback { to: u64 },
    /// A block whose hashes were not the client's own: the client reloads.
    Mismatch { number: u64 },
    /// The stream closed with this code (0: dropped without a close frame).
    Closed(u16),
}

/// The client, stopped on `Drop`.
pub(crate) struct Client {
    seen: Arc<Mutex<Vec<Seen>>>,
    task: JoinHandle<()>,
}

impl Client {
    /// Starts following the process at `base`.
    pub(crate) fn start(base: &str, config: DeploymentConfig) -> Client {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let task = tokio::spawn(follow(base.to_owned(), config, Arc::clone(&seen)));
        Client { seen, task }
    }

    /// Starts following the process at `base`; after a close with 1012 or a dropped connection it resumes at `then`
    /// from its last applied block, with no reload; after any other close it reloads the snapshot there.
    pub(crate) fn moving(base: &str, then: &str, config: DeploymentConfig) -> Client {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let task = tokio::spawn(follow_moving(
            (base.to_owned(), then.to_owned()),
            config,
            Arc::clone(&seen),
        ));
        Client { seen, task }
    }

    /// Everything seen so far.
    pub(crate) fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }

    /// Waits until `done` holds for what it saw.
    pub(crate) async fn until(&self, what: &str, done: impl Fn(&[Seen]) -> bool) {
        for _ in 0..1_200 {
            if done(&self.seen()) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("the client never saw {what}: {:?}", self.seen());
    }

    /// Waits until its last applied block or snapshot is `block`.
    pub(crate) async fn until_at(&self, block: u64) {
        self.until(&format!("block {block}"), |seen| {
            seen.iter().rev().find_map(|s| match s {
                Seen::Loaded { block, .. } | Seen::Block { number: block, .. } => Some(*block),
                Seen::Rollback { to } => Some(*to),
                Seen::Mismatch { .. } | Seen::Closed(_) => None,
            }) == Some(block)
        })
        .await;
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn record(seen: &Mutex<Vec<Seen>>, event: Seen) {
    seen.lock().unwrap().push(event);
}

/// The snapshot at `base`: the served state, and the block, hash and generation to resume from.
pub(crate) async fn snapshot(
    base: &str,
    config: DeploymentConfig,
) -> Option<(Served, u64, B256, i64)> {
    let response = reqwest::get(format!("{base}/v1/31337/snapshot"))
        .await
        .ok()?;
    if response.status().as_u16() != 200 {
        return None;
    }
    let header = |name: &str| response.headers()[name].to_str().unwrap().to_owned();
    let (block, hash, generation) = (
        header("x-olobook-block").parse().unwrap(),
        header("x-olobook-block-hash").parse().unwrap(),
        header("x-olobook-generation").parse().unwrap(),
    );
    let raw = zstd::stream::decode_all(&response.bytes().await.ok()?[..]).unwrap();
    let (state, _) = DeploymentState::import_snapshot(config, &raw).unwrap();
    Some((Served::new(state), block, hash, generation))
}

async fn follow(base: String, config: DeploymentConfig, seen: Arc<Mutex<Vec<Seen>>>) {
    loop {
        let Some((mut served, block, hash, generation)) = snapshot(&base, config).await else {
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        };
        let book = B256::from(served.state().hashes().book.to_be_bytes::<32>());
        record(&seen, Seen::Loaded { block, book });
        let url = format!(
            "{}/v1/31337/stream?after={block}&hash={hash:#x}&generation={generation}",
            base.replacen("http", "ws", 1)
        );
        let Ok((mut socket, _)) = tokio_tungstenite::connect_async(url).await else {
            record(&seen, Seen::Closed(0));
            continue;
        };
        loop {
            let text = match socket.next().await {
                Some(Ok(Message::Text(text))) => text,
                Some(Ok(Message::Close(close))) => {
                    record(&seen, Seen::Closed(close.map_or(0, |c| u16::from(c.code))));
                    break;
                }
                Some(Ok(_)) => continue,
                Some(Err(_)) | None => {
                    record(&seen, Seen::Closed(0));
                    break;
                }
            };
            if !apply(&mut served, &text, &seen) {
                break;
            }
        }
    }
}

/// Where a client stands: its state, and the block, hash and generation to resume from.
struct Standing {
    served: Served,
    block: u64,
    hash: B256,
    generation: i64,
}

/// How a moving client's stream ended.
enum Ended {
    /// Resume from where it stands, at the second process.
    Resume(Box<Standing>),
    /// Load a snapshot again.
    Reload,
}

/// A moving client's stream from `standing` at `base`.
async fn stream_from(base: &str, mut standing: Standing, seen: &Mutex<Vec<Seen>>) -> Ended {
    let url = format!(
        "{}/v1/31337/stream?after={}&hash={:#x}&generation={}",
        base.replacen("http", "ws", 1),
        standing.block,
        standing.hash,
        standing.generation
    );
    let Ok((mut socket, _)) = tokio_tungstenite::connect_async(url).await else {
        record(seen, Seen::Closed(0));
        tokio::time::sleep(Duration::from_millis(100)).await;
        return Ended::Resume(Box::new(standing));
    };
    loop {
        let text = match socket.next().await {
            Some(Ok(Message::Text(text))) => text,
            Some(Ok(Message::Close(close))) => {
                let code = close.map_or(0, |c| u16::from(c.code));
                record(seen, Seen::Closed(code));
                return if code == 1012 || code == 0 {
                    Ended::Resume(Box::new(standing))
                } else {
                    Ended::Reload
                };
            }
            Some(Ok(_)) => continue,
            Some(Err(_)) | None => {
                record(seen, Seen::Closed(0));
                return Ended::Resume(Box::new(standing));
            }
        };
        match wire::parse(&text).unwrap() {
            Some(Incoming::Block(block)) => {
                (standing.block, standing.hash) = (block.number, block.hash)
            }
            Some(Incoming::Rollback { to_block, to_hash }) => {
                (standing.block, standing.hash) = (to_block, to_hash)
            }
            Some(
                Incoming::Finalized { .. } | Incoming::Heartbeat { .. } | Incoming::Hello { .. },
            )
            | None => {}
        }
        if !apply(&mut standing.served, &text, seen) {
            return Ended::Reload;
        }
    }
}

/// A moving client: from `first`'s snapshot, then at `then` after its first close with 1012 or a dropped connection.
async fn follow_moving(
    (first, then): (String, String),
    config: DeploymentConfig,
    seen: Arc<Mutex<Vec<Seen>>>,
) {
    let mut base = first;
    let mut standing = None;
    loop {
        let current = match standing.take() {
            Some(current) => current,
            None => {
                let Some((served, block, hash, generation)) = snapshot(&base, config).await else {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                };
                let book = B256::from(served.state().hashes().book.to_be_bytes::<32>());
                record(&seen, Seen::Loaded { block, book });
                Standing {
                    served,
                    block,
                    hash,
                    generation,
                }
            }
        };
        match stream_from(&base, current, &seen).await {
            Ended::Resume(current) => {
                base.clone_from(&then);
                standing = Some(*current);
            }
            Ended::Reload => {}
        }
    }
}

/// Applies one message; false when the client must reload.
fn apply(served: &mut Served, text: &str, seen: &Mutex<Vec<Seen>>) -> bool {
    match wire::parse(text).unwrap() {
        Some(Incoming::Block(block)) => match served.apply(&block) {
            Ok(()) => {
                record(
                    seen,
                    Seen::Block {
                        number: block.number,
                        book: block.book_hash,
                        full: block.full_hash,
                    },
                );
                true
            }
            Err(_) => {
                record(
                    seen,
                    Seen::Mismatch {
                        number: block.number,
                    },
                );
                false
            }
        },
        Some(Incoming::Rollback { to_block, .. }) => {
            served.rollback(to_block).unwrap();
            record(seen, Seen::Rollback { to: to_block });
            true
        }
        Some(Incoming::Finalized { block, hash }) => {
            served.finalize(block, hash).unwrap();
            true
        }
        Some(Incoming::Heartbeat { .. } | Incoming::Hello { .. }) | None => true,
    }
}
