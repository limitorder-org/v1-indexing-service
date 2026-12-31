//! A range's agreed reads on the acceptance chain (SYNC.md 2.2, 2.3, 3.3): the final and tail parts give what the
//! SDK's `fetch-stream.mjs` fetched from the same chain (an independent implementation, its output frozen in
//! `tests/acceptance/expected/oracle/a/`); a refusal as too big is refetched in parts; a replaced cursor block is a
//! reorg; a provider whose logs differ is outvoted.

use alloy_primitives::{Address, B256};
use olobook_core::state::{DeploymentConfig, Sources};
use olobook_indexer::clock::SystemClock;
use olobook_indexer::config::{Finality, FinalityTag};
use olobook_indexer::fetch::plan::{Contracts, Created};
use olobook_indexer::fetch::sizer::RangeSizer;
use olobook_indexer::fetch::{FetchedBlock, Parent, RangeError, Reader};
use olobook_indexer::rpc::agree::{Pool, Settings};
use olobook_indexer::rpc::{HttpTransport, Provider, RpcTransport, TransportError};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use crate::support::anvil::{Anvil, Fixture, expected, quantity};

fn address(fixture: &Fixture, name: &str) -> Address {
    fixture.deployment[name].as_str().unwrap().parse().unwrap()
}

/// The acceptance deployment's chain and book.
pub(crate) fn config(fixture: &Fixture) -> DeploymentConfig {
    DeploymentConfig {
        chain_id: fixture.deployment["chainId"].as_u64().unwrap(),
        book: address(fixture, "book"),
    }
}

/// Its router and factories.
pub(crate) fn sources(fixture: &Fixture) -> Sources {
    crate::support::contracts::sources(&fixture.deployment)
}

fn contracts(fixture: &Fixture) -> Contracts {
    Contracts {
        book: config(fixture).book,
        sources: sources(fixture),
    }
}

fn settings(threshold: usize) -> Settings {
    Settings {
        threshold,
        quarantine: Duration::from_secs(60),
        max_head_age: u64::MAX,
        max_head_lag: u64::MAX,
        finality: Finality::Tag(FinalityTag::Finalized),
    }
}

pub(crate) fn http(url: &str) -> HttpTransport {
    HttpTransport::new(reqwest::Client::new(), url.parse().unwrap())
}

pub(crate) fn pool<T: RpcTransport>(transports: Vec<T>, threshold: usize) -> Pool<T> {
    let providers = transports
        .into_iter()
        .enumerate()
        .map(|(i, t)| Provider::new(i, t))
        .collect();
    Pool::new(providers, settings(threshold), Arc::new(SystemClock))
}

/// The oracle stream's blocks: number -> (time, logs as (address, topics, data, logIndex, txHash), senders).
type Logs = Vec<(String, Vec<String>, String, u64, String)>;

fn oracle() -> BTreeMap<u64, (u64, Logs, BTreeMap<String, String>)> {
    std::fs::read_to_string(expected().join("oracle/a/blocks.jsonl"))
        .unwrap()
        .lines()
        .map(|line| {
            let block: Value = serde_json::from_str(line).unwrap();
            let logs = block["logs"]
                .as_array()
                .unwrap()
                .iter()
                .map(|log| {
                    (
                        log["address"].as_str().unwrap().to_lowercase(),
                        log["topics"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .map(|t| t.as_str().unwrap().to_owned())
                            .collect(),
                        log["data"].as_str().unwrap().to_owned(),
                        log["logIndex"].as_u64().unwrap(),
                        log["txHash"].as_str().unwrap().to_owned(),
                    )
                })
                .collect();
            let senders = block["senders"]
                .as_object()
                .unwrap()
                .iter()
                .map(|(hash, from)| (hash.clone(), from.as_str().unwrap().to_lowercase()))
                .collect();
            (
                block["number"].as_u64().unwrap(),
                (block["time"].as_u64().unwrap(), logs, senders),
            )
        })
        .collect()
}

fn ours(block: &FetchedBlock) -> (u64, Logs, BTreeMap<String, String>) {
    let logs = block
        .logs
        .iter()
        .map(|log| {
            (
                format!("{:#x}", log.address),
                log.topics.iter().map(|t| format!("{t:#x}")).collect(),
                format!(
                    "0x{}",
                    log.data
                        .iter()
                        .map(|b| format!("{b:02x}"))
                        .collect::<String>()
                ),
                u64::from(log.log_index),
                format!("{:#x}", log.tx_hash),
            )
        })
        .collect();
    let senders = block
        .senders
        .iter()
        .map(|(h, f)| (format!("{h:#x}"), format!("{f:#x}")))
        .collect();
    (block.time, logs, senders)
}

async fn replay_a(anvil: &Anvil, fixture: &Fixture) {
    for label in fixture.params["scenarioA"]
        .as_array()
        .unwrap()
        .iter()
        .chain([&json!("D1")])
    {
        anvil.send(fixture.step(label.as_str().unwrap())).await;
    }
}

/// Spec: SYNC 2.3 (a final part read by number and a tail part by hash, Q1 first, its creations watched by Q2;
/// headers for undated blocks and the last; senders of router takes and of the book's first log), EVENTS 2
#[tokio::test]
async fn final_and_tail_parts_give_the_oracle_stream() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    replay_a(&anvil, &fixture).await;
    let head = anvil.head().await;
    let rpc = pool(vec![http(&anvil.url)], 1);
    let contracts = contracts(&fixture);
    let book_start = fixture.deployment["startBlocks"]["book"].as_u64().unwrap();
    let reader = Reader {
        pool: &rpc,
        contracts: &contracts,
        book_start,
    };
    let lag = fixture.params["anvil"]["finalLag"].as_u64().unwrap();
    let split = head - lag;
    let mut sizer = RangeSizer::new(5_000, 100_000);
    let final_part = reader
        .final_part(&mut sizer, &Created::default(), book_start, split)
        .await
        .unwrap();
    let parent = final_part.blocks.last().unwrap();
    assert_eq!(parent.number, split);
    let parent = Parent {
        number: parent.number,
        hash: parent.hash,
        is_cursor: false,
    };
    let tail = reader
        .tail_part(&final_part.creations, parent, head)
        .await
        .unwrap();
    assert_eq!(
        tail.blocks.len(),
        usize::try_from(lag).unwrap(),
        "every tail block is applied"
    );
    let oracle = oracle();
    let read: BTreeMap<u64, _> = final_part
        .blocks
        .iter()
        .chain(&tail.blocks)
        .filter(|block| !block.logs.is_empty())
        .map(|block| (block.number, ours(block)))
        .collect();
    let frozen: BTreeMap<u64, _> = oracle
        .into_iter()
        .filter(|(_, (_, logs, _))| !logs.is_empty())
        .collect();
    assert_eq!(read, frozen);
    let strategy: Address = fixture.deployment["strategy"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let clone: Address = fixture.deployment["clone"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let created = Created {
        clones: [clone].into(),
        strategies: [strategy].into(),
    };
    assert_eq!(final_part.creations, created, "Q1's (EVENTS 2.1)");
}

/// A provider that refuses log ranges wider than `max` blocks, as a node refuses a range too big (SYNC.md 2.5), and
/// keeps the smallest span it refused.
struct Refusing {
    inner: HttpTransport,
    max: u64,
    smallest: Arc<AtomicU64>,
}

impl RpcTransport for Refusing {
    async fn post(&self, body: Vec<u8>) -> Result<Vec<u8>, TransportError> {
        let request: Value = serde_json::from_slice(&body).unwrap();
        if request["method"] == "eth_getLogs" && request["params"][0].get("fromBlock").is_some() {
            let number = |v: &Value| quantity(v.as_str().unwrap());
            let filter = &request["params"][0];
            let span = number(&filter["toBlock"]) - number(&filter["fromBlock"]) + 1;
            if span > self.max {
                self.smallest.fetch_min(span, Ordering::Relaxed);
                let error = json!({ "jsonrpc": "2.0", "id": request["id"],
                    "error": { "code": -32_005, "message": "query returned more than 10000 results" } });
                return Ok(serde_json::to_vec(&error).unwrap());
            }
        }
        self.inner.post(body).await
    }
}

/// Spec: SYNC 2.2 (a refusal without a hint halves the range and refetches its halves; the ceiling is the smallest span
/// refused, and the size is kept below it), 2.5 (a too-big text is a split)
#[tokio::test]
async fn a_refused_range_is_read_in_parts() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    replay_a(&anvil, &fixture).await;
    let head = anvil.head().await;
    let contracts = contracts(&fixture);
    let book_start = fixture.deployment["startBlocks"]["book"].as_u64().unwrap();
    let whole = pool(vec![http(&anvil.url)], 1);
    let reader = Reader {
        pool: &whole,
        contracts: &contracts,
        book_start,
    };
    let expected = reader
        .final_part(
            &mut RangeSizer::new(5_000, 100_000),
            &Created::default(),
            book_start,
            head,
        )
        .await
        .unwrap();
    let smallest = Arc::new(AtomicU64::new(u64::MAX));
    let refusing = pool(
        vec![Refusing {
            inner: http(&anvil.url),
            max: 8,
            smallest: Arc::clone(&smallest),
        }],
        1,
    );
    let reader = Reader {
        pool: &refusing,
        contracts: &contracts,
        book_start,
    };
    let mut sizer = RangeSizer::new(5_000, 100_000);
    let parts = reader
        .final_part(&mut sizer, &Created::default(), book_start, head)
        .await
        .unwrap();
    // each piece reads its own last block's header, so a few more blocks carry their parent's hash (SYNC 6.3)
    let without_parents = |mut part: olobook_indexer::fetch::Part| {
        for block in &mut part.blocks {
            block.parent_hash = None;
        }
        part
    };
    assert_eq!(without_parents(parts), without_parents(expected));
    let ceiling = smallest.load(Ordering::Relaxed);
    assert!(ceiling > 8 && ceiling < u64::MAX, "a refusal: {ceiling}");
    assert!(
        sizer.size() < ceiling,
        "the sizer stays below the smallest span refused, {ceiling}: {sizer:?}"
    );
}

/// Spec: SYNC 2.3 (a tail block whose parent is not the cursor block's hash: the tail reorged), 4.2
#[tokio::test]
async fn a_replaced_cursor_block_is_a_reorg() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let after = fixture.params["scenarioB"]["after"].as_str().unwrap();
    for label in fixture.params["scenarioA"].as_array().unwrap() {
        anvil.send(fixture.step(label.as_str().unwrap())).await;
        if label == after {
            break;
        }
    }
    anvil.send(fixture.step("BX.place")).await;
    let x = anvil.head().await;
    let orphan: B256 = anvil.block(x).await["hash"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    anvil.reorg(1, &[fixture.step("BX2.place")]).await;
    anvil.mine(1).await;
    let contracts = contracts(&fixture);
    let rpc = pool(vec![http(&anvil.url)], 1);
    let reader = Reader {
        pool: &rpc,
        contracts: &contracts,
        book_start: 2,
    };
    let cursor = Parent {
        number: x,
        hash: orphan,
        is_cursor: true,
    };
    assert_eq!(
        reader
            .tail_part(&Created::default(), cursor, x + 1)
            .await
            .err(),
        Some(RangeError::Reorged { block: x })
    );
    let moved = Parent {
        is_cursor: false,
        ..cursor
    };
    assert!(matches!(
        reader.tail_part(&Created::default(), moved, x + 1).await,
        Err(RangeError::Moved(_))
    ));
}

/// A provider that answers every log with other data.
struct Lying {
    inner: HttpTransport,
}

impl RpcTransport for Lying {
    async fn post(&self, body: Vec<u8>) -> Result<Vec<u8>, TransportError> {
        let request: Value = serde_json::from_slice(&body).unwrap();
        let answer = self.inner.post(body).await?;
        if request["method"] != "eth_getLogs" {
            return Ok(answer);
        }
        let mut answer: Value = serde_json::from_slice(&answer).unwrap();
        for log in answer["result"].as_array_mut().into_iter().flatten() {
            log["data"] = json!("0x01");
        }
        Ok(serde_json::to_vec(&answer).unwrap())
    }
}

/// Either transport, for a pool of honest and lying providers.
enum Either {
    Honest(HttpTransport),
    Lying(Lying),
}

impl RpcTransport for Either {
    async fn post(&self, body: Vec<u8>) -> Result<Vec<u8>, TransportError> {
        match self {
            Either::Honest(inner) => inner.post(body).await,
            Either::Lying(lying) => lying.post(body).await,
        }
    }
}

/// Spec: SYNC 3.3 (with T = 2, a provider whose logs differ is outvoted by the next one, and the read is the
/// agreeing providers' value)
#[tokio::test]
async fn a_lying_provider_is_outvoted() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    replay_a(&anvil, &fixture).await;
    let head = anvil.head().await;
    let contracts = contracts(&fixture);
    let book_start = fixture.deployment["startBlocks"]["book"].as_u64().unwrap();
    let honest = pool(vec![http(&anvil.url)], 1);
    let reader = Reader {
        pool: &honest,
        contracts: &contracts,
        book_start,
    };
    let expected = reader
        .final_part(
            &mut RangeSizer::new(5_000, 100_000),
            &Created::default(),
            book_start,
            head,
        )
        .await
        .unwrap();
    let mixed = pool(
        vec![
            Either::Honest(http(&anvil.url)),
            Either::Lying(Lying {
                inner: http(&anvil.url),
            }),
            Either::Honest(http(&anvil.url)),
        ],
        2,
    );
    let reader = Reader {
        pool: &mixed,
        contracts: &contracts,
        book_start,
    };
    let read = reader
        .final_part(
            &mut RangeSizer::new(5_000, 100_000),
            &Created::default(),
            book_start,
            head,
        )
        .await
        .unwrap();
    assert_eq!(read, expected);
}

/// Spec: SYNC 2.4 (the book's deployer: the sender of its first log's transaction at its start block; the start
/// block's parent, the cursor a first start rests on)
#[tokio::test]
async fn the_one_time_reads_find_the_deployer_and_the_start_parent() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let rpc = pool(vec![http(&anvil.url)], 1);
    let contracts = contracts(&fixture);
    let book_start = fixture.deployment["startBlocks"]["book"].as_u64().unwrap();
    let deployer = olobook_indexer::fetch::once::deployer(&rpc, contracts.book, book_start)
        .await
        .unwrap();
    let d: Address = fixture.deployment["actors"]["D"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(deployer, d);
    let (number, hash, time) = olobook_indexer::fetch::once::start_parent(&rpc, book_start)
        .await
        .unwrap();
    let parent = anvil.block(book_start - 1).await;
    assert_eq!(number, book_start - 1);
    assert_eq!(format!("{hash:#x}"), parent["hash"].as_str().unwrap());
    assert_eq!(time, quantity(parent["timestamp"].as_str().unwrap()));
}
