//! Tests of a preparation that races the writer (SYNC.md 7.8, the successor's step 2), on a paused clock: the chain's
//! heads come every 450 ms, the writer publishes each block 500 ms after its head, after the next head, and the
//! successor's provider answers its fetches 600 ms late, so that every input it fetches lands after the writer
//! published its block: as on BSC, whose blocks are 0.45 s apart, with the writer's head-to-API about as long.

use super::tests::publisher;
use super::*;
use crate::config::{Finality, FinalityTag};
use crate::handover::successor::{self, Readiness};
use crate::rpc::agree::Settings;
use crate::rpc::{Provider, TransportError};
use crate::test_support::ManualClock;
use crate::view::{BlockMessage, PublishedView};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

/// Each head's distance from the next (BSC's block time).
const BLOCK_TIME: Duration = Duration::from_millis(450);
/// How long after its head the writer publishes a block: past the next head.
const PUBLISHED_AFTER: Duration = Duration::from_millis(500);
/// How late the successor's provider answers a fetch: past the writer's publish.
const ANSWERED_AFTER: Duration = Duration::from_millis(600);

fn byte(number: u64) -> u8 {
    u8::try_from(number).unwrap()
}

/// Block `number`'s header: hashed `number` (byte), on `number - 1`.
fn header(number: u64) -> Value {
    json!({ "number": format!("{number:#x}"), "hash": B256::repeat_byte(byte(number)),
            "parentHash": B256::repeat_byte(byte(number - 1)), "timestamp": format!("{:#x}", 1_000 + number) })
}

/// The chain a test provider serves: its head, whether its head reads fail, and whether its fetches find each block on
/// another parent (another branch than the follower's).
#[derive(Default)]
struct Chain {
    head: AtomicU64,
    heads_fail: AtomicBool,
    other_branch: AtomicBool,
}

/// Whether `request` is one of the per-block fetch's (SYNC.md 10.4): a header by its number, logs by a block's hash.
fn is_fetch(request: &Value) -> bool {
    request["method"] == "eth_getLogs"
        || request["params"][0]
            .as_str()
            .is_some_and(|tag| tag.starts_with("0x"))
}

/// A provider of a chain of empty blocks up to its head: the head and the latest header at once, the reads of a block
/// by its number or hash (a fetch) [`ANSWERED_AFTER`] late; a head read told to fail is refused at once, with a code
/// SYNC.md 2.5 makes fatal.
#[derive(Clone)]
struct Slow(Arc<Chain>);

impl Slow {
    fn answer(&self, request: &Value) -> Value {
        if !is_fetch(request) && self.0.heads_fail.load(Ordering::SeqCst) {
            return json!({ "jsonrpc": "2.0", "id": request["id"],
                           "error": { "code": -32_602, "message": "refused by the test" } });
        }
        let head = self.0.head.load(Ordering::SeqCst);
        let result = match request["method"].as_str().unwrap() {
            "eth_blockNumber" => json!(format!("{head:#x}")),
            "eth_getBlockByNumber" => match request["params"][0].as_str().unwrap() {
                "latest" => header(head),
                "finalized" | "safe" => header(9),
                number => {
                    let number = u64::from_str_radix(number.trim_start_matches("0x"), 16).unwrap();
                    if number > head {
                        Value::Null
                    } else if self.0.other_branch.load(Ordering::SeqCst) {
                        let mut header = header(number);
                        header["parentHash"] = json!(B256::repeat_byte(0xee));
                        header
                    } else {
                        header(number)
                    }
                }
            },
            "eth_getLogs" => json!([]),
            other => panic!("unexpected {other}"),
        };
        json!({ "jsonrpc": "2.0", "id": request["id"], "result": result })
    }
}

impl RpcTransport for Slow {
    async fn post(&self, body: Vec<u8>) -> Result<Vec<u8>, TransportError> {
        let request: Value = serde_json::from_slice(&body).unwrap();
        let requests = match &request {
            Value::Array(batch) => batch.clone(),
            single => vec![single.clone()],
        };
        if requests.iter().any(is_fetch) {
            tokio::time::sleep(ANSWERED_AFTER).await;
        }
        let response = match &request {
            Value::Array(batch) => {
                Value::Array(batch.iter().map(|request| self.answer(request)).collect())
            }
            single => self.answer(single),
        };
        Ok(serde_json::to_vec(&response).unwrap())
    }
}

/// The writer's block `number`, empty, published by the follower's `publisher` as a follower applies it (SYNC.md 7.5).
fn publish(publisher: &Publisher, number: u64) {
    let (hash, time) = (B256::repeat_byte(byte(number)), 1_000 + number);
    let mut state = publisher.with_served(|served| served.state().clone());
    let senders = BTreeMap::new();
    let block = olobook_core::state::BlockInput {
        number,
        hash,
        time,
        sources: None,
        logs: &[],
        senders: &senders,
    };
    let output = state.apply_block(&block).unwrap();
    let message = BlockMessage {
        kind: "block",
        number,
        hash,
        time,
        parent_hash: Some(B256::repeat_byte(byte(number - 1))),
        finalized: false,
        logs: Vec::new(),
        senders,
        tokens: Vec::new(),
        sources: None,
        book_hash: B256::from(output.hashes.book.to_be_bytes::<32>()),
        full_hash: B256::from(output.hashes.full.to_be_bytes::<32>()),
    };
    let view = PublishedView {
        block: number,
        hash,
        time,
        chain_head: number,
        ..(*publisher.view()).clone()
    };
    publisher.publish(&[message], None, view).unwrap();
}

/// A running race: the preparation's watch and what it saw, from `start`.
struct Race {
    start: tokio::time::Instant,
    prepared: watch::Receiver<bool>,
    diagnosis: Diagnosed,
    stop: CancellationToken,
}

/// The race on `served_chain`, its stream from the writer up `up_after` its start. Block 10 is the head at the start,
/// the follower's cursor at 9: the first look misses.
fn race(up_after: Duration, served_chain: &Arc<Chain>) -> Race {
    let text = "[database]\nurl = \"postgres://localhost:1/none\"\n[[chains]]\nchain_id = 31337\nname = \"a\"\n\
                rpc_http = [\"http://127.0.0.1:1\"]\n[chains.book]\naddress = \"0x1111111111111111111111111111111111111111\"\n\
                start_block = 1\n[chains.live]\nmax_lag_blocks = 8\n";
    let chain = crate::config::parse(text, &BTreeMap::<String, String>::new())
        .unwrap()
        .chains
        .remove(0);
    let served = publisher();
    let registry = Arc::new(Registry::default());
    registry.insert(crate::api::state::Served {
        target: crate::api::meta::Target {
            dep: 1,
            chain_id: chain.chain_id,
            book: chain.book.address.0,
            book_start: chain.book.start_block,
        },
        path: "31337".to_owned(),
        chain: chain.clone(),
        publisher: Arc::clone(&served),
        providers: None,
        snapshot: Mutex::new(None),
    });
    served_chain.head.store(10, Ordering::SeqCst);
    let settings = Settings {
        threshold: 1,
        quarantine: Duration::from_secs(60),
        max_head_age: u64::MAX,
        max_head_lag: u64::MAX,
        finality: Finality::Tag(FinalityTag::Finalized),
    };
    let clock = Arc::new(ManualClock::new_for_test(1_010));
    let rpc = Arc::new(Pool::new(
        vec![Provider::new(0, Slow(Arc::clone(served_chain)))],
        settings,
        clock,
    ));
    let stop = CancellationToken::new();
    let heads = crate::live::heads::spawn(Arc::clone(&rpc), &chain, &stop);
    let following = Arc::new(Following::default());
    let (prepared, receiver) = watch::channel(false);
    let diagnosis = Diagnosed::default();
    let preparation = Preparation {
        path: "31337".to_owned(),
        book_start: chain.book.start_block,
        chain,
        rpc,
        heads: heads.clone(),
        inputs: Inputs::default(),
        stamp: Stamped::default(),
        prepared,
        diagnosis: Arc::clone(&diagnosis),
        registry,
        following: Arc::clone(&following),
    };
    let start = tokio::time::Instant::now();
    tokio::spawn(preparation.run(stop.child_token()));
    tokio::spawn(async move {
        tokio::time::sleep_until(start + up_after).await;
        following.set_up("31337", true);
    });
    tokio::spawn(writer(start, (Arc::clone(served_chain), heads), served));
    Race {
        start,
        prepared: receiver,
        diagnosis,
        stop,
    }
}

/// The chain and its writer: head `k` at `(k - 10)` block times from `start`, published [`PUBLISHED_AFTER`] it.
async fn writer(
    start: tokio::time::Instant,
    (chain, heads): (Arc<Chain>, Heads),
    served: Arc<Publisher>,
) {
    let at = |number: u64| start + BLOCK_TIME * u32::try_from(number - 10).unwrap();
    let mut events: Vec<(tokio::time::Instant, bool, u64)> = (10..=20)
        .flat_map(|number| {
            [
                (at(number), false, number),
                (at(number) + PUBLISHED_AFTER, true, number),
            ]
        })
        .collect();
    events.sort();
    for (when, published, number) in events {
        tokio::time::sleep_until(when).await;
        if published {
            publish(&served, number);
        } else {
            chain.head.store(number, Ordering::SeqCst);
            heads.raise_known(number);
        }
    }
}

/// Spec: SYNC 7.8 (the successor's step 2: prepared while its stream from the writer is up, its per-block fetch
/// answered since the follower last loaded its snapshot, and the known head at most `live.max_lag_blocks` above the
/// held cursor, though the inputs never reach the known head; step 3: ready the first time every deployment it
/// prepares is prepared at once)
#[tokio::test(start_paused = true)]
async fn a_preparation_that_loses_every_block_to_the_writer_is_prepared_once_its_fetch_answers() {
    let mut race = race(Duration::ZERO, &Arc::default());
    let mut readiness = Readiness::new(race.start, 1);
    let mut ready = None;
    let deadline = race.start + successor::LEFT_OUT_AFTER;
    while ready.is_none() {
        let changed = tokio::time::timeout_at(deadline, race.prepared.changed()).await;
        assert!(
            changed.is_ok(),
            "not prepared within 2 s: {:?}",
            race.diagnosis.lock().unwrap()
        );
        let now = tokio::time::Instant::now();
        ready = readiness
            .at(now, &[*race.prepared.borrow_and_update()])
            .map(|carried| (now, carried));
    }
    let (at, carried) = ready.unwrap();
    assert_eq!(carried, vec![0], "ready with it");
    assert!(at < deadline, "ready before 2 s");
    // the readiness's leaving out, 2 s on: it is still prepared, its inputs never reaching the known head
    tokio::time::sleep_until(deadline).await;
    assert!(*race.prepared.borrow(), "prepared at 2 s");
    let seen = race.diagnosis.lock().unwrap().clone();
    assert!(seen.answered && seen.up && seen.head_read);
    // Head k comes at t_k = 0.45 s (k - 10) and is published at t_k + 0.5 s: at 2 s, 13 is published (1.85 s) and 14
    // the head (1.8 s). With no input held, block k is fetched once the cursor is k - 1, at t_(k-1) + 0.5 s = t_k +
    // 0.05 s, the first (10) at the start, and lands at least 0.6 s later, after its publish at t_k + 0.5 s: no input
    // is ever held, every one is late, and the first lands by 1.2 s (two round trips when no hash is named)
    assert_eq!(
        (seen.block, seen.known, seen.inputs),
        (Some(13), Some(14), 0),
        "the known head above the cursor, no input held: {seen:?}"
    );
    assert!(
        seen.fetched >= 1 && seen.late == seen.fetched,
        "every input late: {seen:?}"
    );
    assert!(
        seen.looks > seen.prepared_looks && seen.prepared_looks > 0,
        "{seen:?}"
    );
    assert!(
        seen.fetching.is_some_and(|fetching| fetching > 9),
        "a fetch above the first cursor in flight: {seen:?}"
    );
    race.stop.cancel();
}

/// Spec: SYNC 7.8 (the successor's step 2: not prepared while its stream from the writer is down; step 3: a
/// deployment not prepared for 2 s after the claim is left out), 9 ("A handover's logs": `left_out`, per deployment the
/// readiness leaves out, says whether its stream was up and for how long it was down)
#[tokio::test(start_paused = true)]
async fn a_preparation_whose_stream_stays_down_is_left_out_and_says_so() {
    let race = race(Duration::from_millis(2_500), &Arc::default());
    let deadline = race.start + successor::LEFT_OUT_AFTER;
    tokio::time::sleep_until(deadline).await;
    assert!(
        !*race.prepared.borrow(),
        "not prepared while the stream is down"
    );
    let mut readiness = Readiness::new(race.start, 1);
    assert_eq!(
        readiness.at(deadline, &[false]),
        None,
        "nothing prepared: not ready"
    );
    let seen = race.diagnosis.lock().unwrap().clone();
    assert!(!seen.up && seen.answered && seen.head_read, "{seen:?}");
    let line = successor::tests::left_out_line(&seen, deadline);
    assert!(line.contains("up=false"), "{line}");
    assert!(
        line.contains("down_ms=2000"),
        "down since the first look: {line}"
    );
    assert!(line.contains("step=\"left_out\""), "{line}");
    // up at 2.5 s: prepared at a look within 100 ms
    let mut prepared = race.prepared.clone();
    let up = tokio::time::timeout_at(
        race.start + Duration::from_millis(2_700),
        prepared.wait_for(|prepared| *prepared),
    );
    assert!(up.await.is_ok(), "prepared once the stream is up");
    race.stop.cancel();
}

/// Spec: SYNC 7.8 (the successor's step 2: no look before the head is read; not prepared while its per-block fetch has
/// not answered, each block it reads resting on another parent than the one below it, and its inputs do not reach the
/// known head), 10.4 ("Chaining"), 9 ("A handover's logs": `left_out` says whether the head was read, how many fetches
/// failed and the kind of the last failure, the head read's `unavailable`, then the fetches' `not_chained`)
#[tokio::test(start_paused = true)]
async fn a_preparation_whose_reads_fail_is_not_prepared_and_says_why() {
    let chain = Arc::new(Chain::default());
    chain.heads_fail.store(true, Ordering::SeqCst);
    chain.other_branch.store(true, Ordering::SeqCst);
    let race = race(Duration::ZERO, &chain);
    tokio::time::sleep_until(race.start + Duration::from_millis(500)).await;
    let seen = race.diagnosis.lock().unwrap().clone();
    assert!(
        !seen.head_read && seen.looks == 0,
        "no look before the head is read: {seen:?}"
    );
    assert_eq!(seen.error, Some("unavailable"), "{seen:?}");
    chain.heads_fail.store(false, Ordering::SeqCst);
    tokio::time::sleep_until(race.start + successor::LEFT_OUT_AFTER).await;
    assert!(
        !*race.prepared.borrow(),
        "not prepared while every fetch fails"
    );
    let seen = race.diagnosis.lock().unwrap().clone();
    assert!(seen.head_read && !seen.answered && seen.up, "{seen:?}");
    assert!(
        (seen.fetched, seen.prepared_looks) == (0, 0) && seen.failed >= 1,
        "{seen:?}"
    );
    assert_eq!(
        seen.error,
        Some("not_chained"),
        "the fetches' failure, last: {seen:?}"
    );
    race.stop.cancel();
}
