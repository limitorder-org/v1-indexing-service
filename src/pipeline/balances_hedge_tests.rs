//! Tests of the balance reads' hedged asks (SYNC.md 5.1 step 3; 10.4, "Hedged asks") against three nodes, two of which
//! must agree, that answer the balances, lack the block or never answer, on tokio's paused clock: when the read ends,
//! and which nodes it asked.

use super::*;
use crate::config::{Finality, FinalityTag};
use crate::rpc::TransportError;
use crate::rpc::agree::Settings;
use crate::test_support::ManualClock;
use alloy_primitives::address;
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::Instant;

const NUMBER: u64 = 100;
const HASH: B256 = B256::repeat_byte(0x64);
const BOOK: Address = address!("0x00000000000000000000000000000000000000b0");
const PAIR: Pair = (
    address!("0x00000000000000000000000000000000000000aa"),
    TokenId(5),
);
/// The pair's balance at the block.
const BALANCE: u64 = 7;

/// What one node does with an `eth_call` at the block.
#[derive(Clone, Copy)]
enum Node {
    /// Answers the pair's balance.
    Has,
    /// Does not have the block, whatever the attempt.
    Lacks,
    /// Never answers.
    Holds,
}

struct Scripted {
    node: Node,
    /// Every request received.
    posts: Arc<Mutex<Vec<Value>>>,
}

/// `aggregate3`'s result for one call that returned [`BALANCE`]: `(bool success, bytes returnData)[]`, by the ABI's
/// words: the array's offset, its length, its element's offset, success, the bytes' offset, their length, the balance.
fn aggregated() -> String {
    [32, 1, 32, 1, 64, 32, BALANCE]
        .iter()
        .fold("0x".to_owned(), |text, word| format!("{text}{word:064x}"))
}

impl RpcTransport for Scripted {
    async fn post(&self, body: Vec<u8>) -> Result<Vec<u8>, TransportError> {
        let request: Value = serde_json::from_slice(&body).unwrap();
        self.posts.lock().unwrap().push(request.clone());
        let id = &request["id"];
        let response = match self.node {
            Node::Has => json!({ "jsonrpc": "2.0", "id": id, "result": aggregated() }),
            Node::Lacks => {
                let error = json!({ "code": -32000, "message": "header for hash not found" });
                json!({ "jsonrpc": "2.0", "id": id, "error": error })
            }
            Node::Holds => std::future::pending().await,
        };
        Ok(serde_json::to_vec(&response).unwrap())
    }
}

struct Rig {
    pool: Pool<Scripted>,
    posts: Vec<Arc<Mutex<Vec<Value>>>>,
}

impl Rig {
    /// The nodes, two of which must agree.
    fn new(nodes: [Node; 3]) -> Rig {
        let settings = Settings {
            threshold: 2,
            quarantine: Duration::from_secs(60),
            max_head_age: u64::MAX,
            max_head_lag: u64::MAX,
            finality: Finality::Tag(FinalityTag::Finalized),
        };
        let posts = nodes.map(|_| Arc::new(Mutex::new(Vec::new())));
        let providers = (nodes.into_iter().zip(&posts).enumerate())
            .map(|(index, (node, posts))| {
                let posts = Arc::clone(posts);
                Provider::new(index, Scripted { node, posts })
            })
            .collect();
        let clock = Arc::new(ManualClock::new_for_test(1_000));
        Rig {
            pool: Pool::new(providers, settings, clock),
            posts: posts.to_vec(),
        }
    }

    /// How many requests each node received.
    fn asked(&self) -> Vec<usize> {
        let posts = self.posts.iter();
        posts.map(|posts| posts.lock().unwrap().len()).collect()
    }

    /// The pair's balance read at the block, and the milliseconds it took; none when the read has not ended within a
    /// minute of the paused clock.
    async fn read(&self, hedge: Option<&Hedge>) -> Option<(U256, u128)> {
        let started = Instant::now();
        let read = read(&self.pool, BOOK, &[PAIR], (NUMBER, HASH), hedge);
        let reads = tokio::time::timeout(Duration::from_secs(60), read)
            .await
            .ok()?
            .unwrap();
        let [read] = reads.as_slice() else {
            panic!("one pair read: {reads:?}");
        };
        assert_eq!((read.owner, read.token_id), PAIR);
        Some((read.balance, started.elapsed().as_millis()))
    }
}

/// The head trigger's view: the number each node, by its index, has named.
fn named(numbers: [u64; 3]) -> HeadsView {
    let mut view = HeadsView::default();
    for (index, number) in numbers.into_iter().enumerate() {
        view.seen.entry(number).or_default().insert(index, HASH);
    }
    view
}

/// Spec: SYNC 5.1 (step 3's reads in the live mode have hedged asks, so that one provider that holds its answer does
/// not hold the block), 10.4 (Hedged asks: `live.fetch_hedge_ms` after the read's last ask, a provider that has named
/// the block is asked too, at the hash that pins the read)
#[tokio::test(start_paused = true)]
async fn a_provider_that_holds_its_balances_is_not_waited_for() {
    let rig = Rig::new([Node::Has, Node::Holds, Node::Has]);
    let (_heads, view) = watch::channel(named([NUMBER; 3]));
    let read = rig.read(Some(&Hedge::new(view, 1_000))).await;
    assert_eq!(read, Some((U256::from(BALANCE), 1_000)));
    assert_eq!(rig.asked(), [1, 1, 1]);
    let hedged = rig.posts[2].lock().unwrap()[0].clone();
    assert_eq!(hedged["method"], "eth_call");
    assert_eq!(
        hedged["params"][1],
        json!({ "blockHash": HASH, "requireCanonical": true })
    );
}

/// Spec: SYNC 2.5 (Not found: the first such answer also asks, at once, a provider that has named the block), 10.4
/// (the balances: an ask says that its provider lacks the block by a not-found error; `live.fetch_hedge_ms` 0 turns the
/// trigger by time off, not this one)
#[tokio::test(start_paused = true)]
async fn a_provider_that_lacks_the_balances_block_brings_in_another_at_once() {
    let rig = Rig::new([Node::Has, Node::Lacks, Node::Has]);
    let (_heads, view) = watch::channel(named([NUMBER; 3]));
    let read = rig.read(Some(&Hedge::new(view, 0))).await;
    assert_eq!(read, Some((U256::from(BALANCE), 0)));
    assert_eq!(rig.asked(), [1, 1, 1]);
}

/// Spec: SYNC 10.4 (Hedged asks: only a provider that has named the block, for the balances the batch's last, is
/// asked; a trigger that finds none is kept until one names it)
#[tokio::test(start_paused = true)]
async fn a_provider_is_asked_for_the_balances_once_it_names_their_block() {
    let rig = Rig::new([Node::Has, Node::Holds, Node::Has]);
    let (heads, view) = watch::channel(named([NUMBER, NUMBER, NUMBER - 1]));
    let later = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(3)).await;
        heads.send_replace(named([NUMBER; 3]));
        heads
    });
    let read = rig.read(Some(&Hedge::new(view, 1_000))).await;
    assert_eq!(read, Some((U256::from(BALANCE), 3_000)));
    assert_eq!(rig.asked(), [1, 1, 1]);
    drop(later.await.unwrap());
}

/// Spec: SYNC 5.1 (a catch-up round's balances are agreed as any read), 3.3 (steps 2 and 4: the first `T` healthy
/// providers are asked, and the next one only when an answer failed or differs)
#[tokio::test(start_paused = true)]
async fn a_catch_up_rounds_balances_have_no_hedged_ask() {
    let rig = Rig::new([Node::Has, Node::Holds, Node::Has]);
    assert_eq!(rig.read(None).await, None);
    assert_eq!(rig.asked(), [1, 1, 0]);
}
