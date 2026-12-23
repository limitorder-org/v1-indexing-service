//! Tests of a block read whole (SYNC.md 2.3, "A block refused as too big") against a scripted block whose logs the
//! provider refuses as too big: its receipts read and checked, the logs its filters match, and the reads that use it.

use super::*;
use crate::config::Finality;
use crate::fetch::reads;
use crate::rpc::TransportError;
use crate::rpc::agree::{AgreeError, Pool, Settings};
use crate::rpc::{LogBlocks, normalize};
use crate::test_support::ManualClock;
use serde_json::json;
use std::sync::{Arc, Mutex};
use std::time::Duration;

const N: u64 = 100;
const HASH: B256 = B256::repeat_byte(0x64);
const BOOK: Address = Address::repeat_byte(0xb0);
const TOKEN: Address = Address::repeat_byte(0x71);
const WALLET: Address = Address::repeat_byte(0x77);
const TOPIC: B256 = B256::repeat_byte(0x11);
const TRANSFER: B256 = B256::repeat_byte(0xdd);

/// How a provider answers.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Node {
    /// The logs, as a node gives them.
    Logs,
    /// The logs refused as too big, the receipts given.
    Receipts,
    /// The logs and the receipts refused as too big.
    Neither,
    /// The logs refused as too big, the receipts for the provider's plan.
    Limited,
    /// Every request fails.
    Down,
}

/// One provider of block 100, whose transactions are those of `receipts`: three, of 2, 0 and 2 logs, by default.
struct Provided {
    node: Node,
    /// The methods whose next call, one each, is answered `null`: the provider lacks the block yet.
    late: Mutex<Vec<&'static str>>,
    receipts: Vec<Value>,
    asked: Mutex<Vec<Value>>,
}

/// Log `index` of the transaction at `place`.
fn log(address: Address, topics: &[B256], index: u64, place: u8) -> Value {
    json!({ "address": address, "topics": topics, "data": "0x", "blockNumber": "0x64", "blockHash": HASH,
            "logIndex": format!("{index:#x}"), "transactionHash": B256::repeat_byte(place),
            "transactionIndex": format!("{place:#x}") })
}

fn receipts() -> Vec<Value> {
    let book = BOOK.into_word();
    let wallet = WALLET.into_word();
    let logs = [
        vec![
            log(BOOK, &[TOPIC], 0, 0),
            log(TOKEN, &[TRANSFER, wallet, book], 1, 0),
        ],
        Vec::new(),
        vec![
            log(TOKEN, &[TRANSFER, book], 2, 2),
            log(TOKEN, &[TOPIC, book], 3, 2),
        ],
    ];
    (logs.iter().zip(0_u8..))
        .map(|(logs, place)| {
            json!({ "transactionHash": B256::repeat_byte(place), "from": WALLET, "blockHash": HASH,
                    "blockNumber": "0x64", "logs": logs })
        })
        .collect()
}

impl Provided {
    fn new(node: Node) -> Arc<Provided> {
        Provided::giving(node, receipts())
    }

    fn giving(node: Node, receipts: Vec<Value>) -> Arc<Provided> {
        Arc::new(Provided {
            node,
            late: Mutex::new(Vec::new()),
            receipts,
            asked: Mutex::new(Vec::new()),
        })
    }

    fn answer(&self, call: &Value) -> Value {
        let params = &call["params"];
        let refused = |message: &str| Err(json!({ "code": -32_005, "message": message }));
        let mut late = self.late.lock().unwrap();
        if let Some(at) = late.iter().position(|method| call["method"] == *method) {
            late.remove(at);
            return json!({ "jsonrpc": "2.0", "id": call["id"], "result": null });
        }
        let result = match call["method"].as_str().unwrap() {
            _ if self.node == Node::Down => {
                Err(json!({ "code": -32_601, "message": "the method is not served" }))
            }
            "eth_getBlockByNumber" => {
                let places = (0_u8..=u8::MAX).take(self.receipts.len());
                let transactions: Vec<B256> = places.map(B256::repeat_byte).collect();
                Ok(json!({ "number": "0x64", "hash": HASH, "transactions": transactions }))
            }
            "eth_getLogs" if self.node == Node::Logs => Ok(self.logs(&params[0])),
            "eth_getTransactionReceipt" if self.node == Node::Receipts => {
                let asked: B256 = serde_json::from_value(params[0].clone()).unwrap();
                Ok(self.receipts[usize::from(asked[0])].clone())
            }
            "eth_getLogs" => refused("query returned more than 10000 results"),
            "eth_getTransactionReceipt" if self.node == Node::Limited => {
                refused("you exceeded the limit of your plan")
            }
            "eth_getTransactionReceipt" => refused("response too large"),
            other => panic!("unexpected {other}"),
        };
        match result {
            Ok(result) => json!({ "jsonrpc": "2.0", "id": call["id"], "result": result }),
            Err(error) => json!({ "jsonrpc": "2.0", "id": call["id"], "error": error }),
        }
    }

    /// The logs `filter` matches, as a node matches them: written apart from the code under test, on the JSON.
    fn logs(&self, filter: &Value) -> Value {
        let any = |wanted: &Value, value: &Value| match wanted {
            Value::Array(list) => list.contains(value),
            _ => true,
        };
        let matched = |log: &&Value| {
            let topics = log["topics"].as_array().unwrap();
            let wanted = filter["topics"].as_array().unwrap();
            any(&filter["address"], &log["address"])
                && (0..wanted.len()).all(|at| at < topics.len() && any(&wanted[at], &topics[at]))
        };
        let logs = self
            .receipts
            .iter()
            .flat_map(|receipt| receipt["logs"].as_array().unwrap());
        Value::Array(logs.filter(matched).cloned().collect())
    }
}

impl RpcTransport for Arc<Provided> {
    async fn post(&self, body: Vec<u8>) -> Result<Vec<u8>, TransportError> {
        let request: Value = serde_json::from_slice(&body).unwrap();
        self.asked.lock().unwrap().push(request.clone());
        let response = match &request {
            Value::Array(batch) => batch.iter().map(|call| self.answer(call)).collect(),
            single => self.answer(single),
        };
        Ok(serde_json::to_vec(&response).unwrap())
    }
}

/// The filters of a final part's Q2 to Q4 (SYNC.md 2.3), and one of any emitter and topic.
fn filters() -> Vec<LogFilter> {
    let topics = |topics: Vec<Option<Vec<B256>>>| LogFilter {
        addresses: Vec::new(),
        topics,
    };
    let book = Some(vec![BOOK.into_word()]);
    let transfer = Some(vec![TRANSFER]);
    vec![
        LogFilter {
            addresses: vec![BOOK],
            topics: Vec::new(),
        },
        topics(vec![transfer.clone(), None, book.clone()]),
        topics(vec![transfer, book]),
        topics(Vec::new()),
    ]
}

fn indices(logs: &[RpcLog]) -> Vec<u64> {
    logs.iter().map(|log| log.log_index.to::<u64>()).collect()
}

async fn whole(receipts: Vec<Value>, hash: Option<B256>) -> Result<Whole, Attempt> {
    let provider = Provider::new(0, Provided::giving(Node::Receipts, receipts));
    read(&provider, (N, hash), &|| ()).await
}

/// Spec: SYNC 2.3 ("A block refused as too big": the receipt of every transaction, in the block's order; every log and
/// sender of the block; a filter's logs as `eth_getLogs` matches them, topics by position)
#[tokio::test]
async fn a_block_read_whole_has_every_log_and_sender() {
    let whole = whole(receipts(), Some(HASH)).await.unwrap();
    assert_eq!(indices(&whole.logs), vec![0, 1, 2, 3]);
    let froms = [0_u8, 1, 2].map(|place| (B256::repeat_byte(place), WALLET));
    assert_eq!(whole.froms, BTreeMap::from(froms));
    let matched: Vec<Vec<u64>> = filters()
        .iter()
        .map(|filter| indices(&whole.matching(filter)))
        .collect();
    // Q3 needs a third topic, which log 2 has not
    assert_eq!(matched, vec![vec![0], vec![1], vec![2], vec![0, 1, 2, 3]]);
}

/// Spec: SYNC 2.3 ("A block refused as too big": the receipt of every transaction), 2.5 (in batches of at most 100
/// calls)
#[tokio::test]
async fn a_block_of_more_transactions_than_a_batch_holds_is_read_whole() {
    let receipts: Vec<Value> = (0_u8..=u8::MAX)
        .take(230)
        .map(|place| {
            json!({ "transactionHash": B256::repeat_byte(place), "from": WALLET, "blockHash": HASH,
                    "blockNumber": "0x64", "logs": [log(BOOK, &[TOPIC], u64::from(place), place)] })
        })
        .collect();
    let node = Provided::giving(Node::Receipts, receipts);
    let provider = Provider::new(0, Arc::clone(&node));
    let whole = read(&provider, (N, Some(HASH)), &|| ()).await.unwrap();
    assert_eq!(indices(&whole.logs), (0..230).collect::<Vec<u64>>());
    assert_eq!(whole.froms.len(), 230);
    let asked = node.asked.lock().unwrap();
    let mut batches: Vec<usize> = (asked.iter())
        .filter_map(|request| request.as_array())
        .filter(|batch| batch[0]["method"] == "eth_getTransactionReceipt")
        .map(Vec::len)
        .collect();
    batches.sort_unstable();
    assert_eq!(batches, vec![30, 100, 100]);
}

/// Spec: SYNC 2.3 ("A block refused as too big": each receipt of the transaction asked for and of that block, the logs
/// naming their transaction and block, their indices 0, 1, 2, ... with no gap; else the answer is failed)
#[tokio::test]
async fn receipts_that_are_not_the_blocks_fail_the_answer() {
    type Change = fn(&mut Vec<Value>);
    let changes: [(&str, Change); 12] = [
        ("another transaction's receipt, one of no log", |r| {
            r[1]["transactionHash"] = json!(B256::repeat_byte(9));
        }),
        ("a receipt of another block", |r| {
            r[1]["blockHash"] = json!(B256::repeat_byte(9));
        }),
        ("a receipt of another number", |r| {
            r[1]["blockNumber"] = json!("0x65");
        }),
        ("a log left out", |r| {
            r[0]["logs"].as_array_mut().unwrap().remove(1);
        }),
        ("the first log left out", |r| {
            r[0]["logs"].as_array_mut().unwrap().remove(0);
        }),
        ("logs out of order", |r| {
            r[0]["logs"].as_array_mut().unwrap().swap(0, 1);
        }),
        ("a log of another transaction", |r| {
            r[0]["logs"][0]["transactionHash"] = json!(B256::repeat_byte(1));
        }),
        ("a log at another place", |r| {
            r[0]["logs"][0]["transactionIndex"] = json!("0x1");
        }),
        ("a log of another block", |r| {
            r[0]["logs"][0]["blockHash"] = json!(B256::repeat_byte(9));
        }),
        ("a log of another number", |r| {
            r[0]["logs"][0]["blockNumber"] = json!("0x65");
        }),
        ("a removed log", |r| {
            r[0]["logs"][0]["removed"] = json!(true);
        }),
        ("a receipt that does not decode", |r| r[1] = json!({})),
    ];
    for (what, change) in changes {
        let mut receipts = receipts();
        change(&mut receipts);
        assert!(
            matches!(
                whole(receipts, Some(HASH)).await,
                Err(Attempt::Failed { .. })
            ),
            "{what}"
        );
    }
    // the block the read names is another
    let other = whole(receipts(), Some(B256::repeat_byte(9))).await;
    assert!(matches!(other, Err(Attempt::Failed { .. })), "{other:?}");
    // or of another number
    let provider = Provider::new(0, Provided::new(Node::Receipts));
    let other = read(&provider, (N + 1, None), &|| ()).await;
    assert!(matches!(other, Err(Attempt::Failed { .. })), "{other:?}");
    // a read by number takes the block the provider has there
    assert!(whole(receipts(), None).await.is_ok());
}

/// Spec: SYNC 2.5 ("Not found": a block or a receipt answered `null` is asked for again after 50 ms, and each such
/// answer is noted), 2.3 ("A block refused as too big")
#[tokio::test(start_paused = true)]
async fn a_block_the_provider_lacks_yet_is_asked_for_again() {
    let provided = Provided::new(Node::Receipts);
    *provided.late.lock().unwrap() = vec!["eth_getBlockByNumber", "eth_getTransactionReceipt"];
    let provider = Provider::new(0, provided);
    let (lacked, start) = (Mutex::new(0), tokio::time::Instant::now());
    let whole = read(&provider, (N, None), &|| *lacked.lock().unwrap() += 1).await;
    assert_eq!(indices(&whole.unwrap().logs), vec![0, 1, 2, 3]);
    assert_eq!(*lacked.lock().unwrap(), 2);
    assert_eq!(start.elapsed(), Duration::from_millis(100));
}

fn pool(nodes: &[Node], threshold: usize) -> Pool<Arc<Provided>> {
    timed(
        nodes,
        threshold,
        &Arc::new(ManualClock::new_for_test(1_000)),
    )
}

/// [`pool`], on `clock`.
fn timed(nodes: &[Node], threshold: usize, clock: &Arc<ManualClock>) -> Pool<Arc<Provided>> {
    let settings = Settings {
        threshold,
        quarantine: Duration::from_secs(60),
        max_head_age: u64::MAX,
        max_head_lag: u64::MAX,
        finality: Finality::Depth(64),
    };
    let providers = (nodes.iter().enumerate())
        .map(|(index, node)| Provider::new(index, Provided::new(*node)))
        .collect();
    let clock: Arc<ManualClock> = Arc::clone(clock);
    Pool::new(providers, settings, clock)
}

/// The logs of block 100 agreed over `nodes`.
async fn agreed(nodes: &[Node], threshold: usize) -> Result<Vec<Vec<RpcLog>>, AgreeError> {
    let pool = pool(nodes, threshold);
    reads::logs(&pool, "the logs", LogBlocks::Range(N, N), &filters())
        .await
        .map(|agreed| {
            assert_eq!(agreed.votes.len(), threshold);
            agreed.value
        })
}

/// Spec: SYNC 2.3 ("A block refused as too big": a read answered by receipts has the bytes of one answered by logs, so
/// providers that answered each way agree), 3.5, 3.3 step 3
#[tokio::test(start_paused = true)]
async fn answers_by_logs_and_by_receipts_agree() {
    let by_logs = agreed(&[Node::Logs, Node::Logs], 2).await.unwrap();
    let by_receipts = agreed(&[Node::Receipts, Node::Receipts], 2).await.unwrap();
    assert_eq!(normalize::logs(&by_receipts), normalize::logs(&by_logs));
    let mixed = agreed(&[Node::Logs, Node::Receipts], 2).await.unwrap();
    assert_eq!(normalize::logs(&mixed), normalize::logs(&by_logs));
}

/// Spec: SYNC 2.3 ("A block refused as too big": a provider that refuses a receipt too, for its size, gives no answer,
/// and the next one is asked; a receipt refused for another reason is a failed answer), 3.6 (the block too big once
/// fewer than `T` of the deployment's providers are left; otherwise the list ran out)
#[tokio::test(start_paused = true)]
async fn a_block_too_many_providers_refuse_is_too_big() {
    use Node::{Down, Limited, Logs, Neither, Receipts};
    let too_big = Err(AgreeError::TooBig { block: N });
    let ran_out = Err(AgreeError::Unavailable {
        read: "the logs".to_owned(),
    });
    assert!(agreed(&[Neither, Logs, Receipts], 2).await.is_ok());
    assert_eq!(agreed(&[Neither], 1).await, too_big);
    assert_eq!(agreed(&[Neither, Logs, Neither], 2).await, too_big);
    // the provider that is down may answer later: two of the three are left
    assert_eq!(agreed(&[Neither, Logs, Down], 2).await, ran_out);
    // and so may those that refuse a receipt for their plan
    assert_eq!(agreed(&[Limited, Logs, Limited], 2).await, ran_out);
}

/// Spec: SYNC 2.3 ("A block refused as too big": a refusal of a receipt is not a failed answer), 3.2 (a provider whose
/// answers fail for 10 s, three or more of them, is quarantined; one that refuses the block as often and as long is
/// not)
#[tokio::test(start_paused = true)]
async fn a_provider_that_refuses_a_block_stays_healthy() {
    for (node, healthy) in [(Node::Neither, vec![0]), (Node::Down, Vec::new())] {
        let clock = Arc::new(ManualClock::new_for_test(1_000));
        let pool = timed(&[node], 1, &clock);
        for time in [1_000, 1_005, 1_010] {
            clock.set_for_test(time);
            let blocks = LogBlocks::Range(N, N);
            let read = reads::logs(&pool, "the logs", blocks, &filters()).await;
            assert!(read.is_err());
        }
        assert_eq!(pool.healthy(), healthy);
    }
}

/// Spec: SYNC 3.6 (a block is too big when the deployment's providers without those that refused it in every way are
/// fewer than `T`: one in quarantine is among those left, and may answer later), 3.2
#[tokio::test(start_paused = true)]
async fn a_quarantined_provider_counts_among_those_left() {
    use Node::{Down, Logs, Neither};
    let clock = Arc::new(ManualClock::new_for_test(1_000));
    let pool = timed(&[Neither, Logs, Down], 2, &clock);
    let asked = filters();
    let read = || reads::logs(&pool, "the logs", LogBlocks::Range(N, N), &asked);
    for time in [1_000, 1_005, 1_010] {
        clock.set_for_test(time);
        assert!(read().await.is_err());
    }
    assert_eq!(pool.healthy(), vec![0, 1]);
    let ran_out = AgreeError::Unavailable {
        read: "the logs".to_owned(),
    };
    assert_eq!(read().await.err(), Some(ran_out));
}

/// Spec: SYNC 2.2 (a range of several blocks refused as too big is the range sizer's to split), 2.3 (only one block
/// alone is read whole)
#[tokio::test]
async fn a_longer_range_is_left_to_the_sizer() {
    let pool = pool(&[Node::Receipts], 1);
    let blocks = LogBlocks::Range(N, N + 1);
    let split = reads::logs(&pool, "the logs", blocks, &filters()).await;
    assert!(matches!(split, Err(AgreeError::Split { hint: None })));
}
