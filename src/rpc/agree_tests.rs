//! Tests of RPC agreement (SYNC.md 3): providers scripted per method, their answers counted.

use super::*;
use crate::rpc::transport::TransportError;
use crate::test_support::ManualClock;
use serde_json::{Value, json};
use std::sync::atomic::{AtomicU32, Ordering};

/// A read of logs, as the split test's, has no block to dispute (SYNC.md 3.3 step 5's log).
impl Disputed for Vec<super::super::calls::RpcLog> {}

/// What a scripted provider answers for one call.
type Script = dyn Fn(&str, &Value) -> Result<Value, (i64, &'static str)> + Send + Sync;

/// A provider answering by script, counting its calls.
struct Scripted {
    script: Box<Script>,
    calls: Arc<AtomicU32>,
}

impl RpcTransport for Scripted {
    async fn post(&self, body: Vec<u8>) -> Result<Vec<u8>, TransportError> {
        let request: Value = serde_json::from_slice(&body).unwrap();
        let answer = |request: &Value| {
            self.calls.fetch_add(1, Ordering::Relaxed);
            let id = request["id"].clone();
            match (self.script)(request["method"].as_str().unwrap(), &request["params"]) {
                Ok(result) => json!({ "jsonrpc": "2.0", "id": id, "result": result }),
                Err((code, message)) => {
                    json!({ "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": message } })
                }
            }
        };
        let response = match &request {
            Value::Array(batch) => Value::Array(batch.iter().map(answer).collect()),
            single => answer(single),
        };
        Ok(serde_json::to_vec(&response).unwrap())
    }
}

fn header(number: u64, hash: u8, time: u64) -> Value {
    json!({
        "number": format!("{number:#x}"),
        "hash": B256::repeat_byte(hash),
        "parentHash": B256::repeat_byte(0xee),
        "timestamp": format!("{time:#x}"),
    })
}

/// A provider whose head is `head` at `time`, whose finalized block is `finalized`, and whose block `n` has the
/// hash byte `hash(n)`.
fn chain(head: u64, time: u64, finalized: u64, hash: fn(u64) -> u8) -> Box<Script> {
    Box::new(move |method, params| match method {
        "eth_blockNumber" => Ok(json!(format!("{head:#x}"))),
        "eth_chainId" => Ok(json!("0x7a69")),
        "eth_getBlockByNumber" => match params[0].as_str().unwrap() {
            "latest" => Ok(header(head, hash(head), time)),
            "finalized" | "safe" => Ok(header(finalized, hash(finalized), time)),
            number => {
                let n = u64::from_str_radix(number.trim_start_matches("0x"), 16).unwrap();
                Ok(header(n, hash(n), time))
            }
        },
        _ => Err((-32_601, "method not found")),
    })
}

fn settings(threshold: usize) -> Settings {
    Settings {
        threshold,
        quarantine: Duration::from_secs(60),
        max_head_age: 120,
        max_head_lag: 64,
        finality: Finality::Tag(FinalityTag::Finalized),
    }
}

fn pool_of(scripts: Vec<Box<Script>>, settings: Settings) -> (Pool<Scripted>, Vec<Arc<AtomicU32>>) {
    let clock = Arc::new(ManualClock::new_for_test(1_000));
    pool_with(scripts, settings, &clock)
}

fn pool_with<C: Clock + 'static>(
    scripts: Vec<Box<Script>>,
    settings: Settings,
    clock: &Arc<C>,
) -> (Pool<Scripted>, Vec<Arc<AtomicU32>>) {
    let counters: Vec<Arc<AtomicU32>> = scripts
        .iter()
        .map(|_| Arc::new(AtomicU32::new(0)))
        .collect();
    let providers = scripts
        .into_iter()
        .zip(&counters)
        .enumerate()
        .map(|(index, (script, calls))| {
            Provider::new(
                index,
                Scripted {
                    script,
                    calls: Arc::clone(calls),
                },
            )
        })
        .collect();
    let clock: Arc<dyn Clock> = Arc::clone(clock) as Arc<dyn Clock>;
    (Pool::new(providers, settings, clock), counters)
}

fn calls(counter: &AtomicU32) -> u32 {
    counter.load(Ordering::Relaxed)
}

/// Spec: SYNC 3.3 (the first T healthy providers asked; a value needs T votes; the next provider is not asked when
/// the first T agree)
#[tokio::test]
async fn the_first_threshold_providers_agree() {
    let same = |n| u8::try_from(n % 200).unwrap();
    let (pool, counters) = pool_of(
        vec![
            chain(100, 1_000, 90, same),
            chain(100, 1_000, 90, same),
            chain(100, 1_000, 90, same),
        ],
        settings(2),
    );
    assert_eq!(pool.agree_hash(7).await, Ok(B256::repeat_byte(7)));
    assert!(calls(&counters[0]) > 0 && calls(&counters[1]) > 0);
    assert_eq!(calls(&counters[2]), 0, "the third provider is not asked");
}

/// Spec: SYNC 3.3 (step 4: the next provider asked on a differing answer; step 5: the outvoted quarantined), 3.2 (a
/// quarantine over is health regained)
#[tokio::test(start_paused = true)]
async fn the_outvoted_are_quarantined_until_their_time() {
    let honest = |n| u8::try_from(n % 200).unwrap();
    let liar = |_| 0xaa;
    let (pool, counters) = pool_of(
        vec![
            chain(100, 1_000, 90, honest),
            chain(100, 1_000, 90, liar),
            chain(100, 1_000, 90, honest),
        ],
        settings(2),
    );
    assert_eq!(pool.agree_hash(7).await, Ok(B256::repeat_byte(7)));
    assert!(calls(&counters[2]) > 0, "the third provider broke the tie");
    let before = calls(&counters[1]);
    assert_eq!(pool.agree_hash(8).await, Ok(B256::repeat_byte(8)));
    assert_eq!(
        calls(&counters[1]),
        before,
        "the outvoted provider is quarantined"
    );
    tokio::time::advance(Duration::from_secs(61)).await;
    assert!(pool.agree_hash(9).await.is_ok());
    assert!(calls(&counters[1]) > before, "its quarantine is over");
}

/// Spec: SYNC 9 (`olobook_rpc_quarantined{provider}` 1 while quarantined, 0 once its quarantine is over, 1 again at a
/// later quarantine), 3.2 (a quarantine over is health regained), 3.3 step 5 (the outvoted quarantined)
#[tokio::test(start_paused = true)]
async fn the_quarantine_gauge_follows_each_quarantine() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let _local = metrics::set_default_local_recorder(&recorder);
    let quarantined = || {
        let series = "olobook_rpc_quarantined{chain=\"31337\",provider=\"1\"} ";
        (handle.render().lines()).find_map(|line| line.strip_prefix(series)?.parse::<f64>().ok())
    };
    let honest = |n| u8::try_from(n % 200).unwrap();
    let liar = |_| 0xaa;
    let (pool, _) = pool_of(
        vec![
            chain(100, 1_000, 90, honest),
            chain(100, 1_000, 90, liar),
            chain(100, 1_000, 90, honest),
        ],
        settings(2),
    );
    let pool = pool.labeled("31337");
    assert_eq!(pool.agree_hash(7).await, Ok(B256::repeat_byte(7)));
    assert_eq!(quarantined(), Some(1.0), "outvoted");
    tokio::time::advance(Duration::from_secs(61)).await;
    assert_eq!(pool.healthy(), vec![0, 1, 2]);
    assert_eq!(quarantined(), Some(0.0), "its quarantine is over");
    assert_eq!(pool.agree_hash(8).await, Ok(B256::repeat_byte(8)));
    assert_eq!(
        quarantined(),
        Some(1.0),
        "outvoted again: the later quarantine shows"
    );
}

/// Spec: SYNC 9 (`olobook_rpc_quarantined{provider}` set from the health of the pool that looks at its providers, at
/// each look: a value another pool left, dropped or not, is overwritten), 3.2
#[tokio::test(start_paused = true)]
async fn each_look_sets_every_providers_quarantine_gauge_from_its_pool() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let _local = metrics::set_default_local_recorder(&recorder);
    let quarantined = || {
        let series = "olobook_rpc_quarantined{chain=\"31337\",provider=\"1\"} ";
        (handle.render().lines()).find_map(|line| line.strip_prefix(series)?.parse::<f64>().ok())
    };
    let honest = |n| u8::try_from(n % 200).unwrap();
    let liar = |_| 0xaa;
    let scripts = || {
        vec![
            chain(100, 1_000, 90, honest),
            chain(100, 1_000, 90, liar),
            chain(100, 1_000, 90, honest),
        ]
    };
    let (quarantining, _) = pool_of(scripts(), settings(2));
    let quarantining = quarantining.labeled("31337");
    assert_eq!(quarantining.agree_hash(7).await, Ok(B256::repeat_byte(7)));
    assert_eq!(quarantined(), Some(1.0), "outvoted in the first pool");
    let (other, _) = pool_of(scripts(), settings(2));
    let other = other.labeled("31337");
    assert_eq!(other.healthy(), vec![0, 1, 2]);
    assert_eq!(quarantined(), Some(0.0), "healthy in the pool that looks");
    assert_eq!(quarantining.healthy(), vec![0, 2]);
    assert_eq!(quarantined(), Some(1.0), "still quarantined in the first");
}

/// Spec: SYNC 9 (`olobook_rpc_quarantined{provider}`: a follower that abandons its preparation sets every one of its
/// providers' to 0, and none is set again while it stays a follower), 7.8 (the successor's step 5)
#[tokio::test(start_paused = true)]
async fn a_retired_pool_sets_its_quarantine_gauges_to_0_and_no_look_sets_them_again() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let _local = metrics::set_default_local_recorder(&recorder);
    let gauges = || -> Vec<String> {
        let mut lines: Vec<String> = (handle.render().lines())
            .filter_map(|line| line.strip_prefix("olobook_rpc_quarantined{chain=\"31337\","))
            .map(str::to_owned)
            .collect();
        lines.sort();
        lines
    };
    let honest = |n| u8::try_from(n % 200).unwrap();
    let liar = |_| 0xaa;
    let (pool, _) = pool_of(
        vec![
            chain(100, 1_000, 90, honest),
            chain(100, 1_000, 90, liar),
            chain(100, 1_000, 90, honest),
        ],
        settings(2),
    );
    let pool = pool.labeled("31337");
    assert_eq!(pool.agree_hash(7).await, Ok(B256::repeat_byte(7)));
    let at = |values: [u8; 3]| -> Vec<String> {
        (0..3)
            .map(|index| format!("provider=\"{index}\"}} {}", values[index]))
            .collect()
    };
    assert_eq!(gauges(), at([0, 1, 0]), "outvoted");
    pool.retire();
    assert_eq!(gauges(), at([0, 0, 0]), "retired");
    assert_eq!(pool.healthy(), vec![0, 2], "its health unchanged");
    assert_eq!(
        gauges(),
        at([0, 0, 0]),
        "a look while quarantined sets none"
    );
    tokio::time::advance(Duration::from_secs(61)).await;
    assert_eq!(
        pool.agree_hash(8).await,
        Ok(B256::repeat_byte(8)),
        "it reads"
    );
    assert_eq!(gauges(), at([0, 0, 0]), "a later quarantine sets none");
}

/// Spec: SYNC 3.3 (step 6), 3.6 (no value with T votes from T answers: a disagreement; too few answers: the list ran
/// out)
#[tokio::test]
async fn no_agreement_is_a_disagreement_or_unavailable() {
    let (pool, _) = pool_of(
        vec![
            chain(100, 1_000, 90, |_| 1),
            chain(100, 1_000, 90, |_| 2),
            chain(100, 1_000, 90, |_| 3),
        ],
        settings(2),
    );
    assert!(matches!(
        pool.agree_hash(7).await,
        Err(AgreeError::Disagreement { .. })
    ));
    let dead: Box<Script> = Box::new(|_, _| Err((-32_601, "method not found")));
    let (pool, _) = pool_of(vec![chain(100, 1_000, 90, |_| 1), dead], settings(2));
    assert!(matches!(
        pool.agree_hash(7).await,
        Err(AgreeError::Unavailable { .. })
    ));
}

/// Spec: SYNC 3.2 (a provider is quarantined once its answers have been failed for 10 s by the wall clock, at least 3
/// of them, with none that was not failed in between; in either mode)
#[tokio::test]
async fn failed_answers_for_ten_seconds_quarantine() {
    let dead: Box<Script> = Box::new(|_, _| Err((-32_602, "invalid params")));
    let clock = Arc::new(ManualClock::new_for_test(1_000));
    let (pool, counters) = pool_with(
        vec![dead, chain(100, 1_000, 90, |_| 1)],
        settings(1),
        &clock,
    );
    for _ in 0..3 {
        assert_eq!(pool.agree_hash(7).await, Ok(B256::repeat_byte(1)));
    }
    clock.set_for_test(1_009);
    assert_eq!(pool.agree_hash(7).await, Ok(B256::repeat_byte(1)));
    assert_eq!(calls(&counters[0]), 4, "failing for 9 s: still asked");
    clock.set_for_test(1_010);
    assert_eq!(pool.agree_hash(7).await, Ok(B256::repeat_byte(1)));
    let before = calls(&counters[0]);
    assert_eq!(pool.agree_hash(7).await, Ok(B256::repeat_byte(1)));
    assert_eq!(
        calls(&counters[0]),
        before,
        "quarantined after 10 s of failures"
    );
}

/// Spec: SYNC 3.4 (with `finality` a depth, `Fz` is the round's head less it, its hash agreed), 3.3 step 5 (a read of the
/// finalized block being agreed touches a finalized block, whatever the latest `Fz`: a provider of another hash for it
/// is quarantined at once)
#[tokio::test]
async fn a_finalized_block_outvoted_on_is_quarantined_at_once() {
    let any = |n| u8::try_from(n % 200).unwrap();
    let other = |n| {
        if n == 95 {
            0xee
        } else {
            u8::try_from(n % 200).unwrap()
        }
    };
    let mut depth = settings(2);
    depth.finality = Finality::Depth(10);
    let (pool, _) = pool_of(
        vec![
            chain(105, 1_000, 0, any),
            chain(105, 1_000, 0, other),
            chain(105, 1_000, 0, any),
        ],
        depth,
    );
    assert_eq!(pool.finalized(100).await, Ok((90, B256::repeat_byte(90))));
    assert_eq!(pool.healthy(), vec![0, 1, 2]);
    // block 95, above the latest Fz (90), is the one being agreed as finalized
    assert_eq!(pool.finalized(105).await, Ok((95, B256::repeat_byte(95))));
    assert_eq!(pool.healthy(), vec![0, 2]);
}

/// Spec: SYNC 3.2 (an answer that did not fail starts the 10 s again, also in a read no value agreed on: too few
/// answers, 3.6)
#[tokio::test]
async fn an_answer_of_a_read_with_no_value_starts_the_time_again() {
    let calls = Arc::new(AtomicU32::new(0));
    let counted = Arc::clone(&calls);
    // the third read is answered, every other fails
    let flaky: Box<Script> = Box::new(move |_, _| {
        if counted.fetch_add(1, Ordering::Relaxed) == 2 {
            Ok(header(7, 1, 1_000))
        } else {
            Err((-32_602, "invalid params"))
        }
    });
    let dead: Box<Script> = Box::new(|_, _| Err((-32_602, "invalid params")));
    let clock = Arc::new(ManualClock::new_for_test(1_000));
    let (pool, _) = pool_with(vec![flaky, dead], settings(2), &clock);
    for now in [1_000, 1_004, 1_006, 1_010] {
        clock.set_for_test(now);
        assert!(matches!(
            pool.agree_hash(7).await,
            Err(AgreeError::Unavailable { .. })
        ));
    }
    assert!(pool.healthy().contains(&0), "failing since 1010 only");
}

/// Spec: SYNC 3.2 (an answer that did not fail in between starts the 10 s again)
#[tokio::test]
async fn an_answer_between_failures_starts_the_time_again() {
    let flaky = Arc::new(AtomicU32::new(0));
    let asked = Arc::clone(&flaky);
    let script: Box<Script> = Box::new(move |_, _| {
        // the fourth answer is good, every other fails
        if asked.fetch_add(1, Ordering::Relaxed) == 3 {
            Ok(header(7, 1, 1_000))
        } else {
            Err((-32_602, "invalid params"))
        }
    });
    let clock = Arc::new(ManualClock::new_for_test(1_000));
    let (pool, counters) = pool_with(
        vec![script, chain(100, 1_000, 90, |_| 1)],
        settings(1),
        &clock,
    );
    for now in [1_000, 1_004, 1_008, 1_009, 1_012, 1_016, 1_017] {
        clock.set_for_test(now);
        assert_eq!(pool.agree_hash(7).await, Ok(B256::repeat_byte(1)));
    }
    assert_eq!(
        calls(&counters[0]),
        7,
        "failing since 1012 only: still asked"
    );
}

/// Spec: SYNC 2.2, 3.3 (a provider's split error stops the round: the range sizer refetches the range in parts)
#[tokio::test]
async fn a_split_stops_the_round() {
    let too_big: Box<Script> =
        Box::new(|_, _| Err((-32_005, "query returned more than 10000 results")));
    let (pool, _) = pool_of(vec![too_big, chain(100, 1_000, 90, |_| 1)], settings(2));
    let read = pool
        .agree(Read::at("logs", 1), |provider| {
            Box::pin(async move {
                let filter = super::super::calls::LogFilter {
                    addresses: Vec::new(),
                    topics: Vec::new(),
                };
                let blocks = super::super::calls::LogBlocks::Range(1, 2);
                let logs = with_retries("eth_getLogs", || provider.logs(blocks, &filter)).await?;
                let bytes = normalize::logs(std::slice::from_ref(&logs));
                Ok((logs, bytes))
            })
        })
        .await;
    assert_eq!(read.err(), Some(AgreeError::Split { hint: None }));
}

/// Spec: SYNC 3.3 (step 1: H is the lowest of the first T healthy providers' heads), 3.2 (a head older than
/// max_head_age_secs, or more than max_head_lag_blocks behind the highest, is quarantined)
#[tokio::test]
async fn the_head_is_the_lowest_of_the_first_threshold() {
    let any = |n| u8::try_from(n % 200).unwrap();
    let (pool, _) = pool_of(
        vec![
            chain(100, 990, 90, any),
            chain(98, 990, 90, any),
            chain(105, 990, 90, any),
        ],
        settings(2),
    );
    assert_eq!(pool.head().await, Ok(98));
    let (pool, counters) = pool_of(
        vec![
            chain(100, 500, 90, any), // 500 s old at 1,000: stale
            chain(30, 990, 20, any),  // 75 behind 105: lagging
            chain(105, 990, 90, any),
            chain(101, 990, 90, any),
        ],
        settings(2),
    );
    assert_eq!(pool.head().await, Ok(101));
    let (stale, lagging) = (calls(&counters[0]), calls(&counters[1]));
    assert_eq!(pool.head().await, Ok(101));
    assert_eq!(
        (calls(&counters[0]), calls(&counters[1])),
        (stale, lagging),
        "both quarantined"
    );
}

/// Spec: SYNC 3.4 (Fz the lowest finalized number among the agreeing providers, whose hash they all give; a provider
/// without the tag gives its latest less 64; Fz never moves back; with a depth d, Fz = H − d)
#[tokio::test]
async fn the_finalized_block_is_the_lowest_and_never_moves_back() {
    let any = |n| u8::try_from(n % 200).unwrap();
    let (pool, _) = pool_of(
        vec![chain(100, 990, 90, any), chain(100, 990, 88, any)],
        settings(2),
    );
    assert_eq!(pool.finalized(100).await, Ok((88, B256::repeat_byte(88))));
    let no_tag: Box<Script> = Box::new(move |method, params| {
        if method == "eth_getBlockByNumber" && params[0] == "finalized" {
            Err((-32_602, "invalid block tag"))
        } else {
            chain(200, 990, 0, any)(method, params)
        }
    });
    let (pool, _) = pool_of(vec![no_tag, chain(200, 990, 150, any)], settings(2));
    assert_eq!(pool.finalized(200).await, Ok((136, B256::repeat_byte(136))));
    let (pool, _) = pool_of(
        vec![
            chain(100, 990, 90, any),
            chain(100, 990, 90, |n| u8::try_from(n % 200).unwrap() ^ 1),
        ],
        settings(2),
    );
    assert!(matches!(
        pool.finalized(100).await,
        Err(AgreeError::Disagreement { .. })
    ));

    let moving = Arc::new(AtomicU32::new(90));
    let seen = Arc::clone(&moving);
    let script: Box<Script> = Box::new(move |method, params| {
        let finalized = u64::from(seen.load(Ordering::Relaxed));
        chain(100, 990, finalized, any)(method, params)
    });
    let (pool, _) = pool_of(vec![script], settings(1));
    assert_eq!(pool.finalized(100).await, Ok((90, B256::repeat_byte(90))));
    moving.store(80, Ordering::Relaxed);
    assert_eq!(
        pool.finalized(100).await,
        Ok((90, B256::repeat_byte(90))),
        "never back"
    );

    let mut depth = settings(1);
    depth.finality = Finality::Depth(10);
    let (pool, _) = pool_of(vec![chain(100, 990, 0, any)], depth);
    assert_eq!(pool.finalized(100).await, Ok((90, B256::repeat_byte(90))));
}

/// Spec: SYNC 2.4, 3.2 (a provider of another chain id is quarantined until the process restarts)
#[tokio::test(start_paused = true)]
async fn another_chain_is_quarantined_for_good() {
    let any = |n| u8::try_from(n % 200).unwrap();
    let other: Box<Script> = Box::new(move |method, params| {
        if method == "eth_chainId" {
            Ok(json!("0x1"))
        } else {
            chain(100, 990, 90, any)(method, params)
        }
    });
    let (pool, counters) = pool_of(vec![other, chain(100, 990, 90, any)], settings(1));
    assert_eq!(pool.check_chain_id(31_337).await, Ok(()));
    tokio::time::advance(Duration::from_secs(3_600)).await;
    let before = calls(&counters[0]);
    assert!(pool.agree_hash(7).await.is_ok());
    assert_eq!(calls(&counters[0]), before);
}

/// Spec: SYNC 10.3 (the head poll), 3.3 step 4 (an answer that failed gives way to the next healthy provider; the read
/// fails only when the healthy providers run out)
#[tokio::test]
async fn a_head_poll_answer_that_fails_gives_way_to_the_next_provider() {
    let failing: Box<Script> = Box::new(|_, _| Err((-32_601, "method not found")));
    let (pool, _) = pool_of(
        vec![
            failing,
            chain(20, 1_000, 10, |_| 1),
            chain(20, 1_000, 10, |_| 1),
        ],
        settings(2),
    );
    let latest = pool.latest().await.unwrap();
    let asked: Vec<usize> = latest.iter().map(|(index, _)| *index).collect();
    assert_eq!(asked, vec![1, 2]);
    let failing: Box<Script> = Box::new(|_, _| Err((-32_601, "method not found")));
    let (alone, _) = pool_of(vec![failing, chain(20, 1_000, 10, |_| 1)], settings(2));
    assert!(matches!(
        alone.latest().await,
        Err(AgreeError::Unavailable { .. })
    ));
    // it counts as any failed answer: three over 10 s quarantine its provider (3.2)
    let failing: Box<Script> = Box::new(|_, _| Err((-32_601, "method not found")));
    let clock = Arc::new(ManualClock::new_for_test(1_000));
    let answers = || chain(20, 1_000, 10, |_| 1);
    let (pool, _) = pool_with(vec![failing, answers(), answers()], settings(2), &clock);
    for now in [1_000, 1_005, 1_010] {
        assert_eq!(pool.healthy(), vec![0, 1, 2]);
        clock.set_for_test(now);
        pool.latest().await.unwrap();
    }
    assert_eq!(pool.healthy(), vec![1, 2]);
}

/// Spec: SYNC 10.3 (No WebSocket: the head poll asks the first T healthy providers for their latest header), 3.2 (its
/// answers are checked as a round's head read is: one more than `max_head_lag_blocks` below the highest among those
/// asked quarantines its provider, one exactly that far below does not), 3.3 step 4 (and gives way to the next healthy
/// provider)
#[tokio::test]
async fn a_head_poll_answer_far_behind_quarantines_its_provider() {
    let (pool, counters) = pool_of(
        vec![
            chain(200, 1_000, 150, |_| 1),
            chain(135, 1_000, 90, |_| 1),
            chain(136, 1_000, 90, |_| 1),
        ],
        settings(2),
    );
    let latest = pool.latest().await.unwrap();
    let asked: Vec<usize> = latest.iter().map(|(index, _)| *index).collect();
    assert_eq!(asked, vec![0, 2], "65 behind gives way; 64 behind is kept");
    let before = calls(&counters[1]);
    pool.latest().await.unwrap();
    assert_eq!(
        calls(&counters[1]),
        before,
        "the lagging provider is quarantined"
    );
}

/// Spec: SYNC 3.4 (in the live mode `Fz` is read from the first T healthy providers at once), 3.2 (a provider whose
/// finalized block is more than `max_head_lag_blocks` below the highest among those asked is quarantined), 3.3 step 4
/// (and gives way to the next healthy provider, whose answer counts: `Fz` is the lowest of the T kept)
#[tokio::test]
async fn a_lagging_finalized_block_quarantines_its_provider() {
    let (pool, counters) = pool_of(
        vec![
            chain(200, 1_000, 150, |_| 1),
            chain(200, 1_000, 80, |_| 1),
            chain(200, 1_000, 140, |_| 1),
        ],
        settings(2),
    );
    // the T providers kept are the first and the third, whose finalized block, 140, is the lowest of theirs: the third
    // was asked for its finalized block once the second gave way
    assert_eq!(
        pool.finalized_live(FinalityTag::Finalized, |_| None).await,
        Ok((140, B256::repeat_byte(1)))
    );
    let asked = calls(&counters[1]);
    assert_eq!(
        pool.finalized_live(FinalityTag::Finalized, |_| None).await,
        Ok((140, B256::repeat_byte(1)))
    );
    assert_eq!(
        calls(&counters[1]),
        asked,
        "the lagging provider is quarantined"
    );
}

/// Spec: SYNC 9 (a block's way to the API starts at the first notice of its number: a head read of a round, before
/// any agreement)
#[tokio::test]
async fn a_rounds_head_read_starts_the_blocks_clock() {
    let (pool, _) = pool_of(vec![chain(100, 1_000, 90, |_| 1)], settings(1));
    let pool = pool.labeled("clock-test");
    assert_eq!(crate::metrics::first_seen("clock-test", 100), None);
    pool.head().await.unwrap();
    assert!(crate::metrics::first_seen("clock-test", 100).is_some());
}

/// Spec: SYNC 3.2 (a provider is healthy unless quarantined: the healthy providers in list order, another chain's left
/// out)
#[tokio::test]
async fn the_healthy_providers_are_listed_in_order() {
    let other: Box<Script> = Box::new(|method, _| match method {
        "eth_chainId" => Ok(json!("0x1")),
        _ => Err((-32_601, "method not found")),
    });
    let (pool, _) = pool_of(
        vec![
            chain(100, 1_000, 90, |_| 1),
            other,
            chain(100, 1_000, 90, |_| 1),
        ],
        settings(1),
    );
    assert_eq!(pool.healthy(), vec![0, 1, 2]);
    pool.check_chain_id(31_337).await.unwrap();
    assert_eq!(pool.healthy(), vec![0, 2]);
}

/// Spec: SYNC 3.4 (in the live mode `Fz`'s hash is agreed as a block's: a provider that fails gives way to the next
/// healthy one, 3.3 step 4)
#[tokio::test]
async fn a_live_fz_whose_hash_one_provider_fails_asks_the_next() {
    let missing: Box<Script> = Box::new(|method, params| match (method, params[0].as_str()) {
        ("eth_getBlockByNumber", Some("finalized")) => Ok(header(150, 1, 1_000)),
        ("eth_getBlockByNumber", _) => Err((-32_601, "method not found")),
        _ => Err((-32_601, "method not found")),
    });
    let (pool, _) = pool_of(
        vec![
            missing,
            chain(200, 1_000, 150, |_| 1),
            chain(200, 1_000, 150, |_| 1),
        ],
        settings(2),
    );
    assert_eq!(
        pool.finalized_live(FinalityTag::Finalized, |_| None).await,
        Ok((150, B256::repeat_byte(1)))
    );
}

/// Spec: SYNC 3.4 (in the live mode, when the journal has the hash each of the T providers named at its number, the
/// lowest of their blocks is an ancestor of the others and is `Fz` with no other request; otherwise, a block of another
/// chain or one the journal does not reach, its hash is agreed as a block's)
#[tokio::test]
async fn a_live_fz_the_journal_holds_is_asked_for_once() {
    let ours = |number: u64| B256::repeat_byte(u8::try_from(number).unwrap());
    let providers = || {
        vec![
            chain(200, 1_000, 150, |number| u8::try_from(number).unwrap()),
            chain(200, 1_000, 148, |number| u8::try_from(number).unwrap()),
        ]
    };
    let journal = |last: u64| move |number: u64| (number <= last).then(|| ours(number));
    let other = |number: u64| {
        Some(if number == 150 {
            B256::ZERO
        } else {
            ours(number)
        })
    };
    for (what, held, asked) in [
        (
            "both on the journal",
            &journal(160) as &dyn Fn(u64) -> Option<B256>,
            1,
        ),
        ("one above the cursor", &journal(149), 2),
        ("one on another hash", &other, 2),
    ] {
        let (pool, counters) = pool_of(providers(), settings(2));
        assert_eq!(
            pool.finalized_live(FinalityTag::Finalized, held).await,
            Ok((148, ours(148))),
            "{what}"
        );
        assert_eq!(
            [calls(&counters[0]), calls(&counters[1])],
            [asked, asked],
            "{what}"
        );
    }
}

/// Spec: SYNC 3.2 (failed answers for 10 s, at least 3 of them, with none that did not fail in between, quarantine a
/// provider), 3.4 (an `Fz` by tag that the journal holds is an answer that did not fail)
#[tokio::test]
async fn an_fz_the_journal_holds_ends_a_providers_failures() {
    let clock = Arc::new(ManualClock::new_for_test(1_000));
    let (pool, _) = pool_with(vec![chain(200, 1_000, 150, |_| 1)], settings(1), &clock);
    pool.answered(0, true, "a read");
    pool.answered(0, true, "a read");
    let held = |_| Some(B256::repeat_byte(1));
    let read = pool.finalized_live(FinalityTag::Finalized, held).await;
    assert_eq!(read, Ok((150, B256::repeat_byte(1))));
    clock.set_for_test(1_010);
    pool.answered(0, true, "a read");
    assert_eq!(pool.healthy(), vec![0]);
}

/// Spec: SYNC 3.2 ("A provider nothing else asks": a healthy provider none of whose answers was judged since the last
/// look is asked for its latest block; one more than `max_head_lag_blocks` below the deployment's cursor quarantines
/// it; one that something else asked, or that is quarantined, is not asked; the look's own ask is not something else)
#[tokio::test]
async fn a_provider_nothing_else_asked_is_asked_for_its_latest_block() {
    // `max_head_lag_blocks` is 64
    let (pool, counters) = pool_of(
        vec![
            chain(200, 1_000, 150, |_| 1),
            chain(136, 1_000, 150, |_| 1),
            chain(135, 1_000, 150, |_| 1),
        ],
        settings(2),
    );
    let asked = || [0, 1, 2].map(|index| calls(&counters[index]));
    pool.answered(0, false, "a read");
    pool.ask_the_quiet(200).await;
    assert_eq!(asked(), [0, 1, 1], "0 was heard");
    assert_eq!(pool.healthy(), vec![0, 1], "2 is 65 blocks behind");
    pool.ask_the_quiet(200).await;
    assert_eq!(asked(), [1, 2, 1], "each once a look, 2 quarantined");
}

/// Spec: SYNC 3.2 (in the live mode a latest block is held against other blocks, never against the clock: a chain that
/// gives no block for longer than `max_head_age_secs` quarantines no provider, neither one nothing else asks nor one
/// the head poll asks), 10.3 (No WebSocket: the head poll asks the first `T` healthy providers)
#[tokio::test]
async fn a_chain_that_stands_still_quarantines_no_provider() {
    // the clock is at 1,000 and `max_head_age_secs` 120
    let old = || chain(200, 1, 150, |_| 1);
    let (pool, _) = pool_of(vec![old(), old(), old()], settings(2));
    for _ in 0..3 {
        pool.ask_the_quiet(200).await;
        let latest = pool.latest().await.unwrap();
        let asked: Vec<usize> = latest.iter().map(|(index, _)| *index).collect();
        assert_eq!((asked, pool.healthy()), (vec![0, 1], vec![0, 1, 2]));
    }
}

#[path = "agree_delay_tests.rs"]
mod delay;

#[path = "agree_fz_tests.rs"]
mod fz;
