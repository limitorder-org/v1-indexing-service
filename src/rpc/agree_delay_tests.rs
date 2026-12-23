//! Tests that a provider's health never depends on another's delay (SYNC.md 3.2): one provider whose calls are retried
//! for a while on tokio's paused clock, the others answering at once, the wall clock moving with it.

use super::super::{Hedging, Joint};
use super::*;

/// These reads' values have no block to dispute (SYNC.md 3.3 step 5's log).
impl Disputed for () {}

/// The wall clock of these tests, moving with tokio's: 1,000 at the start.
struct Moving(Instant);

impl Clock for Moving {
    fn unix_now(&self) -> u64 {
        1_000 + self.0.elapsed().as_secs()
    }
}

fn moving() -> Arc<Moving> {
    Arc::new(Moving(Instant::now()))
}

/// CONFIG.md 3.5's bounds on Robinhood Chain: a head 30 s old at most, 100 blocks behind at most.
fn bounds(threshold: usize) -> Settings {
    Settings {
        quarantine: Duration::from_secs(600),
        max_head_age: 30,
        max_head_lag: 100,
        ..settings(threshold)
    }
}

fn hash(n: u64) -> u8 {
    u8::try_from(n % 200).unwrap()
}

/// A provider whose latest block is `age` seconds old whenever it answers, its chain making `rate` blocks a second
/// from block 1,000 at the start, its finalized block 50 lower.
fn running(clock: &Arc<Moving>, rate: u64, age: u64) -> Box<Script> {
    let clock = Arc::clone(clock);
    Box::new(move |method, params| {
        let now = clock.unix_now();
        let head = 1_000 + rate * (now - 1_000);
        chain(head, now - age, head - 50, hash)(method, params)
    })
}

/// A provider that cannot be reached: every call retried, 8 times, for at least 15 s (SYNC.md 2.5).
fn dead() -> Box<Script> {
    Box::new(|_, _| Err((-32_000, "service unavailable")))
}

/// `script`, not reached for its first 12 s: its calls are retried, then answered.
fn late(clock: &Arc<Moving>, script: Box<Script>) -> Box<Script> {
    let clock = Arc::clone(clock);
    Box::new(move |method, params| {
        if clock.unix_now() < 1_012 {
            Err((-32_000, "service unavailable"))
        } else {
            script(method, params)
        }
    })
}

/// `script` for its first second; every later call fails, not retried (SYNC.md 2.5, `fatal`).
fn failing_later(clock: &Arc<Moving>, script: Box<Script>) -> Box<Script> {
    let clock = Arc::clone(clock);
    Box::new(move |method, params| {
        if clock.unix_now() > 1_000 {
            Err((-32_602, "invalid params"))
        } else {
            script(method, params)
        }
    })
}

fn indices(latest: &[(usize, Header)]) -> Vec<usize> {
    latest.iter().map(|(index, _)| *index).collect()
}

/// Spec: SYNC 3.2 (a provider's latest block is aged when its answer arrives: one 20 s old then, of 30 at most, is not
/// stale because another provider took 15 s or more to fail), 3.3 (step 1), 10.3 (the head poll checked as a round's
/// head read)
#[tokio::test(start_paused = true)]
async fn a_dead_provider_does_not_age_the_others_heads() {
    let clock = moving();
    let scripts = || vec![running(&clock, 0, 20), dead(), running(&clock, 0, 20)];
    let (pool, _) = pool_with(scripts(), bounds(2), &clock);
    assert_eq!(pool.head().await, Ok(1_000));
    assert!(clock.unix_now() >= 1_015, "the dead one was waited for");
    assert_eq!(pool.healthy(), vec![0, 1, 2], "a round's head");

    let (pool, _) = pool_with(scripts(), bounds(2), &clock);
    assert_eq!(indices(&pool.latest().await.unwrap()), vec![0, 2]);
    assert_eq!(pool.healthy(), vec![0, 1, 2], "the head poll");

    // one provider to agree, the other dead
    let scripts = vec![running(&clock, 0, 20), dead()];
    let (pool, _) = pool_with(scripts, bounds(1), &clock);
    assert_eq!(pool.head().await, Ok(1_000));
    assert_eq!(pool.healthy(), vec![0, 1]);
}

/// Spec: SYNC 3.2 (a provider whose latest block is more than `max_head_age_secs` old when its answer arrives is
/// quarantined, whatever another's delay: 31 s of 30), 10.3
#[tokio::test(start_paused = true)]
async fn a_stale_head_beside_a_dead_provider_is_quarantined() {
    let clock = moving();
    let scripts = || vec![running(&clock, 0, 31), dead(), running(&clock, 0, 30)];
    let (pool, _) = pool_with(scripts(), bounds(1), &clock);
    assert_eq!(pool.head().await, Ok(1_000));
    assert_eq!(pool.healthy(), vec![1, 2], "a round's head");

    let (pool, _) = pool_with(scripts(), bounds(1), &clock);
    assert_eq!(indices(&pool.latest().await.unwrap()), vec![2]);
    assert_eq!(pool.healthy(), vec![1, 2], "the head poll");
}

/// Spec: SYNC 3.2 (a provider that seems more than `max_head_lag_blocks` behind is asked again once the answers it is
/// compared with have arrived: one 120 blocks or more below an answer 12 s or more later, on a chain of 10 blocks a
/// second, is not behind, and its second answer counts), 3.3 (step 1), 3.4, 10.3
#[tokio::test(start_paused = true)]
async fn a_slow_provider_does_not_make_the_others_lag() {
    let pool = || {
        let clock = moving();
        let slow = late(&clock, running(&clock, 10, 1));
        pool_with(vec![running(&clock, 10, 1), slow], bounds(2), &clock).0
    };
    let round = pool();
    let head = round.head().await.unwrap();
    assert!(head >= 1_120, "both after 12 s: {head}");
    assert_eq!(round.healthy(), vec![0, 1], "a round's head");

    let poll = pool();
    let latest = poll.latest().await.unwrap();
    assert_eq!(indices(&latest), vec![0, 1]);
    for (index, header) in &latest {
        let number = header.number.to::<u64>();
        assert!(number >= 1_120, "provider {index} after 12 s: {number}");
    }
    assert_eq!(poll.healthy(), vec![0, 1], "the head poll");

    let live = pool();
    let (finalized, _) = live.finalized_live(None).await.unwrap();
    assert!(finalized >= 1_070, "both after 12 s: {finalized}");
    assert_eq!(live.healthy(), vec![0, 1], "the live mode's Fz");
}

/// Spec: SYNC 3.2 (a provider asked again whose second answer is still more than `max_head_lag_blocks` behind is
/// quarantined), 3.3 (step 4), 3.4, 10.3
#[tokio::test(start_paused = true)]
async fn a_provider_still_behind_when_asked_again_is_quarantined() {
    // the first stays at block 1,000, its blocks recent
    let pool = |threshold| {
        let clock = moving();
        let slow = late(&clock, running(&clock, 10, 1));
        let scripts = vec![running(&clock, 0, 1), slow, running(&clock, 10, 1)];
        pool_with(scripts, bounds(threshold), &clock).0
    };
    let round = pool(1);
    let head = round.head().await.unwrap();
    assert!(head >= 1_120, "not the first's: {head}");
    assert_eq!(round.healthy(), vec![1, 2], "a round's head");

    let poll = pool(2);
    assert_eq!(indices(&poll.latest().await.unwrap()), vec![1, 2]);
    assert_eq!(poll.healthy(), vec![1, 2], "the head poll");

    let live = pool(2);
    let (finalized, _) = live.finalized_live(None).await.unwrap();
    assert!(finalized >= 1_070, "not the first's: {finalized}");
    assert_eq!(live.healthy(), vec![1, 2], "the live mode's Fz");
}

/// Spec: SYNC 3.2 (a provider asked again that does not answer has failed: it gives way, and is not quarantined as
/// behind), 3.3 (step 4), 3.4, 10.3
#[tokio::test(start_paused = true)]
async fn a_provider_that_fails_when_asked_again_gives_way() {
    let pool = |threshold| {
        let clock = moving();
        let first = failing_later(&clock, running(&clock, 10, 1));
        let slow = late(&clock, running(&clock, 10, 1));
        let scripts = vec![first, slow, running(&clock, 10, 1)];
        pool_with(scripts, bounds(threshold), &clock).0
    };
    let round = pool(1);
    // the third answered at the start too, and answers again
    let head = round.head().await.unwrap();
    assert!(head >= 1_120, "not the first's: {head}");
    assert_eq!(round.healthy(), vec![0, 1, 2], "a round's head");

    let poll = pool(2);
    assert_eq!(indices(&poll.latest().await.unwrap()), vec![1, 2]);
    assert_eq!(poll.healthy(), vec![0, 1, 2], "the head poll");

    let live = pool(2);
    let (finalized, _) = live.finalized_live(None).await.unwrap();
    assert!(finalized >= 1_070, "not the first's: {finalized}");
    assert_eq!(live.healthy(), vec![0, 1, 2], "the live mode's Fz");
}

type Read = for<'a> fn(&'a Pool<Scripted>) -> BoxFuture<'a, ()>;

/// One read by each way of asking several providers at once.
const READS: [(&str, Read); 5] = [
    ("agree", |pool| {
        Box::pin(async move {
            pool.agree_hash(7).await.ok();
        })
    }),
    ("agree_each", |pool| {
        Box::pin(async move {
            let read = Joint {
                name: "the header of block 7".to_owned(),
                lowest: Some(7),
                calls: vec![("eth_getBlockByNumber", json!(["0x7", false]))],
            };
            let decode = |_: usize, values: Vec<Value>| Ok(((), json!(values).to_string().into()));
            pool.agree_each(&[read], &decode, None).await.ok();
        })
    }),
    ("agree_hedged", |pool| {
        Box::pin(async move {
            let hedging = Hedging {
                view: tokio::sync::watch::channel(()).1,
                named: |(): &(), _| false,
                delay: None,
                counted: false,
            };
            pool.agree_hedged(
                crate::rpc::agree::Read::at("the header of block 7", 7),
                |provider, _| {
                    Box::pin(async move {
                        let header = with_retries("eth_getBlockByNumber", || {
                            provider.header(BlockTag::Number(7))
                        })
                        .await?;
                        Ok(((), normalize::headers(&[header])))
                    })
                },
                hedging,
            )
            .await
            .ok();
        })
    }),
    ("the finalized block's hash", |pool| {
        Box::pin(async move {
            pool.finalized(100).await.ok();
        })
    }),
    ("the chain id", |pool| {
        Box::pin(async move {
            pool.check_chain_id(31_337).await.ok();
        })
    }),
];

/// Spec: SYNC 3.2 (answers failed for 10 s, at least 3 of them, quarantine their provider; each counts when it arrives:
/// three within one second do not add up to 10 s because another provider took 12 s or more to answer the third read; a
/// fourth, 12 s after the first, does)
#[tokio::test(start_paused = true)]
async fn a_failed_answer_counts_when_it_arrives() {
    for (read, ask) in READS {
        let clock = moving();
        // its finalized block's number, for the read of its hash; every other call fails at once
        let failing: Box<Script> = Box::new(|method, params| match params[0].as_str() {
            Some("finalized") if method == "eth_getBlockByNumber" => Ok(header(90, 90, 999)),
            Some(_) | None => Err((-32_602, "invalid params")),
        });
        let slow = Arc::new(AtomicBool::new(false));
        let delayed = late(&clock, running(&clock, 0, 1));
        let quick = running(&clock, 0, 1);
        let slowed = Arc::clone(&slow);
        let second: Box<Script> = Box::new(move |method, params| {
            // the numbers come first, one provider at a time: only the hash is slow
            if slowed.load(Ordering::Relaxed) && params[0] != "finalized" {
                delayed(method, params)
            } else {
                quick(method, params)
            }
        });
        let scripts = vec![failing, second, running(&clock, 0, 1)];
        let (pool, _) = pool_with(scripts, bounds(2), &clock);
        ask(&pool).await;
        ask(&pool).await;
        slow.store(true, Ordering::Relaxed);
        ask(&pool).await;
        assert!(clock.unix_now() >= 1_012, "{read}: the slow one waited for");
        assert!(
            pool.healthy().contains(&0),
            "{read}: 3 failures in a second"
        );
        ask(&pool).await;
        assert!(
            !pool.healthy().contains(&0),
            "{read}: 12 s after the first failure"
        );
    }
}
