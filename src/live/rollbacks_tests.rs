//! Tests of the rollback handler (SYNC.md 10.5, 10.3) against a scripted chain of headers.

use super::*;
use crate::clock::Clock;
use crate::config::{Finality, FinalityTag};
use crate::rpc::agree::Settings;
use crate::rpc::{Provider, TransportError};
use crate::test_support::ManualClock;
use serde_json::{Value, json};
use std::sync::Mutex;
use std::time::Duration;

/// A provider whose block `n` has the hash byte of `chain(n)`, none past `head`; it counts its requests.
struct Chain {
    head: u64,
    byte: fn(u64) -> u8,
    posts: Mutex<u32>,
}

impl RpcTransport for Arc<Chain> {
    async fn post(&self, body: Vec<u8>) -> Result<Vec<u8>, TransportError> {
        *self.posts.lock().unwrap() += 1;
        let request: Value = serde_json::from_slice(&body).unwrap();
        let answer = |request: &Value| {
            let number = request["params"][0].as_str().unwrap();
            let n = u64::from_str_radix(number.trim_start_matches("0x"), 16).unwrap();
            let header = (n <= self.head).then(|| {
                json!({ "number": number, "hash": B256::repeat_byte((self.byte)(n)),
                        "parentHash": B256::ZERO, "timestamp": "0x1" })
            });
            json!({ "jsonrpc": "2.0", "id": request["id"], "result": header })
        };
        let response = match &request {
            Value::Array(batch) => Value::Array(batch.iter().map(answer).collect()),
            single => answer(single),
        };
        Ok(serde_json::to_vec(&response).unwrap())
    }
}

fn pool(chain: &Arc<Chain>) -> Pool<Arc<Chain>> {
    let settings = Settings {
        threshold: 1,
        quarantine: Duration::from_secs(60),
        max_head_age: u64::MAX,
        max_head_lag: u64::MAX,
        finality: Finality::Tag(FinalityTag::Finalized),
    };
    Pool::new(
        vec![Provider::new(0, Arc::clone(chain))],
        settings,
        Arc::new(ManualClock::new_for_test(1_000)),
    )
}

/// The deployment's journal: `fc` and the tail up to `cursor`, block `n` with the hash byte `n`.
fn journal(fc: u64, cursor: u64) -> Journal {
    let byte = |n: u64| B256::repeat_byte(u8::try_from(n).unwrap());
    Journal {
        confirmed: (fc, byte(fc)),
        tail: (fc + 1..=cursor).map(|n| (n, byte(n))).collect(),
    }
}

fn chain(head: u64, byte: fn(u64) -> u8) -> Arc<Chain> {
    Arc::new(Chain {
        head,
        byte,
        posts: Mutex::new(0),
    })
}

fn posts(chain: &Chain) -> u32 {
    *chain.posts.lock().unwrap()
}

/// Spec: SYNC 10.5 (the headers of the cursor block and the 15 below it in one batch; from the cursor down, the first
/// number whose agreed hash is the deployment's is the fork point; else the next 16 below)
#[tokio::test]
async fn the_fork_point_is_the_first_block_down_from_the_cursor_on_the_chain() {
    let near = chain(40, |n| {
        if n > 35 {
            0xf0
        } else {
            u8::try_from(n).unwrap()
        }
    });
    let found = fork(&pool(&near), &journal(10, 40)).await.unwrap();
    assert_eq!(
        found,
        Fork::At(RollBackTo {
            to: 35,
            hash: B256::repeat_byte(35)
        })
    );
    assert_eq!(posts(&near), 1, "one batch");
    let deeper = chain(40, |n| {
        if n > 20 {
            0xf0
        } else {
            u8::try_from(n).unwrap()
        }
    });
    let found = fork(&pool(&deeper), &journal(10, 40)).await.unwrap();
    assert_eq!(
        found,
        Fork::At(RollBackTo {
            to: 20,
            hash: B256::repeat_byte(20)
        })
    );
    assert_eq!(posts(&deeper), 2, "the 16 below too");
}

/// Spec: SYNC 10.5 (No fork: when every hash read is the deployment's, nothing rolls back)
#[tokio::test]
async fn every_hash_ours_is_no_fork() {
    let same = chain(40, |n| u8::try_from(n).unwrap());
    assert_eq!(
        fork(&pool(&same), &journal(10, 30)).await.unwrap(),
        Fork::None
    );
}

/// Spec: SYNC 10.5 (when no tail block is on the chain, the chain's hash at fc decides: fc's, Y = fc; another, a
/// reorg deeper than finality, 4.4)
#[tokio::test]
async fn no_tail_block_on_the_chain_rolls_back_to_fc_or_is_deep() {
    let tail_gone = chain(30, |n| {
        if n > 10 {
            0xf0
        } else {
            u8::try_from(n).unwrap()
        }
    });
    assert_eq!(
        fork(&pool(&tail_gone), &journal(10, 30)).await.unwrap(),
        Fork::At(RollBackTo {
            to: 10,
            hash: B256::repeat_byte(10)
        })
    );
    let fc_gone = chain(30, |_| 0xf0);
    assert_eq!(
        fork(&pool(&fc_gone), &journal(10, 30)).await.unwrap(),
        Fork::Deep {
            confirmed: (10, B256::repeat_byte(10))
        }
    );
}

/// Spec: SYNC 10.5 (when there is no tail block to read, the cursor `fc`, the chain's hash at `fc` is compared with
/// `chain_cursor.finalized_hash` at once: another, a reorg deeper than finality, 4.4; `fc`'s, nothing rolls back; none,
/// too few answers, not 4.4)
#[tokio::test]
async fn with_no_tail_the_chains_hash_at_fc_is_compared_at_once() {
    let fc_gone = chain(30, |_| 0xf0);
    assert_eq!(
        fork(&pool(&fc_gone), &journal(30, 30)).await.unwrap(),
        Fork::Deep {
            confirmed: (30, B256::repeat_byte(30))
        }
    );
    assert_eq!(posts(&fc_gone), 1, "fc's header alone");
    let same = chain(31, |n| u8::try_from(n).unwrap());
    assert_eq!(
        fork(&pool(&same), &journal(30, 30)).await.unwrap(),
        Fork::None
    );
    let none = chain(20, |n| u8::try_from(n).unwrap());
    let error = fork(&pool(&none), &journal(30, 30)).await.unwrap_err();
    assert!(
        matches!(error, AgreeError::Unavailable { .. }),
        "a chain with no block at fc is too few answers, not a deep reorg"
    );
}

/// Spec: SYNC 10.5 (Check: a number the chain has no header for is no evidence; headers on other hashes are, and the
/// first header below them that is the deployment's is the fork point)
#[tokio::test]
async fn a_shorter_chain_forks_below_its_head() {
    let shorter = chain(25, |n| {
        if n > 22 {
            0xf0
        } else {
            u8::try_from(n).unwrap()
        }
    });
    assert_eq!(
        fork(&pool(&shorter), &journal(10, 30)).await.unwrap(),
        Fork::At(RollBackTo {
            to: 22,
            hash: B256::repeat_byte(22)
        })
    );
}

/// Spec: SYNC 10.5 (Check, No fork: a provider a block or two behind has no header for the newest numbers, which is no
/// evidence; every header it has is the deployment's, so nothing rolls back)
#[tokio::test]
async fn a_provider_behind_is_no_fork() {
    let behind = chain(27, |n| u8::try_from(n).unwrap());
    assert_eq!(
        fork(&pool(&behind), &journal(10, 30)).await.unwrap(),
        Fork::None
    );
}

/// Spec: SYNC 10.5 (No fork: when every header read is missing there is no evidence; `fc`'s hash is not read)
#[tokio::test]
async fn a_chain_with_no_header_of_the_tail_is_no_fork() {
    let short = chain(8, |n| u8::try_from(n).unwrap());
    assert_eq!(
        fork(&pool(&short), &journal(10, 30)).await.unwrap(),
        Fork::None
    );
    assert_eq!(
        posts(&short),
        2,
        "the two batches of the tail, no read of fc"
    );
}

/// The check of `journal` against `rpc`, whose latest `Fz` is `fz`: that it does not agree, and whether on a finalized
/// block.
async fn disagreement(rpc: &Pool<Arc<Chain>>, journal: &Journal, fz: u64) -> bool {
    rpc.never_back((fz, B256::ZERO));
    match fork(rpc, journal).await {
        Err(AgreeError::Disagreement { finalized, .. }) => finalized,
        other => panic!("{other:?}"),
    }
}

/// Two providers that must agree (`T` = 2), each a chain.
fn agreeing(chains: [&Arc<Chain>; 2]) -> Pool<Arc<Chain>> {
    let settings = Settings {
        threshold: 2,
        quarantine: Duration::from_secs(60),
        max_head_age: u64::MAX,
        max_head_lag: u64::MAX,
        finality: Finality::Tag(FinalityTag::Finalized),
    };
    Pool::new(
        (chains.iter().enumerate())
            .map(|(index, chain)| Provider::new(index, Arc::clone(chain)))
            .collect(),
        settings,
        Arc::new(ManualClock::new_for_test(1_000)),
    )
}

/// Spec: SYNC 10.5 (a check whose reads fail goes by 3.6: headers at or below the latest `Fz`, or `fc`'s hash, touch a
/// finalized block), 3.6 (a read of unfinalized blocks that does not agree, and one that touches a finalized block)
#[tokio::test]
async fn a_check_that_does_not_agree_fails_saying_whether_it_read_fc() {
    let ours = chain(30, |n| u8::try_from(n).unwrap());
    let forked = chain(30, |n| {
        if n > 25 {
            0xf0
        } else {
            u8::try_from(n).unwrap()
        }
    });
    let both = agreeing([&ours, &forked]);
    let finalized = disagreement(&both, &journal(10, 30), 10).await;
    assert!(!finalized, "the tail's headers");
    // the same headers at or below the latest Fz: a read that touches a finalized block (3.6)
    let finalized = disagreement(&both, &journal(10, 30), 30).await;
    assert!(finalized, "headers at or below Fz");
    // both on another branch from 11 on, which they agree on, and another hash each at fc
    let one = chain(30, |n| {
        if n > 10 {
            0xf0
        } else {
            u8::try_from(n).unwrap()
        }
    });
    let other = chain(30, |n| if n > 10 { 0xf0 } else { 0xee });
    let finalized = disagreement(&agreeing([&one, &other]), &journal(10, 30), 10).await;
    assert!(finalized, "fc's hash");
}

/// Spec: SYNC 10.5 (Check: the blocks above the latest `Fz` and those at or below it are never in one read, so that a
/// disagreement about the head is none about a finalized block, 3.6, while `Fz` is above `fc`; the next batch starts at
/// `Fz`), 3.3 step 5
#[tokio::test]
async fn a_disagreement_at_the_head_is_none_about_a_finalized_block() {
    let byte = |n: u64| u8::try_from(n).unwrap();
    let ours = chain(30, byte);
    let forked = chain(30, |n| {
        if n > 28 {
            0xf0
        } else {
            u8::try_from(n).unwrap()
        }
    });
    let both = agreeing([&ours, &forked]);
    let finalized = disagreement(&both, &journal(10, 30), 20).await;
    assert!(!finalized, "29 and 30, above Fz");
    let finalized = disagreement(&both, &journal(10, 30), 29).await;
    assert!(!finalized, "30 alone is read");
    // the chain left the deployment above 18, Fz with it: a batch above Fz, and one at it that finds the fork point
    let left = chain(30, |n| {
        if n > 18 {
            0xf0
        } else {
            u8::try_from(n).unwrap()
        }
    });
    let pool = pool(&left);
    pool.never_back((20, B256::ZERO));
    let found = fork(&pool, &journal(10, 30)).await.unwrap();
    let to = RollBackTo {
        to: 18,
        hash: B256::repeat_byte(18),
    };
    assert_eq!((found, posts(&left)), (Fork::At(to), 2));
}

/// Spec: SYNC 10.5 (a check whose reads fail is run again after the backoff of 2.5, each failure sent to the task; no
/// rollback is sent while they fail)
#[tokio::test]
async fn a_failed_check_is_run_again_and_each_failure_goes_to_the_task() {
    let ours = chain(30, |n| u8::try_from(n).unwrap());
    let forked = chain(30, |n| {
        if n > 25 {
            0xf0
        } else {
            u8::try_from(n).unwrap()
        }
    });
    let rpc = Arc::new(agreeing([&ours, &forked]));
    rpc.never_back((10, B256::ZERO));
    let (_journal_sender, journaled) = watch::channel(journal(10, 30));
    let (_heads_sender, heads) = watch::channel(HeadsView::default());
    let (queue, mut instructions) = crate::pipeline::instructions::queue(8);
    let cancel = CancellationToken::new();
    let (trigger, mut failures) = spawn(rpc, (journaled, heads), queue, cancel.clone());
    trigger.check();
    for _ in 0..2 {
        let error = tokio::time::timeout(Duration::from_secs(5), failures.recv())
            .await
            .expect("a failure in time")
            .expect("the handler runs");
        let at_the_head = |error: &AgreeError| {
            matches!(
                error,
                AgreeError::Disagreement {
                    finalized: false,
                    ..
                }
            )
        };
        assert!(at_the_head(&error), "{error:?}");
    }
    assert!(instructions.try_recv().is_none(), "no rollback");
    cancel.cancel();
}

/// Spec: SYNC 10.3 (Hints: a head at or below the cursor whose hash is not the deployment's at that number is a hint
/// for the rollback handler, once from each provider that names it)
#[test]
fn a_hint_is_a_head_below_the_cursor_on_another_hash_checked_once() {
    let journal = journal(10, 30);
    let mut view = HeadsView::default();
    view.seen
        .entry(31)
        .or_default()
        .insert(0, B256::repeat_byte(0xf1));
    view.seen
        .entry(29)
        .or_default()
        .insert(1, B256::repeat_byte(29));
    let mut checked = BTreeSet::new();
    assert!(
        !hinted(&view, &journal, &mut checked),
        "above the cursor, or ours"
    );
    view.seen
        .entry(29)
        .or_default()
        .insert(0, B256::repeat_byte(0xf2));
    assert!(hinted(&view, &journal, &mut checked));
    assert!(!hinted(&view, &journal, &mut checked), "checked once");
    let replaced = B256::repeat_byte(0xf2);
    view.seen.entry(29).or_default().insert(1, replaced);
    assert!(hinted(&view, &journal, &mut checked), "another names it");
    assert!(!hinted(&view, &journal, &mut checked), "checked once each");
}

/// A provider of one branch of the chain: block `n`, up to `head`, with the hash byte `byte(n)`; its finalized block
/// `finalized`.
struct Branch {
    head: u64,
    finalized: u64,
    byte: fn(u64) -> u8,
}

impl RpcTransport for Arc<Branch> {
    async fn post(&self, body: Vec<u8>) -> Result<Vec<u8>, TransportError> {
        let request: Value = serde_json::from_slice(&body).unwrap();
        let answer = |request: &Value| {
            let n = match request["params"][0].as_str().unwrap() {
                "finalized" => self.finalized,
                number => u64::from_str_radix(number.trim_start_matches("0x"), 16).unwrap(),
            };
            let header = (n <= self.head).then(|| {
                json!({ "number": format!("{n:#x}"), "hash": B256::repeat_byte((self.byte)(n)),
                        "parentHash": B256::ZERO, "timestamp": "0x1" })
            });
            json!({ "jsonrpc": "2.0", "id": request["id"], "result": header })
        };
        let response = match &request {
            Value::Array(batch) => Value::Array(batch.iter().map(answer).collect()),
            single => answer(single),
        };
        Ok(serde_json::to_vec(&response).unwrap())
    }
}

/// Block 40 replaced: the new branch's has the hash byte 0xf0, every block below it the deployment's.
fn replaced(n: u64) -> u8 {
    if n >= 40 {
        0xf0
    } else {
        u8::try_from(n).unwrap()
    }
}

/// The deployment's branch, with the block 40 that was replaced.
fn kept(n: u64) -> u8 {
    u8::try_from(n).unwrap()
}

fn branch(head: u64, finalized: u64, byte: fn(u64) -> u8) -> Arc<Branch> {
    Arc::new(Branch {
        head,
        finalized,
        byte,
    })
}

/// Three providers, two of them to agree (CONFIG.md 3.4's production advice), the wall clock `clock`; its `Fz` agreed
/// from their finalized blocks.
async fn three(providers: [Arc<Branch>; 3], clock: &Arc<ManualClock>) -> Pool<Arc<Branch>> {
    let settings = Settings {
        threshold: 2,
        quarantine: Duration::from_secs(600),
        max_head_age: u64::MAX,
        max_head_lag: u64::MAX,
        finality: Finality::Tag(FinalityTag::Finalized),
    };
    let providers = (providers.into_iter().enumerate())
        .map(|(index, branch)| Provider::new(index, branch))
        .collect();
    let pool = Pool::new(providers, settings, Arc::clone(clock) as Arc<dyn Clock>);
    pool.finalized(40).await.unwrap();
    pool
}

/// Spec: SYNC 10.5 (the check reads the cursor block and the 15 below it: block 40 replaced, the fork point is 39), 3.3
/// step 5 (on a read of unfinalized blocks only, its lowest block above the latest `Fz`, an answer outvoted is a failed
/// answer, not a quarantine: a provider still on the block just replaced, or without it, as providers are a moment
/// after a reorg), 3.2
#[tokio::test]
async fn a_provider_a_moment_behind_a_reorg_is_not_quarantined() {
    for behind in [branch(40, 20, kept), branch(39, 20, replaced)] {
        let clock = Arc::new(ManualClock::new_for_test(1_000));
        let pool = three(
            [branch(40, 20, replaced), behind, branch(40, 20, replaced)],
            &clock,
        )
        .await;
        let found = fork(&pool, &journal(10, 40)).await.unwrap();
        assert_eq!(
            found,
            Fork::At(RollBackTo {
                to: 39,
                hash: B256::repeat_byte(39)
            })
        );
        assert_eq!(
            pool.healthy(),
            vec![0, 1, 2],
            "the one behind stays healthy"
        );
    }
}

/// Spec: SYNC 3.2 (answers failed for 10 s, at least 3 of them, with none between that was not, quarantine a provider),
/// 3.3 step 5 (an answer outvoted on unfinalized blocks only is a failed one: a provider that stays on the replaced
/// branch is quarantined so)
#[tokio::test]
async fn a_provider_that_stays_on_the_replaced_branch_is_quarantined() {
    let clock = Arc::new(ManualClock::new_for_test(1_000));
    let pool = three(
        [
            branch(40, 20, replaced),
            branch(40, 20, kept),
            branch(40, 20, replaced),
        ],
        &clock,
    )
    .await;
    for (now, healthy) in [
        (1_000, vec![0, 1, 2]),
        (1_005, vec![0, 1, 2]),
        (1_010, vec![0, 2]),
    ] {
        clock.set_for_test(now);
        fork(&pool, &journal(10, 40)).await.unwrap();
        assert_eq!(pool.healthy(), healthy, "at {now}");
    }
}

/// Spec: SYNC 3.3 step 5 (on a read that touches a finalized block, at or below the latest `Fz`, the outvoted provider
/// is quarantined at once), 3.6, 10.5 (Check: the blocks above `Fz` are read apart, so that a provider outvoted on the
/// block at the head is not taken for one wrong about a finalized block)
#[tokio::test]
async fn only_a_provider_outvoted_on_a_finalized_block_is_quarantined_at_once() {
    let clock = Arc::new(ManualClock::new_for_test(1_000));
    let on = |byte| branch(40, 25, byte);
    let pool = three([on(replaced), on(kept), on(replaced)], &clock).await;
    fork(&pool, &journal(10, 40)).await.unwrap();
    assert_eq!(pool.healthy(), vec![0, 1, 2], "block 40, above Fz");
    pool.never_back((40, B256::repeat_byte(0xf0)));
    fork(&pool, &journal(10, 40)).await.unwrap();
    assert_eq!(pool.healthy(), vec![0, 2], "block 40, Fz itself");
}
