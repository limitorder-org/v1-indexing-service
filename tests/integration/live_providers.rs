//! The live mode over three providers, two of which must agree, each with an HTTP side and a WebSocket of its own (SYNC.md
//! 10.4, "Pushed headers", "Hedged asks", "A block replaced meanwhile"; 3.2, "Two sides"): what each block costs which
//! provider while one side or the other fails, pushes come late or differ, or a reorg falls between a block's push and its
//! logs. The devnet chain on consecutive numbers, sealed, so that a push proves a block.

use olobook_indexer::pipeline::run::Ended;
use serde_json::Value;
use std::time::Duration;

use crate::live::{Harness, devnet_chain, harness_of, until_cursor};
use crate::live_modes::{at, caught_up, hash_of, until_hash};
use crate::support::fake_chain::StreamBlock;
use crate::support::heads::HeadSource;
use crate::support::metrics::until_value;
use crate::support::scripted::Scripted;
use crate::support::sealed::{bloom_of, sealed};

/// The two sides of provider `index`.
pub(crate) fn sides(h: &Harness, index: usize) -> (&Scripted, &HeadSource) {
    match index.checked_sub(1) {
        None => (&h.scripted, &h.source),
        Some(other) => (&h.others[other].0, &h.others[other].1),
    }
}

/// Every provider's HTTP side serves `chain`.
pub(crate) fn serve(h: &Harness, chain: &[StreamBlock]) {
    for index in 0..3 {
        sides(h, index).0.serve(chain);
    }
}

/// How often each provider was asked for `block`'s header by its number, and for its logs.
fn asked(h: &Harness, block: &StreamBlock) -> [(usize, usize); 3] {
    [0, 1, 2].map(|index| {
        let http = sides(h, index).0;
        (http.header_reads(block.number), http.log_reads(&block.hash))
    })
}

/// The gauge of provider `index`'s WebSocket (SYNC.md 9).
fn connected(index: usize) -> String {
    format!("olobook_ws_connected{{chain=\"31337\",provider=\"{index}\"}}")
}

/// The count of the heads provider `index`'s WebSocket named (SYNC.md 9).
fn heads_named(index: usize) -> String {
    format!("olobook_head_notices_total{{chain=\"31337\",provider=\"{index}\"}}")
}

fn devnet() -> (Vec<StreamBlock>, Vec<Value>) {
    sealed(&devnet_chain(), bloom_of).into_iter().unzip()
}

/// Runs the deployment from block 20 beside `driver`.
async fn run<F>(chain: &[StreamBlock], driver: F)
where
    F: AsyncFnOnce(std::rc::Rc<Harness>, usize),
{
    let caught = at(chain, 20);
    let Some(mut h) = harness_of(chain, caught, "", (3, 2)).await else {
        return;
    };
    let state = h.take_state();
    let h = std::rc::Rc::new(h);
    let ended = h
        .run((state, None), |cancel| {
            let h = std::rc::Rc::clone(&h);
            async move {
                caught_up(&h, chain, caught).await;
                // each provider names the block the deployment is at: until one has named a head, the head poll goes on
                // (SYNC.md 10.3), and could find a block to come before its first push, its header then read over HTTP
                for index in 0..3 {
                    sides(&h, index).1.send(&chain[caught]);
                    until_value(&heads_named(index), 1.0).await;
                }
                // the finalized block stays below fc, so that no header of the blocks to come is read for it
                for index in 0..3 {
                    sides(&h, index).0.set_finality_lag(10);
                }
                driver(h, caught + 1).await;
                cancel.cancel();
            }
        })
        .await;
    assert_eq!(ended.unwrap(), Ended::Cancelled);
}

/// Spec: SYNC 10.4 ("Pushed headers": no header is read while two providers push it; "Hedged asks": those that pushed it
/// are asked for its logs, the third for nothing), 3.2 ("Two sides": a provider whose WebSocket is down is not waited
/// for, its HTTP side still asked; one whose HTTP side is down still pushes)
#[tokio::test]
async fn a_failed_side_of_a_provider_leaves_its_other_side_in_use() {
    let (chain, heads) = &devnet();
    run(chain, async |h, first| {
        let push = |index: usize, to: usize| sides(&h, index).1.send_head(heads[to].clone());
        let arrives =
            async |to: usize| until_cursor(&h.db, h.deployment.dep, chain[to].number).await;

        // two of three push it
        serve(&h, &chain[..=first]);
        push(1, first);
        push(2, first);
        arrives(first).await;
        assert_eq!(asked(&h, &chain[first]), [(0, 0), (0, 1), (0, 1)]);

        // provider 0's HTTP side is down, its WebSocket pushes with provider 2: provider 1, which has not pushed the
        // block, answers in its place
        let next = first + 1;
        sides(&h, 0).0.set_down(true);
        serve(&h, &chain[..=next]);
        push(0, next);
        push(2, next);
        arrives(next).await;
        let [_, one, two] = asked(&h, &chain[next]);
        assert_eq!((one, two), ((0, 1), (0, 1)));
        sides(&h, 0).0.set_down(false);

        // two WebSockets are down: the third's push says that there is a block, which is read over HTTP at once
        let alone = first + 2;
        for index in [1, 2] {
            sides(&h, index).1.close(true);
        }
        until_value(&connected(1), 0.0).await;
        until_value(&connected(2), 0.0).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        serve(&h, &chain[..=alone]);
        push(0, alone);
        arrives(alone).await;
        assert_eq!(asked(&h, &chain[alone]), [(1, 1), (1, 1), (0, 0)]);
    })
    .await;
}

/// The chain and its headers as pushed, a reorg's from block `from` on.
fn forked(from: usize) -> (Vec<StreamBlock>, Vec<Value>) {
    let mut fork = devnet_chain();
    for block in &mut fork[from..] {
        block.time += 1;
    }
    sealed(&fork, bloom_of).into_iter().unzip()
}

/// Spec: SYNC 10.4 ("Pushed headers": a second push that comes in time makes the header; one that never comes, or that is
/// of another block, leaves it to be read over HTTP)
#[tokio::test]
async fn a_push_that_comes_late_never_or_of_another_block() {
    let (chain, heads) = &devnet();
    let (_, other) = &forked(at(chain, 23));
    run(chain, async |h, first| {
        let push = |index: usize, head: &Value| sides(&h, index).1.send_head(head.clone());
        let arrives =
            async |to: usize| until_hash(&h.db, h.deployment.dep, hash_of(&chain[to])).await;
        let headers = |to: usize| asked(&h, &chain[to]).map(|(headers, _)| headers);

        serve(&h, &chain[..=first]);
        push(0, &heads[first]);
        tokio::time::sleep(Duration::from_millis(100)).await;
        push(2, &heads[first]);
        arrives(first).await;
        assert_eq!(asked(&h, &chain[first]), [(0, 1), (0, 0), (0, 1)]);

        // provider 2 named the block and is asked first; provider 0, which has not, makes the second vote
        let never = first + 1;
        serve(&h, &chain[..=never]);
        push(2, &heads[never]);
        arrives(never).await;
        assert_eq!(headers(never), [1, 0, 1]);

        // the pushes are of two blocks, and the providers' HTTP sides agree on the first
        let differs = first + 2;
        serve(&h, &chain[..=differs]);
        push(0, &heads[differs]);
        push(1, &other[differs]);
        arrives(differs).await;
        let [zero, one, _] = headers(differs);
        assert!(zero > 0 && one > 0);
    })
    .await;
}

/// Spec: SYNC 10.4 ("Hedged asks": one that does not give a block's logs in time is not waited for), 2.5 (an error that is
/// no "not found" is retried after a backoff), 3.2, 3.3 (an ask abandoned is no failed answer). The error is the one a
/// provider was seen to answer for the logs of a hash it does not know.
#[tokio::test]
async fn a_provider_that_answers_a_blocks_logs_with_a_request_limit_stays_in_use() {
    let (chain, heads) = &devnet();
    run(chain, async |h, first| {
        let push = |index: usize, to: usize| sides(&h, index).1.send_head(heads[to].clone());
        let arrives =
            async |to: usize| until_cursor(&h.db, h.deployment.dep, chain[to].number).await;

        let limited = sides(&h, 0).0;
        limited.refuse_block_with(chain[first].number, -32_011, "request limit reached");
        serve(&h, &chain[..=first]);
        push(0, first);
        push(1, first);
        tokio::time::sleep(Duration::from_millis(100)).await;
        push(2, first);
        let pushed = tokio::time::Instant::now();
        arrives(first).await;
        assert!(pushed.elapsed() < Duration::from_secs(5), "not waited for");
        let [(_, zero), one, two] = asked(&h, &chain[first]);
        assert!(zero > 1, "asked again");
        assert_eq!((one, two), ((0, 1), (0, 1)));
        assert_eq!(h.rpc.healthy(), [0, 1, 2]);

        let next = first + 1;
        serve(&h, &chain[..=next]);
        push(0, next);
        push(1, next);
        arrives(next).await;
        assert_eq!(asked(&h, &chain[next]), [(0, 1), (0, 1), (0, 0)]);
    })
    .await;
}

/// Spec: SYNC 10.4 ("A block replaced meanwhile": two providers pushed a block that a reorg replaced before its logs were
/// read; neither has it any more, which ends the read, 3.3, and the block that replaced it is taken, with its own logs)
#[tokio::test]
async fn a_reorg_between_a_blocks_push_and_its_logs() {
    let (chain, heads) = &devnet();
    let first = at(chain, 21);
    let (fork, _) = forked(first);
    let fork = &fork;
    assert_eq!(fork[first - 1].hash, chain[first - 1].hash);
    run(chain, async |h, first| {
        serve(&h, &fork[..=first]);
        for index in [0, 1] {
            sides(&h, index).1.send_head(heads[first].clone());
        }
        until_hash(&h.db, h.deployment.dep, hash_of(&fork[first])).await;
        let [zero, one, _] = asked(&h, &chain[first]).map(|(_, logs)| logs);
        assert!(zero > 0 && one > 0);
        assert_eq!(asked(&h, &fork[first]).map(|(_, logs)| logs), [1, 1, 0]);
    })
    .await;
}
