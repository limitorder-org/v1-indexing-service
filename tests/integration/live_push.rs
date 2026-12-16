//! The blocks the live mode takes from pushed headers, end to end (SYNC.md 10.4, "Pushed blocks"): the devnet chain laid
//! on consecutive numbers and sealed, so that a push proves a block, driven block by block by a scripted head source.
//! Expected values: the full hashes and tables of a reference synced by catch-up rounds alone.

use alloy_primitives::Bloom;
use olobook_indexer::pipeline::run::Ended;
use serde_json::{Value, json};
use std::collections::BTreeSet;

use crate::live::{Harness, devnet_chain, harness, reference, tables, until_cursor};
use crate::live_modes::{at, caught_up, hash_of, status, until_hash};
use crate::support::fake_chain::StreamBlock;
use crate::support::metrics::{recorder, value_of};
use crate::support::sealed::{bloom_of, sealed};

/// `[chains.live]`'s keys of a chain whose blocks are taken from pushes.
const PUSHED: &str = "logs_bloom = true\npush_empty_blocks = true";

/// A sealed chain: its blocks, and the header each one's push gives.
type Sealed = (Vec<StreamBlock>, Vec<Value>);

fn devnet() -> Sealed {
    sealed(&devnet_chain(), bloom_of).into_iter().unzip()
}

/// The series `olobook_live_blocks_total{reason}`, and `olobook_push_inconsistencies_total{reason}`.
fn taken(reason: &str) -> Option<f64> {
    count("olobook_live_blocks_total", reason)
}

fn inconsistent(reason: &str) -> Option<f64> {
    count("olobook_push_inconsistencies_total", reason)
}

fn count(name: &str, reason: &str) -> Option<f64> {
    let series = format!("{name}{{chain=\"31337\",reason=\"{reason}\"}}");
    value_of(&recorder().render(), &series)
}

/// Waits until the blocks taken from pushes and those fetched, `olobook_live_blocks_total{reason}`, are `done`, at most
/// 30 s; the two counts. A block counts once its commit is published, a moment after the database holds it (SYNC.md
/// 10.6): a count read as soon as the cursor moves may miss its last block.
async fn until_counted(done: impl Fn(f64, f64) -> bool) -> (f64, f64) {
    let start = std::time::Instant::now();
    loop {
        let counts = (
            taken("pushed").unwrap_or(0.0),
            taken("fetched").unwrap_or(0.0),
        );
        if done(counts.0, counts.1) {
            return counts;
        }
        assert!(
            start.elapsed() < std::time::Duration::from_secs(30),
            "still {counts:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

/// How many of `chain`'s blocks `indices` are, as a count.
fn blocks(indices: impl Iterator<Item = usize>) -> f64 {
    f64::from(u32::try_from(indices.count()).unwrap())
}

/// Serves `chain` up to its block `to`, pushes its header and waits for the cursor there.
async fn push(h: &Harness, (chain, heads): (&[StreamBlock], &[Value]), to: usize) {
    h.scripted.serve(&chain[..=to]);
    h.source.send_head(heads[to].clone());
    until_hash(&h.db, h.deployment.dep, hash_of(&chain[to])).await;
}

/// Spec: SYNC 10.4 ("Pushed blocks": a block whose bloom holds none of the addresses is taken from its push, with no
/// log; every other is read as without it), 9 (`olobook_live_blocks_total{reason="pushed"}`); ACCEPTANCE 6 (L2: the
/// same full hash at every block both applied, equal tables)
#[tokio::test]
async fn blocks_taken_from_pushes_reach_the_same_states() {
    let (chain, heads) = devnet();
    let Some(reference) = reference(&chain).await else {
        return;
    };
    let caught = at(&chain, 20);
    let mut h = harness(&chain, caught, PUSHED).await.unwrap();
    let state = h.take_state();
    let (h, chain, heads) = (&h, &chain, &heads);
    let ended = h
        .run((state, None), |cancel| async move {
            caught_up(h, chain, caught).await;
            for to in caught + 1..chain.len() {
                push(h, (chain, heads), to).await;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            cancel.cancel();
        })
        .await;
    assert_eq!(ended.unwrap(), Ended::Cancelled);
    let (empty, logged): (Vec<_>, Vec<_>) =
        (chain[caught + 1..].iter()).partition(|block| block.logs.is_empty());
    assert!(empty.len() > 20 && logged.len() > 20);
    let len = |blocks: &[&StreamBlock]| Some(f64::from(u32::try_from(blocks.len()).unwrap()));
    assert_eq!(
        (taken("pushed"), taken("fetched")),
        (len(&empty), len(&logged))
    );
    assert_eq!(recorder().render().matches("olobook_push_inc").count(), 0);
    let by_live = h.received.hashes.lock().unwrap().clone();
    let by_reference = reference.received.hashes.lock().unwrap().clone();
    let both: BTreeSet<u64> = (by_reference.keys().copied())
        .filter(|number| by_live.contains_key(number))
        .collect();
    assert!(both.len() > 20, "{both:?}");
    for number in both {
        assert_eq!(by_live[&number], by_reference[&number], "block {number}");
    }
    assert_eq!(tables(&h.db).await, tables(&reference.db).await);
}

/// Spec: SYNC 10.4 ("Pushed blocks": a push that gives a block's hash with a bloom that rules its logs out wrongly does
/// not give its hash: the block is read, the chain's blocks are taken from pushes no more), 9
/// (`olobook_push_inconsistencies_total{reason="hash"}`)
#[tokio::test]
async fn a_push_that_hides_a_blocks_logs_is_not_taken() {
    let (chain, mut heads) = devnet();
    let Some(reference) = reference(&chain).await else {
        return;
    };
    let caught = at(&chain, 20);
    let lie = (caught + 2..chain.len())
        .find(|index| !chain[*index].logs.is_empty() && chain[*index - 1].logs.is_empty())
        .unwrap();
    let empty = (lie + 1..chain.len())
        .find(|index| chain[*index].logs.is_empty())
        .unwrap();
    heads[lie]["logsBloom"] = json!(Bloom::ZERO);
    let mut h = harness(&chain, caught, PUSHED).await.unwrap();
    let state = h.take_state();
    let (h, chain, heads) = (&h, &chain, &heads);
    let ended = h
        .run((state, None), |cancel| async move {
            caught_up(h, chain, caught).await;
            for to in caught + 1..lie {
                push(h, (chain, heads), to).await;
            }
            // each block before the lie whose bloom rules its logs out was taken from its push
            let ruled_out = blocks((caught + 1..lie).filter(|index| chain[*index].logs.is_empty()));
            let (before, _) = until_counted(|pushed, _| pushed == ruled_out).await;
            for to in lie..=empty {
                push(h, (chain, heads), to).await;
            }
            // every block counted, those from the lie on read over HTTP
            let all = blocks(caught + 1..=empty);
            let (after, _) = until_counted(|pushed, fetched| pushed + fetched == all).await;
            assert_eq!(after, before, "none after the lie");
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            cancel.cancel();
        })
        .await;
    assert_eq!(ended.unwrap(), Ended::Cancelled);
    assert_eq!(inconsistent("hash"), Some(1.0));
    let number = chain[lie].number;
    let by_live = h.received.hashes.lock().unwrap()[&number];
    let by_reference = reference.received.hashes.lock().unwrap()[&number];
    assert_eq!(by_live, by_reference, "the block's logs applied");
}

/// Spec: SYNC 10.4 ("Pushed blocks": a fork is not inconsistent: the rollback handler finds it, 10.5, and the new
/// branch's blocks are taken from their pushes as any others)
#[tokio::test]
async fn a_reorg_of_pushed_blocks_rolls_back_and_goes_on() {
    let (chain, heads) = devnet();
    // the empty block after block 20 with an empty one after it, where the chain forks
    let caught = at(&chain, 20);
    let first = (caught + 1..chain.len())
        .find(|index| {
            let run = &chain[*index..*index + 3];
            run.iter().all(|block| block.logs.is_empty())
        })
        .unwrap();
    let mut other = devnet_chain();
    for block in &mut other[first + 1..] {
        block.time += 1;
    }
    let (fork, fork_heads): Sealed = sealed(&other, bloom_of).into_iter().unzip();
    assert_eq!(fork[first].hash, chain[first].hash);
    assert_ne!(fork[first + 1].hash, chain[first + 1].hash);
    let Some(mut h) = harness(&chain, caught, PUSHED).await else {
        return;
    };
    h.scripted.set_finality_lag(5);
    let state = h.take_state();
    let (h, chain, heads) = (&h, &chain, &heads);
    let (fork, fork_heads) = (&fork, &fork_heads);
    let ended = h
        .run((state, None), |cancel| async move {
            caught_up(h, chain, caught).await;
            for to in caught + 1..=first + 2 {
                push(h, (chain, heads), to).await;
            }
            // each block so far whose bloom rules its logs out was taken from its push
            let ruled_out =
                blocks((caught + 1..=first + 2).filter(|index| chain[*index].logs.is_empty()));
            let (before, _) = until_counted(|pushed, _| pushed == ruled_out).await;
            h.scripted.serve(&fork[..=first + 2]);
            for head in &fork_heads[first + 1..=first + 2] {
                h.source.send_head(head.clone());
            }
            until_hash(&h.db, h.deployment.dep, hash_of(&fork[first + 2])).await;
            // the new branch's first block, whose parent the deployment has, is taken from its push
            until_counted(|pushed, _| pushed > before).await;
            cancel.cancel();
        })
        .await;
    assert_eq!(ended.unwrap(), Ended::Cancelled);
    let rolled = {
        let messages = h.received.messages.lock().unwrap();
        (messages.iter()).any(|message| message["type"] == "rollback")
    };
    assert!(rolled);
    assert_eq!(recorder().render().matches("olobook_push_inc").count(), 0);
}

/// Spec: SYNC 10.4 ("Pushed blocks": a block in 100 is read over HTTP after it was taken; one with logs after all, its
/// header's bloom leaving them out, pauses the deployment at it, 10.2, 6.4 `verify_mismatch`), 9
/// (`olobook_push_inconsistencies_total{reason="logs"}`)
#[tokio::test]
async fn a_pushed_block_found_with_logs_pauses_the_deployment() {
    let mut stream = devnet_chain();
    let hundred = at(&stream, 100);
    // block 100's logs are another's, and its header's bloom, which its hash commits to, leaves them out
    let logs = (stream.iter().rev())
        .find(|block| !block.logs.is_empty())
        .unwrap()
        .logs
        .clone();
    stream.truncate(hundred + 1);
    stream[hundred].logs.clear();
    let (mut chain, heads): Sealed = sealed(&stream, bloom_of).into_iter().unzip();
    chain[hundred].logs = logs;
    let caught = at(&chain, 97);
    let Some(mut h) = harness(&chain, caught, PUSHED).await else {
        return;
    };
    let state = h.take_state();
    let (h, chain, heads) = (&h, &chain, &heads);
    let ended = h
        .run((state, None), |cancel| async move {
            caught_up(h, chain, caught).await;
            for to in caught + 1..=hundred {
                push(h, (chain, heads), to).await;
            }
            let start = std::time::Instant::now();
            while status(&h.db, h.deployment.dep).await.0 != 2 {
                assert!(start.elapsed().as_secs() < 30, "not paused");
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            cancel.cancel();
        })
        .await;
    let Ended::Paused(row) = ended.unwrap() else {
        panic!("not paused");
    };
    assert_eq!((row.reason, row.at_block), ("verify_mismatch", Some(100)));
    until_cursor(&h.db, h.deployment.dep, 100).await;
    assert_eq!(inconsistent("logs"), Some(1.0));
}
