//! The blocks the live mode takes from their pushed headers, end to end (SYNC.md 10.4, "Pushed headers", "The logs
//! bloom"): the devnet chain laid on consecutive numbers and sealed, so that a push proves a block, driven block by block
//! by a scripted head source.
//! Expected values: the full hashes and tables of a reference synced by catch-up rounds alone.

use alloy_primitives::Bloom;
use olobook_indexer::pipeline::run::Ended;
use serde_json::{Value, json};
use std::collections::BTreeSet;

use crate::live::{Harness, devnet_chain, harness, reference, tables, until_cursor};
use crate::live_modes::{at, caught_up, hash_of, status, until_hash};
use crate::support::fake_chain::{StreamBlock, empty_after};
use crate::support::metrics::{recorder, value_of};
use crate::support::sealed::{bloom_of, sealed};

/// `[chains.live]`'s key of a chain whose blooms rule logs out; its headers are taken from pushes by default.
const PUSHED: &str = "logs_bloom = true";

/// A sealed chain: its blocks, and the header each one's push gives.
type Sealed = (Vec<StreamBlock>, Vec<Value>);

fn devnet() -> Sealed {
    sealed(&devnet_chain(), bloom_of).into_iter().unzip()
}

/// The series `olobook_live_blocks_total{reason}`.
fn taken(reason: &str) -> Option<f64> {
    let series = format!("olobook_live_blocks_total{{chain=\"31337\",reason=\"{reason}\"}}");
    value_of(&recorder().render(), &series)
}

/// The blooms' misses, `olobook_logs_bloom_misses_total`.
fn misses() -> Option<f64> {
    value_of(
        &recorder().render(),
        "olobook_logs_bloom_misses_total{chain=\"31337\"}",
    )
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

/// Spec: SYNC 10.4 ("Pushed headers", "The logs bloom": a block's header is taken from its push, and a block whose bloom
/// holds none of the addresses with no request; the logs of every other are read once by its hash), 9
/// (`olobook_live_blocks_total{reason="pushed"}`); ACCEPTANCE 6 (L2: the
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
                let read = h.scripted.log_reads(&chain[to].hash);
                assert_eq!(read, usize::from(!chain[to].logs.is_empty()));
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
    assert_ne!(misses(), Some(1.0));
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

/// Spec: SYNC 10.4 ("Pushed headers": a push that gives a block's hash with a bloom that rules its logs out wrongly does
/// not give its hash, so it does not count: the header is read over HTTP, and the block's logs with it; the pushes after
/// it count as before)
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
            until_counted(|pushed, _| pushed == ruled_out).await;
            for to in lie..=empty {
                push(h, (chain, heads), to).await;
            }
            // the empty block after the lie is taken from its push again
            let all = blocks(caught + 1..=empty);
            let (after, _) = until_counted(|pushed, fetched| pushed + fetched == all).await;
            assert_eq!(after, ruled_out + 1.0);
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            cancel.cancel();
        })
        .await;
    assert_eq!(ended.unwrap(), Ended::Cancelled);
    let number = chain[lie].number;
    let by_live = h.received.hashes.lock().unwrap()[&number];
    let by_reference = reference.received.hashes.lock().unwrap()[&number];
    assert_eq!(by_live, by_reference, "the block's logs applied");
}

/// Spec: SYNC 10.4 (a pushed header that does not rest on the deployment's block is not taken: the rollback handler finds
/// the fork, 10.5, and the new branch's blocks are taken from their pushes as any others)
#[tokio::test]
async fn a_reorg_of_pushed_blocks_rolls_back_and_goes_on() {
    let (chain, heads) = devnet();
    // the empty block after block 20 with empty ones after it, where the chain forks
    let caught = at(&chain, 20);
    let first = (caught + 1..chain.len())
        .find(|index| {
            let run = &chain[*index..*index + 4];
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
            // the new branch's head alone is pushed, and the one after it
            push(h, (fork, fork_heads), first + 2).await;
            push(h, (fork, fork_heads), first + 3).await;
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
    assert_ne!(misses(), Some(1.0));
}

/// Spec: SYNC 10.4 ("The logs bloom": one in 1,000 of the blocks taken with no request has its logs read all the same;
/// one with logs after all, its header's bloom leaving them out, pauses the deployment at it, 10.2, 6.4
/// `verify_mismatch`), 9 (`olobook_logs_bloom_misses_total`)
#[tokio::test]
async fn a_ruled_out_block_found_with_logs_pauses_the_deployment() {
    let mut stream = devnet_chain();
    let logged = (stream.iter())
        .rposition(|block| !block.logs.is_empty())
        .unwrap();
    // block 1,000's logs are another's, and its header's bloom, which its hash commits to, leaves them out
    let logs = stream[logged].logs.clone();
    stream.truncate(logged);
    let last = stream.last().unwrap().clone();
    stream.extend(empty_after(&last, 1_000 - last.number));
    let (mut chain, heads): Sealed = sealed(&stream, bloom_of).into_iter().unzip();
    let checked = at(&chain, 1_000);
    chain[checked].logs = logs;
    let caught = at(&chain, 997);
    let Some(mut h) = harness(&chain, caught, PUSHED).await else {
        return;
    };
    let state = h.take_state();
    let (h, chain, heads) = (&h, &chain, &heads);
    let ended = h
        .run((state, None), |cancel| async move {
            caught_up(h, chain, caught).await;
            for to in caught + 1..=checked {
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
    assert_eq!((row.reason, row.at_block), ("verify_mismatch", Some(1_000)));
    until_cursor(&h.db, h.deployment.dep, 1_000).await;
    assert_eq!(misses(), Some(1.0));
}
