//! The blocks the live mode takes from the providers' pushed headers, with no request (SYNC.md 10.4, "Pushed blocks";
//! CONFIG.md 3.4 `live.push_empty_blocks`): a block that rests on the block before it, whose header `rpc_threshold`
//! healthy providers pushed alike, each proven by its hash (`rpc/seal.rs`), and whose `logsBloom` holds none of the
//! addresses its logs would be asked for. Any other is read as without it. One taken so in `CHECK_EVERY` is read over
//! HTTP afterwards, delaying nothing. The pushes are per chain and, once inconsistent, off for that chain for the rest
//! of the process, which is counted and logged (SYNC.md 9).

use alloy_primitives::{Address, B256};
use olobook_core::state::DeploymentConfig;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::Instant;

use super::block_fetch::{BlockRequest, Fetcher, Hedge};
use super::bloom::{self, LogsBloom};
use super::heads::{HeadNotice, HeadsView};
use crate::metrics::labels::push_inconsistency;
use crate::pipeline::instructions::{BlockInput, Instruction, Instructions, Reason};
use crate::rpc::RpcTransport;
use crate::rpc::agree::{Pool, ProvidersHealth};
use crate::rpc::seal::Seal;
use crate::rpc::ws::NewHead;

/// How long after a block's first push the others are waited for.
pub const WAIT: Duration = Duration::from_millis(50);
/// One pushed block in this many is read over HTTP afterwards...
const CHECK_EVERY: u64 = 100;
/// ...this long after it was taken, when every provider has it.
const CHECK_AFTER: Duration = Duration::from_secs(2);

/// The chains whose pushes were inconsistent in this process.
static OFF: Mutex<BTreeSet<u64>> = Mutex::new(BTreeSet::new());

fn off() -> MutexGuard<'static, BTreeSet<u64>> {
    OFF.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A chain's pushed blocks, for a deployment whose `live.push_empty_blocks` is set.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Pushes {
    chain_id: u64,
}

impl Pushes {
    /// Those of chain `chain_id`, when `on` (`live.push_empty_blocks`); none otherwise.
    pub fn of(chain_id: u64, on: bool) -> Option<Pushes> {
        on.then_some(Pushes { chain_id })
    }

    /// Whether blocks are taken from pushes: nothing inconsistent was found on the chain in this process.
    pub fn active(self) -> bool {
        !off().contains(&self.chain_id)
    }

    /// Something inconsistent was found at `block`: the chain's blocks are taken from pushes no more in this process,
    /// counted under `reason` and logged (SYNC.md 9).
    pub fn inconsistent(self, reason: &'static str, block: u64, what: &str) {
        let chain = crate::metrics::chain(self.chain_id);
        tracing::error!(
            chain,
            block,
            reason,
            what,
            "pushed blocks: inconsistent; no block is taken from pushes on this chain any more"
        );
        crate::metrics::push_inconsistent(&chain, reason);
        off().insert(self.chain_id);
    }
}

/// What is inconsistent in `notice`, beside the headers of its block pushed before it (`view`), and its reason: fields
/// that do not give the hash it states, or fields that differ from another provider's header of the same hash. Another
/// hash than another provider's is none: the chain forks.
pub fn inconsistency(view: &HeadsView, notice: &HeadNotice) -> Option<(&'static str, String)> {
    let (provider, head) = (notice.provider, &notice.head);
    if head.seal == Seal::Broken {
        let what = format!(
            "provider {provider}'s header does not give its hash {}",
            head.hash
        );
        return Some((push_inconsistency::HASH, what));
    }
    let pushed = view.pushed.get(&head.number)?;
    let (other, _) = pushed.iter().find(|(other, pushed)| {
        **other != provider && pushed.head.hash == head.hash && differ(&pushed.head, head)
    })?;
    let what = format!("providers {other} and {provider} differ on {}", head.hash);
    Some((push_inconsistency::FIELDS, what))
}

/// Whether two headers of one hash differ in a field this service reads.
fn differ(one: &NewHead, other: &NewHead) -> bool {
    let blooms = one.logs_bloom.zip(other.logs_bloom);
    one.parent_hash != other.parent_hash
        || one.timestamp != other.timestamp
        || blooms.is_some_and(|(one, other)| one != other)
}

/// What the pushes of a block make of it.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Verdict {
    /// It is taken from them, with this header.
    Take(Box<NewHead>),
    /// The other providers' pushes are waited for, until then.
    Wait(Instant),
    /// It is read over HTTP.
    Read,
}

/// The pushes of block `number` by the providers `healthy`.
fn pushed<'v>(
    view: &'v HeadsView,
    healthy: &'v [usize],
    number: u64,
) -> impl Iterator<Item = &'v HeadNotice> {
    let by_provider = view
        .pushed
        .get(&number)
        .into_iter()
        .flat_map(BTreeMap::iter);
    by_provider
        .filter(|(provider, _)| healthy.contains(provider))
        .map(|(_, notice)| notice)
}

/// SYNC.md 10.4, "Pushed blocks": block `request.number` by its pushes in `view`; its logs would be asked for at
/// `addresses`, and `threshold` of the providers `healthy` must have pushed it.
fn verdict(
    view: &HeadsView,
    (healthy, threshold): (&[usize], usize),
    request: &BlockRequest,
    addresses: &[Address],
) -> Verdict {
    let proven = |number: u64| {
        let mut notices: Vec<&HeadNotice> = pushed(view, healthy, number)
            .filter(|notice| notice.head.seal == Seal::Proven)
            .collect();
        notices.sort_by_key(|notice| notice.received);
        notices
    };
    let notices = proven(request.number);
    let Some(first) = notices.first() else {
        return Verdict::Read;
    };
    let head = first.head;
    let forked = pushed(view, healthy, request.number).any(|other| other.head.hash != head.hash);
    let ruled_out = head
        .logs_bloom
        .is_some_and(|bloom| !bloom::may_hold(&bloom, addresses));
    if forked || request.parent != Some(head.parent_hash) || !ruled_out {
        return Verdict::Read;
    }
    if notices.len() >= threshold {
        return Verdict::Take(Box::new(head));
    }
    // the block before it was pushed by enough providers in time: the same is expected of this one
    let before = proven(request.number.saturating_sub(1));
    let last = before.get(threshold.saturating_sub(1));
    let in_time = before.first().zip(last).is_some_and(|(first, last)| {
        last.received.saturating_duration_since(first.received) <= WAIT
    });
    match first.received.checked_add(WAIT).filter(|_| in_time) {
        Some(until) => Verdict::Wait(until),
        None => Verdict::Read,
    }
}

/// Block `request.number` taken from its pushes (SYNC.md 10.4, "Pushed blocks"), as the input of "apply block `N`", with
/// no log, resting on `finalized` (an `Fz` on the deployment's own chain, 4.1); none when it is to be read over HTTP.
pub async fn taken<T: RpcTransport>(
    pushes: Pushes,
    fetcher: &Fetcher<'_, T>,
    request: &BlockRequest,
    (finalized, mut view): ((u64, B256), watch::Receiver<HeadsView>),
) -> Option<BlockInput> {
    let addresses = fetcher.addresses(&request.watched);
    loop {
        if !pushes.active() || !fetcher.logs_bloom.is_some_and(LogsBloom::active) {
            return None;
        }
        let healthy = fetcher.pool.healthy();
        let found = verdict(
            &view.borrow_and_update(),
            (&healthy, fetcher.pool.threshold().max(1)),
            request,
            &addresses,
        );
        match found {
            Verdict::Read => return None,
            Verdict::Wait(until) => tokio::select! {
                changed = view.changed() => changed.ok()?,
                () = tokio::time::sleep_until(until) => return None,
            },
            Verdict::Take(head) => {
                return Some(BlockInput {
                    number: head.number,
                    hash: head.hash,
                    parent_hash: head.parent_hash,
                    time: head.timestamp,
                    logs: Vec::new(),
                    senders: BTreeMap::new(),
                    reason: Reason::Pushed,
                    finalized,
                    watched: request.watched.clone(),
                    creations: Vec::new(),
                });
            }
        }
    }
}

/// Whether the pushed block `number` is read over HTTP after it is taken.
pub fn sampled(number: u64) -> bool {
    number.is_multiple_of(CHECK_EVERY)
}

/// The block `taken` from pushes read over HTTP, its logs whatever its bloom (SYNC.md 10.4, "Pushed blocks"), once every
/// provider has it: another block at its number is a reorg, and a read that does not agree says nothing. The same block
/// with other fields is inconsistent. With logs, the state lacks them: the bloom rules out logs the block has, so neither
/// pushes nor blooms are gone by on this chain any more, and the deployment's task pauses it (10.2), on `queue`.
pub async fn check<T: RpcTransport>(
    (rpc, config, book_start): (Arc<Pool<T>>, DeploymentConfig, u64),
    (pushes, taken): (Pushes, BlockInput),
    (view, queue): (watch::Receiver<HeadsView>, Instructions),
) {
    tokio::time::sleep(CHECK_AFTER).await;
    let fetcher = Fetcher {
        pool: &rpc,
        config: &config,
        book_start,
        logs_bloom: None,
    };
    let request = BlockRequest {
        number: taken.number,
        parent: None,
        hash: Some(taken.hash),
        bloom: None,
        watched: taken.watched.clone(),
    };
    let hedge = Hedge::new(view, 0).uncounted();
    let read = match fetcher
        .hedged(&request, taken.finalized, Reason::Fetched, &hedge)
        .await
    {
        Ok(read) => read,
        Err(error) => {
            tracing::debug!(block = taken.number, %error, "pushed blocks: a check did not agree");
            return;
        }
    };
    if read.hash != taken.hash {
        return;
    }
    if !read.logs.is_empty() {
        let what = format!("block {} has {} logs", taken.hash, read.logs.len());
        pushes.inconsistent(push_inconsistency::LOGS, taken.number, &what);
        if let Some(gate) = LogsBloom::of(config.chain_id, true) {
            gate.turn_off();
        }
        // a closed queue: the live mode ended
        queue
            .send(Instruction::Missed {
                block: (taken.number, taken.hash),
            })
            .await
            .ok();
    } else if (read.parent_hash, read.time) != (taken.parent_hash, taken.time) {
        let what = format!("block {} read with another parent or time", taken.hash);
        pushes.inconsistent(push_inconsistency::HEADER, taken.number, &what);
    }
}

#[cfg(test)]
#[path = "push_tests.rs"]
mod tests;
