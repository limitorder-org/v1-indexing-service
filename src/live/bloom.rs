//! The logs bloom of the per-block fetch (SYNC.md 10.4, "The logs bloom"; CONFIG.md 3.4 `live.logs_bloom`): a block
//! whose header's `logsBloom` holds, of every kind of contract read, no address or none of its events has none of their
//! logs, so they are not asked for. The gate is per chain and, once a block has a log its bloom does not hold, off for
//! that chain for the rest of the process, counted and logged (SYNC.md 9): every block's logs read are checked for it.
//! One excluded block in `CHECK_EVERY` has its logs read all the same, delaying nothing: a log there turns it off too.

use alloy_primitives::{B256, Bloom, BloomInput};
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use tokio::sync::watch;

use super::block_fetch::{Fetcher, Hedge};
use super::heads::HeadsView;
use crate::fetch::plan::{self, Contracts, Group};
use crate::pipeline::instructions::{BlockInput, Instruction, Instructions};
use crate::rpc::agree::Pool;
use crate::rpc::{RpcLog, RpcTransport};

/// One block taken with no request in this many has its logs read all the same...
const CHECK_EVERY: u64 = 1_000;
/// ...this long after it was taken, when every provider has it.
const CHECK_AFTER: Duration = Duration::from_secs(2);

/// The chains whose gate a self-check turned off in this process.
static OFF: Mutex<BTreeSet<u64>> = Mutex::new(BTreeSet::new());

fn off() -> MutexGuard<'static, BTreeSet<u64>> {
    OFF.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A chain's gate, for a deployment whose `live.logs_bloom` is set.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogsBloom {
    chain_id: u64,
}

impl LogsBloom {
    /// The gate of chain `chain_id`, when `on` (`live.logs_bloom`); none otherwise.
    pub fn of(chain_id: u64, on: bool) -> Option<LogsBloom> {
        on.then_some(LogsBloom { chain_id })
    }

    /// Whether the gate is on: no self-check has turned it off for its chain in this process.
    pub fn active(self) -> bool {
        !off().contains(&self.chain_id)
    }

    /// A log of a block that its bloom does not hold: the gate is off for its chain for the rest of the process, which is
    /// counted (SYNC.md 9).
    pub fn missed(self) {
        off().insert(self.chain_id);
        crate::metrics::logs_bloom_miss(&self.label());
    }

    /// Its chain's label (SYNC.md 9).
    pub fn label(self) -> String {
        crate::metrics::chain(self.chain_id)
    }
}

/// Whether a block of `bloom` may have a log of `groups`: a bloom never leaves out the emitter or the topic 0 of a log
/// of its block, so a kind of contract has none there when the bloom holds none of its addresses, or none of the events
/// that it logs. Each kind is asked for its own events: one of all the kinds' a full bloom nearly always seems to hold.
pub fn may_hold(bloom: &Bloom, groups: &[Group]) -> bool {
    let holds = |input: &[u8]| bloom.contains_input(BloomInput::Raw(input));
    groups.iter().any(|(kind, addresses)| {
        let logged = kind.topics().iter().any(|event| holds(event.as_slice()));
        logged && addresses.iter().any(|address| holds(address.as_slice()))
    })
}

/// The self-check: the first emitter or topic of `logs` that `bloom` does not hold, if any.
pub fn first_left_out(bloom: &Bloom, logs: &[RpcLog]) -> Option<String> {
    logs.iter().find_map(|log| {
        if !bloom.contains_input(BloomInput::Raw(log.address.as_slice())) {
            return Some(format!(
                "the emitter {} of log {}",
                log.address, log.log_index
            ));
        }
        log.topics
            .iter()
            .find(|topic: &&B256| !bloom.contains_input(BloomInput::Raw(topic.as_slice())))
            .map(|topic| format!("the topic {topic} of log {}", log.log_index))
    })
}

/// Whether block `number`, taken with no request, has its logs read all the same.
pub fn sampled(number: u64) -> bool {
    number.is_multiple_of(CHECK_EVERY)
}

/// The logs of the block `taken`, which its bloom excluded, read all the same once every provider has it (SYNC.md 10.4,
/// "The logs bloom"). With logs, the state lacks them: the gate is off for its chain, whichever of the two causes it is,
/// and the deployment's task pauses it (10.2), on `queue`. A read that does not agree says nothing.
pub async fn check<T: RpcTransport>(
    (rpc, contracts, book_start): (Arc<Pool<T>>, Contracts, u64),
    (gate, taken): (LogsBloom, BlockInput),
    (view, queue): (watch::Receiver<HeadsView>, Instructions),
) {
    tokio::time::sleep(CHECK_AFTER).await;
    let fetcher = Fetcher {
        pool: &rpc,
        contracts: &contracts,
        book_start,
        logs_bloom: None,
        push_headers: false,
    };
    let block = (taken.number, taken.hash);
    let hedge = Hedge::new(view, 0).uncounted();
    let answer = match fetcher.logs(block, (&taken.watched, None), &hedge).await {
        Ok(answer) => answer,
        Err(error) => {
            tracing::debug!(block = taken.number, %error, "logs bloom: a check did not agree");
            return;
        }
    };
    // a block with none of our contracts' logs has none of the tokens' beside them (SYNC.md 10.4 step 3)
    let ours = plan::block(&contracts, &answer.watched).addresses;
    if let Some(log) = (answer.logs.iter()).find(|log| ours.contains(&log.address)) {
        tracing::error!(
            chain = gate.label(),
            block = taken.number,
            emitter = %log.address,
            topic0 = log.topics.first().map(tracing::field::display),
            "logs bloom: a block the gate excluded has this log: the chain's blooms leave logs out, or the contract logs \
             an event the service does not know; the gate is off for this chain"
        );
        gate.missed();
        // a closed queue: the live mode ended
        queue.send(Instruction::Missed { block }).await.ok();
    }
}

#[cfg(test)]
#[path = "bloom_tests.rs"]
mod tests;
