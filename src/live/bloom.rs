//! The logs bloom of the per-block fetch (SYNC.md 10.4, "The logs bloom"; CONFIG.md 3.4 `live.logs_bloom`): a block
//! whose agreed header's `logsBloom` holds none of the addresses its logs are asked for has none of their logs, so they
//! are not asked for. The gate is per chain and, once a block's logs show a log its bloom does not hold, off for that
//! chain for the rest of the process: the self-check, which counts and logs it (SYNC.md 9).

use alloy_primitives::{Address, B256, Bloom, BloomInput};
use std::collections::BTreeSet;
use std::sync::{Mutex, MutexGuard, PoisonError};

use crate::rpc::RpcLog;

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

    /// Turns the gate off for its chain, for the rest of the process.
    pub fn turn_off(self) {
        off().insert(self.chain_id);
    }

    /// Its chain's label (SYNC.md 9).
    pub fn label(self) -> String {
        crate::metrics::chain(self.chain_id)
    }
}

/// Whether `bloom` may hold a log of one of `addresses`: a bloom never leaves out an emitter of its block's logs, so
/// one that holds none of them rules their logs out.
pub fn may_hold(bloom: &Bloom, addresses: &[Address]) -> bool {
    addresses
        .iter()
        .any(|address| bloom.contains_input(BloomInput::Raw(address.as_slice())))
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

#[cfg(test)]
#[path = "bloom_tests.rs"]
mod tests;
