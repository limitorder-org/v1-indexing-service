//! Drives olobook-core over a batch's applied blocks (SYNC.md 6.1). Each block goes in as the core's `BlockInput`
//! (the sources it sets, its logs, its transactions' senders) and comes out as the core's `BlockOutput` (touched pairs,
//! history rows, flows, registered tokens, hashes). No rule of EVENTS.md 4 to 8 is here: the core applies every one.
//!
//! The logs applied are exactly those a block message carries (API.md 4.3): a transaction whose only fetched logs are
//! `Transfer`s is left out, since it changes nothing (EVENTS.md 6). A follower that applies the message reaches the
//! same state (SYNC.md 6.3).

use alloy_primitives::{Address, B256};
use olobook_core::protocol::events::RawLog;
use olobook_core::protocol::topics;
use olobook_core::state::{ApplyError, BlockInput, BlockOutput, DeploymentState, Sources};
use std::collections::BTreeMap;

use crate::fetch::FetchedBlock;

/// A block applied in memory, with everything its commit and its message need.
#[derive(Clone, Debug)]
pub struct AppliedBlock {
    /// Its number.
    pub number: u64,
    /// Its hash.
    pub hash: B256,
    /// Its parent's hash, when its header was read.
    pub parent_hash: Option<B256>,
    /// Its time, unix seconds.
    pub time: u64,
    /// The logs applied: its message's `logs`.
    pub logs: Vec<RawLog>,
    /// The senders read for it: its message's `senders`.
    pub senders: BTreeMap<B256, Address>,
    /// The routers and factories it sets, when it changes the state's: its message's `sources`.
    pub sources: Option<Sources>,
    /// What the core produced.
    pub output: BlockOutput,
}

/// A block the core refused, with the blocks of the batch applied before it (the caller rolls them back).
#[derive(Debug, thiserror::Error)]
#[error("block {block}: {source}")]
pub struct ApplyFailure {
    /// The block refused.
    pub block: u64,
    /// The blocks applied before it, which the caller undoes (SYNC.md 6.1).
    pub applied: usize,
    /// Why.
    pub source: ApplyError,
}

/// Applies `blocks`, read by `sources`, in order: each sets them when the state's differ, the first one and again the
/// first after a rollback of that one (SYNC.md 7.9, "The block that changes the lists"). On a refusal the state holds the
/// blocks before the refused one; the caller undoes the batch (`rollback_to`).
pub fn apply_blocks(
    state: &mut DeploymentState,
    blocks: &[FetchedBlock],
    sources: &Sources,
) -> Result<Vec<AppliedBlock>, ApplyFailure> {
    let mut applied = Vec::with_capacity(blocks.len());
    for block in blocks {
        let logs = without_transfer_only_transactions(&block.logs);
        let sets = Some(sources).filter(|sources| *sources != state.book().sources());
        let input = BlockInput {
            number: block.number,
            hash: block.hash,
            time: block.time,
            sources: sets,
            logs: &logs,
            senders: &block.senders,
        };
        let output = state.apply_block(&input).map_err(|source| ApplyFailure {
            block: block.number,
            applied: applied.len(),
            source,
        })?;
        applied.push(AppliedBlock {
            number: block.number,
            hash: block.hash,
            parent_hash: block.parent_hash,
            time: block.time,
            logs,
            senders: block.senders.clone(),
            sources: sets.cloned(),
            output,
        });
        crate::fault!("applied_block");
    }
    Ok(applied)
}

/// The block's logs without the transactions whose every fetched log is a `Transfer` (API.md 4.3). A transaction's
/// logs are consecutive (EVENTS.md 1.3).
pub fn without_transfer_only_transactions(logs: &[RawLog]) -> Vec<RawLog> {
    let mut kept = Vec::with_capacity(logs.len());
    for transaction in logs.chunk_by(|a, b| a.tx_hash == b.tx_hash) {
        let only_transfers = transaction
            .iter()
            .all(|log| log.topics.first() == Some(&topics::TRANSFER));
        if !only_transfers {
            kept.extend_from_slice(transaction);
        }
    }
    kept
}

#[cfg(test)]
mod tests {
    use super::*;

    fn log(index: u32, tx: u8, topic: B256) -> RawLog {
        RawLog {
            address: Address::repeat_byte(1),
            topics: vec![topic],
            data: Vec::new(),
            log_index: index,
            tx_hash: B256::repeat_byte(tx),
            tx_index: u32::from(tx),
        }
    }

    /// Spec: API 4.3 (BlockMessage `logs`: a transaction whose only fetched logs are Transfers is left out); EVENTS 6
    #[test]
    fn transfer_only_transactions_are_left_out() {
        let logs = vec![
            log(0, 1, topics::TRANSFER),
            log(1, 2, topics::TRANSFER),
            log(2, 2, topics::TAKE),
            log(3, 3, topics::TRANSFER),
            log(4, 3, topics::TRANSFER),
        ];
        let kept = without_transfer_only_transactions(&logs);
        let indices: Vec<u32> = kept.iter().map(|log| log.log_index).collect();
        assert_eq!(indices, vec![1, 2]);
    }
}
