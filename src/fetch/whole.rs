//! A block read whole (SYNC.md 2.3, "A block refused as too big"): what a provider that refuses one block's logs as too
//! big is asked in their place. The block's transactions, then the receipt of every one of them, in the batches of 2.5.
//! Each receipt MUST be of its transaction and of that block, and the logs, in the block's order, MUST each name their
//! transaction, their block and the next log index from 0, else the answer is failed. The logs a read's filters match
//! are then taken from them as `eth_getLogs` matches them, so the answer has the bytes (3.5) of one read by logs.

use alloy_primitives::{Address, B256, U64};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

use crate::rpc::calls::{header_call, receipt_call};
use crate::rpc::classify::{Attempt, is_too_big};
use crate::rpc::{BlockTag, LogFilter, Provider, Receipt, RpcError, RpcLog, RpcTransport};

/// A block with the hashes of its transactions, in order (`eth_getBlockByNumber(n, false)`).
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct Block {
    number: U64,
    hash: B256,
    transactions: Vec<B256>,
}

/// Every log of a block, and the sender of each of its transactions.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Whole {
    /// The logs, by log index.
    pub logs: Vec<RpcLog>,
    /// Each transaction's `from`.
    pub froms: BTreeMap<B256, Address>,
}

/// An answer that is not the block's: failed (SYNC.md 3.3).
fn failed(what: String) -> Attempt {
    Attempt::Failed {
        attempts: 1,
        error: RpcError::Decode(what),
    }
}

fn decode<V: DeserializeOwned>(value: Value) -> Result<V, Attempt> {
    serde_json::from_value(value).map_err(|error| failed(error.to_string()))
}

/// Block `number` read whole from one provider (SYNC.md 2.3, "A block refused as too big"), whose hash MUST be `hash`
/// when the read names one. `lacks` is called at each answer saying the provider lacks the block (2.5, "Not found"). A
/// receipt refused as too big too, by a refusal that names a size, once its attempts are spent, is [`Attempt::TooBig`]:
/// the provider has no way left to answer.
pub async fn read<T: RpcTransport>(
    provider: &Provider<T>,
    (number, hash): (u64, Option<B256>),
    lacks: &(dyn Fn() + Sync),
) -> Result<Whole, Attempt> {
    let lacking = |_: usize, value: &Value| value.is_null();
    let header = [header_call(BlockTag::Number(number))];
    let answers = provider.batch_noting(&header, &lacking, 0, lacks).await?;
    let block: Block = decode(answers.into_iter().next().unwrap_or(Value::Null))?;
    if block.number.to::<u64>() != number || hash.is_some_and(|hash| hash != block.hash) {
        return Err(failed(format!(
            "block {number} answered as {} {}",
            block.number, block.hash
        )));
    }
    let calls: Vec<(&str, Value)> = block
        .transactions
        .iter()
        .map(|transaction| receipt_call(*transaction))
        .collect();
    let answers = provider
        .batch_noting(&calls, &lacking, 0, lacks)
        .await
        .map_err(|attempt| too_big(number, attempt))?;
    let mut whole = Whole::default();
    for (place, answer) in answers.into_iter().enumerate() {
        whole.add(&block, place, decode(answer)?)?;
    }
    Ok(whole)
}

/// What a receipt of block `number` that was not answered means: refused as too big (SYNC.md 2.5, a refusal that names
/// a size), the provider has no way left to answer; anything else fails its answer.
fn too_big(number: u64, attempt: Attempt) -> Attempt {
    match attempt {
        Attempt::Failed { error, .. } if is_too_big("eth_getTransactionReceipt", &error) => {
            Attempt::TooBig {
                block: number,
                error,
            }
        }
        Attempt::Split { .. } | Attempt::TooBig { .. } | Attempt::Failed { .. } => attempt,
    }
}

impl Whole {
    /// The receipt of the transaction at `place` of `block`, its logs after those of the transactions before it
    /// (SYNC.md 2.3, "A block refused as too big", its checks).
    fn add(&mut self, block: &Block, place: usize, receipt: Receipt) -> Result<(), Attempt> {
        if block.transactions.get(place) != Some(&receipt.transaction_hash)
            || receipt.block_hash != block.hash
            || receipt.block_number != block.number
        {
            return Err(failed(format!(
                "the receipt at {place} of block {} is of transaction {} of block {} {}",
                block.number, receipt.transaction_hash, receipt.block_number, receipt.block_hash
            )));
        }
        for log in receipt.logs {
            let own = log.transaction_hash == receipt.transaction_hash
                && log.block_hash == block.hash
                && log.block_number == block.number
                && !log.removed;
            if !own || !is(log.transaction_index, place) || !is(log.log_index, self.logs.len()) {
                return Err(failed(format!(
                    "log {} of transaction {} is not log {} of block {}",
                    log.log_index,
                    receipt.transaction_hash,
                    self.logs.len(),
                    block.number
                )));
            }
            self.logs.push(log);
        }
        self.froms.insert(receipt.transaction_hash, receipt.from);
        Ok(())
    }

    /// The logs of each of `requests`, as `eth_getLogs` answers them.
    pub fn answers(&self, requests: &[LogFilter]) -> Vec<Vec<RpcLog>> {
        (requests.iter())
            .map(|filter| self.matching(filter))
            .collect()
    }

    /// The logs `filter` matches, by log index, as `eth_getLogs` matches them: any emitter for an empty address list;
    /// topics by position, a log with fewer topics than the filter's positions matching none.
    pub fn matching(&self, filter: &LogFilter) -> Vec<RpcLog> {
        let addresses: BTreeSet<Address> = filter.addresses.iter().copied().collect();
        self.logs
            .iter()
            .filter(|log| {
                (addresses.is_empty() || addresses.contains(&log.address))
                    && filter.topics.len() <= log.topics.len()
                    && (filter.topics.iter().zip(&log.topics)).all(|(wanted, topic)| {
                        wanted.as_ref().is_none_or(|any| any.contains(topic))
                    })
            })
            .cloned()
            .collect()
    }
}

/// Whether the quantity `value` is `place`.
fn is(value: U64, place: usize) -> bool {
    u64::try_from(place).is_ok_and(|place| value.to::<u64>() == place)
}

#[cfg(test)]
#[path = "whole_tests.rs"]
mod tests;
