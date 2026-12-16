//! A range's tail part (SYNC.md 2.3, "Tail part"): blocks that can still be replaced, so every value is anchored to
//! one chain of agreed headers. Each step reads every block of the part at once, one read per block, the step's reads
//! asked together and each agreed on its own (3.3, "Reads asked together"): the headers, which MUST form one chain with
//! the block the range rests on; Q1 of every block by its hash (EIP-234); then Q2 to Q4 of every block by its hash, Q2
//! with every creation the part's Q1 found. Then the senders, each answer's block hash checked against the anchored
//! one. When the chain moves during the round, the round starts again; when the cursor block is no longer the parent,
//! the tail reorged (SYNC.md 4.2).

use alloy_primitives::{Address, B256};
use serde_json::Value;
use std::collections::BTreeMap;

use super::plan;
use super::range::{Part, RangeError, Reader, fetched, group, needed_senders, rest};
use super::reads;
use crate::rpc::agree::{AgreeError, Joint};
use crate::rpc::calls::{header_call, logs_call};
use crate::rpc::normalize;
use crate::rpc::{BlockTag, Header, LogBlocks, LogFilter, RpcError, RpcLog, RpcTransport};
use olobook_core::protocol::events::RawLog;

/// A tail part's blocks: every block of it (SYNC.md 6.1), each with its parent hash.
pub type TailPart = Part;

/// The block a tail part rests on: the cursor block, or the final part's last block when the range has one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Parent {
    /// Its number.
    pub number: u64,
    /// Its hash.
    pub hash: B256,
    /// It is the cursor block: a mismatch is then a reorg of the tail (SYNC.md 4.2), not a moving chain.
    pub is_cursor: bool,
}

impl<T: RpcTransport> Reader<'_, T> {
    /// Reads the tail part `[parent + 1, to]` (SYNC.md 2.3). `watched` are the clones and strategies known at the
    /// discovery watermark, the final part's creations included.
    pub async fn tail_part(
        &self,
        watched: &[Address],
        parent: Parent,
        to: u64,
    ) -> Result<TailPart, RangeError> {
        let from = parent.number.saturating_add(1);
        let headers = self.chain(parent, from, to).await?;
        let (q1, creations) = self.q1_step(&headers).await?;
        let mut watched = watched.to_vec();
        watched.extend(creations.iter().copied());
        let requests = rest(self.config, &watched);
        let rest = self.logs_step("Q2 to Q4", &headers, &requests).await?;
        let mut blocks = Vec::with_capacity(headers.len());
        for ((header, q1), rest) in headers.iter().zip(q1).zip(rest) {
            blocks.push((header, block_logs(header, q1.into_iter().chain(rest))?));
        }
        let froms = self.anchored_senders(&blocks).await?;
        let blocks = blocks
            .into_iter()
            .map(|(header, logs)| {
                fetched(
                    header.number.to(),
                    header.hash,
                    Some(header.parent_hash),
                    header.timestamp.to(),
                    logs,
                    &froms,
                )
            })
            .collect();
        Ok(Part {
            from,
            to,
            blocks,
            creations,
        })
    }

    /// Q1 of every block by its hash (SYNC.md 2.3, tail step 2): each block's logs, and the clones and strategies they
    /// create, in block order. Without the Broker source no Q1 is sent.
    async fn q1_step(
        &self,
        headers: &[Header],
    ) -> Result<(Vec<Vec<RpcLog>>, Vec<Address>), RangeError> {
        let Some(q1) = plan::q1(self.config) else {
            return Ok((headers.iter().map(|_| Vec::new()).collect(), Vec::new()));
        };
        let found = self.logs_step("Q1", headers, &[q1]).await?;
        let mut creations = Vec::new();
        for logs in &found {
            creations.extend(self.creations(logs.iter())?);
        }
        Ok((found, creations))
    }

    /// The logs of `requests` of every block of `headers` by its hash (SYNC.md 2.3, tail step 2; EIP-234), one read per
    /// block, asked together (3.3); each block's logs of every request, in request order. A read that cannot agree (a
    /// provider that no longer has the block counts as failed) starts the round again from the headers.
    async fn logs_step(
        &self,
        what: &str,
        headers: &[Header],
        requests: &[LogFilter],
    ) -> Result<Vec<Vec<RpcLog>>, RangeError> {
        let parts: Vec<Vec<LogFilter>> = requests.iter().map(plan::parts).collect();
        let reads: Vec<Joint> = headers
            .iter()
            .map(|header| {
                let by_hash = LogBlocks::Hash(header.hash);
                Joint {
                    name: format!("{what} of tail block {}", header.number),
                    lowest: Some(header.number.to::<u64>()),
                    calls: parts
                        .iter()
                        .flatten()
                        .map(|part| logs_call(by_hash, part))
                        .collect(),
                }
            })
            .collect();
        let counts: Vec<usize> = parts.iter().map(Vec::len).collect();
        let decode = |_: usize, values: Vec<Value>| logs_of(&counts, values);
        let agreed = self.pool.agree_each(&reads, &decode).await.map_err(moved)?;
        Ok(agreed
            .into_iter()
            .map(|read| read.value.into_iter().flatten().collect())
            .collect())
    }

    /// The senders the tail's blocks need (SYNC.md 2.3, tail step 3): each answer's block hash MUST be its block's
    /// anchored hash.
    async fn anchored_senders(
        &self,
        blocks: &[(&Header, BTreeMap<u32, RawLog>)],
    ) -> Result<BTreeMap<B256, Address>, RangeError> {
        let mut by_block = BTreeMap::new();
        for (header, logs) in blocks {
            by_block.insert(
                header.number.to::<u64>(),
                super::range::BlockLogs {
                    hash: Some(header.hash),
                    time: Some(header.timestamp.to()),
                    logs: logs.clone(),
                },
            );
        }
        let needed = needed_senders(self.config, self.book_start, &by_block);
        // the tail's blocks, the lowest first
        let lowest = by_block.keys().next().copied().unwrap_or(0);
        let senders = reads::senders(self.pool, &needed, lowest)
            .await
            .map_err(moved)?;
        for hash in &needed {
            let sender = senders.get(hash).ok_or_else(|| {
                RangeError::Moved(format!("transaction {hash} is not on the anchored chain"))
            })?;
            let anchored = by_block
                .iter()
                .find(|(_, block)| block.logs.values().any(|log| log.tx_hash == *hash))
                .and_then(|(_, block)| block.hash);
            if sender.block_hash != anchored {
                return Err(RangeError::Moved(format!(
                    "transaction {hash} answered from another block"
                )));
            }
        }
        Ok(reads::froms(&senders))
    }

    /// The agreed headers of `from ..= to`, one read per block asked together (SYNC.md 2.3, tail step 1; 3.3), one
    /// chain resting on `parent`.
    async fn chain(&self, parent: Parent, from: u64, to: u64) -> Result<Vec<Header>, RangeError> {
        let reads: Vec<Joint> = (from..=to)
            .map(|number| Joint {
                name: format!("the header of block {number}"),
                lowest: Some(number),
                calls: vec![header_call(BlockTag::Number(number))],
            })
            .collect();
        let agreed = self.pool.agree_each(&reads, &header_of).await?;
        let mut headers: Vec<Header> = Vec::with_capacity(agreed.len());
        let mut expected_parent = parent.hash;
        for (number, read) in (from..=to).zip(agreed) {
            let header = read
                .value
                .ok_or_else(|| RangeError::Moved(format!("no block {number}")))?;
            if header.number.to::<u64>() != number {
                return Err(RangeError::Inconsistent(format!(
                    "block {number} answered as {}",
                    header.number
                )));
            }
            if header.parent_hash != expected_parent {
                return Err(if number == from && parent.is_cursor {
                    RangeError::Reorged {
                        block: parent.number,
                    }
                } else {
                    RangeError::Moved(format!(
                        "block {number} does not rest on the block before it"
                    ))
                });
            }
            expected_parent = header.hash;
            headers.push(header);
        }
        Ok(headers)
    }
}

/// One tail block's logs (SYNC.md 2.3, tail step 2): every log MUST be of that block, by number and hash; deduplicated
/// by position (EVENTS.md 2).
fn block_logs(
    header: &Header,
    logs: impl Iterator<Item = RpcLog>,
) -> Result<BTreeMap<u32, RawLog>, RangeError> {
    let number: u64 = header.number.to();
    let logs: Vec<RpcLog> = logs.collect();
    if let Some(stray) = logs
        .iter()
        .find(|log| log.block_hash != header.hash || log.block_number.to::<u64>() != number)
    {
        return Err(RangeError::Moved(format!(
            "a log of block {number} names block {} {}",
            stray.block_number, stray.block_hash
        )));
    }
    let mut by_block = group(logs.iter())?;
    Ok(by_block
        .remove(&number)
        .map(|block| block.logs)
        .unwrap_or_default())
}

/// A header read's value (SYNC.md 3.5, "Block header"): none when the provider has no such block.
fn header_of(_: usize, values: Vec<Value>) -> Result<(Option<Header>, Vec<u8>), RpcError> {
    let header: Option<Header> = match values.into_iter().next() {
        Some(value) => {
            serde_json::from_value(value).map_err(|error| RpcError::Decode(error.to_string()))?
        }
        None => None,
    };
    let bytes = normalize::headers(&[header]);
    Ok((header, bytes))
}

/// A logs read's value (SYNC.md 3.5, "Logs of a set of requests"): each request's logs, the answers of its `counts`
/// parts merged in order.
fn logs_of(counts: &[usize], values: Vec<Value>) -> Result<(Vec<Vec<RpcLog>>, Vec<u8>), RpcError> {
    let mut values = values.into_iter();
    let mut answer = Vec::with_capacity(counts.len());
    for count in counts {
        let mut logs: Vec<RpcLog> = Vec::new();
        for value in values.by_ref().take(*count) {
            let part: Vec<RpcLog> = serde_json::from_value(value)
                .map_err(|error| RpcError::Decode(error.to_string()))?;
            logs.extend(part);
        }
        answer.push(logs);
    }
    let bytes = normalize::logs(&answer);
    Ok((answer, bytes))
}

/// A by-hash read that cannot agree (a provider that no longer has the block counts as failed): the round starts
/// again from the headers (SYNC.md 2.3, tail step 2).
fn moved(error: AgreeError) -> RangeError {
    match error {
        AgreeError::Split { .. }
        | AgreeError::Disagreement { .. }
        | AgreeError::Unavailable { .. } => RangeError::Moved(error.to_string()),
    }
}

#[cfg(test)]
#[path = "tail_tests.rs"]
mod tests;
