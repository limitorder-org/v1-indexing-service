//! What a provider answers for the logs of a block it does not have, asked by a hash (VERIFICATION.md 7): the per-block
//! fetch takes a block's logs on their own (SYNC.md 10.4 step 2), so such an answer must be an error. An empty list
//! would read as a block without logs.

use alloy_primitives::{Address, B256, keccak256};
use olobook_indexer::rpc::calls::{header_call, logs_call};
use olobook_indexer::rpc::classify::is_not_found;
use olobook_indexer::rpc::{BlockTag, HttpTransport, LogBlocks, LogFilter, Provider, RpcError};
use serde_json::Value;
use std::collections::BTreeSet;

use super::http::{UNCLEAR_PAUSE, shown};
use super::mask::Mask;
use super::report::{Finding, Verdict};

/// How often each way of asking is tried: a provider behind a load balancer answers from several backends.
const ASKED: u64 = 30;

/// The answer to one `eth_getLogs`.
pub(crate) enum Logs {
    /// An error SYNC.md 2.5 reads as not found: the provider lacks the block.
    Lacks,
    /// A list of logs.
    Listed(Vec<Value>),
    /// Another error, masked and shortened: it says nothing of the block.
    Unclear(String),
}

/// `answer` as the service reads it (SYNC.md 2.5).
pub(crate) fn read(answer: Result<Value, RpcError>, mask: &Mask) -> Logs {
    match answer {
        Ok(Value::Array(logs)) => Logs::Listed(logs),
        Ok(other) => Logs::Unclear(mask.text(&format!("not a list: {other}"))),
        Err(error) if is_not_found("eth_getLogs", &error) => Logs::Lacks,
        Err(error) => Logs::Unclear(shown(&error, mask)),
    }
}

/// The counts of one way of asking.
#[derive(Default)]
struct Counts {
    lacking: u64,
    listed: u64,
    unclear: u64,
    errors: BTreeSet<String>,
}

impl Counts {
    fn said(&self) -> String {
        let unclear = if self.unclear > 0 {
            format!(", {} nothing of it", self.unclear)
        } else {
            String::new()
        };
        format!(
            "{} of {ASKED} that it lacks the block, {} a list{unclear}",
            self.lacking, self.listed
        )
    }
}

/// The logs of `book` in blocks no chain has, each by a hash of its own, asked alone and in a batch beside the latest
/// header: a pass when each answer says that the provider lacks the block, a FAIL when one is a list. An answer that
/// says nothing of the block is asked for again once, after `UNCLEAR_PAUSE`.
pub(crate) async fn unknown_hash(
    provider: &Provider<HttpTransport>,
    book: Address,
    mask: &Mask,
) -> Finding {
    let filter = LogFilter {
        addresses: vec![book],
        topics: Vec::new(),
    };
    let (mut alone, mut beside) = (Counts::default(), Counts::default());
    for (batched, counts) in [(false, &mut alone), (true, &mut beside)] {
        for number in 0..ASKED {
            let hash = keccak256(format!("a block no chain has: {batched} {number}"));
            let mut answer = logs(provider, &filter, (hash, batched), mask).await;
            // one pause serves all: a provider that says nothing of the block after it says so for the rest
            if matches!(answer, Logs::Unclear(_)) && counts.unclear == 0 {
                tokio::time::sleep(UNCLEAR_PAUSE).await;
                answer = logs(provider, &filter, (hash, batched), mask).await;
            }
            // each count is at most ASKED
            match answer {
                Logs::Lacks => counts.lacking = counts.lacking.saturating_add(1),
                Logs::Listed(_) => counts.listed = counts.listed.saturating_add(1),
                Logs::Unclear(error) => {
                    counts.unclear = counts.unclear.saturating_add(1);
                    counts.errors.insert(error);
                }
            }
        }
    }
    let verdict = if alone.listed > 0 || beside.listed > 0 {
        Verdict::Fail
    } else if alone.unclear > 0 || beside.unclear > 0 {
        Verdict::Judge
    } else {
        Verdict::Pass
    };
    // the counts first, the errors last: the report cuts a long evidence at its end
    let mut evidence = format!(
        "asked alone: {}; beside a header: {}",
        alone.said(),
        beside.said()
    );
    if let Some(error) = alone.errors.union(&beside.errors).next() {
        evidence.push_str(&format!("; nothing of the block: ({error})"));
    }
    Finding::new(Some(provider.index()), "unknown hash", verdict, evidence)
}

/// The logs of `filter` in the block `hash`, asked alone or, when `batched`, in a batch beside the latest header.
async fn logs(
    provider: &Provider<HttpTransport>,
    filter: &LogFilter,
    (hash, batched): (B256, bool),
    mask: &Mask,
) -> Logs {
    let (method, params) = logs_call(LogBlocks::Hash(hash), filter);
    if !batched {
        return read(provider.call::<Value>(method, params).await, mask);
    }
    let calls = [header_call(BlockTag::Latest), (method, params)];
    let answer = match provider.batch(&calls).await {
        Ok(answers) => answers
            .into_iter()
            .nth(1)
            .unwrap_or_else(|| Err(RpcError::Decode("no answer".to_owned()))),
        Err(error) => Err(error),
    };
    read(answer, mask)
}
