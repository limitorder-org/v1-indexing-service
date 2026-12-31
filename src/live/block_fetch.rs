//! The per-block fetch (SYNC.md 10.4): one block taken on its own, for every part that needs a block (the live mode's
//! blocks, a planned handover's successor's). First its header: the one the providers pushed alike (`push`), or else read
//! over HTTP by its number and agreed. Then its logs, by the header's hash (EIP-234; the book, the routers, the factories
//! and every clone and strategy registered below the block, with no topics; a factory's log kept only when Q1 matches
//! it), unless the header's bloom rules them out (`bloom`). Each provider asked for them answers in batches (SYNC.md 2.5,
//! Batches): the logs; then the logs of the clones and strategies the block creates, by the same hash, with the receipts
//! of every transaction with a log, whose `Transfer`s that Q3 or Q4 match by position are taken and whose `from` is the
//! sender. The answer, normalized as SYNC.md 3.5's "One block's logs", is agreed as any read (3.3). The same block read by
//! a catch-up round yields the same logs and senders (SYNC.md 2.3).

use alloy_primitives::{Address, B256, Bloom, U64};
use olobook_core::protocol::events::RawLog;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;
use tokio::sync::watch;

use crate::fetch::plan::{self, Contracts, Created, Requests};
use crate::fetch::range::{self, BlockLogs};
use crate::live::bloom::{self, LogsBloom};
use crate::live::heads::HeadsView;
use crate::live::push;
use crate::pipeline::instructions::{BlockInput, Reason};
use crate::rpc::agree::{AgreeError, Dispute, Disputed, Hedging, Lacking, Pool, Read};
use crate::rpc::calls::{header_call, logs_call, receipt_call};
use crate::rpc::classify::Attempt;
use crate::rpc::normalize;
use crate::rpc::ws::NewHead;
use crate::rpc::{
    BlockTag, Header, LogBlocks, LogFilter, Provider, Receipt, RpcError, RpcLog, RpcTransport,
};

/// The per-block fetch of one deployment: its providers and what they are asked for.
#[derive(Clone, Copy)]
pub struct Fetcher<'a, T> {
    /// The deployment's providers.
    pub pool: &'a Pool<T>,
    /// The contracts read.
    pub contracts: &'a Contracts,
    /// The book's deployment block (SYNC.md 2.4: its first log's sender is read).
    pub book_start: u64,
    /// The chain's gate of the logs bloom, when `live.logs_bloom` is set (SYNC.md 10.4, "The logs bloom").
    pub logs_bloom: Option<LogsBloom>,
    /// `live.push_headers`: whether a header is taken from the providers' pushes (SYNC.md 10.4, "Pushed headers").
    pub push_headers: bool,
}

/// SYNC.md 10.4's input: the block `number`; the hash expected for its parent, when known (the deployment's at `N − 1`,
/// or that of the block `N − 1` taken and not yet applied); the clones and strategies registered below it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockRequest {
    /// `N`.
    pub number: u64,
    /// The hash its parent must have.
    pub parent: Option<B256>,
    /// The clones and strategies registered by the blocks below `N`.
    pub watched: Created,
}

impl BlockRequest {
    /// SYNC.md 10.4 step 1: `header`, the block's, MUST rest on the parent expected, when that is known.
    fn chained(&self, header: &NewHead) -> Result<(), FetchError> {
        match self.parent {
            Some(expected) if expected != header.parent_hash => Err(FetchError::NotChained {
                number: self.number,
                parent: header.parent_hash,
                expected,
            }),
            Some(_) | None => Ok(()),
        }
    }
}

/// One provider's answer for a block's logs (SYNC.md 10.4 steps 2 and 3).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Answer {
    /// The kept logs of step 2 and the `Transfer`s of step 3, deduplicated, by log index.
    pub logs: Vec<RpcLog>,
    /// The senders of the transactions that need one (EVENTS.md 7.1).
    pub senders: BTreeMap<B256, Address>,
    /// The clones and strategies the logs were read with: the request's and the block's own creations.
    pub watched: Created,
    /// The clones and strategies the block creates.
    pub creations: Created,
}

/// A block's logs name no other block: their digests are logged (SYNC.md 3.3 step 5).
impl Disputed for Answer {}

impl Disputed for NewHead {
    fn dispute(&self, accepted: &Self) -> Option<Dispute> {
        row(self).dispute(&row(accepted))
    }
}

/// The header's row, as headers are compared (SYNC.md 3.5).
fn row(head: &NewHead) -> Header {
    Header {
        number: U64::from(head.number),
        hash: head.hash,
        parent_hash: head.parent_hash,
        timestamp: U64::from(head.timestamp),
    }
}

/// Why the per-block fetch has no block.
#[derive(Debug, thiserror::Error)]
pub enum FetchError {
    /// The read did not agree (SYNC.md 3.6).
    #[error(transparent)]
    Agree(#[from] AgreeError),
    /// The header does not rest on the expected parent: the rollback handler checks the chain (SYNC.md 10.5).
    #[error("block {number} rests on {parent}, not on {expected}")]
    NotChained {
        /// The block.
        number: u64,
        /// Its parent hash.
        parent: B256,
        /// The hash it had to rest on.
        expected: B256,
    },
}

/// A read's hedged asks in the live mode (SYNC.md 10.4, "Hedged asks"): the head trigger's view, which says which
/// providers have named the block, `live.fetch_hedge_ms`, and whether they are counted.
#[derive(Clone, Debug)]
pub struct Hedge {
    /// The head trigger's view.
    pub view: watch::Receiver<HeadsView>,
    /// `live.fetch_hedge_ms`; none when 0.
    pub delay: Option<Duration>,
    /// Counted in `olobook_fetch_hedges_total`: by the writer, not by a planned handover's successor (SYNC.md 9, 7.8).
    pub counted: bool,
}

impl Hedge {
    /// The hedging of the live mode's reads: `view`, and `fetch_hedge_ms` (0 turns the trigger by time off).
    pub fn new(view: watch::Receiver<HeadsView>, fetch_hedge_ms: u32) -> Hedge {
        Hedge {
            view,
            delay: (fetch_hedge_ms > 0).then(|| Duration::from_millis(u64::from(fetch_hedge_ms))),
            counted: true,
        }
    }

    /// The same hedging, its hedged asks not counted: a successor's, which shares the writer's labels (SYNC.md 7.8).
    #[must_use]
    pub fn uncounted(self) -> Hedge {
        Hedge {
            counted: false,
            ..self
        }
    }

    /// That of a read of block `number`.
    pub fn of(&self, number: u64) -> Hedging<HeadsView, impl Fn(&HeadsView, usize) -> bool> {
        Hedging {
            view: self.view.clone(),
            named: move |view: &HeadsView, index: usize| view.has_named(index, number),
            delay: self.delay,
            counted: self.counted,
        }
    }
}

/// An answer that cannot be the chain's: the provider's answer is failed (SYNC.md 3.3).
fn failed(what: String) -> Attempt {
    Attempt::Failed {
        attempts: 1,
        error: RpcError::Decode(what),
    }
}

/// The value of a call, decoded.
fn decode<V: serde::de::DeserializeOwned>(value: Value) -> Result<V, Attempt> {
    serde_json::from_value(value).map_err(|error| failed(error.to_string()))
}

impl<T: RpcTransport> Fetcher<'_, T> {
    /// The block of `request` (SYNC.md 10.4), as the input of "apply block `N`" (10.2), resting on `finalized` (4.1): its
    /// header, which MUST rest on `request.parent` when that is known, then its logs, unless its bloom rules them out.
    pub async fn block(
        &self,
        request: &BlockRequest,
        finalized: (u64, B256),
        hedge: &Hedge,
    ) -> Result<BlockInput, FetchError> {
        let pushed = if self.push_headers {
            push::header(self.pool, request.number, hedge.view.clone()).await
        } else {
            None
        };
        // the reason a block with nothing more to ask counts under (SYNC.md 9); a pushed header that does not chain
        // says that the pushes or the deployment are of a branch left, not which: the chain is asked
        let (mut header, mut reason) = match pushed {
            Some(header) if request.chained(&header).is_ok() => (header, Reason::Pushed),
            Some(_) | None => (self.header(request.number, hedge).await?, Reason::Fetched),
        };
        loop {
            request.chained(&header)?;
            if self.ruled_out(&header, &request.watched) {
                let none = Answer {
                    watched: request.watched.clone(),
                    ..Answer::default()
                };
                return input(&header, none, (finalized, reason));
            }
            let block = (header.number, header.hash);
            match self
                .logs(block, (&request.watched, header.bloom()), hedge)
                .await
            {
                Ok(answer) => return input(&header, answer, (finalized, Reason::Fetched)),
                // no provider has the block any more: a reorg replaced it since its header was taken, unless the header
                // read now is still its own
                Err(error @ AgreeError::Unavailable { .. }) => {
                    let now = self.header(request.number, hedge).await?;
                    if now.hash == header.hash {
                        return Err(error.into());
                    }
                    (header, reason) = (now, Reason::Fetched);
                }
                Err(error) => return Err(error.into()),
            }
        }
    }

    /// Whether the block's logs are excluded by its bloom, with the gate on (SYNC.md 10.4, "The logs bloom").
    fn ruled_out(&self, header: &NewHead, watched: &Created) -> bool {
        self.logs_bloom.is_some_and(LogsBloom::active)
            && header.bloom().is_some_and(|bloom| {
                !bloom::may_hold(&bloom, &plan::emitters(self.contracts, watched))
            })
    }

    /// Block `number`'s header over HTTP, agreed (SYNC.md 10.4 step 1).
    async fn header(&self, number: u64, hedge: &Hedge) -> Result<NewHead, AgreeError> {
        let read = format!("the header of block {number}");
        let agreed = (self.pool)
            .agree_hedged(
                Read::at(&read, number),
                |provider, lacking| {
                    Box::pin(async move {
                        let calls = [header_call(BlockTag::Number(number))];
                        let missing = |_: usize, value: &Value| value.is_null();
                        let answers = provider
                            .batch_noting(&calls, &missing, &|| lacking.noted())
                            .await?;
                        let header = (answers.first())
                            .and_then(NewHead::parse)
                            .filter(|header| header.number == number)
                            .ok_or_else(|| failed(format!("no header of block {number}")))?;
                        let bytes = normalize::headers(&[Some(row(&header))]);
                        Ok((header, bytes))
                    })
                },
                hedge.of(number),
            )
            .await?;
        Ok(agreed.value)
    }

    /// The logs of the block `(number, hash)`, agreed (SYNC.md 10.4 steps 2 and 3), read with `watched` and checked against
    /// the block's `bloom`, when known.
    pub async fn logs(
        &self,
        (number, hash): (u64, B256),
        (watched, bloom): (&Created, Option<Bloom>),
        hedge: &Hedge,
    ) -> Result<Answer, AgreeError> {
        let read = format!("the logs of block {number}");
        let agreed = (self.pool)
            .agree_hedged(
                Read::at(&read, number),
                |provider, lacking| {
                    let (reading, watched) = (self.reading(Some(lacking)), watched.clone());
                    Box::pin(async move {
                        let answer = reading
                            .answer(provider, (number, hash), (&watched, bloom))
                            .await?;
                        let bytes = normalize::block_logs(&answer.logs, &answer.senders);
                        Ok((answer, bytes))
                    })
                },
                hedge.of(number),
            )
            .await?;
        Ok(agreed.value)
    }

    fn reading(&self, lacking: Option<Lacking>) -> Reading {
        Reading {
            contracts: self.contracts.clone(),
            requests: plan::requests(self.contracts, &Created::default()),
            book_start: self.book_start,
            lacking,
            gate: self.logs_bloom,
        }
    }
}

/// The block of `header` with the logs of `answer`, as the input of "apply block `N`" (SYNC.md 10.2).
fn input(
    header: &NewHead,
    answer: Answer,
    (finalized, reason): ((u64, B256), Reason),
) -> Result<BlockInput, FetchError> {
    let logs = raw_logs(&answer.logs).map_err(|_| {
        FetchError::Agree(AgreeError::Disagreement {
            read: format!("the logs of block {}", header.number),
            finalized: false,
        })
    })?;
    Ok(BlockInput {
        number: header.number,
        hash: header.hash,
        parent_hash: header.parent_hash,
        time: header.timestamp,
        logs,
        senders: answer.senders,
        reason,
        finalized,
        watched: answer.watched,
        creations: answer.creations,
    })
}

/// What one provider's reads of a block's logs need: the contracts read and the book's deployment block. Owned, so
/// that an agreement's asks (SYNC.md 3.3) can carry it.
#[derive(Clone, Debug)]
struct Reading {
    contracts: Contracts,
    /// The requests a round would send for the contracts listed (SYNC.md 2.3): a factory's log is kept, and a receipt's
    /// `Transfer` taken, only when one of them returns it.
    requests: Requests,
    book_start: u64,
    /// In a hedged read, how its ask says the provider lacks the block (SYNC.md 10.4, "Hedged asks").
    lacking: Option<Lacking>,
    /// The logs bloom's gate, for the check of the logs read (SYNC.md 10.4, "The logs bloom").
    gate: Option<LogsBloom>,
}

impl Reading {
    /// The provider answered that it lacks the block: in a hedged read, a provider that has named it is asked at once
    /// (SYNC.md 10.4, "Hedged asks").
    fn lacks(&self) {
        if let Some(lacking) = &self.lacking {
            lacking.noted();
        }
    }

    /// One batch of `provider`'s, with SYNC.md 2.5's retries.
    async fn batch<T: RpcTransport>(
        &self,
        provider: &Provider<T>,
        calls: &[(&str, Value)],
        missing: &(dyn Fn(usize, &Value) -> bool + Sync),
    ) -> Result<Vec<Value>, Attempt> {
        provider
            .batch_noting(calls, missing, &|| self.lacks())
            .await
    }

    /// Whether `log` is kept (SYNC.md 10.4 step 2): a factory's only when Q1 matches it.
    fn kept(&self, log: &RpcLog) -> bool {
        (self.requests.q1.iter())
            .all(|q1| !q1.addresses.contains(&log.address) || q1.matches(&log.topics))
    }

    /// Whether `log`, from a receipt, is one that Q3 or Q4 returns (SYNC.md 2.3, 10.4 step 3): a `Transfer` into or out of
    /// the book, with any topics after those. Neither is sent without a router or a BrokerFactory listed.
    fn transfer(&self, log: &RpcLog) -> bool {
        (self.requests.q3.iter().chain(&self.requests.q4)).any(|filter| filter.matches(&log.topics))
    }

    /// The logs of `filter` in the block `hash`, one call per part of its address list, as one batch.
    async fn logs_by_hash<T: RpcTransport>(
        &self,
        provider: &Provider<T>,
        hash: B256,
        filter: &LogFilter,
    ) -> Result<Vec<RpcLog>, Attempt> {
        let calls: Vec<(&str, Value)> = plan::parts(filter)
            .iter()
            .map(|part| logs_call(LogBlocks::Hash(hash), part))
            .collect();
        let answers = self.batch(provider, &calls, &|_, _| false).await?;
        let mut logs = Vec::new();
        for answer in answers {
            logs.extend(decode::<Vec<RpcLog>>(answer)?);
        }
        Ok(logs)
    }

    /// One provider's answer for the logs of the block `(number, hash)`, read with `watched`.
    async fn answer<T: RpcTransport>(
        &self,
        provider: &Provider<T>,
        block: (u64, B256),
        watched: (&Created, Option<Bloom>),
    ) -> Result<Answer, Attempt> {
        match self.read_by_hash(provider, block, watched).await {
            // SYNC.md 2.3, "A block refused as too big"
            Err(Attempt::Split { .. }) => self.read_whole(provider, block, watched).await,
            read => read,
        }
    }

    /// Steps 2 and 3 by the block's hash; step 2's logs checked against the block's `bloom` (10.4, "The logs bloom").
    async fn read_by_hash<T: RpcTransport>(
        &self,
        provider: &Provider<T>,
        (number, hash): (u64, B256),
        (watched, bloom): (&Created, Option<Bloom>),
    ) -> Result<Answer, Attempt> {
        let mut logs = self
            .logs_by_hash(provider, hash, &plan::block(&self.contracts, watched))
            .await?;
        logs.retain(|log| !log.removed && self.kept(log));
        let creations = self.created(watched, &logs)?;
        let mut all_watched = watched.clone();
        all_watched.extend(&creations);
        let known: BTreeSet<B256> = logs.iter().map(|log| log.transaction_hash).collect();
        // step 2's logs of the new addresses and step 3's receipts of the transactions its first logs named, one batch
        let new = LogFilter {
            addresses: creations.addresses().collect(),
            topics: Vec::new(),
        };
        let parts = if new.addresses.is_empty() {
            Vec::new()
        } else {
            plan::parts(&new)
        };
        let mut calls: Vec<(&str, Value)> = parts
            .iter()
            .map(|part| logs_call(LogBlocks::Hash(hash), part))
            .collect();
        let log_calls = calls.len();
        calls.extend(known.iter().map(|tx| receipt_call(*tx)));
        let answers = self
            .batch(provider, &calls, &|index, value| {
                index >= log_calls && value.is_null()
            })
            .await?;
        let mut receipts = Receipts::default();
        for (index, answer) in answers.into_iter().enumerate() {
            if index < log_calls {
                let mut more: Vec<RpcLog> = decode(answer)?;
                more.retain(|log| !log.removed);
                logs.extend(more);
            } else {
                self.receipt(answer, hash, &mut receipts)?;
            }
        }
        if let Some(stray) = logs
            .iter()
            .find(|log| log.block_hash != hash || log.block_number.to::<u64>() != number)
        {
            return Err(failed(format!(
                "a log of block {number} names block {} {}",
                stray.block_number, stray.block_hash
            )));
        }
        self.check(provider.index(), (number, bloom), &logs);
        // step 3 for the transactions only the new addresses' logs named: one batch more
        let later: BTreeSet<B256> = logs
            .iter()
            .map(|log| log.transaction_hash)
            .filter(|tx| !known.contains(tx))
            .collect();
        if !later.is_empty() {
            let calls: Vec<(&str, Value)> = later.iter().map(|tx| receipt_call(*tx)).collect();
            let answers = self
                .batch(provider, &calls, &|_, value| value.is_null())
                .await?;
            for answer in answers {
                self.receipt(answer, hash, &mut receipts)?;
            }
        }
        logs.extend(receipts.transfers);
        self.answer_by_hash(
            number,
            unique(logs),
            &receipts.froms,
            (all_watched, creations),
        )
    }

    /// The clones and strategies the block's kept `logs` create, taken with the addresses `watched` they were read with
    /// (EVENTS.md 2.1, "Creations of a read").
    fn created(&self, watched: &Created, logs: &[RpcLog]) -> Result<Created, Attempt> {
        range::creations(&self.contracts, watched, logs.iter())
            .map_err(|error| failed(error.to_string()))
    }

    /// The self-check of a chain with `live.logs_bloom` (SYNC.md 10.4, "The logs bloom"): each emitter and topic of step 2's
    /// logs read, `logs`, held by the block's `bloom`. One left out turns the gate off for the chain for the rest of the
    /// process, counted and logged (SYNC.md 9); the logs stand, read as they were.
    fn check(&self, provider: usize, (number, bloom): (u64, Option<Bloom>), logs: &[RpcLog]) {
        let (Some(gate), Some(bloom)) = (self.gate, bloom) else {
            return;
        };
        if let Some(left_out) = bloom::first_left_out(&bloom, logs) {
            let chain = gate.label();
            tracing::error!(
                chain,
                block = number,
                provider,
                left_out,
                "logs bloom: a log of the block is not in its logsBloom; the gate is off for this chain"
            );
            gate.missed();
        }
    }

    /// A read by hash from its logs: decoded once, a read whose log does not decode failed (SYNC.md 2.5), and the
    /// senders they need from `froms`, the receipts' (10.4 step 3).
    fn answer_by_hash(
        &self,
        number: u64,
        logs: Vec<RpcLog>,
        froms: &BTreeMap<B256, Address>,
        (watched, creations): (Created, Created),
    ) -> Result<Answer, Attempt> {
        let raw = raw_logs(&logs)?;
        let senders = self.senders(number, &raw, froms)?;
        Ok(Answer {
            logs,
            senders,
            watched,
            creations,
        })
    }

    /// One receipt of step 3: it MUST be of the block `hash`; the `Transfer`s Q3 or Q4 would return for its transaction,
    /// and its sender.
    fn receipt(&self, answer: Value, hash: B256, receipts: &mut Receipts) -> Result<(), Attempt> {
        let receipt: Receipt = decode(answer)?;
        if receipt.block_hash != hash {
            return Err(failed(format!(
                "the receipt of {} is of block {}",
                receipt.transaction_hash, receipt.block_hash
            )));
        }
        receipts
            .froms
            .insert(receipt.transaction_hash, receipt.from);
        receipts.transfers.extend(
            receipt
                .logs
                .into_iter()
                .filter(|log| !log.removed && self.transfer(log)),
        );
        Ok(())
    }

    /// The senders the block needs (EVENTS.md 7.1; SYNC.md 2.4), as a catch-up round reads them, from the receipts.
    fn senders(
        &self,
        number: u64,
        logs: &[RawLog],
        froms: &BTreeMap<B256, Address>,
    ) -> Result<BTreeMap<B256, Address>, Attempt> {
        let block = BlockLogs {
            hash: None,
            time: None,
            logs: logs
                .iter()
                .map(|log| (log.log_index, log.clone()))
                .collect(),
        };
        let by_block = [(number, block)].into_iter().collect();
        range::needed_senders(&self.contracts, self.book_start, &by_block)
            .into_iter()
            .map(|transaction| {
                froms
                    .get(&transaction)
                    .map(|from| (transaction, *from))
                    .ok_or_else(|| failed(format!("no receipt of {transaction}")))
            })
            .collect()
    }
}

/// What step 3's receipts give: the `Transfer`s Q3 or Q4 match, and each transaction's sender.
#[derive(Default)]
struct Receipts {
    transfers: Vec<RpcLog>,
    froms: BTreeMap<B256, Address>,
}

/// The logs deduplicated by `(blockHash, logIndex)`, by log index.
fn unique(logs: Vec<RpcLog>) -> Vec<RpcLog> {
    let by_index: BTreeMap<(u64, B256), RpcLog> = logs
        .into_iter()
        .map(|log| ((log.log_index.to::<u64>(), log.block_hash), log))
        .collect();
    by_index.into_values().collect()
}

/// The logs as the core takes them; one that does not decode fails the answer (SYNC.md 2.5).
fn raw_logs(logs: &[RpcLog]) -> Result<Vec<RawLog>, Attempt> {
    logs.iter()
        .map(|log| range::raw(log).map_err(|error| failed(error.to_string())))
        .collect()
}

#[path = "block_whole.rs"]
mod whole;

#[cfg(test)]
#[path = "block_fetch_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "block_fetch_hedge_tests.rs"]
mod hedge_tests;

#[cfg(test)]
#[path = "block_fetch_bloom_tests.rs"]
mod bloom_tests;
