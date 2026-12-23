//! The per-block fetch (SYNC.md 10.4): one block read on its own, over HTTP, for every part that needs a block (the live
//! mode's blocks, a planned handover's successor's). Each provider asked answers in batches
//! (SYNC.md 2.5, Batches): the header by number, with the logs by the block's hash in the same batch when a provider
//! named the hash (EIP-234; the book, the router, the factories and every clone and strategy registered below the
//! block, with no topics; a factory's log kept only when Q1 matches it); the logs of the clones and strategies the block
//! creates, by the same hash, in the next batch; then the receipts of every transaction with a log, whose `Transfer`s
//! that Q3 or Q4 match by position are taken and whose `from` is the sender. The answer, normalized as SYNC.md 3.5's
//! "One block fetched on its own", is agreed as any read (3.3), and its header MUST rest on the expected parent. The
//! same block read by a catch-up round yields the same logs and senders (SYNC.md 2.3). With `live.logs_bloom`, a block
//! whose header's `logsBloom` holds none of the addresses of step 1 has its logs not asked for, the bloom part of the
//! answer agreed, and every block whose logs are read is checked against its bloom (10.4, "The logs bloom").

use alloy_primitives::{Address, B256, Bloom};
use olobook_core::protocol::events::RawLog;
use olobook_core::protocol::topics;
use olobook_core::state::DeploymentConfig;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;
use tokio::sync::watch;

use crate::fetch::plan;
use crate::fetch::range::{self, BlockLogs};
use crate::live::bloom::{self, LogsBloom};
use crate::live::heads::HeadsView;
use crate::pipeline::instructions::{BlockInput, Reason};
use crate::rpc::agree::{AgreeError, Agreed, Dispute, Disputed, Hedging, Lacking, Pool, Read};
use crate::rpc::calls::{header_call, logs_call, receipt_call};
use crate::rpc::classify::{Attempt, is_not_found};
use crate::rpc::normalize;
use crate::rpc::provider::NOT_FOUND_WAIT;
use crate::rpc::{
    BlockTag, Header, LogBlocks, LogFilter, Provider, Receipt, RpcError, RpcLog, RpcTransport,
};

/// What the per-block fetch reads for one deployment.
pub struct Fetcher<'a, T> {
    /// The deployment's providers.
    pub pool: &'a Pool<T>,
    /// Its sources.
    pub config: &'a DeploymentConfig,
    /// The book's deployment block (SYNC.md 2.4: its first log's sender is read).
    pub book_start: u64,
    /// The chain's gate of the logs bloom, when `live.logs_bloom` is set (SYNC.md 10.4, "The logs bloom").
    pub logs_bloom: Option<LogsBloom>,
}

/// SYNC.md 10.4's input: the block `number`; the hash expected for its parent, when known (the deployment's at `N − 1`,
/// or that of the block `N − 1` taken and not yet applied); the hash a provider named for it, if any, with the logs
/// bloom it gave; the clones and strategies registered below it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockRequest {
    /// `N`.
    pub number: u64,
    /// The hash its parent must have.
    pub parent: Option<B256>,
    /// The hash a provider named for `N`.
    pub hash: Option<B256>,
    /// The logs bloom the provider that named `hash` gave with it: a hint of whether to ask for the logs with the
    /// header (SYNC.md 10.4, "The logs bloom").
    pub bloom: Option<Bloom>,
    /// The clones and strategies registered by the blocks below `N`.
    pub watched: BTreeSet<Address>,
}

/// One provider's answer for a block (SYNC.md 10.4): its header, the logs of steps 1 and 2, the senders.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Answer {
    /// The header, by number.
    pub header: Header,
    /// The logs: the kept logs of step 1 and the `Transfer`s of step 2, deduplicated, by log index.
    pub logs: Vec<RpcLog>,
    /// The senders of the transactions that need one (EVENTS.md 7.1).
    pub senders: BTreeMap<B256, Address>,
    /// The clones and strategies the logs were read with: the request's and the block's own creations.
    pub watched: BTreeSet<Address>,
    /// The clones and strategies the block creates.
    pub creations: Vec<Address>,
    /// With the logs bloom's gate on, the header's `logsBloom`, none when it has none that decodes (SYNC.md 10.4, "The
    /// logs bloom"); not part of the answer otherwise.
    pub bloom: Option<Option<Bloom>>,
}

/// A block's answers part where their headers do (SYNC.md 3.3 step 5's log).
impl Disputed for Answer {
    fn dispute(&self, accepted: &Self) -> Option<Dispute> {
        self.header.dispute(&accepted.header)
    }
}

impl Answer {
    /// Its normalized bytes (SYNC.md 3.5, "One block fetched on its own"), the header's `logsBloom` after them when the
    /// logs bloom's gate is on: `1` and its 256 bytes, or `0` when it has none.
    pub fn normalized(&self) -> Vec<u8> {
        let mut bytes = normalize::block(&self.header, &self.logs, &self.senders);
        if let Some(bloom) = self.bloom {
            match bloom {
                Some(bloom) => {
                    bytes.push(1);
                    bytes.extend_from_slice(bloom.as_slice());
                }
                None => bytes.push(0),
            }
        }
        bytes
    }
}

/// One provider's reads of a block by its hash (SYNC.md 10.4 steps 1 and 2, without the header).
struct ByHash {
    /// The kept logs of step 1 and the `Transfer`s of step 2, deduplicated, by log index.
    logs: Vec<RpcLog>,
    /// The senders of the transactions that need one.
    senders: BTreeMap<B256, Address>,
    /// The clones and strategies the logs were read with.
    watched: BTreeSet<Address>,
    /// The clones and strategies the block creates.
    creations: Vec<Address>,
}

/// Why the per-block fetch has no block.
#[derive(Debug, thiserror::Error)]
pub enum FetchError {
    /// The read did not agree (SYNC.md 3.6).
    #[error(transparent)]
    Agree(#[from] AgreeError),
    /// The agreed header does not rest on the expected parent: the rollback handler checks the chain (SYNC.md 10.5).
    #[error("block {number} rests on {parent}, not on {expected}")]
    NotChained {
        /// The block.
        number: u64,
        /// Its agreed parent hash.
        parent: B256,
        /// The hash it had to rest on.
        expected: B256,
    },
}

/// A read's hedged asks in the live mode (SYNC.md 10.4, "Hedged asks"): the head trigger's view, which says which
/// providers have named the block and the hash each named, `live.fetch_hedge_ms`, and whether they are counted.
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

/// What one provider's reads of a block need: the deployment's sources and the book's deployment block. Owned, so that
/// an agreement's asks (SYNC.md 3.3) can carry it.
#[derive(Clone, Debug)]
struct Reading {
    config: DeploymentConfig,
    book_start: u64,
    /// In a hedged read, how its ask says the provider lacks the block (SYNC.md 10.4, "Hedged asks").
    lacking: Option<Lacking>,
    /// The logs bloom's gate, when on for this read: every ask of one read goes by the same (SYNC.md 10.4).
    gate: Option<LogsBloom>,
}

impl<T: RpcTransport> Fetcher<'_, T> {
    fn reading(&self) -> Reading {
        Reading {
            config: *self.config,
            book_start: self.book_start,
            lacking: None,
            gate: self.logs_bloom.filter(|gate| gate.active()),
        }
    }

    /// Every address a block's logs are asked for at, with the clones and strategies `watched` (SYNC.md 10.4 step 1).
    pub(super) fn addresses(&self, watched: &BTreeSet<Address>) -> Vec<Address> {
        self.reading().olo_filter(watched).addresses
    }

    /// The agreed block of `request` (SYNC.md 10.4, then 3.3 steps 2 to 6), as the input of "apply block `N`" (SYNC.md
    /// 10.2): from HTTP, `reason`, resting on `finalized` (the `Fz` agreed before this read was sent), with hedged asks
    /// (10.4, "Hedged asks"): a provider that has named the block is also asked when an ask lacks it or `hedge.delay`
    /// passes, and each provider is asked with the hash it named itself, when it named one. Its header MUST rest on
    /// `request.parent` when that is known.
    pub async fn hedged(
        &self,
        request: &BlockRequest,
        finalized: (u64, B256),
        reason: Reason,
        hedge: &Hedge,
    ) -> Result<BlockInput, FetchError> {
        let agreed = self.agree(request, hedge).await?;
        self.input(request, agreed, (finalized, reason))
    }

    /// The block's answers agreed (SYNC.md 3.3 steps 2 to 6), with hedged asks (10.4).
    async fn agree(
        &self,
        request: &BlockRequest,
        hedge: &Hedge,
    ) -> Result<Agreed<Answer>, AgreeError> {
        let read = format!("block {} on its own", request.number);
        let reading = self.reading();
        let number = request.number;
        let hedging = Hedging {
            view: hedge.view.clone(),
            named: move |view: &HeadsView, index: usize| view.has_named(index, number),
            delay: hedge.delay,
            counted: hedge.counted,
        };
        self.pool
            .agree_hedged(
                Read::at(&read, number),
                |provider, lacking| {
                    let mut request = request.clone();
                    let view = hedge.view.borrow();
                    if let Some(own) = view.hash_by(provider.index(), number) {
                        request.hash = Some(own);
                        request.bloom = view.bloom_by(provider.index(), number);
                    }
                    drop(view);
                    let reading = Reading {
                        lacking: Some(lacking),
                        ..reading.clone()
                    };
                    Box::pin(async move { reading.normalized(provider, &request).await })
                },
                hedging,
            )
            .await
    }

    /// The agreed answer as the input of "apply block `N`" (SYNC.md 10.2), resting on `request.parent` when known.
    fn input(
        &self,
        request: &BlockRequest,
        agreed: Agreed<Answer>,
        (finalized, reason): ((u64, B256), Reason),
    ) -> Result<BlockInput, FetchError> {
        let answer = agreed.value;
        if let Some(expected) = request.parent
            && answer.header.parent_hash != expected
        {
            return Err(FetchError::NotChained {
                number: request.number,
                parent: answer.header.parent_hash,
                expected,
            });
        }
        let logs = raw_logs(&answer.logs).map_err(|_| {
            FetchError::Agree(AgreeError::Disagreement {
                read: format!("the logs of block {}", request.number),
            })
        })?;
        Ok(BlockInput {
            number: request.number,
            hash: answer.header.hash,
            parent_hash: answer.header.parent_hash,
            time: answer.header.timestamp.to(),
            logs,
            senders: answer.senders,
            reason,
            finalized,
            watched: answer.watched,
            creations: answer.creations,
        })
    }
}

impl Reading {
    /// One provider's answer with its normalized bytes (SYNC.md 3.5), as a read's ask (3.3).
    async fn normalized<T: RpcTransport>(
        &self,
        provider: &Provider<T>,
        request: &BlockRequest,
    ) -> Result<(Answer, Vec<u8>), Attempt> {
        let answer = self.answer(provider, request).await?;
        let bytes = answer.normalized();
        Ok((answer, bytes))
    }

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
            .batch_noting(calls, missing, 0, &|| self.lacks())
            .await
    }

    /// Step 1's first batch: the header by number, whatever hash a provider named (only a header read by number shows
    /// the block on this provider's chain), and, when a hash `h` was named, the logs by `h` in the same batch, but when
    /// the logs bloom's gate is on and the bloom given with `h` holds none of step 1's addresses (10.4, "The logs
    /// bloom"). They are the block's only when the header's hash is `h`: otherwise, and when the batch did not answer
    /// whole, the header is read with the retries of SYNC.md 2.5 and the logs are read by its hash in another request.
    /// The header comes with its `logsBloom`, when it has one that decodes.
    async fn header_and_logs<T: RpcTransport>(
        &self,
        provider: &Provider<T>,
        request: &BlockRequest,
    ) -> Result<(Header, Option<Bloom>, Option<Vec<RpcLog>>), Attempt> {
        let header = header_call(BlockTag::Number(request.number));
        if let Some(hash) = request.hash {
            let filter = self.olo_filter(&request.watched);
            // the hint only: the header's own bloom decides (SYNC.md 10.4, "The logs bloom")
            let with_logs = self.gate.is_none()
                || request
                    .bloom
                    .is_none_or(|hint| bloom::may_hold(&hint, &filter.addresses));
            let mut calls = vec![header.clone()];
            if with_logs {
                calls.extend(
                    plan::parts(&filter)
                        .iter()
                        .map(|part| logs_call(LogBlocks::Hash(hash), part)),
                );
            }
            // a header answered `null` is asked again after 50 ms below, and counted so (SYNC.md 2.5, 9)
            let header_lacking = |index: usize, value: &Value| index == 0 && value.is_null();
            if let Ok(answers) = provider.batch_counted(&calls, &header_lacking).await {
                let mut answers = answers.into_iter();
                let first = answers.next();
                // a header not found, as `null` or as an error: a provider that has named the block is asked at once
                // (SYNC.md 2.5, 10.4)
                let lacks = match &first {
                    Some(Ok(value)) => value.is_null(),
                    Some(Err(error)) => is_not_found("eth_getBlockByNumber", error),
                    None => false,
                };
                if lacks {
                    self.lacks();
                }
                // an answer that does not decode is failed, never a block not found (SYNC.md 2.5)
                let read = match first.and_then(Result::ok) {
                    Some(value) => {
                        let bloom = logs_bloom(&value);
                        Some(decode::<Option<Header>>(value)?.map(|read| (read, bloom)))
                    }
                    None => None,
                };
                if read == Some(None) {
                    // not found: asked again after 50 ms, this ask counted (SYNC.md 2.5)
                    tokio::time::sleep(NOT_FOUND_WAIT).await;
                    let answers = provider
                        .batch_noting(&[header], &|_, value| value.is_null(), 1, &|| self.lacks())
                        .await?;
                    let value = answers.into_iter().next().unwrap_or(Value::Null);
                    let bloom = logs_bloom(&value);
                    return Ok((decode(value)?, bloom, None));
                }
                if let Some(Some((read, bloom))) = read {
                    if read.hash != hash || !with_logs {
                        return Ok((read, bloom, None));
                    }
                    let mut logs = Vec::new();
                    for answer in answers {
                        match answer {
                            Ok(value) => logs.extend(decode::<Vec<RpcLog>>(value)?),
                            // a call that failed on its own: the logs are read by the header's hash after it (10.4)
                            Err(_) => return Ok((read, bloom, None)),
                        }
                    }
                    return Ok((read, bloom, Some(logs)));
                }
            }
        }
        let answers = provider
            .batch_noting(&[header], &|_, value| value.is_null(), 0, &|| self.lacks())
            .await?;
        let value = answers.into_iter().next().unwrap_or(Value::Null);
        let bloom = logs_bloom(&value);
        Ok((decode(value)?, bloom, None))
    }

    /// Step 1's filter: the book, the router, the factories and `watched`, with no topics (SYNC.md 10.4).
    fn olo_filter(&self, watched: &BTreeSet<Address>) -> LogFilter {
        let mut addresses = vec![self.config.book];
        addresses.extend(self.config.router);
        if let Some(q1) = plan::q1(&self.config) {
            addresses.extend(q1.addresses);
        }
        addresses.extend(watched.iter().copied());
        LogFilter {
            addresses,
            topics: Vec::new(),
        }
    }

    /// Whether `log` is kept (SYNC.md 10.4 step 1): a factory's only when Q1 matches it.
    fn kept(&self, log: &RpcLog) -> bool {
        let Some(q1) = plan::q1(&self.config) else {
            return true;
        };
        if !q1.addresses.contains(&log.address) {
            return true;
        }
        let creations = q1.topics.first().cloned().flatten().unwrap_or_default();
        log.topics
            .first()
            .is_some_and(|topic| creations.contains(topic))
    }

    /// Whether `log`, from a receipt, is one that Q3 or Q4 returns (SYNC.md 2.3, 10.4 step 2): topic 0 `Transfer` and
    /// topic 2 the book, or topic 0 `Transfer` and topic 1 the book, any topics after, as `eth_getLogs` matches topics by
    /// position. Neither is sent without the Broker or the Router source.
    fn transfer(&self, log: &RpcLog) -> bool {
        let requests = plan::requests(&self.config, &[]);
        let book = self.config.book.into_word();
        let matches = |at: usize| {
            log.topics.first() == Some(&topics::TRANSFER) && log.topics.get(at) == Some(&book)
        };
        (requests.q3.is_some() && matches(2)) || (requests.q4.is_some() && matches(1))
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

    /// One provider's answer for the block of `request`.
    async fn answer<T: RpcTransport>(
        &self,
        provider: &Provider<T>,
        request: &BlockRequest,
    ) -> Result<Answer, Attempt> {
        let (header, bloom, logs) = self.header_and_logs(provider, request).await?;
        if header.number.to::<u64>() != request.number {
            return Err(failed(format!(
                "block {} answered as {}",
                request.number, header.number
            )));
        }
        let logs = match (self.gate, logs, bloom) {
            // the header's bloom holds none of step 1's addresses: none of their logs, none asked for (SYNC.md 10.4,
            // "The logs bloom")
            (Some(_), None, Some(own))
                if !bloom::may_hold(&own, &self.olo_filter(&request.watched).addresses) =>
            {
                Some(Vec::new())
            }
            (_, logs, _) => logs,
        };
        let block = (request.number, header.hash);
        let watched = (&request.watched, bloom);
        let read = match self.read_by_hash(provider, block, watched, logs).await {
            // SYNC.md 2.3, "A block refused as too big"
            Err(Attempt::Split { .. }) => self.read_whole(provider, block, watched).await?,
            read => read?,
        };
        Ok(Answer {
            header,
            logs: read.logs,
            senders: read.senders,
            watched: read.watched,
            creations: read.creations,
            bloom: self.gate.map(|_| bloom),
        })
    }

    /// Steps 1 and 2 by the block's hash, step 1's first logs given when read with the header; step 1's logs checked
    /// against the header's `bloom` when the logs bloom's gate is on (10.4, "The logs bloom").
    async fn read_by_hash<T: RpcTransport>(
        &self,
        provider: &Provider<T>,
        (number, hash): (u64, B256),
        (watched, bloom): (&BTreeSet<Address>, Option<Bloom>),
        read: Option<Vec<RpcLog>>,
    ) -> Result<ByHash, Attempt> {
        let mut logs = match read {
            Some(logs) => logs,
            None => {
                self.logs_by_hash(provider, hash, &self.olo_filter(watched))
                    .await?
            }
        };
        logs.retain(|log| !log.removed && self.kept(log));
        let creations = self.created(watched, &logs)?;
        let mut all_watched = watched.clone();
        all_watched.extend(creations.iter().copied());
        let known: BTreeSet<B256> = logs.iter().map(|log| log.transaction_hash).collect();
        // Step 1's logs of the new addresses and step 2's receipts of the transactions step 1 named, one batch.
        let new = LogFilter {
            addresses: creations.clone(),
            topics: Vec::new(),
        };
        let parts = if creations.is_empty() {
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
        // Step 2 for the transactions only the new addresses' logs named: one batch more.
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
    fn created(
        &self,
        watched: &BTreeSet<Address>,
        logs: &[RpcLog],
    ) -> Result<Vec<Address>, Attempt> {
        let found = range::creations(&self.config, |broker| watched.contains(broker), logs.iter())
            .map_err(|error| failed(error.to_string()))?;
        Ok((found.into_iter())
            .filter(|created| !watched.contains(created))
            .collect())
    }

    /// The self-check (SYNC.md 10.4, "The logs bloom"): with the gate on, each emitter and topic of step 1's logs read,
    /// `logs`, held by the block's `bloom`. One left out turns the gate off for the chain for the rest of the process,
    /// counted and logged (SYNC.md 9); the logs stand, read as they were.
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
            crate::metrics::logs_bloom_miss(&chain);
            gate.turn_off();
        }
    }

    /// A read by hash from its logs: decoded once, a read whose log does not decode failed (SYNC.md 2.5), and the
    /// senders they need from `froms`, the receipts' (10.4 step 2).
    fn answer_by_hash(
        &self,
        number: u64,
        logs: Vec<RpcLog>,
        froms: &BTreeMap<B256, Address>,
        (watched, creations): (BTreeSet<Address>, Vec<Address>),
    ) -> Result<ByHash, Attempt> {
        let raw = raw_logs(&logs)?;
        let senders = self.senders(number, &raw, froms)?;
        Ok(ByHash {
            logs,
            senders,
            watched,
            creations,
        })
    }

    /// One receipt of step 2: it MUST be of the block `hash`; the `Transfer`s Q3 or Q4 would return for its transaction,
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
        range::needed_senders(&self.config, self.book_start, &by_block)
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

/// What step 2's receipts give: the `Transfer`s Q3 or Q4 match, and each transaction's sender.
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

/// A header's `logsBloom`, when it has one that decodes (SYNC.md 10.4, "The logs bloom"): one that does not is none,
/// and the logs are read.
fn logs_bloom(header: &Value) -> Option<Bloom> {
    header
        .get("logsBloom")
        .and_then(|bloom| serde_json::from_value(bloom.clone()).ok())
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
