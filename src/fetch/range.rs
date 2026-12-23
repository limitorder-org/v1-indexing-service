//! One range's reads (SYNC.md 2.3), each agreed across the providers (SYNC.md 3): the final part, read by block
//! number, here; the tail part, read by block hash, in `tail`. Q1 first, its creations indexed by transaction and added
//! to Q2's address list (EVENTS.md 2.1); then Q2 to Q4 as one read; the headers the logs do not date; the senders of
//! the transactions with a router take. Logs are deduplicated by position (EVENTS.md 2) and checked to
//! carry one hash per block. A provider's refusal of the range as too big splits it (SYNC.md 2.2).

use alloy_primitives::{Address, B256};
use olobook_core::protocol::events::{
    BookEvent, RawLog, decode_book, decode_broker_factory, decode_flip_factory,
};
use olobook_core::protocol::topics;
use olobook_core::state::DeploymentConfig;
use std::collections::{BTreeMap, BTreeSet};
use tokio::time::Instant;

use super::plan;
use super::reads;
use super::sizer::RangeSizer;
use crate::rpc::agree::{AgreeError, Pool};
use crate::rpc::{Header, LogBlocks, LogFilter, RpcLog, RpcTransport};

/// A block of a range as fetched: what the reducer and the block message need (SYNC.md 6.1, API.md 4.3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FetchedBlock {
    /// Its number.
    pub number: u64,
    /// Its hash.
    pub hash: B256,
    /// Its parent's hash, when its header was read (SYNC.md 6.3).
    pub parent_hash: Option<B256>,
    /// Its time, unix seconds.
    pub time: u64,
    /// Its fetched logs, deduplicated, in log index order.
    pub logs: Vec<RawLog>,
    /// The senders read for its transactions (EVENTS.md 7.1; SYNC.md 2.4).
    pub senders: BTreeMap<B256, Address>,
}

/// A part's applied blocks (SYNC.md 6.1): of a final part, every block with a fetched log and its last block; of a
/// tail part, every block.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Part {
    /// Its first block.
    pub from: u64,
    /// Its last block.
    pub to: u64,
    /// The blocks to apply, ascending.
    pub blocks: Vec<FetchedBlock>,
    /// The clones and strategies Q1 found in the part.
    pub creations: Vec<Address>,
}

/// A final part (SYNC.md 2.3).
pub type FinalPart = Part;

/// Why a range's reads failed.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum RangeError {
    /// A read did not agree (SYNC.md 3.6).
    #[error(transparent)]
    Agree(#[from] AgreeError),
    /// The tail's headers do not form one chain with what the range rests on, or an answer is not of that chain:
    /// the chain moved during the round, which starts again (SYNC.md 2.3).
    #[error("the chain moved during the round: {0}")]
    Moved(String),
    /// The cursor block is no longer the parent of the next block: the tail reorged (SYNC.md 2.3, 4.2).
    #[error("block {block} was replaced")]
    Reorged {
        /// The cursor block.
        block: u64,
    },
    /// An answer is not what the chain can give: logs of one block with two hashes, a missing header or sender, a
    /// number that does not fit.
    #[error("inconsistent answer: {0}")]
    Inconsistent(String),
}

/// What one deployment's range reads need.
pub struct Reader<'a, T> {
    /// The deployment's providers.
    pub pool: &'a Pool<T>,
    /// The deployment.
    pub config: &'a DeploymentConfig,
    /// The book's deployment block, whose first log's transaction names the deployer (SYNC.md 2.4).
    pub book_start: u64,
}

impl<T: RpcTransport> Reader<'_, T> {
    /// Reads the final part `[from, to]` (SYNC.md 2.3, "Final part"). `watched` are the clones and strategies known
    /// at the discovery watermark (2.1). A refusal as too big splits the span as the sizer says, and the pieces are
    /// read in order, each one's creations watched by the next (2.2).
    pub async fn final_part(
        &self,
        sizer: &mut RangeSizer,
        watched: &[Address],
        from: u64,
        to: u64,
    ) -> Result<FinalPart, RangeError> {
        let mut pending = vec![(from, to)];
        let mut merged = Part {
            from,
            to,
            blocks: Vec::new(),
            creations: Vec::new(),
        };
        let mut watched = watched.to_vec();
        while let Some((start, end)) = pending.pop() {
            match self.final_span(sizer, &watched, start, end).await {
                Ok(part) => {
                    watched.extend(part.creations.iter().copied());
                    merged.creations.extend(part.creations);
                    // a piece's last block is applied only when it is the part's (SYNC.md 6.1)
                    merged.blocks.extend(
                        part.blocks
                            .into_iter()
                            .filter(|block| block.number == to || !block.logs.is_empty()),
                    );
                }
                Err(RangeError::Agree(AgreeError::Split { hint })) => {
                    let pieces = sizer.refused(start, end, hint);
                    // one block alone is read by its receipts, never refused so (2.3): the sizer has no pieces of it
                    if pieces == [(start, end)] {
                        return Err(AgreeError::TooBig { block: start }.into());
                    }
                    pending.extend(pieces.into_iter().rev());
                }
                Err(error) => return Err(error),
            }
        }
        Ok(merged)
    }

    /// One span of a final part, read whole: its Q1, its creations taken with `watched`, then the rest with them watched.
    async fn final_span(
        &self,
        sizer: &mut RangeSizer,
        watched: &[Address],
        from: u64,
        to: u64,
    ) -> Result<FinalPart, RangeError> {
        let q1 = self.q1(from, to).await?.found(self.config, watched)?;
        let (part, measure) = self.span_rest(watched, &q1, from, to).await?;
        measure.apply(sizer);
        Ok(part)
    }

    /// Step 1: Q1 of `[from, to]`, agreed (EVENTS.md 2.1); its creations once [`Q1::found`] takes them with the
    /// address lists the read is made with. Empty without Q1's sources.
    pub(super) async fn q1(&self, from: u64, to: u64) -> Result<Q1, RangeError> {
        let Some(q1) = plan::q1(self.config) else {
            return Ok(Q1::default());
        };
        let blocks = LogBlocks::Range(from, to);
        let agreed =
            reads::logs(self.pool, &format!("Q1 of [{from}, {to}]"), blocks, &[q1]).await?;
        Ok(Q1 {
            votes: agreed
                .votes
                .into_iter()
                .map(|vote| vote.into_iter().flatten().collect())
                .collect(),
            creations: Vec::new(),
        })
    }

    /// Steps 2 to 4 of `[from, to]`: Q2 to Q4 over `watched` and the creations of `q1` (taken with `watched`), one
    /// read; the headers the logs do not date; the senders. With what the answers say for the sizer.
    pub(super) async fn span_rest(
        &self,
        watched: &[Address],
        q1: &Q1,
        from: u64,
        to: u64,
    ) -> Result<(FinalPart, Measure), RangeError> {
        let started = Instant::now();
        let blocks = LogBlocks::Range(from, to);
        let q1_votes = q1.within(from, to);
        // the span's own: every clone of the whole Q1 is among its creations, so a strategy of the span is kept
        // exactly when the whole read kept it
        let creations = match q1_votes.first() {
            Some(logs) => creations(
                self.config,
                |broker| watched.contains(broker) || q1.creations.contains(broker),
                logs.iter(),
            )?,
            None => Vec::new(),
        };
        let mut answers = Vec::new();
        if !q1_votes.is_empty() {
            answers.push(
                q1_votes
                    .into_iter()
                    .map(|logs| vec![logs])
                    .collect::<Vec<_>>(),
            );
        }
        let mut addresses = watched.to_vec();
        addresses.extend(q1.creations.iter().copied());
        // Step 2: Q2 to Q4 over the same part, one read.
        let requests = rest(self.config, &addresses);
        let agreed = reads::logs(
            self.pool,
            &format!("Q2 to Q4 of [{from}, {to}]"),
            blocks,
            &requests,
        )
        .await?;
        let most = agreed.value.iter().map(Vec::len).max().unwrap_or(0);
        let filters = agreed.value.iter().map(Vec::len).collect();
        answers.push(agreed.votes);
        // from <= to, far below u64::MAX
        let span = to.saturating_sub(from).saturating_add(1);
        let measure = Measure {
            filters,
            span,
            most,
            elapsed: started.elapsed(),
        };
        let mut by_block = group(
            answers
                .iter()
                .filter_map(|votes| votes.first())
                .flatten()
                .flatten(),
        )?;
        for (number, time) in agreed_times(&answers) {
            if let Some(block) = by_block.get_mut(&number) {
                block.time = time;
            }
        }
        let headers = self.undated_headers(&by_block, to).await?;
        // Step 4: the senders.
        let needed = needed_senders(self.config, self.book_start, &by_block);
        let senders = reads::senders(self.pool, &needed, from).await?;
        if let Some(missing) = needed.iter().find(|hash| !senders.contains_key(*hash)) {
            return Err(RangeError::Inconsistent(format!(
                "no transaction {missing}"
            )));
        }
        let part = assemble(
            from,
            to,
            by_block,
            &headers,
            &reads::froms(&senders),
            creations,
        )?;
        Ok((part, measure))
    }

    /// Step 3: the last block's header, and every block's whose time the logs do not give.
    async fn undated_headers(
        &self,
        by_block: &BTreeMap<u64, BlockLogs>,
        to: u64,
    ) -> Result<BTreeMap<u64, Header>, RangeError> {
        let mut headers = BTreeMap::new();
        let undated: Vec<u64> = by_block
            .iter()
            .filter(|(_, block)| block.time.is_none())
            .map(|(number, _)| *number)
            .chain([to])
            .collect();
        for number in undated {
            if headers.contains_key(&number) {
                continue;
            }
            let header = reads::header(self.pool, number)
                .await?
                .ok_or_else(|| RangeError::Inconsistent(format!("no header of block {number}")))?;
            headers.insert(number, header);
        }
        Ok(headers)
    }
}

/// A creation log of a read, decoded, from its configured factory.
enum Created {
    /// A `BrokerCreated`'s clone.
    Clone(Address),
    /// A `StrategyCreated`'s strategy, and the broker it names.
    Strategy { broker: Address, strategy: Address },
}

/// The clones and strategies `logs`, the creation logs of one read, add to the address lists, in log order (EVENTS.md
/// 2.1, "Creations of a read"): the clone of every `BrokerCreated`, and the strategy of a `StrategyCreated` only when
/// its broker is `watched`, an address the read is made with, or the clone of one of the read's own `BrokerCreated`
/// logs, before or after it. The prologue registers no strategy of another broker, so its logs must never be fetched.
/// `watched` holds the registered strategies too, which is the same: a strategy is no broker of a `StrategyCreated` of
/// the configured factory (its `factory()` is the FlipStrategyFactory, not the BrokerFactory, EVENTS.md 5.5). A
/// creation log that does not decode is the periphery's anomaly to record: the core sees it among the logs.
pub(crate) fn creations<'l>(
    config: &DeploymentConfig,
    watched: impl Fn(&Address) -> bool,
    logs: impl Iterator<Item = &'l RpcLog>,
) -> Result<Vec<Address>, RangeError> {
    let mut found = Vec::new();
    for log in logs.filter(|log| !log.removed) {
        let raw = raw(log)?;
        if Some(log.address) == config.broker_factory
            && let Ok(created) = decode_broker_factory(&raw)
        {
            found.push(Created::Clone(created.clone));
        } else if Some(log.address) == config.flip_factory
            && let Ok(created) = decode_flip_factory(&raw)
        {
            found.push(Created::Strategy {
                broker: created.broker,
                strategy: created.strategy,
            });
        }
    }
    let clones: BTreeSet<Address> = found
        .iter()
        .filter_map(|created| match created {
            Created::Clone(clone) => Some(*clone),
            Created::Strategy { .. } => None,
        })
        .collect();
    Ok(found
        .into_iter()
        .filter_map(|created| match created {
            Created::Clone(clone) => Some(clone),
            Created::Strategy { broker, strategy } => {
                (watched(&broker) || clones.contains(&broker)).then_some(strategy)
            }
        })
        .collect())
}

/// Q2 to Q4 over `watched`, in order (SYNC.md 2.3).
pub(super) fn rest(config: &DeploymentConfig, watched: &[Address]) -> Vec<LogFilter> {
    let requests = plan::requests(config, watched);
    let mut rest = vec![requests.q2];
    rest.extend(requests.q3);
    rest.extend(requests.q4);
    rest
}

/// Q1 of a range, agreed (EVENTS.md 2.1): every agreeing answer's logs, the first the value's, and the clones and
/// strategies they create. Read once for a range ahead of its other reads (SYNC.md 2.1).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Q1 {
    votes: Vec<Vec<RpcLog>>,
    /// The clones and strategies its logs create, once [`Q1::found`] took them.
    pub creations: Vec<Address>,
}

impl Q1 {
    /// The read with its creations (EVENTS.md 2.1, "Creations of a read"), its value's logs taken with `watched`, the
    /// clones and strategies the read is made with: those registered and those every earlier read found (SYNC.md 2.1).
    pub(super) fn found(
        mut self,
        config: &DeploymentConfig,
        watched: &[Address],
    ) -> Result<Self, RangeError> {
        self.creations = match self.votes.first() {
            Some(logs) => creations(config, |broker| watched.contains(broker), logs.iter())?,
            None => Vec::new(),
        };
        Ok(self)
    }

    /// Each agreeing answer's logs of the blocks `[from, to]`.
    fn within(&self, from: u64, to: u64) -> Vec<Vec<RpcLog>> {
        let inside = |log: &&RpcLog| (from..=to).contains(&log.block_number.to::<u64>());
        self.votes
            .iter()
            .map(|vote| vote.iter().filter(inside).cloned().collect())
            .collect()
    }

    /// Appends the Q1 of the span after this one's: its value's logs to this value's, its other answers as more. The
    /// whole read's creations are taken once it is whole ([`Q1::found`]).
    pub(super) fn extend(&mut self, later: Q1) {
        let mut votes = later.votes.into_iter();
        match (self.votes.first_mut(), votes.next()) {
            (Some(first), Some(later_first)) => first.extend(later_first),
            (None, Some(later_first)) => self.votes.push(later_first),
            (_, None) => {}
        }
        self.votes.extend(votes);
    }
}

/// What a span's answers say for the range sizer (SYNC.md 2.2): each filter's log count, the span, the most logs a
/// filter returned, and how long the reads took.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Measure {
    filters: Vec<usize>,
    span: u64,
    most: usize,
    elapsed: std::time::Duration,
}

impl Measure {
    /// Tells the sizer (SYNC.md 2.2, "Many logs", "Growth").
    pub fn apply(&self, sizer: &mut RangeSizer) {
        for logs in &self.filters {
            sizer.filter_logs(*logs);
        }
        sizer.answered(self.span, self.most, self.elapsed);
    }
}

/// The logs of one block, with the time and hash they carry.
#[derive(Debug, Default)]
pub(crate) struct BlockLogs {
    pub(crate) hash: Option<B256>,
    pub(crate) time: Option<u64>,
    pub(crate) logs: BTreeMap<u32, RawLog>,
}

/// Groups logs by block, deduplicated by position (EVENTS.md 2), checking one hash per block (SYNC.md 2.3).
pub(super) fn group<'l>(
    logs: impl Iterator<Item = &'l RpcLog>,
) -> Result<BTreeMap<u64, BlockLogs>, RangeError> {
    let mut by_block: BTreeMap<u64, BlockLogs> = BTreeMap::new();
    for log in logs.filter(|log| !log.removed) {
        let number: u64 = log.block_number.to();
        let block = by_block.entry(number).or_default();
        if block.hash.is_some_and(|hash| hash != log.block_hash) {
            return Err(RangeError::Inconsistent(format!(
                "block {number}'s logs carry two hashes"
            )));
        }
        block.hash = Some(log.block_hash);
        let raw = raw(log)?;
        block.logs.insert(raw.log_index, raw);
    }
    Ok(by_block)
}

/// A block's time from its logs (SYNC.md 2.3): when every agreeing answer of every read gave every log of the block
/// the same `blockTimestamp`.
fn agreed_times(reads: &[Vec<Vec<Vec<RpcLog>>>]) -> BTreeMap<u64, Option<u64>> {
    let mut times: BTreeMap<u64, Option<u64>> = BTreeMap::new();
    for log in reads
        .iter()
        .flatten()
        .flatten()
        .flatten()
        .filter(|log| !log.removed)
    {
        let number: u64 = log.block_number.to();
        let time = log.block_timestamp.map(|time| time.to::<u64>());
        times
            .entry(number)
            .and_modify(|known| {
                if *known != time {
                    *known = None;
                }
            })
            .or_insert(time);
    }
    times
}

pub(crate) fn raw(log: &RpcLog) -> Result<RawLog, RangeError> {
    Ok(RawLog {
        address: log.address,
        topics: log.topics.clone(),
        data: log.data.to_vec(),
        log_index: narrow(log.log_index.to(), "log index")?,
        tx_hash: log.transaction_hash,
        tx_index: narrow(log.transaction_index.to(), "transaction index")?,
    })
}

/// The transactions whose senders are read: each with a `Take` whose taker is the router (EVENTS.md 7.1), and the one of
/// the book's first log (SYNC.md 2.4).
pub(crate) fn needed_senders(
    config: &DeploymentConfig,
    book_start: u64,
    by_block: &BTreeMap<u64, BlockLogs>,
) -> Vec<B256> {
    let takers: BTreeSet<Address> = config.router.into_iter().collect();
    let mut needed = BTreeSet::new();
    for (number, block) in by_block {
        let book_logs = block.logs.values().filter(|log| log.address == config.book);
        for (position, log) in book_logs.enumerate() {
            if *number == book_start && position == 0 {
                needed.insert(log.tx_hash);
            }
            if log.topics.first() == Some(&topics::TAKE)
                && let Ok(BookEvent::Take(take)) = decode_book(log)
                && takers.contains(&take.taker)
            {
                needed.insert(log.tx_hash);
            }
        }
    }
    needed.into_iter().collect()
}

/// The part's applied blocks (SYNC.md 6.1), each with its hash, time and senders.
fn assemble(
    from: u64,
    to: u64,
    mut by_block: BTreeMap<u64, BlockLogs>,
    headers: &BTreeMap<u64, Header>,
    senders: &BTreeMap<B256, Address>,
    creations: Vec<Address>,
) -> Result<FinalPart, RangeError> {
    by_block.entry(to).or_default();
    let mut blocks = Vec::with_capacity(by_block.len());
    for (number, block) in by_block {
        let header = headers.get(&number);
        let hash = match (block.hash, header) {
            (Some(logged), Some(header)) if logged != header.hash => {
                return Err(RangeError::Inconsistent(format!(
                    "block {number}'s logs do not carry its header's hash"
                )));
            }
            (Some(hash), _) => hash,
            (None, Some(header)) => header.hash,
            (None, None) => {
                return Err(RangeError::Inconsistent(format!(
                    "no hash for block {number}"
                )));
            }
        };
        let time = match (block.time, header) {
            (Some(time), _) => time,
            (None, Some(header)) => header.timestamp.to(),
            (None, None) => {
                return Err(RangeError::Inconsistent(format!(
                    "no time for block {number}"
                )));
            }
        };
        blocks.push(fetched(
            number,
            hash,
            header.map(|header| header.parent_hash),
            time,
            block.logs,
            senders,
        ));
    }
    Ok(Part {
        from,
        to,
        blocks,
        creations,
    })
}

/// A fetched block, its senders those of its transactions.
pub(super) fn fetched(
    number: u64,
    hash: B256,
    parent_hash: Option<B256>,
    time: u64,
    logs: BTreeMap<u32, RawLog>,
    senders: &BTreeMap<B256, Address>,
) -> FetchedBlock {
    let logs: Vec<RawLog> = logs.into_values().collect();
    let senders = logs
        .iter()
        .filter_map(|log| senders.get(&log.tx_hash).map(|from| (log.tx_hash, *from)))
        .collect();
    FetchedBlock {
        number,
        hash,
        parent_hash,
        time,
        logs,
        senders,
    }
}

fn narrow(value: u64, what: &str) -> Result<u32, RangeError> {
    u32::try_from(value)
        .map_err(|_| RangeError::Inconsistent(format!("{what} {value} does not fit 32 bits")))
}

#[cfg(test)]
#[path = "range_tests.rs"]
mod tests;
