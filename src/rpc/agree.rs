//! RPC agreement (SYNC.md 3): a deployment's providers, their health and quarantine (3.2), and the round that agrees
//! on one read (3.3): the first `T` healthy providers asked at once, each answer normalized and hashed (3.5), the next
//! healthy provider asked while no hash has `T` votes, and the outvoted quarantined. Also the round's head `H` (3.3
//! step 1), the finalized block `Fz` (3.4) and the chain id check (3.2). What a disagreement does to the deployment
//! (3.6) is the pipeline's: a round only says whether it agreed.

use alloy_primitives::B256;
use futures_util::future::{BoxFuture, join_all};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use tokio::time::Instant;

use super::calls::{BlockTag, Header};
use super::classify::{Attempt, ErrorClass, classify, with_retries};
use super::normalize;
use super::provider::Provider;
use super::transport::RpcTransport;
use crate::clock::Clock;
use crate::config::{ChainConfig, Finality, FinalityTag};

/// SYNC.md 3.2: a provider whose answers have failed for this long by the wall clock, with none that did not fail in
/// between...
const FAILING_SECS: u64 = 10;
/// ...and at least this many of them, is quarantined.
const FAILURES: u32 = 3;
/// SYNC.md 3.4: the depth below a provider's latest block taken as its finalized block when it does not know the tag
/// and `finality` is a tag.
const TAG_FALLBACK_DEPTH: u64 = 64;

/// Why a round has no value.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum AgreeError {
    /// A provider refused the range as too big (SYNC.md 2.2: the range sizer refetches it in parts).
    #[error("a provider refused the range as too big (hint {hint:?})")]
    Split {
        /// The span the provider named.
        hint: Option<u64>,
    },
    /// At least `T` providers answered, and no value had `T` votes (SYNC.md 3.6).
    #[error("the providers disagree on {read}")]
    Disagreement {
        /// The read.
        read: String,
        /// Its lowest block was at or below the latest `Fz` when it began.
        finalized: bool,
    },
    /// One block's logs and a receipt of it refused as too big by so many providers that fewer than `T` are left
    /// (SYNC.md 3.6, "The block is too big").
    #[error("block {block} is refused as too big")]
    TooBig {
        /// The block.
        block: u64,
    },
    /// Too few healthy providers answered (SYNC.md 3.6, "the list ran out").
    #[error("too few healthy providers answered {read}")]
    Unavailable {
        /// The read.
        read: String,
    },
}

/// Why a provider is quarantined (SYNC.md 3.2), for its alert.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Quarantine {
    /// Another chain id: until the process restarts.
    ChainId,
    /// Its latest block is older than `max_head_age_secs`.
    HeadAge,
    /// Its latest block is more than `max_head_lag_blocks` behind the others'.
    HeadLag,
    /// Its answers failed for 10 s, at least 3 of them, with none that did not in between.
    Failed,
    /// It was outvoted.
    Outvoted,
}

/// An agreed value and every answer that agreed on it (SYNC.md 2.3 reads a log's `blockTimestamp` only when every
/// agreeing provider gave the same one).
#[derive(Clone, Debug)]
pub struct Agreed<V> {
    /// The first agreeing answer.
    pub value: V,
    /// Every agreeing answer, the value's included, in list order, or in arrival order for a hedged read.
    pub votes: Vec<V>,
}

/// One provider's answer to a read: its value and the value's normalized bytes (SYNC.md 3.5).
pub type Answer<V> = Result<(V, Vec<u8>), Attempt>;

/// A provider's health (SYNC.md 3.2).
#[derive(Debug, Default)]
struct Health {
    /// Quarantined until then; `Some(None)`: until the process restarts.
    until: Option<Option<Instant>>,
    /// Since when its answers have failed, unix seconds, and how many, with none that did not in between.
    failing: Option<(u64, u32)>,
    /// Whether an answer of its was judged, failed or not, since the last look (`Pool::ask_the_quiet`).
    heard: bool,
}

struct Slot<T> {
    provider: Provider<T>,
    health: Mutex<Health>,
}

/// A deployment's providers (SYNC.md 3.1).
pub struct Pool<T> {
    slots: Vec<Slot<T>>,
    settings: Settings,
    clock: Arc<dyn Clock>,
    /// The last `Fz` agreed: it never moves back (SYNC.md 3.4).
    finalized: Mutex<Option<(u64, B256)>>,
    /// The deployment's chain, the label of its metrics (SYNC.md 9).
    label: String,
    /// Its quarantine gauges retired ([`Pool::retire`]): no look sets them any more.
    retired: AtomicBool,
}

/// A provider's health as `/v1/info` reports it (API.md 2.1): by its index, never its URL.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProviderStatus {
    /// Its index in `rpc_http`.
    pub index: usize,
    /// Not quarantined.
    pub healthy: bool,
    /// The end of its quarantine, unix seconds; none when healthy or quarantined until a restart.
    pub quarantined_until: Option<u64>,
}

/// The providers' health and the threshold, for `/v1/info` (API.md 2.1).
pub trait ProvidersHealth: Send + Sync {
    /// Each provider's status, in `rpc_http` order.
    fn statuses(&self) -> Vec<ProviderStatus>;
    /// `rpc_threshold`.
    fn threshold(&self) -> usize;
}

impl<T: Send + Sync> ProvidersHealth for Pool<T> {
    fn statuses(&self) -> Vec<ProviderStatus> {
        let (now, unix) = (Instant::now(), self.clock.unix_now());
        self.slots
            .iter()
            .enumerate()
            .map(|(index, slot)| {
                let health = slot.health.lock().unwrap_or_else(PoisonError::into_inner);
                let (healthy, quarantined_until) = match health.until {
                    None => (true, None),
                    Some(None) => (false, None),
                    Some(Some(until)) if until <= now => (true, None),
                    // seconds left on a quarantine of at most `quarantine_secs`, far below u64::MAX
                    Some(Some(until)) => (
                        false,
                        Some(unix.saturating_add(until.duration_since(now).as_secs())),
                    ),
                };
                ProviderStatus {
                    index,
                    healthy,
                    quarantined_until,
                }
            })
            .collect()
    }

    fn threshold(&self) -> usize {
        self.settings.threshold
    }
}

/// A deployment's agreement settings (CONFIG.md 3.4; SYNC.md 3.1, 3.2, 3.4).
#[derive(Clone, Copy, Debug)]
pub struct Settings {
    /// `rpc_threshold`: the votes a value needs.
    pub threshold: usize,
    /// `quarantine_secs`.
    pub quarantine: Duration,
    /// `max_head_age_secs`.
    pub max_head_age: u64,
    /// `max_head_lag_blocks`.
    pub max_head_lag: u64,
    /// `finality`.
    pub finality: Finality,
}

impl Settings {
    /// The settings `chain` configures.
    pub fn of(chain: &ChainConfig) -> Self {
        Self {
            threshold: usize::try_from(chain.rpc_threshold).unwrap_or(usize::MAX),
            quarantine: Duration::from_secs(u64::from(chain.quarantine_secs)),
            max_head_age: u64::from(chain.max_head_age_secs),
            max_head_lag: u64::from(chain.max_head_lag_blocks()),
            finality: chain.finality,
        }
    }
}

impl<T: RpcTransport> Pool<T> {
    /// The providers, in the deployment's `rpc_http` order.
    pub fn new(providers: Vec<Provider<T>>, settings: Settings, clock: Arc<dyn Clock>) -> Self {
        Self {
            slots: providers
                .into_iter()
                .map(|provider| Slot {
                    provider,
                    health: Mutex::new(Health::default()),
                })
                .collect(),
            settings,
            clock,
            finalized: Mutex::new(None),
            label: String::new(),
            retired: AtomicBool::new(false),
        }
    }

    /// `finality` (CONFIG.md 3.4).
    pub fn finality(&self) -> Finality {
        self.settings.finality
    }

    /// Labels the providers' metrics with the deployment's chain (SYNC.md 9).
    #[must_use]
    pub fn labeled(mut self, label: &str) -> Self {
        label.clone_into(&mut self.label);
        for slot in &mut self.slots {
            slot.provider.set_label(label);
        }
        self
    }

    /// The healthy providers' indices, in list order (SYNC.md 3.2: a quarantine over is health regained); the ones a
    /// read asks first (3.3). Every provider's `olobook_rpc_quarantined` is set from its health at each call (SYNC.md
    /// 9), so a value another pool of the deployment left behind, dropped while it held a provider quarantined, is
    /// overwritten; a retired pool sets none.
    pub fn healthy(&self) -> Vec<usize> {
        let now = Instant::now();
        self.slots
            .iter()
            .enumerate()
            .filter(|(index, slot)| {
                let mut health = slot.health.lock().unwrap_or_else(PoisonError::into_inner);
                let healthy = match health.until {
                    None => true,
                    Some(None) => false,
                    Some(Some(until)) if until <= now => {
                        health.until = None;
                        true
                    }
                    Some(Some(_)) => false,
                };
                self.report(*index, !healthy);
                healthy
            })
            .map(|(index, _)| index)
            .collect()
    }

    /// Sets provider `index`'s `olobook_rpc_quarantined`, unless the pool is retired. Called under the provider's
    /// health lock, so that [`Self::retire`]'s 0 comes after any look that found the pool not yet retired.
    fn report(&self, index: usize, quarantined: bool) {
        if !self.retired.load(Ordering::Acquire) {
            crate::metrics::rpc_quarantined(&self.label, index, quarantined);
        }
    }

    /// Retires the pool's quarantine gauges (SYNC.md 9; 7.8, the successor's step 5: a preparation abandoned): every
    /// provider's `olobook_rpc_quarantined` set to 0, and set by none of its looks from then on, while the tasks that
    /// still hold it stop. Its health and its reads are unchanged.
    pub fn retire(&self) {
        self.retired.store(true, Ordering::Release);
        for (index, slot) in self.slots.iter().enumerate() {
            // after any look at the provider that read the pool as not retired
            let _health = slot.health.lock().unwrap_or_else(PoisonError::into_inner);
            crate::metrics::rpc_quarantined(&self.label, index, false);
        }
    }

    /// Quarantines provider `index` (SYNC.md 3.2), with its alert.
    fn quarantine(&self, index: usize, why: Quarantine, read: &str) {
        if self.hold(index, why) {
            tracing::warn!(provider = index, reason = ?why, read, "provider quarantined");
        }
    }

    /// Quarantines provider `index` (SYNC.md 3.2) without its log line; whether there is such a provider.
    fn hold(&self, index: usize, why: Quarantine) -> bool {
        let Some(slot) = self.slots.get(index) else {
            return false;
        };
        let mut health = slot.health.lock().unwrap_or_else(PoisonError::into_inner);
        health.until = Some(match why {
            Quarantine::ChainId => None,
            Quarantine::HeadAge
            | Quarantine::HeadLag
            | Quarantine::Failed
            | Quarantine::Outvoted => Instant::now().checked_add(self.settings.quarantine),
        });
        health.failing = None;
        self.report(index, true);
        true
    }

    /// An answer of provider `index`, in a round or out of one (the live mode's head poll and `Fz`), counted as it
    /// arrives: not failed, or failed (SYNC.md 3.2: failed answers for 10 s by the wall clock, at least 3 of them, with
    /// none that did not fail in between, quarantine it, in either mode).
    fn answered(&self, index: usize, failed: bool, read: &str) {
        let Some(slot) = self.slots.get(index) else {
            return;
        };
        let now = self.clock.unix_now();
        let quarantine = {
            let mut health = slot.health.lock().unwrap_or_else(PoisonError::into_inner);
            health.heard = true;
            if failed {
                let (since, count) = health.failing.get_or_insert((now, 0));
                // a count the quarantine below caps; a clock set back reads as no time passed
                *count = count.saturating_add(1);
                *count >= FAILURES && now.saturating_sub(*since) >= FAILING_SECS
            } else {
                health.failing.take();
                false
            }
        };
        if quarantine {
            self.quarantine(index, Quarantine::Failed, read);
        }
    }

    /// Provider `index`'s `answer` to `read`, counted as it arrives when it failed (SYNC.md 3.2); one that did not
    /// counts once the read knows whether it agreed (`settle`), and a range refused as too big, which the range sizer
    /// reads in parts (2.2), or a block refused so in every way (2.3), counts as nothing.
    fn arrived<V>(&self, index: usize, read: &str, answer: &Answer<V>) {
        match answer {
            Err(Attempt::Failed { .. }) => self.answered(index, true, read),
            Ok(_) | Err(Attempt::Split { .. } | Attempt::TooBig { .. }) => {}
        }
    }

    /// Whether a latest block of time `time` is older than `max_head_age_secs` (SYNC.md 3.2), asked as its answer
    /// arrives: another provider's delay never ages it.
    fn stale(&self, time: u64) -> bool {
        // a head time after the wall clock is fresh, not negative
        self.clock.unix_now().saturating_sub(time) > self.settings.max_head_age
    }

    /// `answers` to `read` less those of the providers that lag: more than `max_head_lag_blocks` below the highest of
    /// them (SYNC.md 3.2), by `number`. They may have arrived some time apart, so a provider that seems to lag is asked
    /// `again` now that they all have, and is quarantined when it still does; one that gives no second answer, its
    /// health already judged as it failed, is left out.
    async fn without_lagging<V, F, Fut>(
        &self,
        read: &str,
        answers: Vec<(usize, V)>,
        number: fn(&V) -> u64,
        again: F,
    ) -> Vec<(usize, V)>
    where
        F: Fn(usize) -> Fut,
        Fut: Future<Output = Option<V>>,
    {
        let highest = (answers.iter().map(|(_, answer)| number(answer)))
            .max()
            .unwrap_or(0);
        // a second answer may be above the highest first one
        let lags = |answer: &V| highest.saturating_sub(number(answer)) > self.settings.max_head_lag;
        let mut kept = Vec::with_capacity(answers.len());
        for (index, answer) in answers {
            let answer = if lags(&answer) {
                again(index).await
            } else {
                Some(answer)
            };
            match answer {
                Some(answer) if lags(&answer) => {
                    self.quarantine(index, Quarantine::HeadLag, read);
                }
                Some(answer) => kept.push((index, answer)),
                None => {}
            }
        }
        kept
    }

    /// Agrees on one read (SYNC.md 3.3 steps 2 to 6). `ask` reads it from one provider, with its retries (2.5), and
    /// returns the value with its normalized bytes.
    pub async fn agree<V, F>(&self, read: Read<'_>, ask: F) -> Result<Agreed<V>, AgreeError>
    where
        V: Clone + Send + Disputed,
        F: for<'a> Fn(&'a Provider<T>) -> BoxFuture<'a, Answer<V>>,
    {
        let name = read.name;
        let read = self.begun(read);
        let order = self.healthy();
        let threshold = self.settings.threshold.max(1);
        let unavailable = || AgreeError::Unavailable {
            read: name.to_owned(),
        };
        if order.len() < threshold {
            return Err(unavailable());
        }
        let mut next = order.iter().copied();
        let first: Vec<usize> = next.by_ref().take(threshold).collect();
        let mut answers: Vec<(usize, Answer<V>)> = join_all(first.iter().map(|&index| {
            let ask = &ask;
            async move { (index, self.ask_one(index, read, ask).await) }
        }))
        .await;
        loop {
            if let Some((_, Err(Attempt::Split { hint, .. }))) = answers
                .iter()
                .find(|(_, answer)| matches!(answer, Err(Attempt::Split { .. })))
            {
                return Err(AgreeError::Split { hint: *hint });
            }
            if let Some(hash) = winning(&answers, threshold) {
                return self.settle(read, hash, answers).ok_or_else(unavailable);
            }
            match next.next() {
                Some(index) => {
                    let answer = self.ask_one(index, read, &ask).await;
                    answers.push((index, answer));
                }
                None => break,
            }
        }
        Err(self.unagreed(read, &answers))
    }

    /// Provider `index`'s answer to `read`, counted for its health as it arrives (SYNC.md 3.2), unless the read's
    /// answers judge no provider (5.3).
    async fn ask_one<V, F>(&self, index: usize, read: Read<'_>, ask: &F) -> Answer<V>
    where
        F: for<'a> Fn(&'a Provider<T>) -> BoxFuture<'a, Answer<V>>,
    {
        let answer = match self.slots.get(index) {
            Some(slot) => ask(&slot.provider).await,
            None => Err(Attempt::Failed {
                attempts: 0,
                error: super::provider::RpcError::Decode("no such provider".to_owned()),
            }),
        };
        if !read.judges_providers {
            return answer;
        }
        self.arrived(index, read.name, &answer);
        answer
    }

    /// The round's head `H` (SYNC.md 3.3 step 1): every healthy provider's latest block, the stale and the lagging
    /// quarantined (3.2), and the lowest of the first `T` healthy providers' numbers.
    pub async fn head(&self) -> Result<u64, AgreeError> {
        let order = self.healthy();
        let answers = join_all(
            order
                .iter()
                .map(|&index| async move { Some((index, self.head_of(index).await?)) }),
        )
        .await;
        let fresh = answers.into_iter().flatten().collect();
        let heads = self
            .without_lagging("head", fresh, |number| *number, |index| self.head_of(index))
            .await;
        let threshold = self.settings.threshold.max(1);
        if heads.len() < threshold {
            return Err(AgreeError::Unavailable {
                read: "head".to_owned(),
            });
        }
        // the lowest of the first T healthy providers' heads, in list order
        Ok(heads
            .into_iter()
            .take(threshold)
            .map(|(_, number)| number)
            .min()
            .unwrap_or(0))
    }

    /// Provider `index`'s latest block number, its health judged as its answer arrives (SYNC.md 3.2); none when it
    /// fails or its latest block is stale, which quarantines it.
    async fn head_of(&self, index: usize) -> Option<u64> {
        let slot = self.slots.get(index)?;
        let number = with_retries("eth_blockNumber", || slot.provider.block_number()).await;
        if let Ok(number) = &number {
            // SYNC.md 9: a head read of a round, before any agreement, is the first notice of its number
            crate::metrics::head_seen(&self.label, *number);
        }
        let latest = with_retries("eth_getBlockByNumber", || {
            slot.provider.header(BlockTag::Latest)
        })
        .await;
        let (Ok(number), Ok(Some(latest))) = (number, latest) else {
            self.answered(index, true, "head");
            return None;
        };
        if self.stale(latest.timestamp.to::<u64>()) {
            self.quarantine(index, Quarantine::HeadAge, "head");
            return None;
        }
        self.answered(index, false, "head");
        Some(number)
    }

    /// The agreed finalized block `Fz` at the round's head `head` (SYNC.md 3.4), never below the last one agreed.
    pub async fn finalized(&self, head: u64) -> Result<(u64, B256), AgreeError> {
        let candidate = match self.settings.finality {
            Finality::Depth(depth) => {
                let number = head.saturating_sub(u64::from(depth));
                (number, self.agree_finalized_hash(number).await?)
            }
            Finality::Tag(tag) => self.finalized_by_tag(tag).await?,
        };
        Ok(self.never_back(candidate))
    }

    /// `candidate` as the agreed `Fz`, unless an earlier one is higher (SYNC.md 3.4: `Fz` never moves back).
    pub(crate) fn never_back(&self, candidate: (u64, B256)) -> (u64, B256) {
        let mut last = self
            .finalized
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        match *last {
            Some(previous) if previous.0 > candidate.0 => previous,
            Some(_) | None => {
                *last = Some(candidate);
                candidate
            }
        }
    }

    /// `Fz` by tag: each provider's finalized (or safe) block, its latest block less 64 when it does not know the
    /// tag; the lowest number among the agreeing providers, whose hash they MUST all give (SYNC.md 3.4).
    async fn finalized_by_tag(&self, tag: FinalityTag) -> Result<(u64, B256), AgreeError> {
        let order = self.healthy();
        let threshold = self.settings.threshold.max(1);
        let mut numbers: Vec<(usize, u64)> = Vec::new();
        for index in order {
            if numbers.len() >= threshold {
                break;
            }
            match self.tag_block(index, tag).await {
                Some((number, _)) => numbers.push((index, number)),
                None => self.answered(index, true, "finalized"),
            }
        }
        if numbers.len() < threshold {
            return Err(AgreeError::Unavailable {
                read: "finalized".to_owned(),
            });
        }
        let lowest = numbers.iter().map(|(_, number)| *number).min().unwrap_or(0);
        let indices: Vec<usize> = numbers.iter().map(|(index, _)| *index).collect();
        self.hash_at(&indices, lowest).await
    }

    /// Provider `index`'s finalized (or safe) block, its number and hash; when it does not know the tag, the number of its
    /// latest less 64 alone (SYNC.md 3.4); none when it does not answer.
    async fn tag_block(&self, index: usize, tag: FinalityTag) -> Option<(u64, Option<B256>)> {
        let slot = self.slots.get(index)?;
        let block = match tag {
            FinalityTag::Finalized => BlockTag::Finalized,
            FinalityTag::Safe => BlockTag::Safe,
        };
        match with_retries("eth_getBlockByNumber", || slot.provider.header(block)).await {
            Ok(Some(header)) => Some((header.number.to::<u64>(), Some(header.hash))),
            Err(Attempt::Failed { ref error, .. })
                if classify("eth_getBlockByNumber", error) == ErrorClass::Fatal =>
            {
                with_retries("eth_getBlockByNumber", || {
                    slot.provider.header(BlockTag::Latest)
                })
                .await
                .ok()
                .flatten()
                // a chain younger than 64 blocks has block 0 final
                .map(|latest| {
                    let latest = latest.number.to::<u64>();
                    (latest.saturating_sub(TAG_FALLBACK_DEPTH), None)
                })
            }
            Ok(None) | Err(_) => None,
        }
    }

    /// `Fz` at `lowest`: the hash each of `indices` gives for it, asked at once; they MUST all give the same (SYNC.md
    /// 3.4).
    async fn hash_at(&self, indices: &[usize], lowest: u64) -> Result<(u64, B256), AgreeError> {
        let answers = join_all(indices.iter().map(|&index| async move {
            let header = match self.slots.get(index) {
                Some(slot) => with_retries("eth_getBlockByNumber", || {
                    slot.provider.header(BlockTag::Number(lowest))
                })
                .await
                .ok()
                .flatten(),
                None => None,
            };
            self.answered(index, header.is_none(), "finalized");
            header
        }))
        .await;
        let mut hashes = Vec::with_capacity(answers.len());
        for header in answers {
            match header {
                Some(header) => hashes.push(header.hash),
                None => {
                    return Err(AgreeError::Unavailable {
                        read: "finalized".to_owned(),
                    });
                }
            }
        }
        let mut distinct = hashes.iter();
        let first = distinct.next().copied();
        match first {
            Some(hash) if distinct.all(|other| *other == hash) => Ok((lowest, hash)),
            Some(_) | None => Err({
                crate::metrics::rpc_disagreement(&self.label);
                AgreeError::Disagreement {
                    read: format!("the hash of finalized block {lowest}"),
                    finalized: true,
                }
            }),
        }
    }

    /// The deployment's chain, the label of its metrics (SYNC.md 9).
    pub fn label(&self) -> &str {
        &self.label
    }

    /// The agreed hash of block `number`, a read that touches it (SYNC.md 3.3 step 5).
    pub async fn agree_hash(&self, number: u64) -> Result<B256, AgreeError> {
        let read = format!("the header of block {number}");
        self.hash_of(number, Read::at(&read, number)).await
    }

    /// The agreed hash of block `number`, the finalized block being agreed (SYNC.md 3.4): a read that touches a finalized
    /// block whatever the latest `Fz` (3.6), an answer of another hash for it a wrong one (3.3 step 5).
    pub async fn agree_finalized_hash(&self, number: u64) -> Result<B256, AgreeError> {
        let read = format!("the header of block {number}");
        self.hash_of(number, Read::finalized(&read)).await
    }

    /// The agreed hash of block `number`, read as `read`.
    async fn hash_of(&self, number: u64, read: Read<'_>) -> Result<B256, AgreeError> {
        let agreed = self
            .agree(read, |provider| {
                Box::pin(async move {
                    let header = with_retries("eth_getBlockByNumber", || {
                        provider.header(BlockTag::Number(number))
                    })
                    .await?;
                    let bytes = normalize::headers(&[header]);
                    Ok((header, bytes))
                })
            })
            .await?;
        agreed
            .value
            .map(|header: Header| header.hash)
            .ok_or(AgreeError::Unavailable {
                read: read.name.to_owned(),
            })
    }

    /// SYNC.md 2.4, 3.2: every provider's chain id; one of another chain is quarantined until the process restarts.
    /// Errs when fewer than `T` providers remain.
    pub async fn check_chain_id(&self, expected: u64) -> Result<(), AgreeError> {
        let answers = join_all(
            self.slots
                .iter()
                .enumerate()
                .map(|(index, slot)| async move {
                    let answer = with_retries("eth_chainId", || slot.provider.chain_id()).await;
                    if answer.is_err() {
                        self.answered(index, true, "chain id");
                    }
                    (index, answer)
                }),
        )
        .await;
        for (index, answer) in answers {
            match answer {
                Ok(id) if id != expected => {
                    self.quarantine(index, Quarantine::ChainId, "chain id");
                }
                Ok(_) | Err(_) => {}
            }
        }
        if self.healthy().len() < self.settings.threshold.max(1) {
            return Err(AgreeError::Unavailable {
                read: "chain id".to_owned(),
            });
        }
        Ok(())
    }
}

/// The hash with at least `threshold` votes, if any.
fn winning<V>(answers: &[(usize, Answer<V>)], threshold: usize) -> Option<B256> {
    let mut votes: BTreeMap<B256, usize> = BTreeMap::new();
    for (_, answer) in answers {
        if let Ok((_, bytes)) = answer {
            let count = votes.entry(normalize::digest(bytes)).or_insert(0);
            *count = count.saturating_add(1);
        }
    }
    votes
        .into_iter()
        .find(|(_, count)| *count >= threshold)
        .map(|(hash, _)| hash)
}

#[path = "agree_live.rs"]
mod live;

#[path = "agree_hedged.rs"]
mod hedged;
pub use hedged::{Hedging, Lacking, Trigger};

#[path = "agree_each.rs"]
mod each;
pub use each::{Decode, Joint, Whole};

#[path = "agree_vote.rs"]
mod vote;
pub use vote::{Dispute, Disputed, Read};

#[cfg(test)]
#[path = "agree_tests.rs"]
mod tests;
