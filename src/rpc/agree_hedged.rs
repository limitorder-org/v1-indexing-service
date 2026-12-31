//! Hedged asks (SYNC.md 10.4, "Hedged asks"; 3.3): a read of the live mode's per-block fetch, or of the balances before
//! one of its commits (5.1), asks the first `T` healthy providers at once, as any read (3.3 step 2), and the next one
//! whenever `T` votes are out of reach of its answers and asks in flight (step 4), those that have named its block
//! before the others, each in list order: a provider that has not may not have the block yet. Besides, while no hash
//! has `T` votes, it asks one more healthy provider that has named its block, the first in list order, without waiting
//! for the asks in flight: at once when an ask answers that its provider lacks the block (2.5, "Not found"), and when
//! `live.fetch_hedge_ms` have passed since the read's last ask. A trigger that finds no such provider is kept until one
//! names the block. Each provider is asked once per read; a value needs `T` votes from distinct providers and the
//! outvoted are quarantined (step 5). The read ends with a value, or, the list exhausted, as soon as the asks in flight
//! can no longer change that there is none (3.6); those still in flight are then abandoned, sending no further batch,
//! and count as nothing. Each hedged ask of a counted read, the writer's, is counted in `olobook_fetch_hedges_total`
//! (SYNC.md 9); a planned handover's successor counts none of those it makes while it prepares.

use alloy_primitives::B256;
use futures_util::StreamExt;
use futures_util::future::BoxFuture;
use futures_util::stream::FuturesUnordered;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::Instant;

use super::vote::answered;
use super::{AgreeError, Agreed, Answer, Disputed, Pool, Read, winning};
use crate::rpc::classify::Attempt;
use crate::rpc::normalize;
use crate::rpc::provider::{Provider, RpcError};
use crate::rpc::transport::RpcTransport;

/// What made a read ask a provider beside those 3.3 asks (SYNC.md 9, `olobook_fetch_hedges_total{trigger}`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Trigger {
    /// An ask answered that its provider lacks the block.
    NotFound,
    /// `live.fetch_hedge_ms` passed since the read's last ask.
    Time,
}

impl Trigger {
    /// Its label.
    pub fn label(self) -> &'static str {
        match self {
            Trigger::NotFound => "not_found",
            Trigger::Time => "time",
        }
    }
}

/// A read's hedging (SYNC.md 10.4, "Hedged asks"): the head trigger's view as it changes, whether provider `index` has
/// named the read's block in it, and how long the read waits on its asks in flight before it also asks such a provider.
pub struct Hedging<W, N> {
    /// The head trigger's view.
    pub view: watch::Receiver<W>,
    /// Whether provider `index` has named the read's block in the view.
    pub named: N,
    /// `live.fetch_hedge_ms`; none when 0, which turns the trigger by time off.
    pub delay: Option<Duration>,
    /// Whether its hedged asks are counted (`olobook_fetch_hedges_total`): by the writer only (SYNC.md 9, 7.8).
    pub counted: bool,
}

/// How an ask says that its provider lacks the block (SYNC.md 2.5, "Not found"): the first time a provider does, the
/// read asks one that has named the block at once.
#[derive(Clone, Debug)]
pub struct Lacking {
    index: usize,
    lacking: Arc<watch::Sender<BTreeSet<usize>>>,
}

impl Lacking {
    /// The asked provider lacks the block.
    pub fn noted(&self) {
        self.lacking
            .send_if_modified(|lacking| lacking.insert(self.index));
    }
}

/// What starts one provider's ask of a hedged read.
struct Launcher<'f, T, F> {
    pool: &'f Pool<T>,
    /// The read's name, for its asks' health (SYNC.md 3.2).
    read: &'f str,
    ask: &'f F,
    lacking: Arc<watch::Sender<BTreeSet<usize>>>,
}

impl<'f, T: RpcTransport, F> Launcher<'f, T, F> {
    fn launch<V>(&self, index: usize) -> BoxFuture<'f, (usize, Answer<V>)>
    where
        V: Send + 'f,
        F: for<'a> Fn(&'a Provider<T>, Lacking) -> BoxFuture<'a, Answer<V>> + Sync,
    {
        let lacking = Lacking {
            index,
            lacking: Arc::clone(&self.lacking),
        };
        let (pool, read, ask) = (self.pool, self.read, self.ask);
        Box::pin(async move {
            let answer = match pool.slots.get(index) {
                Some(slot) => ask(&slot.provider, lacking).await,
                None => Err(Attempt::Failed {
                    attempts: 0,
                    error: RpcError::Decode("no such provider".to_owned()),
                }),
            };
            pool.arrived(index, read, &answer);
            (index, answer)
        })
    }
}

/// One hedged read's asks (SYNC.md 10.4).
struct Asks<'f, V> {
    /// The healthy providers when the read began, in the order they are asked: those that had named its block, then the
    /// others, each in list order.
    order: Vec<usize>,
    threshold: usize,
    asked: BTreeSet<usize>,
    /// The providers a trigger brought in, and which trigger.
    hedged: BTreeMap<usize, Trigger>,
    /// A trigger that found no provider to ask: the next healthy one to name the block is asked for it.
    kept: Option<Trigger>,
    /// The providers whose lack of the block was acted on, each once.
    noted: BTreeSet<usize>,
    /// When the read last asked a provider.
    last: Instant,
    answers: Vec<(usize, Answer<V>)>,
    in_flight: FuturesUnordered<BoxFuture<'f, (usize, Answer<V>)>>,
}

impl<'f, V: Send + 'f> Asks<'f, V> {
    fn new(order: Vec<usize>, threshold: usize) -> Self {
        Asks {
            order,
            threshold,
            asked: BTreeSet::new(),
            hedged: BTreeMap::new(),
            kept: None,
            noted: BTreeSet::new(),
            last: Instant::now(),
            answers: Vec::new(),
            in_flight: FuturesUnordered::new(),
        }
    }

    fn ask<T, F>(&mut self, index: usize, launcher: &Launcher<'f, T, F>)
    where
        T: RpcTransport,
        F: for<'a> Fn(&'a Provider<T>, Lacking) -> BoxFuture<'a, Answer<V>> + Sync,
    {
        self.asked.insert(index);
        self.in_flight.push(launcher.launch(index));
        self.last = Instant::now();
    }

    /// 3.3 step 4: the next healthy providers in list order, while `T` votes are out of reach of the answers and the
    /// asks in flight.
    fn more<T, F>(&mut self, launcher: &Launcher<'f, T, F>)
    where
        T: RpcTransport,
        F: for<'a> Fn(&'a Provider<T>, Lacking) -> BoxFuture<'a, Answer<V>> + Sync,
    {
        // counts of at most the providers' 16
        while best(&self.answers).saturating_add(self.in_flight.len()) < self.threshold {
            let Some(index) = self
                .order
                .iter()
                .copied()
                .find(|index| !self.asked.contains(index))
            else {
                return;
            };
            self.ask(index, launcher);
        }
    }

    /// A trigger (SYNC.md 10.4): one more healthy provider that has named the block and was not asked, the first in
    /// list order, asked for the trigger kept or this one; when there is none, the trigger is kept.
    fn hedge<T, F, W, N>(
        &mut self,
        trigger: Trigger,
        hedging: &Hedging<W, N>,
        launcher: &Launcher<'f, T, F>,
    ) where
        T: RpcTransport,
        F: for<'a> Fn(&'a Provider<T>, Lacking) -> BoxFuture<'a, Answer<V>> + Sync,
        N: Fn(&W, usize) -> bool,
    {
        let next = {
            let view = hedging.view.borrow();
            self.order
                .iter()
                .copied()
                .find(|index| !self.asked.contains(index) && (hedging.named)(&view, *index))
        };
        let Some(index) = next else {
            self.kept.get_or_insert(trigger);
            return;
        };
        let trigger = self.kept.take().unwrap_or(trigger);
        tracing::debug!(provider = index, trigger = trigger.label(), "hedged ask");
        self.hedged.insert(index, trigger);
        self.ask(index, launcher);
    }
}

impl<V> Asks<'_, V> {
    /// Each hedged ask counted once under the chain `label`, by what became of it ([`outcome`]); none without a label.
    fn count(&self, label: Option<&str>, accepted: Option<B256>) {
        let Some(label) = label else {
            return;
        };
        for (index, trigger) in &self.hedged {
            let answer = self
                .answers
                .iter()
                .find(|(asked, _)| asked == index)
                .map(|(_, answer)| answer);
            crate::metrics::fetch_hedge(
                label,
                (*index, trigger.label(), outcome(answer, accepted)),
            );
        }
    }
}

/// What became of a hedged ask (SYNC.md 9, `olobook_fetch_hedges_total{outcome}`): `used`, a vote of the value
/// `accepted`; `abandoned`, still in flight when it was accepted; `failed`; `outvoted`, another value, or an answer to
/// a read that did not agree.
fn outcome<V>(answer: Option<&Answer<V>>, accepted: Option<B256>) -> &'static str {
    match answer {
        None => crate::metrics::labels::hedge_outcome::ABANDONED,
        Some(Err(_)) => crate::metrics::labels::hedge_outcome::FAILED,
        Some(Ok((_, bytes))) if Some(normalize::digest(bytes)) == accepted => {
            crate::metrics::labels::hedge_outcome::USED
        }
        Some(Ok(_)) => crate::metrics::labels::hedge_outcome::OUTVOTED,
    }
}

/// The most votes any one hash has among `answers`.
fn best<V>(answers: &[(usize, Answer<V>)]) -> usize {
    let mut votes: BTreeMap<B256, usize> = BTreeMap::new();
    for (_, answer) in answers {
        if let Ok((_, bytes)) = answer {
            let count = votes.entry(normalize::digest(bytes)).or_insert(0);
            // at most the providers' 16
            *count = count.saturating_add(1);
        }
    }
    votes.into_values().max().unwrap_or(0)
}

/// How many of `answers` refused the block as too big in every way (SYNC.md 2.3).
fn too_big<V>(answers: &[(usize, Answer<V>)]) -> usize {
    let refused = |answer: &Answer<V>| matches!(answer, Err(Attempt::TooBig { .. }));
    answers.iter().filter(|(_, answer)| refused(answer)).count()
}

/// Sleeps until `deadline`, or for ever without one.
async fn until(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

impl<T: RpcTransport> Pool<T> {
    /// Agrees on one read of the live mode, a block's or its commit's balances (5.1), with hedged asks (SYNC.md 10.4,
    /// "Hedged asks"; 3.3 steps 2 to 6). `ask` reads it from one provider, with its retries (2.5), calls the [`Lacking`]
    /// it is given when its provider answers that it lacks the block, and returns the value with its normalized bytes.
    pub async fn agree_hedged<V, F, W, N>(
        &self,
        read: Read<'_>,
        ask: F,
        mut hedging: Hedging<W, N>,
    ) -> Result<Agreed<V>, AgreeError>
    where
        V: Clone + Send + Disputed,
        F: for<'a> Fn(&'a Provider<T>, Lacking) -> BoxFuture<'a, Answer<V>> + Sync,
        N: Fn(&W, usize) -> bool,
    {
        let read = self.begun(read);
        let (mut order, others): (Vec<usize>, Vec<usize>) = {
            let view = hedging.view.borrow();
            (self.healthy().into_iter()).partition(|index| (hedging.named)(&view, *index))
        };
        order.extend(others);
        let threshold = self.settings.threshold.max(1);
        let unavailable = || AgreeError::Unavailable {
            read: read.name.to_owned(),
        };
        if order.len() < threshold {
            return Err(unavailable());
        }
        let (lacking, mut lacked) = watch::channel(BTreeSet::new());
        let launcher = Launcher {
            pool: self,
            read: read.name,
            ask: &ask,
            lacking: Arc::new(lacking),
        };
        // the writer counts its hedged asks, a successor's preparation does not (SYNC.md 9, 7.8)
        let label = hedging.counted.then_some(self.label.as_str());
        let mut asks = Asks::new(order, threshold);
        loop {
            if let Some((_, Err(Attempt::Split { hint, .. }))) = asks
                .answers
                .iter()
                .find(|(_, answer)| matches!(answer, Err(Attempt::Split { .. })))
            {
                return Err(AgreeError::Split { hint: *hint });
            }
            if let Some(hash) = winning(&asks.answers, threshold) {
                asks.count(label, Some(hash));
                return self
                    .settle(read, hash, asks.answers)
                    .ok_or_else(unavailable);
            }
            asks.more(&launcher);
            if self.over(&asks) {
                break;
            }
            let deadline = hedging
                .delay
                .filter(|_| asks.kept.is_none())
                .and_then(|delay| asks.last.checked_add(delay));
            tokio::select! {
                Some(answered) = asks.in_flight.next() => asks.answers.push(answered),
                Ok(()) = lacked.changed() => {
                    let new: Vec<usize> =
                        lacked.borrow_and_update().difference(&asks.noted).copied().collect();
                    for index in new {
                        asks.noted.insert(index);
                        asks.hedge(Trigger::NotFound, &hedging, &launcher);
                    }
                }
                Ok(()) = hedging.view.changed(), if asks.kept.is_some() => {
                    if let Some(kept) = asks.kept.take() {
                        asks.hedge(kept, &hedging, &launcher);
                    }
                }
                () = until(deadline), if deadline.is_some() => {
                    // the delay starts again whether or not a provider is asked: no deadline stays past
                    asks.last = Instant::now();
                    asks.hedge(Trigger::Time, &hedging, &launcher);
                }
            }
        }
        asks.count(label, None);
        Err(self.unagreed(read, &asks.answers))
    }

    /// Whether the read has ended with no value (SYNC.md 3.3, "Hedged asks"): none can have `T` votes any more, the
    /// asks in flight, `coming`, being too few for it with every provider asked ([`Asks::more`]); and what it comes to
    /// is known whatever they give ([`Self::unagreed`]): a disagreement, or too few answers, the block then too big for
    /// the providers or not.
    fn over<V>(&self, asks: &Asks<'_, V>) -> bool {
        let coming = asks.in_flight.len();
        // counts of at most the providers' 16
        let may_reach = |count: usize| count.saturating_add(coming) >= asks.threshold;
        if may_reach(best(&asks.answers)) {
            return false;
        }
        let ok = answered(&asks.answers);
        let refused = too_big(&asks.answers);
        let most = refused.saturating_add(coming);
        let size_known = self.leaves_too_few(refused) == self.leaves_too_few(most);
        ok >= asks.threshold || (!may_reach(ok) && size_known)
    }
}

#[cfg(test)]
#[path = "agree_hedged_tests.rs"]
mod tests;
