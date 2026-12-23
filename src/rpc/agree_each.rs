//! Reads asked together (SYNC.md 3.3, "Reads asked together"): the reads of one step of a tail part (2.3), one per
//! block, asked of each provider in the batches of 2.5 and each agreed on its own by 3.3 steps 3 to 5. The first `T`
//! healthy providers are asked every read; the reads not yet accepted, and only they, are asked of the next healthy
//! provider, until each is accepted or the list is exhausted. A provider outvoted on one read is quarantined (step 5),
//! and its answers to the step's other reads count as any other's. A read with no agreement is the step's (3.6).

use alloy_primitives::B256;
use futures_util::future::{BoxFuture, join_all};
use serde_json::Value;

use super::{AgreeError, Agreed, Answer, Disputed, Pool, Read, winning};
use crate::rpc::classify::Attempt;
use crate::rpc::provider::{Provider, RpcError};
use crate::rpc::transport::RpcTransport;

/// One read of a step asked together with the others (SYNC.md 3.3): its name, for the alerts and errors, and its
/// calls, whose answers together are its value.
#[derive(Clone, Debug)]
pub struct Joint {
    /// The read, such as "the header of block 12".
    pub name: String,
    /// The lowest block number it touches, none when it names none (SYNC.md 3.3 step 5).
    pub lowest: Option<u64>,
    /// Its calls, sent in the step's batches.
    pub calls: Vec<(&'static str, Value)>,
}

/// A read's value from its calls' answers, in the order of its calls, with the value's normalized bytes (SYNC.md 3.5);
/// `usize` is the read's index in the step.
pub type Decode<'d, V> = dyn Fn(usize, Vec<Value>) -> Result<(V, Vec<u8>), RpcError> + Sync + 'd;

/// A provider's answer to a read it refused as too big, read in another way (SYNC.md 2.3, "A block refused as too
/// big"); `usize` is the read's index in the step.
pub type Whole<'w, T, V> =
    dyn for<'p> Fn(&'p Provider<T>, usize) -> BoxFuture<'p, Answer<V>> + Sync + 'w;

impl<T: RpcTransport> Pool<T> {
    /// Agrees on each of `reads` on its own, asked together (SYNC.md 3.3, "Reads asked together"); their agreed values
    /// in the order of `reads`. A read a provider refuses as too big is asked of it again with `whole`. The step errs
    /// with its first read that has no agreement, or, without `whole`, with that refusal, as [`Pool::agree`] does.
    pub async fn agree_each<V: Clone + Send + Disputed>(
        &self,
        reads: &[Joint],
        decode: &Decode<'_, V>,
        whole: Option<&Whole<'_, T, V>>,
    ) -> Result<Vec<Agreed<V>>, AgreeError> {
        let threshold = self.settings.threshold.max(1);
        let order = self.healthy();
        if order.len() < threshold {
            return Err(AgreeError::Unavailable {
                read: reads
                    .first()
                    .map_or_else(|| "a step".to_owned(), |read| read.name.clone()),
            });
        }
        let mut answers: Vec<Vec<(usize, Answer<V>)>> = reads.iter().map(|_| Vec::new()).collect();
        let mut accepted: Vec<Option<B256>> = reads.iter().map(|_| None).collect();
        let every: Vec<usize> = (0..reads.len()).collect();
        let every = every.as_slice();
        let mut next = order.iter().copied();
        let first: Vec<usize> = next.by_ref().take(threshold).collect();
        let asked = join_all(first.iter().map(|&provider| async move {
            (
                provider,
                self.ask_each(provider, (reads, every), decode, whole).await,
            )
        }))
        .await;
        for (provider, answered) in asked {
            record(&mut answers, provider, answered);
        }
        loop {
            if let Some(hint) = split(&answers) {
                return Err(AgreeError::Split { hint });
            }
            for (votes, hash) in answers.iter().zip(accepted.iter_mut()) {
                if hash.is_none() {
                    *hash = winning(votes, threshold);
                }
            }
            let pending: Vec<usize> = accepted
                .iter()
                .enumerate()
                .filter(|(_, hash)| hash.is_none())
                .map(|(read, _)| read)
                .collect();
            if pending.is_empty() {
                break;
            }
            let Some(provider) = next.next() else {
                break;
            };
            let answered = (self.ask_each(provider, (reads, &pending), decode, whole)).await;
            record(&mut answers, provider, answered);
        }
        let mut agreed = Vec::with_capacity(reads.len());
        let mut failure = None;
        for ((read, votes), hash) in reads.iter().zip(answers).zip(accepted) {
            let vote = Read {
                name: &read.name,
                lowest: read.lowest,
                judges_providers: true,
            };
            match hash {
                Some(hash) => match self.settle(vote, hash, votes) {
                    Some(value) => agreed.push(value),
                    None => {
                        failure.get_or_insert_with(|| AgreeError::Unavailable {
                            read: read.name.clone(),
                        });
                    }
                },
                None => {
                    let error = self.unagreed_each(&read.name, &votes, threshold);
                    failure.get_or_insert(error);
                }
            }
        }
        failure.map_or(Ok(agreed), Err)
    }

    /// Provider `index`'s answers to the reads `which`, each read's calls in one step's batches (SYNC.md 2.5); a read
    /// whose call failed has that call's failure as its answer. Each counts for the provider's health as it arrives
    /// (3.2).
    async fn ask_each<V>(
        &self,
        index: usize,
        (reads, which): (&[Joint], &[usize]),
        decode: &Decode<'_, V>,
        whole: Option<&Whole<'_, T, V>>,
    ) -> Vec<(usize, Answer<V>)> {
        let mut calls: Vec<(&str, Value)> = Vec::new();
        let mut counts = Vec::with_capacity(which.len());
        for &read in which {
            let read_calls = reads
                .get(read)
                .map(|read| read.calls.as_slice())
                .unwrap_or_default();
            calls.extend(
                read_calls
                    .iter()
                    .map(|(method, params)| (*method, params.clone())),
            );
            counts.push((read, read_calls.len()));
        }
        let Some(slot) = self.slots.get(index) else {
            return counts
                .into_iter()
                .map(|(read, _)| {
                    let error = RpcError::Decode("no such provider".to_owned());
                    (read, Err(Attempt::Failed { attempts: 0, error }))
                })
                .collect();
        };
        let mut answers = slot
            .provider
            .batched(&calls, &|_, _| false)
            .await
            .into_iter();
        let mut settled = Vec::with_capacity(counts.len());
        for (read, count) in counts {
            let mut values = Vec::with_capacity(count);
            let mut failed = None;
            for answer in answers.by_ref().take(count) {
                match answer {
                    Ok(value) => values.push(value),
                    Err(attempt) => {
                        failed.get_or_insert(attempt);
                    }
                }
            }
            let answer = match (failed, whole) {
                (Some(Attempt::Split { .. }), Some(whole)) => whole(&slot.provider, read).await,
                (Some(attempt), _) => Err(attempt),
                (None, _) => {
                    decode(read, values).map_err(|error| Attempt::Failed { attempts: 1, error })
                }
            };
            let name = reads.get(read).map_or("", |read| read.name.as_str());
            self.arrived(index, name, &answer);
            settled.push((read, answer));
        }
        settled
    }

    /// A read with no value of `T` votes (SYNC.md 3.6): its answers that did not fail counted as such (3.2); a
    /// disagreement when at least `T` answered, else too few answers.
    fn unagreed_each<V>(
        &self,
        read: &str,
        votes: &[(usize, Answer<V>)],
        threshold: usize,
    ) -> AgreeError {
        self.not_failed(read, votes);
        let ok = votes.iter().filter(|(_, answer)| answer.is_ok()).count();
        if ok >= threshold {
            crate::metrics::rpc_disagreement(&self.label);
            AgreeError::Disagreement {
                read: read.to_owned(),
            }
        } else {
            self.unanswered(read, votes)
        }
    }
}

/// Provider `provider`'s answers, each to its read.
fn record<V>(
    answers: &mut [Vec<(usize, Answer<V>)>],
    provider: usize,
    answered: Vec<(usize, Answer<V>)>,
) {
    for (read, answer) in answered {
        if let Some(votes) = answers.get_mut(read) {
            votes.push((provider, answer));
        }
    }
}

/// The hint of the first answer that refused a range as too big, if any (SYNC.md 2.2).
fn split<V>(answers: &[Vec<(usize, Answer<V>)>]) -> Option<Option<u64>> {
    answers
        .iter()
        .flatten()
        .find_map(|(_, answer)| match answer {
            Err(Attempt::Split { hint, .. }) => Some(*hint),
            Ok(_) | Err(Attempt::TooBig { .. } | Attempt::Failed { .. }) => None,
        })
}
