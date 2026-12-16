//! The live mode's reads of the providers' heads and finalized blocks (SYNC.md 10.3, 3.4, 3.2), beside the rounds of
//! `agree`.

use alloy_primitives::B256;
use futures_util::future::join_all;

use super::{AgreeError, Pool, Quarantine};
use crate::config::{Finality, FinalityTag};
use crate::rpc::calls::{BlockTag, Header};
use crate::rpc::classify::with_retries;
use crate::rpc::transport::RpcTransport;

impl<T: RpcTransport> Pool<T> {
    /// The head poll (SYNC.md 10.3, "No WebSocket"): the latest header of the first `T` healthy providers, asked at
    /// once, checked as a round's head read is (3.2): one older than `max_head_age_secs`, or more than
    /// `max_head_lag_blocks` below the highest among those asked, quarantines its provider; one that failed or was
    /// quarantined gives way to the next healthy provider (3.3 step 4). Each remaining provider's header, in the order
    /// asked; errs when the healthy providers run out before `T` remain.
    pub async fn latest(&self) -> Result<Vec<(usize, Header)>, AgreeError> {
        let threshold = self.settings.threshold.max(1);
        let mut order = self.healthy().into_iter();
        let mut fresh: Vec<(usize, Header)> = Vec::new();
        while fresh.len() < threshold {
            // fewer than threshold kept: a positive count
            let asked: Vec<usize> = order
                .by_ref()
                .take(threshold.saturating_sub(fresh.len()))
                .collect();
            if asked.is_empty() {
                return Err(AgreeError::Unavailable {
                    read: "latest".to_owned(),
                });
            }
            let answers = join_all(
                asked
                    .iter()
                    .map(|&index| async move { Some((index, self.latest_of(index).await?)) }),
            )
            .await;
            fresh.extend(answers.into_iter().flatten());
            fresh = self
                .without_lagging(
                    "latest",
                    fresh,
                    |header| header.number.to::<u64>(),
                    |index| self.latest_of(index),
                )
                .await;
        }
        Ok(fresh)
    }

    /// Provider `index`'s latest header, its health judged as its answer arrives (SYNC.md 3.2); none when it fails or
    /// its block is stale, which quarantines it.
    async fn latest_of(&self, index: usize) -> Option<Header> {
        let slot = self.slots.get(index)?;
        let header = with_retries("eth_getBlockByNumber", || {
            slot.provider.header(BlockTag::Latest)
        })
        .await
        .ok()
        .flatten();
        let Some(header) = header else {
            self.answered(index, true, "latest");
            return None;
        };
        if self.stale(header.timestamp.to::<u64>()) {
            self.quarantine(index, Quarantine::HeadAge, "latest");
            return None;
        }
        self.answered(index, false, "latest");
        Some(header)
    }

    /// The live mode's `Fz` (SYNC.md 3.4, "In the live mode"): by tag, from the first `T` healthy providers asked at
    /// once and agreed as a round's; with `finality` a depth, the known head `known` less it. A provider whose
    /// finalized block is more than `max_head_lag_blocks` below the highest among them is quarantined (3.2: it would
    /// hold `Fz`, and `fc` with it, back). Never below the last `Fz` agreed.
    pub async fn finalized_live(&self, known: Option<u64>) -> Result<(u64, B256), AgreeError> {
        let candidate = match self.settings.finality {
            Finality::Depth(depth) => {
                let head = known.ok_or_else(|| AgreeError::Unavailable {
                    read: "finalized".to_owned(),
                })?;
                // a head below the depth (a young chain) reads as block 0, which `Fz` never moves back to
                let number = head.saturating_sub(u64::from(depth));
                (number, self.agree_finalized_hash(number).await?)
            }
            Finality::Tag(tag) => self.finalized_at_once(tag).await?,
        };
        Ok(self.never_back(candidate))
    }

    /// `Fz` by tag from the first `T` healthy providers, asked at once (SYNC.md 3.4), the lagging ones quarantined.
    async fn finalized_at_once(&self, tag: FinalityTag) -> Result<(u64, B256), AgreeError> {
        let threshold = self.settings.threshold.max(1);
        let mut order = self.healthy().into_iter();
        let mut kept: Vec<(usize, u64)> = Vec::new();
        while kept.len() < threshold {
            // SYNC.md 3.3 step 4: one that failed or lags gives way to the next healthy provider; fewer than threshold
            // kept, so a positive count
            let asked: Vec<usize> = order
                .by_ref()
                .take(threshold.saturating_sub(kept.len()))
                .collect();
            if asked.is_empty() {
                return Err(AgreeError::Unavailable {
                    read: "finalized".to_owned(),
                });
            }
            let numbers =
                join_all(asked.iter().map(|&index| async move {
                    Some((index, self.finalized_of(index, tag).await?))
                }))
                .await;
            kept.extend(numbers.into_iter().flatten());
            // the lag among the providers asked for this read (3.2)
            kept = self
                .without_lagging(
                    "finalized",
                    kept,
                    |number| *number,
                    |index| self.finalized_of(index, tag),
                )
                .await;
        }
        let lowest = kept.iter().map(|(_, number)| *number).min().unwrap_or(0);
        // SYNC.md 3.4: its hash agreed as a block's, one provider that fails giving way to the next healthy one (3.3
        // step 4)
        Ok((lowest, self.agree_finalized_hash(lowest).await?))
    }

    /// Provider `index`'s finalized block number; none when it fails, which counts as it arrives (SYNC.md 3.2).
    async fn finalized_of(&self, index: usize, tag: FinalityTag) -> Option<u64> {
        let number = self.tag_number(index, tag).await;
        if number.is_none() {
            self.answered(index, true, "finalized");
        }
        number
    }
}
