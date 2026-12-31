//! The live mode's reads of the providers' heads and finalized blocks (SYNC.md 10.3, 3.4, 3.2), beside the rounds of
//! `agree`.

use alloy_primitives::B256;
use futures_util::future::join_all;
use std::sync::PoisonError;

use super::{AgreeError, Pool, Quarantine};
use crate::config::FinalityTag;
use crate::rpc::calls::{BlockTag, Header};
use crate::rpc::classify::with_retries;
use crate::rpc::transport::RpcTransport;

impl<T: RpcTransport> Pool<T> {
    /// The head poll (SYNC.md 10.3, "No WebSocket"): the latest header of the first `T` healthy providers, asked at
    /// once: one more than `max_head_lag_blocks` below the highest among those asked quarantines its provider (3.2);
    /// one that failed or was quarantined gives way to the next healthy provider (3.3 step 4). Its age says nothing: a
    /// chain that gives no block for a while is not its providers' doing. Each remaining provider's header, in the
    /// order asked; errs when the healthy providers run out before `T` remain.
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

    /// SYNC.md 3.2 ("A provider nothing else asks"): the healthy providers none of whose answers was judged since the
    /// last call, this one's own aside, are asked for their latest block, at once; one that fails gave a failed answer,
    /// and one more than `max_head_lag_blocks` below `cursor`, the deployment's, is quarantined, whatever the block's
    /// age.
    pub async fn ask_the_quiet(&self, cursor: u64) {
        let healthy = self.healthy();
        let quiet: Vec<usize> = (self.slots.iter().enumerate())
            .filter(|(index, slot)| {
                let mut health = slot.health.lock().unwrap_or_else(PoisonError::into_inner);
                !std::mem::take(&mut health.heard) && healthy.contains(index)
            })
            .map(|(index, _)| index)
            .collect();
        let asks = quiet.iter().map(|&index| async move {
            let slot = self.slots.get(index)?;
            // one try: the next look, a minute on, is the next
            let latest = slot.provider.header(BlockTag::Latest).await.ok().flatten();
            let number = latest.map(|header| header.number.to::<u64>());
            let behind = number.map(|number| cursor.saturating_sub(number));
            if behind.is_some_and(|behind| behind > self.settings.max_head_lag) {
                self.quarantine(index, Quarantine::HeadLag, "latest");
            } else {
                self.answered(index, number.is_none(), "latest");
            }
            Some(())
        });
        join_all(asks).await;
        for slot in quiet.iter().filter_map(|&index| self.slots.get(index)) {
            let mut health = slot.health.lock().unwrap_or_else(PoisonError::into_inner);
            health.heard = false;
        }
    }

    /// Provider `index`'s latest header, an answer that failed counted as it arrives (SYNC.md 3.2); none when it fails.
    async fn latest_of(&self, index: usize) -> Option<Header> {
        let slot = self.slots.get(index)?;
        let header = with_retries("eth_getBlockByNumber", || {
            slot.provider.header(BlockTag::Latest)
        })
        .await
        .ok()
        .flatten();
        self.answered(index, header.is_none(), "latest");
        header
    }

    /// The live mode's `Fz` by `tag` (SYNC.md 3.4, "In the live mode"): the block of the first `T` healthy providers asked
    /// at once, those that lag by more than `max_head_lag_blocks` left out and quarantined (3.2: such a provider would hold
    /// `Fz`, and `fc` with it, back). When each named the block `held` has at its number, the lowest of them is an ancestor
    /// of the others, and nothing more is asked; otherwise the lowest one's hash is agreed as a block's. Never below the
    /// last `Fz` agreed.
    pub async fn finalized_live(
        &self,
        tag: FinalityTag,
        held: impl Fn(u64) -> Option<B256>,
    ) -> Result<(u64, B256), AgreeError> {
        let blocks = self.finalized_at_once(tag).await?;
        let lowest = (blocks.iter().map(|(_, (number, _))| *number))
            .min()
            .unwrap_or(0);
        let on_chain = |(number, hash): (u64, Option<B256>)| hash.is_some() && held(number) == hash;
        let hash = match held(lowest) {
            Some(hash) if blocks.iter().all(|(_, block)| on_chain(*block)) => {
                for (index, _) in &blocks {
                    self.answered(*index, false, "finalized");
                }
                hash
            }
            // SYNC.md 3.4: its hash agreed as a block's, one provider that fails giving way to the next healthy one (3.3
            // step 4)
            Some(_) | None => self.agree_finalized_hash(lowest).await?,
        };
        Ok(self.never_back((lowest, hash)))
    }

    /// The finalized blocks of the first `T` healthy providers, asked at once (SYNC.md 3.4), the lagging ones quarantined.
    async fn finalized_at_once(
        &self,
        tag: FinalityTag,
    ) -> Result<Vec<(usize, (u64, Option<B256>))>, AgreeError> {
        let threshold = self.settings.threshold.max(1);
        let mut order = self.healthy().into_iter();
        let mut kept: Vec<(usize, (u64, Option<B256>))> = Vec::new();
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
            let blocks =
                join_all(asked.iter().map(|&index| async move {
                    Some((index, self.finalized_of(index, tag).await?))
                }))
                .await;
            kept.extend(blocks.into_iter().flatten());
            // the lag among the providers asked for this read (3.2)
            kept = self
                .without_lagging(
                    "finalized",
                    kept,
                    |(number, _)| *number,
                    |index| self.finalized_of(index, tag),
                )
                .await;
        }
        Ok(kept)
    }

    /// Provider `index`'s finalized block; none when it fails, which counts as it arrives (SYNC.md 3.2).
    async fn finalized_of(&self, index: usize, tag: FinalityTag) -> Option<(u64, Option<B256>)> {
        let block = self.tag_block(index, tag).await;
        if block.is_none() {
            self.answered(index, true, "finalized");
        }
        block
    }
}
