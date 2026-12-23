//! The per-block fetch's answer from a provider that refuses the block's logs as too big (SYNC.md 10.4, 2.3 "A block
//! refused as too big"): the logs of steps 1 and 2 and the senders, taken from the receipts of all the block's
//! transactions, the same answer as by its logs.

use alloy_primitives::{Address, B256, Bloom};
use std::collections::BTreeSet;

use super::{ByHash, Reading, unique};
use crate::fetch::whole;
use crate::rpc::classify::Attempt;
use crate::rpc::{LogFilter, Provider, RpcTransport};

impl Reading {
    /// Steps 1 and 2 of the block `(number, hash)` from all its receipts, read with `watched`; step 1's logs checked
    /// against the header's `bloom` as [`Reading::read_by_hash`] checks them.
    pub(super) async fn read_whole<T: RpcTransport>(
        &self,
        provider: &Provider<T>,
        (number, hash): (u64, B256),
        (watched, bloom): (&BTreeSet<Address>, Option<Bloom>),
    ) -> Result<ByHash, Attempt> {
        let block = whole::read(provider, (number, Some(hash)), &|| self.lacks()).await?;
        let mut logs = block.matching(&self.olo_filter(watched));
        logs.retain(|log| self.kept(log));
        let creations = self.created(watched, &logs)?;
        if !creations.is_empty() {
            logs.extend(block.matching(&LogFilter {
                addresses: creations.clone(),
                topics: Vec::new(),
            }));
        }
        self.check(provider.index(), (number, bloom), &logs);
        // step 2: the `Transfer`s of the transactions with a log from step 1
        let logging: BTreeSet<B256> = logs.iter().map(|log| log.transaction_hash).collect();
        logs.extend(
            (block.logs.iter())
                .filter(|log| logging.contains(&log.transaction_hash) && self.transfer(log))
                .cloned(),
        );
        let mut all_watched = watched.clone();
        all_watched.extend(creations.iter().copied());
        self.answer_by_hash(number, unique(logs), &block.froms, (all_watched, creations))
    }
}
