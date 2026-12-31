//! The per-block fetch's answer from a provider that refuses the block's logs as too big (SYNC.md 10.4, 2.3 "A block
//! refused as too big"): the logs of steps 2 and 3 and the senders, taken from the receipts of all the block's
//! transactions, the same answer as by its logs.

use alloy_primitives::{Address, B256, Bloom};
use std::collections::BTreeSet;

use super::{Answer, Reading, unique};
use crate::fetch::plan::{self, Created};
use crate::fetch::whole;
use crate::rpc::classify::Attempt;
use crate::rpc::{LogFilter, Provider, RpcTransport};

impl Reading {
    /// Steps 2 and 3 of the block `(number, hash)` from all its receipts, read with `watched`; step 2's logs checked
    /// against the block's `bloom` as [`Reading::read_by_hash`] checks them.
    pub(super) async fn read_whole<T: RpcTransport>(
        &self,
        provider: &Provider<T>,
        (number, hash): (u64, B256),
        (watched, bloom): (&Created, Option<Bloom>),
    ) -> Result<Answer, Attempt> {
        let block = whole::read(provider, (number, Some(hash)), &|| self.lacks()).await?;
        let mut logs = block.matching(&plan::block(&self.contracts, watched));
        logs.retain(|log| self.kept(log));
        let creations = self.created(watched, &logs)?;
        let new: Vec<Address> = creations.addresses().collect();
        if !new.is_empty() {
            logs.extend(block.matching(&LogFilter {
                addresses: new,
                topics: Vec::new(),
            }));
        }
        self.check(provider.index(), (number, bloom), &logs);
        // step 3: the `Transfer`s of the transactions with a log from step 2
        let logging: BTreeSet<B256> = logs.iter().map(|log| log.transaction_hash).collect();
        logs.extend(
            (block.logs.iter())
                .filter(|log| logging.contains(&log.transaction_hash) && self.transfer(log))
                .cloned(),
        );
        let mut all_watched = watched.clone();
        all_watched.extend(&creations);
        self.answer_by_hash(number, unique(logs), &block.froms, (all_watched, creations))
    }
}
