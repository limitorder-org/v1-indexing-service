//! A range read ahead in backfill (SYNC.md 2.1): its Q1 over the whole range first; then, once Q1 of every earlier
//! range is agreed, its creations taken with the registered clones and strategies and every earlier range's creations
//! (EVENTS.md 2.1, "Creations of a read"), which the discovery watermark records, and its Q2 to Q4 over all of those
//! and its own, split as the sizer says (2.2). Several such ranges are read at once; the sizer is shared, and locked
//! only between two reads.

use std::sync::{Mutex, PoisonError};

use super::discovery::Discovery;
use super::range::{FinalPart, Part, Q1, RangeError, Reader};
use super::sizer::RangeSizer;
use crate::rpc::RpcTransport;
use crate::rpc::agree::AgreeError;

fn locked(sizer: &Mutex<RangeSizer>) -> std::sync::MutexGuard<'_, RangeSizer> {
    sizer.lock().unwrap_or_else(PoisonError::into_inner)
}

impl<T: RpcTransport> Reader<'_, T> {
    /// Reads the final part `[from, to]` ahead, `discovery` holding the range open (`Discovery::open`).
    pub async fn ahead_part(
        &self,
        sizer: &Mutex<RangeSizer>,
        discovery: &Discovery,
        from: u64,
        to: u64,
    ) -> Result<FinalPart, RangeError> {
        let q1 = self.whole_q1(sizer, from, to).await?;
        // its creations are taken with every earlier range's (EVENTS.md 2.1, "Creations of a read"), so they are
        // known once those are
        let watched = discovery.watched(from).await;
        let q1 = q1.found(self.contracts, &watched)?;
        discovery.found(from, q1.creations.clone());
        let mut merged = Part {
            from,
            to,
            blocks: Vec::new(),
            creations: q1.creations.clone(),
        };
        let mut pending = vec![(from, to)];
        while let Some((start, end)) = pending.pop() {
            match self.span_rest(&watched, &q1, start, end).await {
                Ok((part, measure)) => {
                    measure.apply(&mut locked(sizer));
                    // a piece's last block is applied only when it is the part's (SYNC.md 6.1)
                    merged.blocks.extend(
                        part.blocks
                            .into_iter()
                            .filter(|block| block.number == to || !block.logs.is_empty()),
                    );
                }
                Err(RangeError::Agree(AgreeError::Split { hint })) => {
                    let pieces = locked(sizer).refused(start, end, hint);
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

    /// Q1 of the whole range, its pieces read in order when a provider refuses it as too big.
    async fn whole_q1(
        &self,
        sizer: &Mutex<RangeSizer>,
        from: u64,
        to: u64,
    ) -> Result<Q1, RangeError> {
        let mut q1 = Q1::default();
        let mut pending = vec![(from, to)];
        while let Some((start, end)) = pending.pop() {
            match self.q1(start, end).await {
                Ok(piece) => q1.extend(piece),
                Err(RangeError::Agree(AgreeError::Split { hint })) => {
                    let pieces = locked(sizer).refused(start, end, hint);
                    // one block alone is read by its receipts, never refused so (2.3): the sizer has no pieces of it
                    if pieces == [(start, end)] {
                        return Err(AgreeError::TooBig { block: start }.into());
                    }
                    pending.extend(pieces.into_iter().rev());
                }
                Err(error) => return Err(error),
            }
        }
        Ok(q1)
    }
}

#[cfg(test)]
#[path = "ahead_tests.rs"]
mod tests;
