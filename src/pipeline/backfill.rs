//! Backfill with ranges read ahead (SYNC.md 2.1): while one range is applied and committed, up to `fetch.concurrency`
//! ranges after it are read, each up to the round's `Fz`; they are applied strictly in order. A range's Q2 waits for
//! Q1 of every earlier range and uses the creations it found (the discovery watermark). Only final ranges are read
//! ahead: a tail part rests on the header of the block before it (2.3). When the loop ends (the round's `Fz` reached,
//! a failure, a shutdown), the reads still in flight are dropped with the creations they found, and the next round
//! reads from its cursor again.

use futures_util::stream::{FuturesOrdered, StreamExt};
use olobook_core::state::DeploymentState;
use std::collections::VecDeque;
use std::sync::{Mutex, PoisonError};

use super::batch::{self, BatchError, Mode, Plan};
use super::round::{Pipeline, Step};
use crate::fetch::discovery::Discovery;
use crate::fetch::plan::Created;
use crate::fetch::sizer::RangeSizer;
use crate::fetch::{FinalPart, RangeError, Reader};
use crate::rpc::RpcTransport;
use crate::store::cursor::CursorStatus;

impl<T: RpcTransport> Pipeline<'_, T> {
    /// Applies the final ranges from the cursor up to the round's `Fz`, reading ahead.
    pub(super) async fn backfill(
        &mut self,
        mut state: DeploymentState,
        plan: Plan,
        mode: Mode,
    ) -> (DeploymentState, Result<Step, BatchError>) {
        let finalized = plan.finalized.0;
        let reader = Reader {
            pool: self.context.rpc,
            contracts: &self.context.contracts,
            book_start: self.context.deployment.book_start,
        };
        let discovery = Discovery::new(Created::of(&state));
        let sizer = Mutex::new(std::mem::replace(&mut self.sizer, RangeSizer::new(1, 1)));
        let mut inflight = FuturesOrdered::new();
        let mut ready: VecDeque<Result<FinalPart, RangeError>> = VecDeque::new();
        // a block number stays far below u64::MAX
        let mut next_from = state.book().cursor().block.saturating_add(1);
        let ahead = self.concurrency.max(1);
        let mut last: Option<Plan> = None;
        let outcome = loop {
            // the range to apply next and up to `ahead` after it
            while inflight.len().saturating_add(ready.len()) <= ahead && next_from <= finalized {
                let size = sizer.lock().unwrap_or_else(PoisonError::into_inner).size();
                // as above
                let to = next_from
                    .saturating_add(size.saturating_sub(1))
                    .min(finalized);
                discovery.open(next_from);
                inflight.push_back(reader.ahead_part(&sizer, &discovery, next_from, to));
                next_from = to.saturating_add(1);
            }
            let next = match ready.pop_front() {
                Some(next) => Some(next),
                // SYNC.md 7.6: on the shutdown the reads in flight are abandoned
                None => tokio::select! {
                    biased;
                    () = self.context.cancel.cancelled() => break Ok(()),
                    read = inflight.next() => read,
                },
            };
            let part = match next {
                None => break Ok(()),
                Some(Ok(part)) => part,
                Some(Err(error)) => break Err(BatchError::FinalRead(error)),
            };
            let range = Plan {
                to: part.to,
                at_head: part.to == plan.head,
                ..plan
            };
            let from = part.from;
            let commit = batch::run_blocks(&self.context, state, part.blocks, range, (mode, None));
            tokio::pin!(commit);
            // the reads ahead go on while the range commits
            let (next_state, result) = loop {
                tokio::select! {
                    committed = &mut commit => break committed,
                    Some(read) = inflight.next(), if !inflight.is_empty() => ready.push_back(read),
                }
            };
            state = next_state;
            if let Err(error) = result {
                last = Some(range);
                break Err(error);
            }
            discovery.applied(from);
            last = Some(range);
            if range.at_head {
                self.status = CursorStatus::Live;
                break Ok(());
            }
            if self.context.cancel.is_cancelled() {
                break Ok(());
            }
        };
        // the reads in flight are dropped, with the creations they found
        drop((inflight, ready));
        self.sizer = sizer.into_inner().unwrap_or_else(PoisonError::into_inner);
        match (outcome, last) {
            // SYNC.md 10.1: a round whose last range reaches its head in `live` status hands over to the live mode
            (Ok(()), Some(range)) => (
                state,
                Ok(Step::Committed {
                    to: range.to,
                    at_head: range.at_head,
                }),
            ),
            (Ok(()), None) => (state, Ok(Step::Idle)),
            (Err(error), range) => self.finish(state, range.unwrap_or(plan), Err(error)).await,
        }
    }
}
