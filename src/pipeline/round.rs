//! One deployment's rounds (SYNC.md 2.1, 2.3, 3.3, 3.4, 4.2). Each round agrees on the head `H` and the finalized block
//! `Fz`, then checks the cursor block's hash before it accepts a range, moves `Fz` or drops any undo: a replaced cursor
//! rolls the tail back (4.3), or pauses when it was applied as final (4.4). Then one batch over `[c + 1, min(c +
//! rangeSize, H)]`; in backfill, its final ranges read ahead (2.1). When `c = H` the round is idle. A book log the
//! core refuses pauses the deployment (6.4).

use olobook_core::state::{DeploymentState, Sources};
use std::time::Duration;

use super::batch::{self, BatchError, Context, Mode, Plan};
use super::pause::{self, PauseReason};
use super::reorg::{self, Fork};
use super::sources;
use crate::fetch::RangeError;
use crate::fetch::sizer::RangeSizer;
use crate::rpc::RpcTransport;
use crate::store::cursor::{self, CursorStatus, PauseRow};

/// What a round did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Step {
    /// A batch committed and was published, up to this block.
    Committed {
        /// The batch's last block.
        to: u64,
        /// It ended at the round's head (SYNC.md 10.1: in `live` status, the live mode takes over).
        at_head: bool,
    },
    /// The cursor is at the head: wait for a new one (SYNC.md 2.1).
    Idle,
    /// A reorg rolled the tail back to this block (SYNC.md 4.3).
    RolledBack {
        /// The fork point.
        to: u64,
    },
    /// The chain undid a reorg before its fork point was looked for: nothing rolled back, nothing written (SYNC.md 4.3
    /// step 1); the next round starts over.
    Healed,
    /// The deployment paused (SYNC.md 6.4).
    Paused(PauseRow),
}

/// One deployment's pipeline between rounds.
pub struct Pipeline<'a, T> {
    /// Its database, providers, deployment and publisher.
    pub context: Context<'a, T>,
    /// Its range sizer (SYNC.md 2.2).
    pub sizer: RangeSizer,
    /// `backfill` or `live` (SYNC.md 5.1).
    pub status: CursorStatus,
    /// Balances are read and reconciled in backfill too (SYNC.md 5.4).
    pub reconcile_in_backfill: bool,
    /// The deployment is paused with `rpc_unavailable`: the first round that agrees lifts it (SYNC.md 3.6).
    pub unavailable: bool,
    /// `fetch.concurrency`: the ranges read ahead of the one being applied in backfill (SYNC.md 2.1).
    pub concurrency: usize,
    /// The routers and factories the configuration lists, until it is settled what they make of the state's (SYNC.md
    /// 7.9): once, before the pipeline's first round.
    pub configured: Option<Sources>,
}

impl<T: RpcTransport> Pipeline<'_, T> {
    /// Runs one round on `state`, which comes back as the round leaves it.
    pub async fn step(
        &mut self,
        mut state: DeploymentState,
    ) -> (DeploymentState, Result<Step, BatchError>) {
        if let Err(error) = self.settle_sources(&state).await {
            return (state, Err(error));
        }
        // SYNC.md 7.6: a stop abandons the round's reads, a provider's that does not answer included
        let planned = batch::unless_cancelled(&self.context.cancel, self.plan(&state)).await;
        // the round has not agreed on its head, finalized block and cursor: it failed, or the stop ended it
        let unagreed = matches!(
            planned,
            Err(BatchError::Read(_) | BatchError::FinalRead(_) | BatchError::Cancelled)
        );
        if self.unavailable && !unagreed {
            // this round agreed on its head, finalized block and cursor: the pause ends before anything commits
            if let Err(error) = self.resume().await {
                return (state, Err(error));
            }
        }
        let plan = match planned {
            Ok(Some(plan)) => plan,
            Ok(None) => return (state, Ok(Step::Idle)),
            Err(BatchError::Range(RangeError::Reorged { .. })) => {
                let result = self.reorg(&mut state).await;
                return (state, result);
            }
            Err(error) => return (state, Err(error)),
        };
        let mode = Mode {
            status: self.status,
            read_balances: self.status == CursorStatus::Live || self.reconcile_in_backfill,
            live: false,
        };
        // ranges read ahead are final parts (SYNC.md 2.1, 2.3)
        if self.status == CursorStatus::Backfill && plan.to <= plan.finalized.0 {
            return self.backfill(state, plan, mode).await;
        }
        let (state, result) = batch::run(&self.context, &mut self.sizer, state, plan, mode).await;
        self.finish(state, plan, result).await
    }

    /// SYNC.md 7.9: settles the routers and factories the pipeline's blocks are read by, unless it has.
    pub(super) async fn settle_sources(
        &mut self,
        state: &DeploymentState,
    ) -> Result<(), BatchError> {
        let Some(configured) = &self.configured else {
            return Ok(());
        };
        let settling = sources::settle(self.context.rpc, state, configured);
        self.context.contracts.sources =
            batch::unless_cancelled(&self.context.cancel, settling).await?;
        self.configured = None;
        Ok(())
    }

    /// A batch's outcome as the round's step.
    pub(super) async fn finish(
        &mut self,
        mut state: DeploymentState,
        plan: Plan,
        result: Result<batch::Committed, BatchError>,
    ) -> (DeploymentState, Result<Step, BatchError>) {
        match result {
            Ok(_) => {
                if plan.at_head {
                    self.status = CursorStatus::Live;
                }
                (
                    state,
                    Ok(Step::Committed {
                        to: plan.to,
                        at_head: plan.at_head,
                    }),
                )
            }
            Err(BatchError::Range(RangeError::Reorged { .. })) => {
                let result = self.reorg(&mut state).await;
                (state, result)
            }
            Err(BatchError::Apply(failure)) => match pause::of_apply_error(&failure.source) {
                Some(row) => {
                    tracing::error!(dep = self.context.deployment.dep, error = %failure, "book log refused");
                    let paused = self.pause(row).await;
                    (state, paused)
                }
                None => (state, Err(BatchError::Apply(failure))),
            },
            Err(error) => (state, Err(error)),
        }
    }

    /// The round's head, finalized block and cursor check (SYNC.md 3.3, 3.4, 4.2); the batch's plan, none when the
    /// cursor is at the head. A replaced cursor is [`RangeError::Reorged`].
    async fn plan(&self, state: &DeploymentState) -> Result<Option<Plan>, BatchError> {
        let rpc = self.context.rpc;
        let head = rpc.head().await?;
        // a disagreement on the finalized block is one on a finalized block (SYNC.md 3.4, 3.6)
        let finalized = rpc
            .finalized(head)
            .await
            .map_err(|error| BatchError::FinalRead(error.into()))?;
        // SYNC.md 9: the agreed `Fz`, in catch-up mode as in the live mode
        crate::metrics::chain_finalized(rpc.label(), finalized.0);
        let cursor = state.book().cursor();
        let hash = rpc.agree_hash(cursor.block).await?;
        if hash != cursor.hash {
            return Err(BatchError::Range(RangeError::Reorged {
                block: cursor.block,
            }));
        }
        if cursor.block >= head {
            return Ok(None);
        }
        // a block number stays far below u64::MAX
        let to = cursor.block.saturating_add(self.sizer.size()).min(head);
        Ok(Some(Plan {
            to,
            finalized,
            at_head: to == head,
            head,
        }))
    }

    /// SYNC.md 4.3, 4.4: the fork point, then the rollback or the pause.
    async fn reorg(&self, state: &mut DeploymentState) -> Result<Step, BatchError> {
        let cursor = *state.book().cursor();
        let fork = reorg::fork_point(&self.context, &cursor);
        match batch::unless_cancelled(&self.context.cancel, fork).await? {
            Fork::Healed => {
                tracing::info!(
                    dep = self.context.deployment.dep,
                    block = cursor.block,
                    "a reorg undone before its fork point was found: nothing rolled back"
                );
                Ok(Step::Healed)
            }
            Fork::At { to, undone } => {
                tracing::warn!(
                    dep = self.context.deployment.dep,
                    from = cursor.block,
                    to,
                    "tail reorg"
                );
                reorg::roll_back(&self.context, state, (to, &undone), self.status).await?;
                Ok(Step::RolledBack { to })
            }
            Fork::Deep => {
                tracing::error!(
                    dep = self.context.deployment.dep,
                    block = cursor.block,
                    "reorg deeper than finality"
                );
                self.pause(PauseReason::DeepReorg.row()).await
            }
        }
    }

    /// SYNC.md 3.6, 6.4 step 3: lifts the `rpc_unavailable` pause, and the published view's status and `olobook_paused`
    /// (SYNC.md 9) with it. The pause is over whether this round lifts its row or an operator's `unpause` lifted it
    /// before (7.4): another pause ends the run before a round can come here, and a lift another writer's epoch fences
    /// ends the round with its error, the view and the gauge left as they were.
    async fn resume(&mut self) -> Result<(), BatchError> {
        let deployment = self.context.deployment;
        let mut conn = self.context.held.take().await?;
        let resumed =
            cursor::resume_rpc_unavailable(&mut conn, deployment.dep, deployment.epoch).await?;
        self.context.held.give_back(conn);
        let status = self.status;
        self.context
            .publisher
            .update_view(|view| view.status = status);
        crate::metrics::paused(&crate::metrics::chain(deployment.config.chain_id), false);
        self.context.pending.pause(false);
        self.unavailable = false;
        tracing::info!(
            dep = deployment.dep,
            resumed,
            "rpc_unavailable pause lifted"
        );
        Ok(())
    }

    /// SYNC.md 6.4 steps 2 and 3: the pause, fenced; then the published view's status, which the stream's heartbeats
    /// carry (API.md 4.3), and `olobook_paused`, whatever the reason (SYNC.md 9).
    pub async fn pause(&self, row: PauseRow) -> Result<Step, BatchError> {
        let deployment = self.context.deployment;
        let mut conn = self.context.held.take().await?;
        let paused = cursor::pause(&mut conn, deployment.dep, deployment.epoch, &row).await?;
        self.context.held.give_back(conn);
        // SYNC.md 5.3: no token is read while the deployment is paused
        self.context.pending.pause(true);
        if paused {
            (self.context.publisher).update_view(|view| view.status = CursorStatus::Paused);
            crate::metrics::paused(&crate::metrics::chain(deployment.config.chain_id), true);
        }
        Ok(Step::Paused(row))
    }
}

/// How long an idle round waits for a new head without a `newHeads` notification (`fetch.poll_ms`).
pub fn poll(poll_ms: u32) -> Duration {
    Duration::from_millis(u64::from(poll_ms))
}
