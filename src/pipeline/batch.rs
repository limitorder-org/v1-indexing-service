//! One batch (SYNC.md 6): a range's reads, its final part then its tail part (2.3); its blocks applied in memory block
//! by block (6.1); the chain reads that follow (balances and the reconciliation in `live`, 5.1 and 5.4; token metadata,
//! 5.3); the commit (6.2; SCHEMA.md 6), each block above the new finalized block with its `tail_blocks` row (4.1); then
//! the publish (6.3). A batch that fails before it is known committed is undone in memory and retried; nothing of it
//! is published.
//!
//! The state moves into `spawn_blocking` for the reducer's work and back (CONTRIBUTING.md R24).

use alloy_primitives::B256;
use olobook_core::state::types::Cursor;
use olobook_core::state::{DeploymentConfig, DeploymentState, Sources};
use sqlx::PgPool;
use std::collections::BTreeSet;

use super::chain_reads::{self, Before, BlockTokens, MetadataAt};
use super::pending::{At, Pending};
use super::publish::publish;
use crate::apply::{AppliedBlock, ApplyFailure, apply_blocks};
use crate::fetch::plan::{Contracts, Created};
use crate::fetch::sizer::RangeSizer;
use crate::fetch::{FetchedBlock, Parent, PartError, RangeError, Reader};
use crate::live::block_fetch::Hedge;
use crate::rpc::RpcTransport;
use crate::rpc::agree::{AgreeError, Pool};
use crate::store::Held;
use crate::store::StoreError;
use crate::store::cursor::{CursorStatus, Expected, NewCursor};
use crate::store::partitions::{self, Month, Months};
use crate::store::undo;
use crate::store::write::{CommitInput, CommitOutcome, TailBlock, commit};
use crate::view::{BlockMessage, Publisher};
use tokio_util::sync::CancellationToken;

/// A deployment as its writer holds it.
#[derive(Clone, Debug)]
pub struct Deployment {
    /// `dep`.
    pub dep: i16,
    /// Its generation.
    pub generation: i64,
    /// This writer's epoch for it (SYNC.md 7.2).
    pub epoch: i64,
    /// Its chain and its book.
    pub config: DeploymentConfig,
    /// The book's deployment block (SYNC.md 2.4).
    pub book_start: u64,
}

/// Why a batch did not commit. The state is as it was before the batch.
#[derive(Debug, thiserror::Error)]
pub enum BatchError {
    /// A read of the final part failed: its blocks are final, so a disagreement there is one on a finalized block
    /// (SYNC.md 3.6).
    #[error("final part: {0}")]
    FinalRead(RangeError),
    /// A read of the tail part failed (retried with the backoff of SYNC.md 2.5; a replaced cursor is a reorg, 4.2).
    #[error(transparent)]
    Range(#[from] RangeError),
    /// A chain read after the logs did not agree.
    #[error("chain read: {0}")]
    Read(#[from] AgreeError),
    /// The core refused a block: a book log that pauses the chain (EVENTS.md 1.5, SYNC.md 6.4).
    #[error(transparent)]
    Apply(#[from] ApplyFailure),
    /// The database failed, or this writer is fenced.
    #[error(transparent)]
    Store(#[from] StoreError),
    /// The commit's outcome is known: not committed.
    #[error("the batch did not commit")]
    NotCommitted,
    /// The core's journal refused an operation the batch needs: a defect.
    #[error("journal: {0}")]
    Journal(String),
    /// A committed batch could not be published: a defect, after which the process restarts from the database
    /// (nothing was published, SYNC.md 6.3).
    #[error("publish after commit: {0}")]
    Publish(String),
    /// The shutdown came before the batch's commit: its reads were abandoned and it was undone (SYNC.md 7.6).
    #[error("abandoned for the shutdown")]
    Cancelled,
}

/// What a committed batch published.
#[derive(Debug)]
pub struct Committed {
    /// The block messages published, in order.
    pub messages: Vec<BlockMessage>,
    /// How long its parts took (SYNC.md 9, `olobook_phase_seconds`).
    pub phases: Phases,
}

/// A batch's parts (SYNC.md 9, 10.6): the blocks applied in memory, the chain reads of 5, the transaction (its
/// partitions ensured first), the messages and the view.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Phases {
    /// `apply`.
    pub apply: std::time::Duration,
    /// `reads`.
    pub reads: std::time::Duration,
    /// `commit`.
    pub commit: std::time::Duration,
    /// `publish`.
    pub publish: std::time::Duration,
}

/// A batch's range as its round decided it (SYNC.md 2.1, 3.3, 3.4).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Plan {
    /// The range's last block, at most the round's head.
    pub to: u64,
    /// The round's agreed finalized block `Fz` and its hash: the blocks above it are the tail part.
    pub finalized: (u64, B256),
    /// The range ends at the round's head: the deployment is `live` after it (SYNC.md 5.1).
    pub at_head: bool,
    /// The round's agreed head `H` (SYNC.md 3.3).
    pub head: u64,
}

impl Plan {
    /// A range whose blocks are all final.
    pub fn final_to(to: u64) -> Self {
        Plan {
            to,
            finalized: (to, B256::ZERO),
            at_head: false,
            head: to,
        }
    }
}

/// The deployment's status as the batch starts (SYNC.md 5.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Mode {
    /// `backfill` or `live`.
    pub status: CursorStatus,
    /// The batch reads balances and reconciles: `live`, or `reconcile_in_backfill` (SYNC.md 5.1, 5.4).
    pub read_balances: bool,
    /// A batch of the live mode (SYNC.md 10.6): token metadata is read at each registering block, and a pending token's
    /// at the cursor (5.3).
    pub live: bool,
}

impl Mode {
    /// Backfill, no balance read.
    pub const BACKFILL: Mode = Mode {
        status: CursorStatus::Backfill,
        read_balances: false,
        live: false,
    };
}

/// What a batch needs of its deployment's pipeline.
pub struct Context<'a, T> {
    /// The database.
    pub pool: &'a PgPool,
    /// The deployment's providers.
    pub rpc: &'a Pool<T>,
    /// The deployment.
    pub deployment: &'a Deployment,
    /// The contracts its blocks are read of (SYNC.md 2.3), their routers and factories what the next block applied sets
    /// when the state's differ (7.9).
    pub contracts: Contracts,
    /// Its subscribers and events window.
    pub publisher: &'a Publisher,
    /// The process's shutdown (SYNC.md 7.6): a read in flight is abandoned, and a batch not yet in its commit undone.
    pub cancel: CancellationToken,
    /// The task's connection for its commits (SYNC.md 6.2).
    pub held: &'a Held,
    /// The months whose partitions the writer has ensured (SCHEMA.md 5).
    pub months: &'a Months,
    /// The tokens whose metadata is not read yet (SYNC.md 5.3).
    pub pending: &'a Pending,
}

impl<T> Context<'_, T> {
    /// The pending tokens are `state`'s from here on, read at `at` (SYNC.md 5.3), and counted in
    /// `olobook_tokens_pending` (9).
    pub(super) fn follow_pending(&self, state: &DeploymentState, at: At) {
        let count = self.pending.follow(state, at);
        let label = crate::metrics::chain(self.deployment.config.chain_id);
        crate::metrics::tokens_pending(&label, count);
    }
}

/// Awaits a chain read, or the shutdown (SYNC.md 7.6: stop fetching), whichever comes first.
pub(super) async fn unless_cancelled<F, V, E>(
    cancel: &CancellationToken,
    read: F,
) -> Result<V, BatchError>
where
    F: std::future::Future<Output = Result<V, E>>,
    BatchError: From<E>,
{
    tokio::select! {
        biased;
        () = cancel.cancelled() => Err(BatchError::Cancelled),
        result = read => result.map_err(BatchError::from),
    }
}

/// Runs one batch over the final part `[cursor + 1, to]`, every block of which is final (SYNC.md 2.3), in backfill.
pub async fn run_final<T: RpcTransport>(
    pool: &PgPool,
    rpc: &Pool<T>,
    sizer: &mut RangeSizer,
    deployment: &Deployment,
    publisher: &Publisher,
    state: DeploymentState,
    to: u64,
) -> (DeploymentState, Result<Committed, BatchError>) {
    let held = Held::new(pool);
    let (months, pending) = (Months::default(), Pending::default());
    let context = Context {
        pool,
        rpc,
        deployment,
        contracts: Contracts::of(&state),
        publisher,
        cancel: CancellationToken::new(),
        held: &held,
        months: &months,
        pending: &pending,
    };
    run(&context, sizer, state, Plan::final_to(to), Mode::BACKFILL).await
}

/// Runs one batch over `[cursor + 1, plan.to]`. The state comes back with the batch applied, committed and published,
/// or as it was.
pub async fn run<T: RpcTransport>(
    context: &Context<'_, T>,
    sizer: &mut RangeSizer,
    state: DeploymentState,
    plan: Plan,
    mode: Mode,
) -> (DeploymentState, Result<Committed, BatchError>) {
    let blocks = match unless_cancelled(&context.cancel, read(context, sizer, &state, plan)).await {
        Ok(blocks) => blocks,
        Err(error) => return (state, Err(error)),
    };
    run_blocks(context, state, blocks, plan, (mode, None)).await
}

/// Applies, commits and publishes the blocks of `[cursor + 1, plan.to]` read before (SYNC.md 6.1 to 6.3). The state
/// comes back with the batch applied, committed and published, or as it was.
pub async fn run_blocks<T: RpcTransport>(
    context: &Context<'_, T>,
    state: DeploymentState,
    blocks: Vec<FetchedBlock>,
    plan: Plan,
    (mode, hedge): (Mode, Option<&Hedge>),
) -> (DeploymentState, Result<Committed, BatchError>) {
    let before = *state.book().cursor();
    let started = std::time::Instant::now();
    let reconcile_before = mode.read_balances.then(|| Before::of(&state));
    let (mut state, applied) = apply_in_background(state, blocks, &context.contracts.sources).await;
    let mut phases = Phases {
        apply: started.elapsed(),
        ..Phases::default()
    };
    let committed = match applied {
        Ok(applied) => {
            let reads = Reads {
                cursor: before,
                plan,
                mode,
                before: reconcile_before.as_ref(),
                hedge,
            };
            commit_applied(context, &mut state, &applied, (&reads, &mut phases))
                .await
                .map(|done| (applied, done))
        }
        Err(error) => Err(error),
    };
    match committed {
        Ok((applied, (tokens, cursor))) => {
            crate::fault!("after_commit_before_publish");
            let publishing = std::time::Instant::now();
            let published = publish(
                context.publisher,
                &mut state,
                &applied,
                &tokens,
                (&cursor, before.finalized_block, plan.head),
            )
            .map(|committed| Committed {
                phases: Phases {
                    publish: publishing.elapsed(),
                    ..phases
                },
                ..committed
            });
            if published.is_ok() {
                context.follow_pending(&state, tries_at(&state, plan, mode));
                let label = crate::metrics::chain(context.deployment.config.chain_id);
                let seconds = started.elapsed().as_secs_f64();
                crate::metrics::committed(
                    &label,
                    (seconds, state.book().cursor(), plan.head),
                    &applied,
                );
                if mode.status == CursorStatus::Live {
                    crate::metrics::published(&label, before.block, state.book().cursor().block);
                }
            }
            (state, published)
        }
        Err(error) => {
            if state.book().cursor().block != before.block
                && let Err(undo) = state.rollback_to(before.block)
            {
                // SYNC.md 6.1: a batch that fails before the commit is undone in memory with its undo records.
                return (state, Err(BatchError::Journal(undo.to_string())));
            }
            (state, Err(error))
        }
    }
}

/// Where the pending tokens are read after a batch (SYNC.md 5.3): at the cursor in the live mode, and in a catch-up
/// round whose batch ends at its head; else at the round's head, whose hash the try agrees on.
fn tries_at(state: &DeploymentState, plan: Plan, mode: Mode) -> At {
    let cursor = state.book().cursor();
    if mode.live || cursor.block == plan.head {
        (cursor.block, Some(cursor.hash))
    } else {
        (plan.head, None)
    }
}

/// The range's blocks to apply (SYNC.md 2.3, 6.1): its final part `[cursor + 1, min(to, Fz)]`, then its tail part up
/// to `to` (`Reader::range`). A failure of the final part is one of final blocks (3.6).
async fn read<T: RpcTransport>(
    context: &Context<'_, T>,
    sizer: &mut RangeSizer,
    state: &DeploymentState,
    plan: Plan,
) -> Result<Vec<FetchedBlock>, BatchError> {
    let cursor = state.book().cursor();
    let reader = Reader {
        pool: context.rpc,
        contracts: &context.contracts,
        book_start: context.deployment.book_start,
    };
    let parent = Parent {
        number: cursor.block,
        hash: cursor.hash,
        is_cursor: true,
    };
    let final_to = plan.finalized.0.min(plan.to);
    reader
        .range(sizer, &Created::of(state), parent, (final_to, plan.to))
        .await
        .map_err(|error| match error {
            PartError::Final(error) => BatchError::FinalRead(error),
            PartError::Tail(error) => BatchError::Range(error),
        })
}

/// Applies the blocks, read by `sources`, off the async runtime (CONTRIBUTING.md R24).
async fn apply_in_background(
    mut state: DeploymentState,
    blocks: Vec<FetchedBlock>,
    sources: &Sources,
) -> (DeploymentState, Result<Vec<AppliedBlock>, BatchError>) {
    let before = state.book().cursor().block;
    let sources = sources.clone();
    let joined = tokio::task::spawn_blocking(move || {
        let result = apply_blocks(&mut state, &blocks, &sources);
        (state, result)
    })
    .await;
    match joined {
        Ok((mut state, Err(failure))) => {
            // The refused block left no trace; the blocks before it are undone with it.
            let undone = state
                .rollback_to(before)
                .map_err(|error| BatchError::Journal(error.to_string()));
            (state, undone.and(Err(failure.into())))
        }
        Ok((state, Ok(applied))) => (state, Ok(applied)),
        // A panic in the reducer is a defect: the state moved into the task is gone, so the process stops.
        Err(join) => std::panic::resume_unwind(join.into_panic()),
    }
}

/// What the chain reads after the logs need.
struct Reads<'a> {
    /// The cursor before the batch.
    cursor: Cursor,
    plan: Plan,
    mode: Mode,
    /// The checked accounts' rows before the batch, when it reads balances.
    before: Option<&'a Before>,
    /// The balance reads' hedged asks, in the live mode (SYNC.md 10.4).
    hedge: Option<&'a Hedge>,
}

/// `fc` after the batch (SYNC.md 4.1), by the same rule in either mode: `min(Fz, L)` when it is above the cursor's,
/// `Fz` the plan's (agreed before the last block's header was taken), `L` the batch's last block.
fn finalized_after(before: &Cursor, plan: &Plan, last: &AppliedBlock) -> (u64, B256) {
    crate::live::finality::confirmed(
        (before.finalized_block, before.finalized_hash),
        plan.finalized,
        (last.number, last.hash),
    )
}

/// The cursor after the batch (SYNC.md 6.2 step 1; 5.1: `live` from the batch that ends at the head on).
fn cursor_after(before: &Cursor, reads: &Reads<'_>, last: &AppliedBlock) -> NewCursor {
    let (finalized_block, finalized_hash) = finalized_after(before, &reads.plan, last);
    let live = reads.plan.at_head || reads.mode.status == CursorStatus::Live;
    NewCursor {
        block: last.number,
        hash: last.hash,
        time: last.time,
        finalized_block,
        finalized_hash,
        status: if live {
            CursorStatus::Live
        } else {
            CursorStatus::Backfill
        },
        live_since_block: reads.plan.at_head.then_some(last.number),
    }
}

/// The tail rows of the applied blocks above the new finalized block (SYNC.md 4.1; SCHEMA.md 2.3): each with its undo
/// record as the journal holds it after the chain reads, compressed.
fn tail_rows(
    state: &DeploymentState,
    applied: &[AppliedBlock],
    finalized: u64,
) -> Result<Vec<TailBlock>, BatchError> {
    applied
        .iter()
        .filter(|block| block.number > finalized)
        .map(|block| {
            // none in the journal, or one that breaks an invariant: a defect, which stops the batch
            let record = state
                .undo_record(block.number)
                .map_err(|error| BatchError::Journal(error.to_string()))?;
            Ok(TailBlock {
                number: block.number,
                hash: block.hash,
                parent_hash: block.parent_hash.unwrap_or(record.cursor.1),
                time: block.time,
                undo: undo::compress(&record)?,
            })
        })
        .collect()
}

/// A committed batch's tokens by block, for its messages, and the cursor committed.
type Done = (BlockTokens, NewCursor);

/// SYNC.md 6.1 steps 1 to 5: the chain reads, the per-block hashes (the core's, which the reads leave unchanged), the
/// commit. Returns each block's tokens for its message, and the cursor committed.
async fn commit_applied<T: RpcTransport>(
    context: &Context<'_, T>,
    state: &mut DeploymentState,
    applied: &[AppliedBlock],
    (reads, phases): (&Reads<'_>, &mut Phases),
) -> Result<Done, BatchError> {
    let reading = std::time::Instant::now();
    let Some(last) = applied.last() else {
        return Err(BatchError::Journal(
            "a batch with no applied block".to_owned(),
        ));
    };
    let before = reads.cursor;
    let mismatches = match reads.before {
        Some(accounts) => {
            let read = chain_reads::balances_and_reconcile(
                context.rpc,
                context.deployment.config.book,
                state,
                applied,
                (accounts, reads.hedge),
            );
            unless_cancelled(&context.cancel, read).await?
        }
        None => Vec::new(),
    };
    let at = if reads.mode.live {
        MetadataAt::Block
    } else {
        MetadataAt::Head(reads.plan.head)
    };
    let tokens = unless_cancelled(
        &context.cancel,
        chain_reads::token_metadata(context.rpc, state, applied, (at, context.pending.settled())),
    )
    .await?;
    phases.reads = reading.elapsed();
    let committing = std::time::Instant::now();
    // past this point the batch commits even when the shutdown comes (SYNC.md 7.6: a commit in progress completes)
    let cursor = cursor_after(&before, reads, last);
    let writes = state
        .row_writes(before.block)
        .map_err(|error| BatchError::Journal(error.to_string()))?;
    let tail = tail_rows(state, applied, cursor.finalized_block)?;
    let mut history = olobook_core::state::rows::HistoryRows::default();
    for block in applied {
        history.extend(block.output.rows.clone());
    }
    let input = CommitInput {
        expected: Expected {
            dep: context.deployment.dep,
            epoch: context.deployment.epoch,
            block: before.block,
            hash: before.hash,
        },
        cursor,
        history: &history,
        mismatches: &mismatches,
        state: &writes,
        tail: &tail,
        // SCHEMA.md 6 step 6: only a commit that moves fc, or the writer's first, deletes tail rows
        delete_tail: cursor.finalized_block > before.finalized_block || context.held.first_commit(),
    };
    let months = applied
        .iter()
        .map(|block| Month::of(block.time))
        .collect::<Result<BTreeSet<_>, _>>()?;
    partitions::ensure_cached(context.held, context.months, &months).await?;
    let outcome = commit(context.held, &input).await?;
    phases.commit = committing.elapsed();
    match outcome {
        CommitOutcome::Committed => Ok((tokens, cursor)),
        CommitOutcome::NotCommitted => Err(BatchError::NotCommitted),
    }
}
