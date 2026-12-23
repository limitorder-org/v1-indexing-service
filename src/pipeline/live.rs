//! The live mode's loop (SYNC.md 10.1, 10.2): in `live` status, after a catch-up round reached its head, the
//! deployment's task waits on its instruction queue, the head trigger's known head, the `Fz` timer and shutdown at
//! once, and polls nothing. Every block from the cursor + 1 to the known head that is not taken or being taken is
//! fetched on its own (10.3, 10.4), each fetch a part beside the task that sends "apply block `N`" on the queue; the
//! rollback handler (10.5) sends "roll back to `Y`" there too. Block inputs are applied in block order only, the next
//! always the cursor + 1, an input dropped when it does not rest on the block before it; ready consecutive inputs are
//! committed as one batch (10.6). The executor's requests are served between two commits. The loop hands over to
//! catch-up mode when the known head is more than `live.max_lag_blocks` above the cursor, when more than
//! `live.queue_blocks` inputs wait, or when a read of the live mode pauses the deployment (3.6); the inputs taken are
//! then dropped and the reads in flight discarded with the creations they found.

use alloy_primitives::{Address, B256};
use olobook_core::state::{DeploymentConfig, DeploymentState};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::batch::{BatchError, watched};
use super::blocks;
use super::control::{self, Control, Hooks};
use super::instructions::{
    self, BlockInput, Instruction, InstructionReceiver, Instructions, Journal, Reason, RollBackTo,
    Taken,
};
use super::pause::PauseReason;
use super::reorg;
use super::round::{Pipeline, Step};
use super::run::{self, Ended, Retries, Waits};
use crate::clock::Clock;
use crate::config::LiveSettings;
use crate::fetch::RangeError;
use crate::live::block_fetch::{BlockRequest, FetchError, Fetcher, Hedge};
use crate::live::bloom::LogsBloom;
use crate::live::heads::{Heads, HeadsView};
use crate::live::push::{self, Pushes};
use crate::live::{finality, rollbacks};
use crate::rpc::RpcTransport;
use crate::rpc::agree::Pool;
use crate::store::StoreError;

mod handling;

/// Why the live mode handed over to catch-up mode (SYNC.md 10.1, `olobook_live_handovers_total{reason}`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Handover {
    /// The known head is more than `live.max_lag_blocks` above the cursor.
    Lag,
    /// More than `live.queue_blocks` block inputs wait.
    Queue,
    /// A read of the live mode paused the deployment, or failed past its retries.
    Failure,
}

impl Handover {
    /// Its label.
    pub fn label(self) -> &'static str {
        match self {
            Handover::Lag => "lag",
            Handover::Queue => "queue",
            Handover::Failure => "failure",
        }
    }
}

/// How the live mode ended.
#[derive(Debug)]
pub enum LiveEnd {
    /// Catch-up mode takes over at the cursor (SYNC.md 10.1).
    Handover(Handover),
    /// The task ends, as a round's would.
    End(Result<Ended, BatchError>),
}

/// What the live mode needs beside the pipeline: its providers to fetch with, the head trigger, its settings.
pub struct Live<T> {
    /// The deployment's providers.
    pub rpc: Arc<Pool<T>>,
    /// The head trigger (SYNC.md 10.3).
    pub heads: Heads,
    /// `[chains.live]`.
    pub settings: LiveSettings,
}

/// How often the task reports that it moves while it waits, in the live mode or between two rounds (API.md 2.2).
pub(super) const REPORT: Duration = Duration::from_secs(10);

/// The live mode's state between two commits.
struct Loop<'l, T> {
    live: &'l Live<T>,
    label: String,
    /// The block inputs taken and waiting (SYNC.md 10.2).
    taken: Taken,
    /// The blocks being fetched.
    fetching: BTreeSet<u64>,
    /// Blocks whose fetch failed: fetched again from then on.
    waiting: BTreeMap<u64, Instant>,
    /// The failed fetches of each block, for its backoff (SYNC.md 2.5).
    attempts: BTreeMap<u64, u32>,
    /// The fetches in flight: each sends its input on the queue, or returns why it has none.
    fetches: JoinSet<Result<u64, (u64, FetchError)>>,
    /// The blocks taken from pushes being read over HTTP (SYNC.md 10.4, "Pushed blocks").
    checks: JoinSet<()>,
    queue: Instructions,
    /// When each taken input was accepted (`olobook_phase_seconds{phase="fetch"}`).
    accepted: BTreeMap<u64, std::time::Instant>,
    journal: tokio::sync::watch::Sender<Journal>,
    finalized: tokio::sync::watch::Receiver<(u64, B256)>,
    trigger: rollbacks::Trigger,
    /// The rollback handler's checks whose reads failed (SYNC.md 3.6, 10.5).
    check_failures: tokio::sync::mpsc::Receiver<rollbacks::Failed>,
    /// A failed commit is applied again from its inputs, not before then (SYNC.md 10.6).
    commit_at: Option<Instant>,
    /// A failed commit of `fc` alone is tried again, not before then (SYNC.md 3.4).
    confirm_at: Option<Instant>,
    /// The one rollback whose commit failed, run again then unless 10.2 drops it (SYNC.md 10.6): a later failure
    /// replaces it; a rollback run meanwhile drops it.
    rollback_at: Option<(RollBackTo, Instant)>,
    /// The rollbacks run, which make the inputs already on the queue stale (SYNC.md 4.3 step 5).
    rollbacks: u64,
    retries: Retries,
}

/// The journal of `state`: `fc` and the tail's hashes (SYNC.md 10.2). A tail block's hash is in the undo record of the
/// block after it; the cursor's in the cursor.
fn journal_of(state: &DeploymentState) -> Journal {
    let cursor = state.book().cursor();
    let mut tail = BTreeMap::new();
    // blocks above fc: far below u64::MAX
    for number in cursor.finalized_block.saturating_add(2)..=cursor.block {
        if let Some(record) = state.undo_record(number).ok()
            && record.cursor.0 > cursor.finalized_block
        {
            tail.insert(record.cursor.0, record.cursor.1);
        }
    }
    if cursor.block > cursor.finalized_block {
        tail.insert(cursor.block, cursor.hash);
    }
    Journal {
        confirmed: (cursor.finalized_block, cursor.finalized_hash),
        tail,
    }
}

/// What a turn's commits leave the loop to do.
enum Turned {
    /// Wait for what comes next.
    Wait,
    /// Start the next turn at once.
    Again,
    /// The live mode ends.
    End(LiveEnd),
}

/// What woke the loop.
enum Wake {
    Cancelled,
    Instruction(Instruction),
    Joined(Result<Result<u64, (u64, FetchError)>, tokio::task::JoinError>),
    Control(Control),
    CheckFailed(rollbacks::Failed),
    Moved,
}

/// The task's clock, waits, shutdown and hooks.
type Task<'h, 'a> = (
    &'h dyn Clock,
    Waits,
    &'h CancellationToken,
    &'h mut Hooks<'a>,
);

/// Runs the live mode from the cursor + 1 until it hands over to catch-up mode or the task ends (SYNC.md 10.1);
/// `seeded`, a planned handover's prepared inputs, are its first taken inputs (7.8), dropped as any input that does not
/// rest on the cursor (10.2).
pub async fn run<T: RpcTransport>(
    pipeline: &mut Pipeline<'_, T>,
    (state, seeded): (DeploymentState, Vec<BlockInput>),
    live: &Live<T>,
    (clock, waits, cancel, hooks): Task<'_, '_>,
) -> (DeploymentState, LiveEnd) {
    let label = crate::metrics::chain(pipeline.context.deployment.config.chain_id);
    let parts = cancel.child_token();
    let _stop_parts = parts.clone().drop_guard();
    // a count of at most 10,000 (CONFIG.md 3.4)
    let limit = usize::try_from(live.settings.queue_blocks).unwrap_or(usize::MAX);
    let (queue, mut instructions) = instructions::queue(limit);
    for input in seeded {
        // more than the queue holds are fetched again by the live mode
        if queue.try_send(Instruction::Apply(Box::new(input))).is_err() {
            break;
        }
    }
    let (journal, journaled) = tokio::sync::watch::channel(journal_of(&state));
    let cursor = *state.book().cursor();
    let every = Duration::from_millis(u64::from(live.settings.finalized_poll_ms));
    let finalized = finality::spawn(
        Arc::clone(&live.rpc),
        (every, live.heads.view()),
        (cursor.finalized_block, cursor.finalized_hash),
        parts.clone(),
    );
    let (trigger, check_failures) = rollbacks::spawn(
        Arc::clone(&live.rpc),
        (journaled, live.heads.view(), finalized.clone()),
        queue.clone(),
        parts.clone(),
    );
    let mut looping = Loop {
        live,
        label: label.clone(),
        taken: Taken::new(limit),
        fetching: BTreeSet::new(),
        waiting: BTreeMap::new(),
        attempts: BTreeMap::new(),
        fetches: JoinSet::new(),
        checks: JoinSet::new(),
        queue,
        accepted: BTreeMap::new(),
        journal,
        finalized,
        trigger,
        check_failures,
        commit_at: None,
        confirm_at: None,
        rollback_at: None,
        rollbacks: 0,
        retries: Retries::default(),
    };
    live.heads.poll_while_live(true);
    crate::metrics::live_mode(&label, true);
    tracing::info!(chain = label, block = cursor.block, "live mode");
    let (state, end) = looping
        .run(
            pipeline,
            state,
            &mut instructions,
            (clock, waits, cancel, hooks),
        )
        .await;
    live.heads.poll_while_live(false);
    crate::metrics::live_mode(&label, false);
    crate::metrics::writer_queue(&label, 0);
    if let LiveEnd::Handover(handover) = &end {
        crate::metrics::live_handover(&label, handover.label());
        tracing::warn!(
            chain = label,
            block = state.book().cursor().block,
            reason = handover.label(),
            "live mode handed over to catch-up mode"
        );
    }
    (state, end)
}

impl<T: RpcTransport> Loop<'_, T> {
    async fn run(
        &mut self,
        pipeline: &mut Pipeline<'_, T>,
        mut state: DeploymentState,
        instructions: &mut InstructionReceiver,
        (clock, waits, cancel, hooks): Task<'_, '_>,
    ) -> (DeploymentState, LiveEnd) {
        let mut view = self.live.heads.view();
        let mut report = tokio::time::interval(REPORT);
        loop {
            (hooks.on_round)();
            if let Some(end) = self
                .instructions(
                    pipeline,
                    &mut state,
                    (None, &mut *instructions),
                    (clock, waits),
                )
                .await
            {
                return (state, end);
            }
            // the turn's time: every retry due by then runs in this turn, every later one is waited for (`deadline`)
            let now = Instant::now();
            if let Some((to, _)) = self.rollback_at.filter(|(_, at)| *at <= now) {
                self.rollback_at = None;
                let again = Some(Instruction::RollBack(to));
                if let Some(end) = self
                    .instructions(
                        pipeline,
                        &mut state,
                        (again, &mut *instructions),
                        (clock, waits),
                    )
                    .await
                {
                    return (state, end);
                }
                continue;
            }
            let cursor = *state.book().cursor();
            let known = view
                .borrow_and_update()
                .known
                .unwrap_or(cursor.block)
                .max(cursor.block);
            // the known head is at or above the cursor here
            if known.saturating_sub(cursor.block) > u64::from(self.live.settings.max_lag_blocks) {
                return (state, LiveEnd::Handover(Handover::Lag));
            }
            self.schedule(pipeline, &state, (known, now), &view.borrow());
            crate::metrics::writer_queue(
                &self.label,
                u64::try_from(self.taken.len()).unwrap_or(u64::MAX),
            );
            let (next, turned) = self
                .commits(pipeline, state, (known, now), (clock, waits, &mut *hooks))
                .await;
            state = next;
            match turned {
                Turned::End(end) => return (state, end),
                Turned::Again => continue,
                Turned::Wait => {}
            }
            let deadline = self.deadline(now);
            let wake = self
                .wait(
                    instructions,
                    &mut view,
                    (cancel, &mut *hooks),
                    (deadline, &mut report),
                )
                .await;
            let end = self
                .woken(
                    pipeline,
                    &mut state,
                    wake,
                    (&mut *instructions, clock, waits, &mut *hooks),
                )
                .await;
            if let Some(end) = end {
                return (state, end);
            }
        }
    }

    /// What woke the loop, acted on: the live mode's end, or none.
    async fn woken(
        &mut self,
        pipeline: &mut Pipeline<'_, T>,
        state: &mut DeploymentState,
        wake: Wake,
        (instructions, clock, waits, hooks): (
            &mut InstructionReceiver,
            &dyn Clock,
            Waits,
            &mut Hooks<'_>,
        ),
    ) -> Option<LiveEnd> {
        match wake {
            Wake::Cancelled => Some(LiveEnd::End(Ok(Ended::Cancelled))),
            Wake::Instruction(instruction) => {
                self.instructions(
                    pipeline,
                    state,
                    (Some(instruction), instructions),
                    (clock, waits),
                )
                .await
            }
            Wake::Joined(joined) => self.joined(pipeline, joined, (clock, waits)).await,
            // SYNC.md 3.6: the rollback handler tries the check again itself; the task counts and pauses
            Wake::CheckFailed(failed) => {
                let error = failed.into_error();
                self.failed(pipeline, error, (clock, waits)).await.err()
            }
            Wake::Control(control) => {
                let asked = control::serve(control, state, pipeline.status, hooks);
                run::act(pipeline, asked).await.map(LiveEnd::End)
            }
            Wake::Moved => None,
        }
    }

    /// The turn's commits (SYNC.md 10.6, 3.4): the inputs ready, unless a failed commit waits out its backoff, then
    /// `fc` alone; the next turn starts at once after a commit, or an input dropped and fetched again (10.3).
    async fn commits(
        &mut self,
        pipeline: &mut Pipeline<'_, T>,
        mut state: DeploymentState,
        (known, now): (u64, Instant),
        (clock, waits, hooks): (&dyn Clock, Waits, &mut Hooks<'_>),
    ) -> (DeploymentState, Turned) {
        if self.commit_at.is_none_or(|at| at <= now) {
            let (run, dropped) = self.ready(&state);
            if run.is_empty() && dropped {
                return (state, Turned::Again);
            }
            if !run.is_empty() {
                let (next, end) = self
                    .commit(pipeline, state, run, known, (clock, waits, hooks))
                    .await;
                return (next, end.map_or(Turned::Again, Turned::End));
            }
        }
        if self.confirm_at.is_none_or(|at| at <= now)
            && let Some(end) = self
                .confirm(pipeline, &mut state, (clock, waits, hooks))
                .await
        {
            return (state, Turned::End(end));
        }
        (state, Turned::Wait)
    }

    /// The next time a retry is due: a block's fetch, a commit, a commit of `fc` alone, a rollback whose commit failed.
    /// A time that has come was acted on in this turn of the loop, or found nothing to retry (a block's commit moved
    /// `fc` to the `Fz` a commit of `fc` alone failed to): it is forgotten, and only the times to come are waited for,
    /// never one past.
    fn deadline(&mut self, turn: Instant) -> Option<Instant> {
        self.commit_at = self.commit_at.filter(|at| *at > turn);
        self.confirm_at = self.confirm_at.filter(|at| *at > turn);
        (self.waiting.values().copied())
            .chain(self.commit_at)
            .chain(self.confirm_at)
            .chain(self.rollback_at.map(|(_, at)| at))
            .filter(|at| *at > turn)
            .min()
    }

    /// Waits on the queue, the fetches, the known head, the executor's requests, a retry's time and shutdown at once
    /// (SYNC.md 10.2, "The loop"); the report's tick keeps the task's liveness (API.md 2.2).
    async fn wait(
        &mut self,
        instructions: &mut InstructionReceiver,
        view: &mut tokio::sync::watch::Receiver<HeadsView>,
        (cancel, hooks): (&CancellationToken, &mut Hooks<'_>),
        (deadline, report): (Option<Instant>, &mut tokio::time::Interval),
    ) -> Wake {
        let control = async {
            match hooks.controls.as_deref_mut() {
                Some(controls) => match controls.recv().await {
                    Some(control) => control,
                    // the writer is going: only `cancel` ends the wait now
                    None => std::future::pending().await,
                },
                None => std::future::pending().await,
            }
        };
        // the timer's Fz, which may move fc on its own, as it moves (SYNC.md 3.4); not while a commit of fc alone backs
        // off: only `confirm` marks an Fz seen, so a moved one would wake every wait until then, and the backoff's time
        // wakes the loop, whose `confirm` takes the latest Fz
        let backing_off = self.confirm_at.is_some();
        let mut finalized = self.finalized.clone();
        let check_failed = self.check_failures.recv();
        let joined = async {
            match self.fetches.join_next().await {
                Some(joined) => joined,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            () = cancel.cancelled() => Wake::Cancelled,
            Some(instruction) = instructions.recv() => Wake::Instruction(instruction),
            Some(failed) = check_failed => Wake::CheckFailed(failed),
            joined = joined => Wake::Joined(joined),
            changed = view.changed() => match changed {
                Ok(()) => Wake::Moved,
                // never while the live mode runs: its `Heads` holds a sender of the view too; only were the trigger
                // gone with every holder of it, the task is ending
                Err(_) => Wake::Cancelled,
            },
            control = control => Wake::Control(control),
            // the timer stopped with the live mode's parts: the task is ending, as the head trigger's end says
            Ok(()) = finalized.changed(), if !backing_off => Wake::Moved,
            () = sleep_until(deadline) => Wake::Moved,
            _ = report.tick() => Wake::Moved,
        }
    }
}

/// Sleeps until `deadline`, or for ever without one.
async fn sleep_until(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

/// What a block's fetch needs of its deployment.
struct Parts<T> {
    rpc: Arc<Pool<T>>,
    config: DeploymentConfig,
    book_start: u64,
    hedge: Hedge,
    logs_bloom: Option<LogsBloom>,
    /// The chain's pushed blocks, and the `Fz` one rests on (SYNC.md 10.4, "Pushed blocks"; 4.1).
    pushes: Option<(Pushes, (u64, B256))>,
}

/// Block `request.number` taken from its pushed headers (SYNC.md 10.4, "Pushed blocks"), or else fetched on its own, with
/// hedged asks, resting on `finalized`, the `Fz` agreed before its request was sent (10.4, 4.1); its input goes on
/// `queue`.
async fn fetch<T: RpcTransport>(
    parts: Parts<T>,
    (request, finalized): (BlockRequest, (u64, B256)),
    queue: Instructions,
) -> Result<u64, (u64, FetchError)> {
    let number = request.number;
    let fetcher = Fetcher {
        pool: &parts.rpc,
        config: &parts.config,
        book_start: parts.book_start,
        logs_bloom: parts.logs_bloom,
    };
    let pushed = match parts.pushes {
        Some((pushes, ancestor)) => {
            push::taken(
                pushes,
                &fetcher,
                &request,
                (ancestor, parts.hedge.view.clone()),
            )
            .await
        }
        None => None,
    };
    let input = match pushed {
        Some(input) => input,
        None => fetcher
            .hedged(&request, finalized, Reason::Fetched, &parts.hedge)
            .await
            .map_err(|error| (number, error))?,
    };
    // a closed queue: the live mode ended, and its inputs with it
    queue.send(Instruction::Apply(Box::new(input))).await.ok();
    Ok(number)
}

impl<T: RpcTransport> Loop<'_, T> {
    /// SYNC.md 10.3, "Blocks to take": every block from the cursor + 1 to the known head that is not taken, being taken
    /// or waiting out a failure is fetched on its own, at once (10.4): with the hash its parent must have when the
    /// block before it is the cursor or taken, the hash a provider named, the clones and strategies registered below
    /// it as far as they are known, and the `Fz` agreed before its request is sent (4.1).
    fn schedule(
        &mut self,
        pipeline: &Pipeline<'_, T>,
        state: &DeploymentState,
        (known, now): (u64, Instant),
        view: &HeadsView,
    ) {
        let cursor = state.book().cursor();
        let mut below: BTreeSet<Address> = watched(state).into_iter().collect();
        let finalized = *self.finalized.borrow();
        let ancestor = finality::ancestor(
            finalized,
            (cursor.block, self.journal.borrow().hash_at(finalized.0)),
            (cursor.finalized_block, cursor.finalized_hash),
        );
        let deployment = pipeline.context.deployment;
        // block numbers stay far below u64::MAX
        for number in cursor.block.saturating_add(1)..=known {
            if let Some(input) = self.taken.get(number) {
                below.extend(input.creations.iter().copied());
                continue;
            }
            let waits = self.waiting.get(&number).is_some_and(|until| *until > now);
            if self.fetching.contains(&number) || waits {
                continue;
            }
            self.waiting.remove(&number);
            // number is above the cursor, so at least 1
            let before = number.saturating_sub(1);
            let parent = if before == cursor.block {
                Some(cursor.hash)
            } else {
                self.taken.get(before).map(|input| input.hash)
            };
            let request = BlockRequest {
                number,
                parent,
                hash: view.hash_of(number),
                bloom: view.bloom_of(number),
                watched: below.clone(),
            };
            let config = deployment.config;
            let pushes = Pushes::of(config.chain_id, self.live.settings.push_empty_blocks);
            let parts = Parts {
                rpc: Arc::clone(&self.live.rpc),
                config,
                book_start: deployment.book_start,
                hedge: Hedge::new(self.live.heads.view(), self.live.settings.fetch_hedge_ms),
                logs_bloom: LogsBloom::of(config.chain_id, self.live.settings.logs_bloom),
                pushes: pushes.map(|pushes| (pushes, ancestor)),
            };
            self.fetching.insert(number);
            let queue = self.queue.clone();
            self.fetches
                .spawn(fetch(parts, (request, finalized), queue));
        }
    }

    /// The inputs ready to apply as one batch (SYNC.md 10.2, 10.6): consecutive from the cursor + 1, each resting on
    /// the block before it and read with every clone and strategy registered below it. The next one that does not rest
    /// on the cursor is dropped (10.2) and the rollback handler checks the chain (10.5); one read without a creation
    /// below it is dropped (10.4, "Discovery in flight"). Either is fetched again, at once: the second value says one
    /// was dropped.
    fn ready(&mut self, state: &DeploymentState) -> (Vec<BlockInput>, bool) {
        let cursor = state.book().cursor();
        let mut parent = cursor.hash;
        let mut registered: BTreeSet<Address> = watched(state).into_iter().collect();
        let mut run = Vec::new();
        // a block number stays far below u64::MAX
        let mut number = cursor.block.saturating_add(1);
        while let Some(input) = self.taken.get(number) {
            if instructions::apply_is_stale(input, parent) {
                self.taken.take(number);
                if run.is_empty() {
                    self.trigger.check();
                }
                return (run, true);
            }
            if !registered.is_subset(&input.watched) {
                self.taken.take(number);
                return (run, true);
            }
            registered.extend(input.creations.iter().copied());
            parent = input.hash;
            run.extend(self.taken.take(number));
            // a block number stays far below u64::MAX
            number = number.saturating_add(1);
        }
        (run, false)
    }

    /// Commits `run` (SYNC.md 10.6); after it, the journal, the export's and the verification's hook, and the requests
    /// waiting. A run that fails before its commit is applied again from the same inputs after the backoff; a read
    /// that does not agree goes by SYNC.md 3.6.
    async fn commit(
        &mut self,
        pipeline: &mut Pipeline<'_, T>,
        state: DeploymentState,
        run: Vec<BlockInput>,
        known: u64,
        (clock, waits, hooks): (&dyn Clock, Waits, &mut Hooks<'_>),
    ) -> (DeploymentState, Option<LiveEnd>) {
        let (state, plan, result) =
            blocks::commit(&pipeline.context, state, &run, (known, &self.accepted)).await;
        let (state, step) = pipeline.finish(state, plan, result).await;
        match step {
            Ok(Step::Committed { .. }) => {
                self.committed(&state, &run);
                (hooks.after_commit)(&state, pipeline.status);
                let asked = run::serve_waiting(hooks, &state, pipeline.status);
                let end = run::act(pipeline, asked).await.map(LiveEnd::End);
                (state, end)
            }
            Ok(Step::Paused(row)) => (state, Some(LiveEnd::End(Ok(Ended::Paused(row))))),
            Ok(Step::Idle | Step::RolledBack { .. } | Step::Healed) => (state, None),
            Err(error) => {
                for input in run {
                    // the inputs stay valid while their hashes do (SYNC.md 10.6)
                    if self.taken.put(input).is_err() {
                        return (state, Some(LiveEnd::Handover(Handover::Queue)));
                    }
                }
                match self.failed(pipeline, error, (clock, waits)).await {
                    Ok(wait) => {
                        self.commit_at = Instant::now().checked_add(wait);
                        (state, None)
                    }
                    Err(end) => (state, Some(end)),
                }
            }
        }
    }

    /// SYNC.md 3.4, 4.1: the timer's `Fz` moves `fc` between two blocks, in a commit of its own, when it names a block
    /// above `fc`, at or below the cursor and on the journal's chain; then the journal drops the blocks
    /// at or below it, and the export's and the verification's hook run as after any commit. A commit that fails is
    /// tried again after the backoff of 2.5, as a block's is (10.6). Each time it moves to a block at or below the
    /// cursor on another hash than the journal's, the rollback handler checks the chain (3.4).
    async fn confirm(
        &mut self,
        pipeline: &mut Pipeline<'_, T>,
        state: &mut DeploymentState,
        (clock, waits, hooks): (&dyn Clock, Waits, &mut Hooks<'_>),
    ) -> Option<LiveEnd> {
        let moved = self.finalized.has_changed().unwrap_or(false);
        let finalized = *self.finalized.borrow_and_update();
        let cursor = *state.book().cursor();
        let on_chain = self.journal.borrow().hash_at(finalized.0);
        if moved && finality::off_the_journal(finalized, cursor.block, on_chain) {
            self.trigger.check();
        }
        if !finality::moves_alone(cursor.finalized_block, finalized, cursor.block, on_chain) {
            return None;
        }
        match blocks::confirm(&pipeline.context, state, finalized).await {
            Ok(()) => {
                self.confirm_at = None;
                self.journal.send_modify(|journal| {
                    journal.confirmed = finalized;
                    journal.tail.retain(|number, _| *number > finalized.0);
                });
                (hooks.after_commit)(state, pipeline.status);
                None
            }
            Err(error) => match self.failed(pipeline, error, (clock, waits)).await {
                Ok(wait) => {
                    self.confirm_at = Instant::now().checked_add(wait);
                    None
                }
                Err(end) => Some(end),
            },
        }
    }

    /// After a commit: the journal moves (SYNC.md 10.2), and what the committed blocks held goes.
    fn committed(&mut self, state: &DeploymentState, run: &[BlockInput]) {
        let cursor = state.book().cursor();
        self.journal.send_modify(|journal| {
            for input in run {
                journal.tail.insert(input.number, input.hash);
            }
            journal.confirmed = (cursor.finalized_block, cursor.finalized_hash);
            journal
                .tail
                .retain(|number, _| *number > cursor.finalized_block);
        });
        self.accepted.retain(|number, _| *number > cursor.block);
        self.attempts.retain(|number, _| *number > cursor.block);
        self.waiting.retain(|number, _| *number > cursor.block);
        self.retries.reset();
        self.commit_at = None;
    }

    /// A failure of the live mode's reads or of its commit (SYNC.md 3.6, 10.1, 10.6): the wait before the next try, or
    /// the end of the live mode: a pause that ends it, a handover, the task's end.
    async fn failed(
        &mut self,
        pipeline: &mut Pipeline<'_, T>,
        error: BatchError,
        (clock, waits): (&dyn Clock, Waits),
    ) -> Result<Duration, LiveEnd> {
        match error {
            BatchError::Store(StoreError::Fenced { .. }) => {
                return Err(LiveEnd::End(Ok(Ended::Fenced)));
            }
            BatchError::Cancelled => return Err(LiveEnd::End(Ok(Ended::Cancelled))),
            error @ (BatchError::Journal(_) | BatchError::Publish(_)) => {
                return Err(LiveEnd::End(Err(error)));
            }
            BatchError::FinalRead(_)
            | BatchError::Range(_)
            | BatchError::Read(_)
            | BatchError::Apply(_)
            | BatchError::Store(_)
            | BatchError::NotCommitted => {}
        }
        match run::after_failure(pipeline, error, &mut self.retries, (clock, waits)).await {
            // SYNC.md 3.6: paused with rpc_unavailable, which the catch-up rounds lift when they agree again
            Ok(_) if pipeline.unavailable => Err(LiveEnd::Handover(Handover::Failure)),
            Ok(wait) => Ok(wait),
            Err(end) => {
                crate::metrics::live_handover(&self.label, Handover::Failure.label());
                Err(LiveEnd::End(end))
            }
        }
    }
}
