//! A deployment's pipeline task (SYNC.md 1, 2.1, 3.6, 6.1, 7.6, 7.8, 10.1): rounds one after another in catch-up mode,
//! or the live mode at once after a planned handover that prepared the deployment, with its inputs; an
//! idle round waits for a new head, `fetch.poll_ms` or the next `newHeads` of `rpc_ws`, whichever comes first; a failed
//! round is retried with the backoff of 2.5, counted per batch. In `live` status, a round whose batch ends at its head,
//! or that finds the cursor at the head, hands over to the live mode (`live.rs`), which hands back when it falls
//! behind, its queue fills or a read pauses the deployment (10.1). Disagreeing providers pause the deployment as 3.6
//! says: at once on a finalized block, after `max_disagreement_secs` on the tail; a block too big for them pauses it at
//! once; too few answers pause it with `rpc_unavailable` and retry every 60 s. It ends on a pause that needs an
//! operator, on losing its epoch (the process then exits with code 3), or once `cancel` fires: between two rounds, or
//! in a round whose reads it abandons (7.6).

use olobook_core::state::DeploymentState;
use std::time::Duration;
use tokio::sync::{Notify, mpsc};
use tokio_util::sync::CancellationToken;

use super::batch::BatchError;
use super::control::{self, Asked, Control, Hooks};
use super::instructions::BlockInput;
use super::live::{Live, LiveEnd, REPORT};
use super::pause::{self, PauseReason};
use super::round::{Pipeline, Step};
use crate::backoff;
use crate::clock::Clock;
use crate::fetch::RangeError;
use crate::rpc::RpcTransport;
use crate::rpc::agree::AgreeError;
use crate::store::StoreError;
use crate::store::cursor::{CursorStatus, PauseRow};

/// How often a deployment paused with `rpc_unavailable` tries again (SYNC.md 3.6).
pub const UNAVAILABLE_RETRY: Duration = Duration::from_secs(60);

/// Why a pipeline task ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Ended {
    /// The process is shutting down (SYNC.md 7.6).
    Cancelled,
    /// A pause only an operator lifts (SYNC.md 6.4).
    Paused(PauseRow),
    /// Another writer holds the deployment (SYNC.md 6.2, 7.2).
    Fenced,
    /// The executor asked it to stop (SYNC.md 7.4, `resync-chain` step 2).
    Stopped,
}

/// The waits of a pipeline task.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Waits {
    /// An idle round's wait for a new head (`fetch.poll_ms`).
    pub poll: Duration,
    /// How long a disagreement on the tail may last before the deployment pauses (`max_disagreement_secs`).
    pub max_disagreement_secs: u64,
}

/// What a failed round means for the task (SYNC.md 3.6, 6.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Failure {
    Unavailable,
    FinalizedDisagreement,
    Disagreement,
    /// A block too big for its providers, which would refuse it again (SYNC.md 3.6).
    TooBig(u64),
    /// The commit refused the batch's data, which it would refuse again (SYNC.md 6.2).
    Refused,
    Other,
}

/// What `error` means, one of a read of `final_part`, a round's final part, or of another, which says itself whether it
/// touched a finalized block as it began (SYNC.md 3.6).
fn agree_failure(error: &AgreeError, final_part: bool) -> Failure {
    match error {
        AgreeError::Unavailable { .. } => Failure::Unavailable,
        AgreeError::Disagreement { finalized, .. } if final_part || *finalized => {
            Failure::FinalizedDisagreement
        }
        AgreeError::Disagreement { .. } => Failure::Disagreement,
        AgreeError::TooBig { block } => Failure::TooBig(*block),
        AgreeError::Split { .. } => Failure::Other,
    }
}

fn failure(error: &BatchError) -> Failure {
    match error {
        BatchError::FinalRead(RangeError::Agree(agree)) => agree_failure(agree, true),
        BatchError::Range(RangeError::Agree(agree)) | BatchError::Read(agree) => {
            agree_failure(agree, false)
        }
        BatchError::Store(store) if pause::refuses_data(store) => Failure::Refused,
        BatchError::FinalRead(_)
        | BatchError::Range(_)
        | BatchError::Apply(_)
        | BatchError::Store(_)
        | BatchError::NotCommitted
        | BatchError::Journal(_)
        | BatchError::Publish(_)
        | BatchError::Cancelled => Failure::Other,
    }
}

/// How a wait ended.
enum Wake {
    /// `cancel` fired.
    Cancelled,
    /// The wait elapsed, or a head came (SYNC.md 2.1).
    Elapsed,
    /// The executor asked something.
    Control(Control),
}

/// Waits `wait`, or until `cancel` fires or a request comes; an idle round's wait also ends on the next head of
/// `rpc_ws` (SYNC.md 2.1: whichever comes first). It calls `report` as long as it waits (API.md 2.2).
async fn wait_or_cancel(
    wait: Duration,
    cancel: &CancellationToken,
    heads: Option<&Notify>,
    controls: Option<&mut mpsc::Receiver<Control>>,
    report: &(dyn Fn() + Sync),
) -> Wake {
    let head = async {
        match heads {
            Some(heads) => heads.notified().await,
            None => std::future::pending().await,
        }
    };
    let control = async {
        match controls {
            Some(controls) => match controls.recv().await {
                Some(control) => control,
                // the writer is going: only `cancel` ends the wait now
                None => std::future::pending().await,
            },
            None => std::future::pending().await,
        }
    };
    let ended = async {
        tokio::select! {
            () = cancel.cancelled() => Wake::Cancelled,
            () = tokio::time::sleep(wait) => Wake::Elapsed,
            () = head => Wake::Elapsed,
            control = control => Wake::Control(control),
        }
    };
    let mut ended = std::pin::pin!(ended);
    loop {
        match tokio::time::timeout(REPORT, &mut ended).await {
            Ok(wake) => return wake,
            Err(_) => report(),
        }
    }
}

/// Serves the requests already waiting; the first that asks more than to continue.
pub(super) fn serve_waiting(
    hooks: &mut Hooks<'_>,
    state: &DeploymentState,
    status: CursorStatus,
) -> Asked {
    loop {
        let Some(control) = hooks.controls.as_mut().and_then(|c| c.try_recv().ok()) else {
            return Asked::Continue;
        };
        match control::serve(control, state, status, hooks) {
            Asked::Continue => {}
            asked @ (Asked::Stop | Asked::Pause(_)) => return asked,
        }
    }
}

/// What the run loop does with a request's ask: none, or its end.
pub(super) async fn act<T: RpcTransport>(
    pipeline: &mut Pipeline<'_, T>,
    asked: Asked,
) -> Option<Result<Ended, BatchError>> {
    match asked {
        Asked::Continue => None,
        Asked::Stop => Some(Ok(Ended::Stopped)),
        Asked::Pause(row) => Some(
            pipeline
                .pause(row.clone())
                .await
                .map(|_| Ended::Paused(row)),
        ),
    }
}

/// The retry state of failed rounds, and of the live mode's reads and commits.
#[derive(Debug, Default)]
pub(super) struct Retries {
    failures: u32,
    disagreeing_since: Option<u64>,
    /// The rounds in a row that found a reorg the chain undid (SYNC.md 4.3 step 1).
    healed: u32,
}

impl Retries {
    pub(super) fn reset(&mut self) {
        self.failures = 0;
        self.disagreeing_since = None;
        self.healed = 0;
    }

    /// Counts a round that found a reorg the chain undid, no failure: how many came in a row.
    fn healed(&mut self) -> u32 {
        // one a round, far below u32::MAX
        let healed = self.healed.saturating_add(1);
        self.reset();
        self.healed = healed;
        healed
    }

    fn backoff(&mut self) -> Duration {
        let wait = backoff::delay(self.failures);
        // the backoff caps at 15 s long before u32::MAX failures
        self.failures = self.failures.saturating_add(1);
        wait
    }
}

/// What a failed round means: the wait before the next, or the task's end (SYNC.md 3.6).
pub(super) async fn after_failure<T: RpcTransport>(
    pipeline: &mut Pipeline<'_, T>,
    error: BatchError,
    retries: &mut Retries,
    (clock, waits): (&dyn Clock, Waits),
) -> Result<Duration, Result<Ended, BatchError>> {
    tracing::warn!(dep = pipeline.context.deployment.dep, %error, failures = retries.failures, "round failed");
    match failure(&error) {
        Failure::Unavailable => {
            if !pipeline.unavailable {
                pipeline
                    .pause(PauseReason::RpcUnavailable.row())
                    .await
                    .map_err(Err)?;
                pipeline.unavailable = true;
            }
            Ok(UNAVAILABLE_RETRY)
        }
        Failure::FinalizedDisagreement => {
            let row = PauseReason::RpcDisagreementFinalized.row();
            Err(pipeline
                .pause(row.clone())
                .await
                .map(|_| Ended::Paused(row)))
        }
        Failure::Disagreement => {
            let now = clock.unix_now();
            let since = *retries.disagreeing_since.get_or_insert(now);
            // a clock set back reads as no time passed, which only delays the pause
            if now.saturating_sub(since) >= waits.max_disagreement_secs {
                let row = PauseReason::RpcDisagreement.row();
                return Err(pipeline
                    .pause(row.clone())
                    .await
                    .map(|_| Ended::Paused(row)));
            }
            Ok(retries.backoff())
        }
        Failure::TooBig(block) => {
            let row = PauseReason::BlockTooBig.at(block);
            Err(pipeline
                .pause(row.clone())
                .await
                .map(|_| Ended::Paused(row)))
        }
        Failure::Refused => {
            // SYNC.md 6.2, 6.4: the same batch would be refused each time; an operator looks at this code
            tracing::error!(dep = pipeline.context.deployment.dep, %error, "commit refused the batch's data");
            let row = PauseReason::CommitRefused.row();
            Err(pipeline
                .pause(row.clone())
                .await
                .map(|_| Ended::Paused(row)))
        }
        Failure::Other => Ok(retries.backoff()),
    }
}

/// Runs the deployment's rounds until it pauses for an operator, loses its epoch, is asked to stop, or `cancel`
/// fires. A defect of the journal or of a publish after a commit ends it with its error: the process restarts from
/// the database. Between two rounds it serves the executor's requests and, after a commit, the daily export's hook.
pub async fn run<T: RpcTransport>(
    pipeline: &mut Pipeline<'_, T>,
    state: DeploymentState,
    clock: &dyn Clock,
    (waits, live): (Waits, Option<&Live<T>>),
    cancel: &CancellationToken,
    hooks: &mut Hooks<'_>,
) -> (DeploymentState, Result<Ended, BatchError>) {
    run_from(pipeline, (state, None), clock, (waits, live), cancel, hooks).await
}

/// [`run`], which starts in the live mode at once, with `seeded` as its first taken inputs, when a planned handover's
/// successor prepared the deployment (SYNC.md 7.8, 10.1); in catch-up mode otherwise.
pub async fn run_from<T: RpcTransport>(
    pipeline: &mut Pipeline<'_, T>,
    (mut state, seeded): (DeploymentState, Option<Vec<BlockInput>>),
    clock: &dyn Clock,
    (waits, live): (Waits, Option<&Live<T>>),
    cancel: &CancellationToken,
    hooks: &mut Hooks<'_>,
) -> (DeploymentState, Result<Ended, BatchError>) {
    // SYNC.md 9: 0 in catch-up mode, which every pipeline starts in but a planned handover's prepared one (10.1);
    // paused while `rpc_unavailable`, the one pause a pipeline runs under, until a round lifts it (3.6)
    let label = crate::metrics::chain(pipeline.context.deployment.config.chain_id);
    crate::metrics::live_mode(&label, false);
    crate::metrics::paused(&label, pipeline.unavailable);
    let cursor = *state.book().cursor();
    pipeline.context.pending.pause(pipeline.unavailable);
    (pipeline.context).follow_pending(&state, (cursor.block, Some(cursor.hash)));
    if let (Some(live), Some(seeded)) = (live, seeded)
        && pipeline.status == CursorStatus::Live
        && !pipeline.unavailable
        && pipeline.settle_sources(&state).await.is_ok()
    {
        // SYNC.md 7.9: the blocks were prepared by the state's lists, and are fetched again when these change
        let changed = pipeline.context.contracts.sources != *state.book().sources();
        let seeded = if changed { Vec::new() } else { seeded };
        // SYNC.md 10.3: a known head far above the cursor is set back to it
        enter_at(live, state.book().cursor().block);
        let (next, end) = super::live::run(
            pipeline,
            (state, seeded),
            live,
            (clock, waits, cancel, &mut *hooks),
        )
        .await;
        state = next;
        if let LiveEnd::End(end) = end {
            return (state, end);
        }
    }
    rounds(pipeline, state, clock, (waits, live), cancel, hooks).await
}

/// SYNC.md 10.1, 10.3: the known head at an entry into the live mode at the cursor `head`, the head the round that
/// hands over agreed on or the cursor a planned handover's successor prepared from: more than `max_lag_blocks` above
/// it is set back to it.
fn enter_at<T: RpcTransport>(live: &Live<T>, head: u64) {
    live.heads
        .reset_known(head, u64::from(live.settings.max_lag_blocks));
}

/// What follows a round's `step` at once: a commit, the hook after it; a rollback, no header pushed above its target
/// stands any more (SYNC.md 4.3 step 5, 10.4).
fn after_step<T: RpcTransport>(
    step: &Result<Step, BatchError>,
    (state, status): (&DeploymentState, CursorStatus),
    live: Option<&Live<T>>,
    hooks: &mut Hooks<'_>,
) {
    match (step, live) {
        (Ok(Step::Committed { .. }), _) => (hooks.after_commit)(state, status),
        (Ok(Step::RolledBack { to }), Some(live)) => live.heads.rolled_back(*to),
        (Ok(_) | Err(_), _) => {}
    }
}

/// The rounds, and the live mode each one at the head hands over to, until the task ends (SYNC.md 10.1).
async fn rounds<T: RpcTransport>(
    pipeline: &mut Pipeline<'_, T>,
    mut state: DeploymentState,
    clock: &dyn Clock,
    (waits, live): (Waits, Option<&Live<T>>),
    cancel: &CancellationToken,
    hooks: &mut Hooks<'_>,
) -> (DeploymentState, Result<Ended, BatchError>) {
    let mut retries = Retries::default();
    let wake = live.map(|live| live.heads.wake());
    loop {
        if cancel.is_cancelled() {
            return (state, Ok(Ended::Cancelled));
        }
        (hooks.on_round)();
        let (next, step) = pipeline.step(state).await;
        state = next;
        after_step(&step, (&state, pipeline.status), live, hooks);
        let asked = serve_waiting(hooks, &state, pipeline.status);
        if let Some(end) = act(pipeline, asked).await {
            return (state, end);
        }
        // SYNC.md 10.1: a round at its head in `live` status hands over to the live mode
        let at_head = matches!(step, Ok(Step::Committed { at_head: true, .. } | Step::Idle));
        if let Some(live) = live
            .filter(|_| at_head && pipeline.status == CursorStatus::Live && !pipeline.unavailable)
        {
            // the round ended at its agreed head, the cursor: a known head far above it starts there
            enter_at(live, state.book().cursor().block);
            let (next, end) = super::live::run(
                pipeline,
                (state, Vec::new()),
                live,
                (clock, waits, cancel, &mut *hooks),
            )
            .await;
            state = next;
            match end {
                LiveEnd::Handover(_) => {
                    retries.reset();
                    continue;
                }
                LiveEnd::End(end) => return (state, end),
            }
        }
        let idle = matches!(step, Ok(Step::Idle));
        let wait = match step {
            Ok(Step::Committed { .. } | Step::RolledBack { .. }) => {
                retries.reset();
                continue;
            }
            Ok(Step::Idle) => {
                retries.reset();
                waits.poll
            }
            // a reorg the chain undid: the next round after the poll's wait, so that a chain that keeps switching is
            // not read without a pause, and a warning once it has gone on for long
            Ok(Step::Healed) => {
                super::reorg::warn_switching(pipeline.context.deployment.dep, retries.healed());
                waits.poll
            }
            Ok(Step::Paused(row)) => return (state, Ok(Ended::Paused(row))),
            Err(BatchError::Store(StoreError::Fenced { .. })) => return (state, Ok(Ended::Fenced)),
            Err(BatchError::Cancelled) => return (state, Ok(Ended::Cancelled)),
            Err(error @ (BatchError::Journal(_) | BatchError::Publish(_))) => {
                return (state, Err(error));
            }
            Err(error) => {
                match after_failure(pipeline, error, &mut retries, (clock, waits)).await {
                    Ok(wait) => wait,
                    Err(end) => return (state, end),
                }
            }
        };
        let woken = wake.as_deref().filter(|_| idle);
        let report = hooks.on_round;
        match wait_or_cancel(wait, cancel, woken, hooks.controls.as_deref_mut(), report).await {
            Wake::Cancelled => return (state, Ok(Ended::Cancelled)),
            Wake::Elapsed => {}
            Wake::Control(control) => {
                let asked = control::serve(control, &state, pipeline.status, hooks);
                if let Some(end) = act(pipeline, asked).await {
                    return (state, end);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::live::heads;
    use std::sync::Mutex;
    use tokio::time::Instant;

    /// Spec: SYNC 4.3 step 5 (a round's rollback to `to` ends every push above `to`, 10.4; a commit ends none)
    #[tokio::test]
    async fn a_rounds_rollback_ends_the_pushes_above_its_target() {
        drop(rustls::crypto::ring::default_provider().install_default());
        let text = "[database]\nurl = \"postgres://localhost:1/none\"\n[[chains]]\nchain_id = 31337\nname = \"a\"\n\
                    rpc_http = [\"http://127.0.0.1:1\"]\n[chains.book]\naddress = \"0x1111111111111111111111111111111111111111\"\n\
                    start_block = 1\n";
        let chain =
            crate::config::parse(text, &std::collections::BTreeMap::<String, String>::new())
                .unwrap()
                .chains
                .remove(0);
        let rpc = crate::writer::providers(&chain, &reqwest::Client::new());
        let rpc = std::sync::Arc::new(rpc.unwrap());
        let cancel = CancellationToken::new();
        let live = Live {
            rpc: std::sync::Arc::clone(&rpc),
            heads: heads::spawn(rpc, &chain, &cancel),
            settings: chain.live_settings(),
        };
        heads::tests::push(&live.heads, 7..=10).await;
        let cursor = olobook_core::state::types::Cursor {
            block: 9,
            hash: alloy_primitives::B256::repeat_byte(9),
            time: 1_009,
            finalized_block: 7,
            finalized_hash: alloy_primitives::B256::repeat_byte(7),
        };
        let state = DeploymentState::new(
            chain.core_config(),
            chain.sources(),
            alloy_primitives::Address::ZERO,
            cursor,
        );
        let after = |step| {
            let on_round = || {};
            let state = (&state, CursorStatus::Live);
            after_step(&Ok(step), state, Some(&live), &mut Hooks::none(&on_round));
            heads::tests::stand(&live.heads)
        };
        assert_eq!(after(Step::Idle), [7, 8, 9, 10]);
        assert_eq!(after(Step::RolledBack { to: 8 }), [7, 8]);
        cancel.cancel();
    }

    /// Spec: API 2.2 (a task reports while it waits between two rounds), SYNC 3.6 (the 60 s before a deployment paused
    /// with `rpc_unavailable` tries again)
    #[tokio::test(start_paused = true)]
    async fn a_wait_between_two_rounds_reports() {
        let start = Instant::now();
        let reports = Mutex::new(Vec::new());
        let report = || reports.lock().unwrap().push(start.elapsed().as_secs());
        let cancel = CancellationToken::new();
        let woken = wait_or_cancel(UNAVAILABLE_RETRY, &cancel, None, None, &report).await;
        assert!(matches!(woken, Wake::Elapsed));
        assert_eq!(start.elapsed().as_secs(), 60);
        assert_eq!(*reports.lock().unwrap(), vec![10, 20, 30, 40, 50]);
    }
}
