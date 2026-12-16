//! What reaches a deployment's task between two of its batches (SYNC.md 7.4: a per-chain command acts on its
//! deployment between two of its batches; STATE.md 8.2: an export's target is taken right after a commit): the
//! command executor's requests, served by the task between rounds or while it waits, and the hook the daily export
//! runs after each commit.

use olobook_core::state::DeploymentState;
use tokio::sync::{mpsc, oneshot};

use crate::store::cursor::CursorStatus;

/// How many requests may wait for a deployment's task.
pub const CONTROL_QUEUE: usize = 8;

/// Why a request was refused by the deployment's task.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// The deployment is paused (SYNC.md 7.4 `paused`).
    Paused,
    /// The deployment is not live (SYNC.md 7.4 `not_live`).
    NotLive,
    /// The journal could not take the clone back to its finalized block: a defect.
    Journal,
}

/// A request to a deployment's task.
#[derive(Debug)]
pub enum Control {
    /// `export-snapshot`'s target (SYNC.md 7.4; STATE.md 8.2, "The target" step 2): a full copy of the state taken
    /// back to its finalized block, now.
    ExportTarget(oneshot::Sender<Result<DeploymentState, Refusal>>),
    /// `resync-chain` step 2: stop the pipeline after its current batch; answered once it has stopped.
    Stop(oneshot::Sender<()>),
    /// Start again from the database: an unpause committed, or a resync wrote the new start.
    Start,
    /// Pause with `row`: the verification found differences at block `at` (STATE.md 9.2).
    Pause {
        /// The pause.
        row: crate::store::cursor::PauseRow,
        /// The verified block.
        at: u64,
    },
}

/// The sending side, which the writer registers for the command executor.
pub type ControlSender = mpsc::Sender<Control>;

/// What the run loop calls besides its rounds.
pub struct Hooks<'a> {
    /// Before each round and while the task waits for the next: the task is moving (API.md 2.2, `/v1/live`).
    pub on_round: &'a (dyn Fn() + Sync),
    /// After each commit, with the state and the status: the daily export's target (STATE.md 8.2).
    pub after_commit: &'a (dyn Fn(&DeploymentState, CursorStatus) + Sync),
    /// The executor's requests; none for a pipeline that takes none (a test's).
    pub controls: Option<&'a mut mpsc::Receiver<Control>>,
    /// A `Stop` received: answered by the task once its state has left memory.
    pub stopped: Option<oneshot::Sender<()>>,
}

impl Hooks<'_> {
    /// Hooks that do nothing.
    pub fn none(on_round: &(dyn Fn() + Sync)) -> Hooks<'_> {
        Hooks {
            on_round,
            after_commit: &|_, _| {},
            controls: None,
            stopped: None,
        }
    }
}

/// The state's clone taken back to its finalized block (STATE.md 8.2, "The target" step 2).
pub fn clone_at_finalized(state: &DeploymentState) -> Result<DeploymentState, Refusal> {
    let mut clone = state.clone();
    let finalized = clone.book().cursor().finalized_block;
    clone.rollback_to(finalized).map_err(|_| Refusal::Journal)?;
    Ok(clone)
}

/// What serving a request asks of the run loop.
#[derive(Debug)]
pub enum Asked {
    /// Nothing more.
    Continue,
    /// Stop (a resync).
    Stop,
    /// Pause with this row (the verification's differences).
    Pause(crate::store::cursor::PauseRow),
}

/// Serves one request while the pipeline runs (between two rounds); what it asks of the run loop.
pub fn serve(
    control: Control,
    state: &DeploymentState,
    status: CursorStatus,
    hooks: &mut Hooks<'_>,
) -> Asked {
    match control {
        Control::ExportTarget(reply) => {
            let answer = if status == CursorStatus::Live {
                clone_at_finalized(state)
            } else {
                Err(Refusal::NotLive)
            };
            drop(reply.send(answer));
            Asked::Continue
        }
        Control::Stop(reply) => {
            hooks.stopped = Some(reply);
            Asked::Stop
        }
        // a running pipeline is started already
        Control::Start => Asked::Continue,
        // a state taken below the verified block meanwhile (a rollback): no verdict
        Control::Pause { row, at } if state.book().cursor().block >= at => Asked::Pause(row),
        Control::Pause { .. } => Asked::Continue,
    }
}

/// A started deployment as the command executor reaches it (SYNC.md 7.4): its task's requests, its `dep`, the epoch
/// the writer holds for it (every command transaction that changes it is fenced by it), and its exporter.
#[derive(Clone, Debug)]
pub struct Handle {
    /// The task's requests.
    pub sender: ControlSender,
    /// Its `dep`.
    pub dep: i16,
    /// `chain_cursor.epoch`, the writer's for it.
    pub epoch: i64,
    /// Its generation when it started.
    pub generation: i64,
    /// Its exporter, when `[snapshots.export]` is configured.
    pub exporting: Option<std::sync::Arc<crate::snapshot::export::Exporting>>,
    /// Held while a verification pass runs (STATE.md 9.2); a resync waits for it (SYNC.md 7.4 step 2).
    pub verifying: std::sync::Arc<tokio::sync::Mutex<()>>,
}

/// The started deployments by path (API.md 1.7's `{chain}`).
#[derive(Debug, Default)]
pub struct Controls {
    handles: std::sync::Mutex<std::collections::BTreeMap<String, Handle>>,
}

impl Controls {
    /// Registers a deployment's handle under its path.
    pub fn set(&self, path: &str, handle: Handle) {
        self.handles
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(path.to_owned(), handle);
    }

    /// The handle of the deployment at `path`.
    pub fn get(&self, path: &str) -> Option<Handle> {
        self.handles
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(path)
            .cloned()
    }
}

impl Controls {
    /// Every registered deployment's handle.
    pub fn all(&self) -> Vec<Handle> {
        self.handles
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .cloned()
            .collect()
    }
}
