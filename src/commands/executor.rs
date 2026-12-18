//! The writer's command executor (SYNC.md 7.4, Lifecycle steps 2 to 7): a task beside the pipelines that reads the
//! instance's queued and running commands every second, in `id` order, and claims each one the exclusion rules let
//! start: one command at a time per deployment, in queue order, `drop-history-month` alone against all but a resync in
//! its replay; a running command of an older epoch is resumed. A claim that would make `attempts` 4 ends the command
//! failed (`too_many_attempts`). A read of the commands that fails with a database error is tried again at the next
//! poll. Each command runs in a task of its own; its progress and end are fenced by the executor's epoch. A fencing
//! failure, and a claim or a command's end whose outcome is unknown, end the writer role (exit code 3).

use serde_json::{Value, json};
use sqlx::PgPool;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use super::{Done, Failure, Outcome, Stop, drop_month, export, names, resync, retire, unpause};
use crate::api::state::{Liveness, paths};
use crate::clock::Clock;
use crate::config::{ChainConfig, Config};
use crate::pipeline::control::{Controls, Handle};
use crate::store::StoreError;
use crate::store::commands::{self, CommandRow, status};

/// SYNC.md 7.4: the executor reads the commands every second.
const POLL: Duration = Duration::from_secs(1);
/// The executor's name in `/v1/live`'s reports (API.md 2.2).
const LIVENESS: &str = "command executor";
/// SYNC.md 7.4, Lifecycle step 7: three writers in a row died while it ran.
const MAX_ATTEMPTS: i32 = 3;
/// How long a command waits for its deployment's task to be reachable (a deployment still starting).
const REACHABLE_WITHIN: Duration = Duration::from_secs(120);

/// Why the executor ends the writer role, exit code 3 (SYNC.md 7.2, 7.4): the writer that takes over continues its
/// commands (Lifecycle step 7).
#[derive(Debug, thiserror::Error)]
pub enum RoleEnd {
    /// A fenced write matched no row: this process is no longer the writer (Fencing).
    #[error("fenced: {0}")]
    Fenced(StoreError),
    /// A write whose outcome is unknown: a claim's `UPDATE`, the write the executor makes to end a command (or the
    /// connection for it), or the `COMMIT` of an effect a command's next step depends on, failed (Lifecycle step 2,
    /// Failures).
    #[error("a write's outcome is unknown: {0}")]
    Unknown(StoreError),
}

/// The role's end a failed write of a command's row means: a fencing failure, or an outcome unknown.
fn role_end(error: StoreError) -> RoleEnd {
    match error {
        StoreError::CommandFenced { .. } | StoreError::Fenced { .. } => RoleEnd::Fenced(error),
        StoreError::Database(_)
        | StoreError::Migrate(_)
        | StoreError::Column(..)
        | StoreError::Row { .. } => RoleEnd::Unknown(error),
    }
}

/// The commands' runs, each its id and how it ended.
type Runs = JoinSet<(i64, Result<(), RoleEnd>)>;

/// Why a poll of the commands ended early.
enum Polled {
    /// A read of the commands failed: the next poll reads them again (SYNC.md 7.4 step 2).
    Read(StoreError),
    /// The writer role ends.
    Ended(RoleEnd),
}

/// What every command run reads: the database, the config, the instance, this writer's epoch, the deployments.
pub struct Executor {
    /// The database.
    pub pool: PgPool,
    /// The config.
    pub config: Arc<Config>,
    /// `service.instance`.
    pub instance: String,
    /// This writer's `instance_writer.epoch`.
    pub epoch: i64,
    /// The started deployments.
    pub controls: Arc<Controls>,
    /// `/v1/live`'s inputs: the executor reports each poll (API.md 2.2).
    pub liveness: Arc<Liveness>,
    /// The wall clock.
    pub clock: Arc<dyn Clock>,
    /// The months whose partitions the writer has ensured (SCHEMA.md 5).
    pub months: Arc<crate::store::partitions::Months>,
    /// Set from a planned handover's announcement on: the executor claims no command (SYNC.md 7.4 step 2, 7.8).
    pub idle: Arc<std::sync::atomic::AtomicBool>,
}

/// One command's run.
pub struct Run<'a> {
    /// The executor.
    pub executor: &'a Executor,
    /// The command's row as claimed.
    pub row: CommandRow,
    /// Its progress as claimed (a resumed run's).
    pub progress: Option<Value>,
}

impl Run<'_> {
    fn key(&self) -> (i64, &str, i64) {
        (
            self.row.id,
            self.executor.instance.as_str(),
            self.executor.epoch,
        )
    }

    /// Records the run's progress, fenced.
    pub async fn progress(&self, value: &Value) -> Result<(), Stop> {
        let mut conn = self
            .executor
            .pool
            .acquire()
            .await
            .map_err(StoreError::from)?;
        commands::progress(&mut conn, self.key(), value).await?;
        Ok(())
    }

    /// The deployment the command names, as the config names it, with its path; `unknown_deployment` when the config
    /// does not name it.
    pub fn chain(&self) -> Result<(ChainConfig, String), Failure> {
        let chains = &self.executor.config.chains;
        let book = self.row.book.as_deref().unwrap_or_default();
        chains
            .iter()
            .zip(paths(chains))
            .find(|(c, _)| {
                Some(c.chain_id) == self.row.chain_id.and_then(|id| u64::try_from(id).ok())
                    && c.book.address.0.as_slice() == book
            })
            .map(|(c, p)| (c.clone(), p))
            .ok_or_else(|| {
                Failure::new(
                    "unknown_deployment",
                    "the config does not name the deployment",
                )
            })
    }

    /// The deployment's task, once reachable (a deployment still starting is waited for).
    pub async fn handle(&self, path: &str) -> Result<Handle, Failure> {
        for _ in 0..REACHABLE_WITHIN.as_secs().max(1) {
            if let Some(handle) = self.executor.controls.get(path) {
                return Ok(handle);
            }
            tokio::time::sleep(POLL).await;
        }
        self.executor
            .controls
            .get(path)
            .ok_or_else(|| Failure::new("not_started", "the deployment has not started"))
    }

    /// The executor's epoch and instance, for a transaction that ends the command with its effect.
    pub fn fence(&self) -> (i64, &str, i64) {
        self.key()
    }
}

/// Whether two commands conflict (SYNC.md 7.4, Exclusion).
fn conflict(a: &CommandRow, b: &CommandRow) -> bool {
    let replaying = |c: &CommandRow| {
        c.command == names::RESYNC
            && c.progress
                .as_ref()
                .and_then(|p| p.get("step"))
                .and_then(Value::as_str)
                == Some("replaying")
    };
    if a.command == names::DROP_MONTH || b.command == names::DROP_MONTH {
        let other = if a.command == names::DROP_MONTH { b } else { a };
        return other.command == names::DROP_MONTH || !replaying(other);
    }
    (a.chain_id, &a.book) == (b.chain_id, &b.book)
}

/// The commands to claim now, in `id` order: running ones of an older epoch (resumed), and queued ones no running or
/// earlier queued command conflicts with.
pub fn claimable(open: &[CommandRow], epoch: i64, ours: &BTreeSet<i64>) -> Vec<i64> {
    let mut active: Vec<&CommandRow> = Vec::new();
    let mut waiting: Vec<&CommandRow> = Vec::new();
    let mut claim = Vec::new();
    for command in open {
        if command.status == status::RUNNING {
            active.push(command);
            if command.epoch.is_none_or(|e| e < epoch) && !ours.contains(&command.id) {
                claim.push(command.id);
            }
        } else if !active
            .iter()
            .chain(waiting.iter())
            .any(|other| conflict(command, other))
        {
            active.push(command);
            claim.push(command.id);
        } else {
            waiting.push(command);
        }
    }
    claim
}

/// Runs the executor until `cancel` fires (`Ok`) or the writer role ends (`Err`: exit code 3). A poll whose read of the
/// commands fails is tried again at the next (SYNC.md 7.4 step 2). It reports to `/v1/live` as it starts and after each
/// poll whose reads went through (API.md 2.2): reads that keep failing stop its reports.
pub async fn run(executor: Arc<Executor>, cancel: CancellationToken) -> Result<(), RoleEnd> {
    let started = executor.clock.unix_now();
    executor.liveness.report(LIVENESS, started);
    let mut tasks: Runs = JoinSet::new();
    let mut ours: BTreeSet<i64> = BTreeSet::new();
    let mut poll = tokio::time::interval(POLL);
    loop {
        tokio::select! {
            () = cancel.cancelled() => break,
            _ = poll.tick() => {}
            Some(done) = tasks.join_next() => {
                if let Ok((id, result)) = done {
                    ours.remove(&id);
                    result?;
                }
                continue;
            }
        }
        match claim_due(&executor, &mut ours, (&mut tasks, &cancel)).await {
            Ok(()) => {}
            Err(Polled::Read(error)) => {
                tracing::warn!(
                    %error,
                    epoch = executor.epoch,
                    instance = executor.instance,
                    "command executor: the commands could not be read; read again at the next poll"
                );
            }
            Err(Polled::Ended(end)) => return Err(end),
        }
    }
    // a clean stop: the runs stop, and the writer releases their commands (Lifecycle step 6)
    tasks.shutdown().await;
    Ok(())
}

/// One poll (SYNC.md 7.4, Lifecycle step 2): the instance's open commands read, and each one the exclusion rules let
/// start claimed and run in a task of its own.
async fn claim_due(
    executor: &Arc<Executor>,
    ours: &mut BTreeSet<i64>,
    (tasks, cancel): (&mut Runs, &CancellationToken),
) -> Result<(), Polled> {
    let read = |error: StoreError| Polled::Read(error);
    let mut conn = executor
        .pool
        .acquire()
        .await
        .map_err(|error| read(error.into()))?;
    let open = commands::open(&mut conn, &executor.instance)
        .await
        .map_err(read)?;
    crate::metrics::command_queue_age(
        commands::queue_age(&mut conn, &executor.instance)
            .await
            .map_err(read)?,
    );
    executor
        .liveness
        .report(LIVENESS, executor.clock.unix_now());
    // SYNC.md 7.4 step 2: from a planned handover's announcement on, nothing is claimed; a command waits for the next
    // writer
    if executor.idle.load(std::sync::atomic::Ordering::Acquire) {
        return Ok(());
    }
    for id in claimable(&open, executor.epoch, ours) {
        // a claim that fails may have committed, its command then running under this epoch, which no later poll
        // claims: the role ends, and the writer that takes over continues the command (SYNC.md 7.4 steps 2, 7)
        let Some((attempts, progress)) =
            commands::claim(&mut conn, (id, &executor.instance, executor.epoch))
                .await
                .map_err(|error| Polled::Ended(RoleEnd::Unknown(error)))?
        else {
            continue;
        };
        let Some(row) = open.iter().find(|c| c.id == id).cloned() else {
            continue;
        };
        tracing::info!(
            id,
            command = row.command,
            requested_by = row.requested_by,
            epoch = executor.epoch,
            attempts,
            "command claimed"
        );
        if attempts > MAX_ATTEMPTS {
            let failure = Failure::new(
                "too_many_attempts",
                "three writers in a row died while it ran",
            );
            tracing::error!(
                id,
                alert = "command_failed",
                "command failed: too many attempts"
            );
            commands::end(
                &mut conn,
                (id, &executor.instance, executor.epoch),
                (status::FAILED, &failure.result()),
            )
            .await
            .map_err(|error| Polled::Ended(role_end(error)))?;
            continue;
        }
        ours.insert(id);
        let (executor, cancel) = (Arc::clone(executor), cancel.clone());
        tasks.spawn(async move { (id, execute(&executor, row, progress, &cancel).await) });
    }
    Ok(())
}

/// One command's run and its end; a fencing failure, or an end of unknown outcome, ends the writer role.
async fn execute(
    executor: &Executor,
    row: CommandRow,
    progress: Option<Value>,
    cancel: &CancellationToken,
) -> Result<(), RoleEnd> {
    let (id, command, by) = (row.id, row.command.clone(), row.requested_by.clone());
    let chain = row
        .chain_id
        .and_then(|c| u64::try_from(c).ok())
        .map(crate::metrics::chain);
    crate::metrics::command_running(&command, chain.as_deref(), true);
    let run = Run {
        executor,
        row,
        progress,
    };
    let outcome: Outcome = tokio::select! {
        () = cancel.cancelled() => return Ok(()),
        outcome = dispatch(&run, cancel) => outcome,
    };
    let (code, result) = match outcome {
        Ok(Done::Ended) => {
            tracing::info!(id, command, requested_by = by, "command ended");
            crate::metrics::command_running(&command, chain.as_deref(), false);
            crate::metrics::command_ended(
                &command,
                crate::metrics::labels::command_outcome::SUCCEEDED,
            );
            return Ok(());
        }
        Ok(Done::Succeeded(result)) => (status::SUCCEEDED, result),
        Err(Stop::Failure(failure)) => {
            tracing::error!(
                id,
                command,
                requested_by = by,
                error = failure.code,
                alert = "command_failed",
                "command failed"
            );
            (status::FAILED, failure.result())
        }
        Err(Stop::Fenced(error)) => return Err(RoleEnd::Fenced(error)),
        Err(Stop::Unknown(error)) => return Err(RoleEnd::Unknown(error)),
    };
    let mut conn = executor
        .pool
        .acquire()
        .await
        .map_err(|error| RoleEnd::Unknown(error.into()))?;
    commands::end(&mut conn, run.key(), (code, &result))
        .await
        .map_err(role_end)?;
    crate::metrics::command_running(&command, chain.as_deref(), false);
    let outcome = if code == status::SUCCEEDED {
        crate::metrics::labels::command_outcome::SUCCEEDED
    } else {
        crate::metrics::labels::command_outcome::FAILED
    };
    crate::metrics::command_ended(&command, outcome);
    tracing::info!(
        id,
        command,
        requested_by = by,
        outcome = code,
        "command ended"
    );
    Ok(())
}

async fn dispatch(run: &Run<'_>, cancel: &CancellationToken) -> Outcome {
    match run.row.command.as_str() {
        names::UNPAUSE => unpause::run(run).await,
        names::EXPORT => export::run(run, cancel).await,
        names::DROP_MONTH => drop_month::run(run).await,
        names::RESYNC => resync::run(run).await,
        names::RETIRE => retire::run(run).await,
        other => Err(Stop::Failure(Failure {
            code: "unknown_command",
            message: format!("{other} does not run in this build"),
            details: json!({}),
        })),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(
        id: i64,
        command: &str,
        chain: Option<i64>,
        status: i16,
        epoch: Option<i64>,
    ) -> CommandRow {
        CommandRow {
            id,
            instance: "i".to_owned(),
            idempotency_key: id.to_string(),
            command: command.to_owned(),
            chain_id: chain,
            book: chain.map(|_| vec![1; 20]),
            params: json!({}),
            status,
            progress: None,
            result: None,
            requested_by: "t".to_owned(),
            epoch,
            attempts: 0,
            released: false,
        }
    }

    /// Spec: SYNC 7.4 (Exclusion: a deployment runs its commands one at a time in queue order, deployments side by side;
    /// `drop-history-month` starts once every earlier command has ended and holds every later one it conflicts with;
    /// Lifecycle step 7: a command running under an older epoch is resumed)
    #[test]
    fn commands_start_as_the_exclusion_rules_let_them() {
        let open = vec![
            row(1, names::EXPORT, Some(56), status::RUNNING, Some(1)),
            row(2, names::UNPAUSE, Some(56), status::QUEUED, None),
            row(3, names::UNPAUSE, Some(1), status::QUEUED, None),
            row(4, names::DROP_MONTH, None, status::QUEUED, None),
            row(5, names::UNPAUSE, Some(97), status::QUEUED, None),
        ];
        assert_eq!(
            claimable(&open, 2, &BTreeSet::new()),
            vec![1, 3],
            "1 resumed; 2 waits for 1; 4 for all; 5 for 4"
        );
        assert_eq!(
            claimable(&open, 1, &BTreeSet::new()),
            vec![3],
            "1 is this epoch's own"
        );
        let alone = vec![
            row(4, names::DROP_MONTH, None, status::QUEUED, None),
            row(5, names::EXPORT, Some(97), status::QUEUED, None),
        ];
        assert_eq!(claimable(&alone, 2, &BTreeSet::new()), vec![4]);
        let mut replaying = row(1, names::RESYNC, Some(56), status::RUNNING, Some(2));
        replaying.progress = Some(json!({ "step": "replaying" }));
        let beside = vec![
            replaying,
            row(4, names::DROP_MONTH, None, status::QUEUED, None),
        ];
        assert_eq!(
            claimable(&beside, 2, &BTreeSet::from([1])),
            vec![4],
            "a drop beside a replaying resync"
        );
    }
}
