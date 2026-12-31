//! A deployment's task in the writer (SYNC.md 1, 7.3, 7.4; STATE.md 8.2): it starts the deployment (7.3), retried
//! with the backoff, serves its reads, runs its rounds and, between two of its batches, the command executor's
//! requests and the daily export. A paused deployment waits for its unpause and a stopped one (a resync, 7.4 step 2)
//! for its new start, reporting meanwhile; each deployment's failure or pause leaves the others running.

use futures_util::future::BoxFuture;
use olobook_core::state::DeploymentState;
use sqlx::PgPool;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use crate::api::meta::Target;
use crate::api::state::Served;
use crate::backoff;
use crate::clock::{Clock, SystemClock};
use crate::config::{ChainConfig, ExportConfig, parse_export_at};
use crate::fetch::plan::Contracts;
use crate::fetch::sizer::RangeSizer;
use crate::follow::Following;
use crate::handover::{ChainTakeover, PreparedChain, first_published, started};
use crate::pipeline::batch::{Context, Deployment};
use crate::pipeline::control::{self, CONTROL_QUEUE, Control, Handle, Hooks, Refusal};
use crate::pipeline::pending::Pending;
use crate::pipeline::round::Pipeline;
use crate::pipeline::run::{self, Ended, Waits};
use crate::rpc::HttpTransport;
use crate::rpc::agree::{Pool, ProvidersHealth};
use crate::rpc::watched::watched;
use crate::snapshot::export::{Daily, Exporter, Exporting};
use crate::snapshot::objects::Objects;
use crate::snapshot::signer::Signer;
use crate::start::{self, Start, StartError};
use crate::store::cursor::CursorStatus;
use crate::view::{PublishedView, Publisher};
use crate::writer::Shared;

/// How often a deployment that waits (paused, stopped, resyncing) reports (API.md 2.2).
const WAIT_REPORT: Duration = Duration::from_secs(10);

/// What a deployment's task reports when it ends.
pub(crate) enum TaskEnd {
    /// Its pipeline ended.
    Ended(Ended),
    /// Its state is another reducer version's (SYNC.md 7.7).
    ReducerMismatch(String),
    /// A defect: the process restarts from the database.
    Defect(String),
    /// The shutdown.
    Cancelled,
}

/// `[snapshots.export]` and the AWS configuration its S3 and KMS clients use (none for local stand-ins).
pub struct ExportSetup {
    /// `[snapshots.export]`.
    pub config: ExportConfig,
    /// The AWS configuration, none for the local stand-ins of a `fault-injection` build.
    pub aws: Option<aws_config::SdkConfig>,
}

/// One deployment task's share: the API's, its path, the count of deployments whose start was tried, the export.
#[derive(Clone)]
pub(crate) struct TaskShare {
    pub(crate) shared: Shared,
    pub(crate) path: String,
    pub(crate) tried: Arc<AtomicUsize>,
    pub(crate) total: usize,
    pub(crate) export: Option<Arc<ExportSetup>>,
    /// The months whose partitions the writer has ensured (SCHEMA.md 5).
    pub(crate) months: Arc<crate::store::partitions::Months>,
}

impl TaskShare {
    fn name(&self) -> String {
        format!("deployment {}", self.path)
    }

    fn report(&self) {
        self.shared
            .liveness
            .report(&self.name(), self.shared.clock.unix_now());
    }

    /// The first start attempt ended: once every deployment's has, the process has loaded (API.md 2.2).
    fn tried_once(&self) {
        // one increment per task, far below usize::MAX
        let tried = self.tried.fetch_add(1, Ordering::AcqRel).saturating_add(1);
        self.shared.liveness.progress(tried);
        if tried == self.total {
            self.shared.liveness.loaded();
        }
    }
}

/// What follows a started deployment's run.
enum Next {
    /// Start it again from the database.
    Restart,
    /// The task ends.
    End(TaskEnd),
}

/// How a deployment's rounds ended.
enum RoundsEnd {
    /// Paused for an operator.
    Paused,
    /// Stopped for a resync; the reply goes once its state has left memory.
    Stopped(oneshot::Sender<()>),
    /// The task's end.
    End(TaskEnd),
}

/// One deployment, reporting to `/v1/live` (API.md 2.2) also as each request it sends its providers ends: a task that
/// waits for a provider that does not answer is moving.
pub(crate) async fn deployment_task(
    pool: PgPool,
    rpc: Arc<Pool<HttpTransport>>,
    (chain, share): (ChainConfig, TaskShare),
    window_secs: u32,
    cancel: CancellationToken,
    takeover: ChainTakeover,
) -> TaskEnd {
    let reporting = share.clone();
    let run = deployment(pool, rpc, (chain, &share), window_secs, cancel, takeover);
    let end = watched(Arc::new(move || reporting.report()), run).await;
    // a task that ended no longer reports (API.md 2.2)
    share.shared.liveness.forget(&share.name());
    end
}

/// One deployment: its series at 0 (SYNC.md 9), its start, retried with the backoff until it succeeds, then its
/// rounds, again after each unpause or resync.
async fn deployment(
    pool: PgPool,
    rpc: Arc<Pool<HttpTransport>>,
    (chain, share): (ChainConfig, &TaskShare),
    window_secs: u32,
    cancel: CancellationToken,
    mut takeover: ChainTakeover,
) -> TaskEnd {
    let (sender, mut controls) = mpsc::channel(CONTROL_QUEUE);
    crate::metrics::zero::deployment(&chain);
    let handover = takeover.handover;
    loop {
        let following = takeover.following.take();
        let takeover_of = (handover, following.as_deref());
        let started = start_with_retries(&pool, &rpc, (&chain, share), &cancel, takeover_of).await;
        if let Some(following) = following {
            // SYNC.md 7.8: the follower applies nothing more to the state this writer now owns
            following.stop(&share.path).await;
        }
        let started = match started {
            Ok(started) => started,
            Err(end) => return end,
        };
        let running = Running {
            handover,
            prepared: std::sync::Mutex::new(takeover.prepared.take()),
            verifying: Arc::new(tokio::sync::Mutex::new(())),
            pool: &pool,
            rpc: &rpc,
            chain: &chain,
            share,
            sender: &sender,
            window_secs,
            cancel: &cancel,
        };
        match running.run(started, &mut controls).await {
            Next::Restart => continue,
            Next::End(end) => return end,
        }
    }
}

/// A deployment's start (SYNC.md 7.3), retried with the backoff until it succeeds; the task's end when it cannot.
async fn start_with_retries(
    pool: &PgPool,
    rpc: &Pool<HttpTransport>,
    (chain, share): (&ChainConfig, &TaskShare),
    cancel: &CancellationToken,
    (handover, following): (Option<i64>, Option<&Following>),
) -> Result<Start, TaskEnd> {
    let mut attempt: u32 = 0;
    let followed = &std::sync::atomic::AtomicBool::new(following.is_some());
    // SYNC.md 7.8, the successor's step 4: following on until the state it follows is at the raised cursor, once: a
    // start tried again finds the deployment no longer followed
    let catch_up = |at: start::At| -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let Some(following) = following.filter(|_| followed.swap(false, Ordering::AcqRel))
            else {
                return;
            };
            let served = (&*share.shared.registry, share.path.as_str());
            let of = (chain.chain_id, handover);
            crate::handover::caught_up(following, served, of, at).await;
        })
    };
    loop {
        share.report();
        let held = |cursor| crate::follow::held_at(&share.shared, &share.path, cursor);
        let result =
            start::start_catching_up(pool, rpc, (chain, handover), (&held, &catch_up)).await;
        if attempt == 0 {
            share.tried_once();
        }
        match result {
            Ok(started) => return Ok(started),
            Err(StartError::ReducerMismatch { dep, stored, ours }) => {
                return Err(TaskEnd::ReducerMismatch(format!(
                    "reducer_mismatch: deployment {dep} by reducer version {stored}, this build {ours}"
                )));
            }
            Err(error) => {
                tracing::error!(chain = chain.name, %error, attempt, "deployment start failed");
                // the backoff caps at 15 s long before u32::MAX attempts
                attempt = attempt.saturating_add(1);
                tokio::select! {
                    () = cancel.cancelled() => return Err(TaskEnd::Cancelled),
                    () = tokio::time::sleep(backoff::delay(attempt)) => {}
                }
            }
        }
    }
}

/// What a started deployment's run reads.
struct Running<'a> {
    /// The epoch of the planned handover it takes over, for its logs (SYNC.md 9).
    handover: Option<i64>,
    /// What a planned handover's successor prepared, for the first run (SYNC.md 7.8).
    prepared: std::sync::Mutex<Option<PreparedChain>>,
    verifying: Arc<tokio::sync::Mutex<()>>,
    pool: &'a PgPool,
    rpc: &'a Arc<Pool<HttpTransport>>,
    chain: &'a ChainConfig,
    share: &'a TaskShare,
    sender: &'a mpsc::Sender<Control>,
    window_secs: u32,
    cancel: &'a CancellationToken,
}

impl Running<'_> {
    /// A started deployment: served, reachable by the executor, then run, or waiting when it does not run.
    async fn run(&self, started: Start, controls: &mut mpsc::Receiver<Control>) -> Next {
        match started {
            Start::Running {
                deployment,
                state,
                status,
                unavailable,
                kept,
            } => {
                // SYNC.md 6.4 step 3: paused under `rpc_unavailable` until a round lifts it (3.6), which sets the view
                // back to the pipeline's status; the heartbeats say so meanwhile
                let served = if unavailable {
                    CursorStatus::Paused
                } else {
                    status
                };
                let publisher = self.serve(&deployment, &state, (served, kept));
                let (prepared, exporting) = self.prepared_and_exporting(deployment.dep).await;
                self.reachable(&deployment, exporting.clone());
                // SYNC.md 9: paused under `rpc_unavailable` alone, until a round lifts it (3.6); the pipeline sets it
                // again as it starts
                crate::metrics::paused(&crate::metrics::chain(self.chain.chain_id), unavailable);
                // SYNC.md 7.8: a prepared deployment kept at the cursor, live and not paused, starts in the live mode
                let carried = kept && status == CursorStatus::Live && !unavailable;
                let prepared =
                    prepared.and_then(|p| p.for_start(&publisher, (carried, self.chain.chain_id)));
                let end = self
                    .rounds(
                        (&deployment, &publisher),
                        (state, status, unavailable),
                        (controls, prepared),
                        exporting,
                    )
                    .await;
                match end {
                    RoundsEnd::Paused => {
                        crate::metrics::paused(&crate::metrics::chain(self.chain.chain_id), true);
                        self.wait(controls).await
                    }
                    RoundsEnd::Stopped(reply) => {
                        // SYNC.md 7.4 step 2: its streams close, its state has left memory
                        publisher.reload_streams();
                        reply.send(()).ok();
                        self.wait(controls).await
                    }
                    RoundsEnd::End(end) => Next::End(end),
                }
            }
            Start::Paused {
                deployment,
                state,
                reason,
                kept,
            } => {
                tracing::warn!(
                    dep = deployment.dep,
                    reason,
                    "deployment paused: its pipeline does not run"
                );
                // a paused chain that has been live still answers reads (API.md 1.5)
                self.serve(&deployment, &state, (CursorStatus::Paused, kept));
                crate::metrics::paused(&crate::metrics::chain(self.chain.chain_id), true);
                let exporting = exporting_for(
                    self.share.export.as_ref(),
                    self.chain,
                    deployment.dep,
                    self.pool,
                )
                .await;
                self.reachable(&deployment, exporting);
                self.wait(controls).await
            }
            Start::Resyncing { deployment } => {
                tracing::warn!(dep = deployment.dep, "deployment resyncing: not loaded");
                self.reachable(&deployment, None);
                self.wait(controls).await
            }
        }
    }

    /// What a planned handover's successor prepared for the first run (SYNC.md 7.8), and the deployment's exporter: the
    /// one it prepared, or one built now (STATE.md 8.2).
    async fn prepared_and_exporting(
        &self,
        dep: i16,
    ) -> (Option<PreparedChain>, Option<Arc<Exporting>>) {
        let mut prepared = self
            .prepared
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        let exporting = match prepared.as_mut().and_then(|p| p.exporting.take()) {
            Some(exporting) => exporting,
            None => exporting_for(self.share.export.as_ref(), self.chain, dep, self.pool).await,
        };
        (prepared, exporting)
    }

    /// Serves the deployment's reads (API.md 1.3) from its publisher.
    fn serve(
        &self,
        deployment: &Deployment,
        state: &DeploymentState,
        (status, kept): (CursorStatus, bool),
    ) -> Arc<Publisher> {
        let view = view_of(deployment, state, status);
        let publisher = publisher_for(self.share, (view, state), kept, self.window_secs);
        register(
            self.share,
            self.chain,
            deployment,
            &publisher,
            Some(Arc::clone(self.rpc) as Arc<dyn ProvidersHealth>),
        );
        publisher
    }

    /// Registers the deployment for the command executor (SYNC.md 7.4).
    fn reachable(&self, deployment: &Deployment, exporting: Option<Arc<Exporting>>) {
        self.share.shared.controls.set(
            &self.share.path,
            Handle {
                sender: self.sender.clone(),
                dep: deployment.dep,
                epoch: deployment.epoch,
                generation: deployment.generation,
                exporting,
                verifying: Arc::clone(&self.verifying),
            },
        );
    }

    /// The pipeline not running (paused, stopped, resyncing): waits for its new start or the shutdown, reporting;
    /// an export target is refused (`paused`).
    async fn wait(&self, controls: &mut mpsc::Receiver<Control>) -> Next {
        let mut report = tokio::time::interval(WAIT_REPORT);
        loop {
            tokio::select! {
                () = self.cancel.cancelled() => return Next::End(TaskEnd::Ended(Ended::Cancelled)),
                _ = report.tick() => self.share.report(),
                control = controls.recv() => match control {
                    Some(Control::Start) => return Next::Restart,
                    Some(Control::ExportTarget(reply)) => drop(reply.send(Err(Refusal::Paused))),
                    Some(Control::Stop(reply)) => reply.send(()).ok().unwrap_or_default(),
                    // a verification's verdict on a pipeline that no longer runs: none
                    Some(Control::Pause { .. }) => {}
                    None => {
                        self.cancel.cancelled().await;
                        return Next::End(TaskEnd::Ended(Ended::Cancelled));
                    }
                },
            }
        }
    }

    /// The daily export after a commit (STATE.md 8.2) and the snapshot's age (SYNC.md 9): the finalized block's
    /// time, the cursor's or one in the events window, decides whether day D is due.
    fn export_if_due(
        &self,
        exporting: &Arc<Exporting>,
        state: &DeploymentState,
        (publisher, generation): (&Publisher, i64),
    ) {
        let manifest_time = exporting
            .exporter
            .daily
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .manifest_time;
        if let Some(time) = manifest_time {
            // a manifest of a block in the wall clock's future reads as age 0
            let age = crate::snapshot::objects::unix_now().saturating_sub(time);
            crate::metrics::snapshot_age(&crate::metrics::chain(self.chain.chain_id), age);
        }
        let cursor = state.book().cursor();
        let time = if cursor.finalized_block == cursor.block {
            Some(cursor.time)
        } else {
            publisher.block_time(cursor.finalized_block)
        };
        if let Some(time) = time {
            exporting.after_commit(
                time,
                || control::clone_at_finalized(state).ok(),
                (generation, self.cancel),
            );
        }
    }

    /// The verification after a commit (STATE.md 9.2): after catching up and then every `verify_every_blocks`
    /// blocks, one pass at a time, in the background, on a full copy of the state taken back to `fc` and compared at
    /// `fc` by its hash; differences pause the deployment (`verify_mismatch`), a read that fails gives no verdict. None
    /// when `verify_every_blocks` is 0 (off, CONFIG.md 4).
    fn verify_if_due(
        &self,
        state: &DeploymentState,
        (book, last): (alloy_primitives::Address, &std::sync::Mutex<Option<u64>>),
    ) {
        let cursor = *state.book().cursor();
        let every = u64::from(self.chain.verify_every_blocks);
        if every == 0 {
            return;
        }
        {
            let mut last = last
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            // a block number below the last verified one reads as due only after a full interval
            if last.is_some_and(|l| cursor.block.saturating_sub(l) < every) {
                return;
            }
            let Ok(guard) = Arc::clone(&self.verifying).try_lock_owned() else {
                return;
            };
            // SYNC.md 9: the pass's log lines name the chain, since two chains' block numbers may overlap
            let chain = self.chain.chain_id;
            // STATE.md 9.2: pinned at fc, by its hash: the blocks above it may still be rolled back
            let Ok(clone) = control::clone_at_finalized(state) else {
                tracing::warn!(
                    chain,
                    block = cursor.block,
                    "verification: the journal cannot take the state back to fc"
                );
                return;
            };
            let fc = (cursor.finalized_block, cursor.finalized_hash);
            *last = Some(cursor.block);
            let (rpc, sender, cancel) = (
                Arc::clone(self.rpc),
                self.sender.clone(),
                self.cancel.clone(),
            );
            tokio::spawn(async move {
                let _held = guard;
                let verdict = tokio::select! {
                    () = cancel.cancelled() => return,
                    verdict = crate::verify::compare(&rpc, book, &clone, fc.1) => verdict,
                };
                match verdict {
                    Ok(differences) if differences.is_empty() => {
                        tracing::info!(
                            chain,
                            block = fc.0,
                            "verification: the state agrees with the chain"
                        );
                    }
                    Ok(differences) => {
                        let list: Vec<serde_json::Value> = differences
                            .iter()
                            .map(crate::verify::Difference::json)
                            .collect();
                        tracing::error!(chain, block = fc.0, differences = %serde_json::Value::Array(list), alert = "verify_mismatch", "verification: differences");
                        let row = crate::store::cursor::PauseRow {
                            reason: "verify_mismatch",
                            at_block: Some(fc.0),
                            at_log: None,
                        };
                        drop(sender.send(Control::Pause { row, at: fc.0 }).await);
                    }
                    Err(error) => {
                        tracing::warn!(chain, %error, block = fc.0, "verification: no verdict")
                    }
                }
            });
        }
    }

    /// The deployment's pipeline over its providers and its own connection for its commits (SYNC.md 6.2).
    fn pipeline_of<'p>(
        &'p self,
        (deployment, publisher): (&'p Deployment, &'p Arc<Publisher>),
        (state, status, unavailable): (&DeploymentState, CursorStatus, bool),
        (held, pending): (&'p crate::store::Held, &'p Pending),
    ) -> Pipeline<'p, HttpTransport> {
        let chain = self.chain;
        Pipeline {
            context: Context {
                pool: self.pool,
                rpc: self.rpc,
                deployment,
                contracts: Contracts::of(state),
                publisher,
                cancel: self.cancel.clone(),
                held,
                months: &self.share.months,
                pending,
            },
            sizer: RangeSizer::new(
                u64::from(chain.fetch.range_initial),
                u64::from(chain.fetch.range_max),
            ),
            status,
            reconcile_in_backfill: chain.reconcile_in_backfill,
            unavailable,
            // a count of at most 64 (CONFIG.md 4)
            concurrency: usize::try_from(chain.fetch.concurrency).unwrap_or(1),
            configured: Some(chain.sources()),
        }
    }

    /// A running deployment's pipeline (SYNC.md 1, 10.1): its catch-up rounds, woken by `fetch.poll_ms` or the
    /// `newHeads` of `rpc_ws` (2.1), and its live mode once at the head, with the executor's requests, the daily export
    /// and the verification between two commits in either mode.
    async fn rounds(
        &self,
        (deployment, publisher): (&Deployment, &Arc<Publisher>),
        (state, status, unavailable): (DeploymentState, CursorStatus, bool),
        (controls, prepared): (&mut mpsc::Receiver<Control>, Option<PreparedChain>),
        exporting: Option<Arc<Exporting>>,
    ) -> RoundsEnd {
        let chain = self.chain;
        // the head trigger's connections live as long as this run of the pipeline
        let parts = self.cancel.child_token();
        let _stop_parts = parts.clone().drop_guard();
        let (heads, _stop_prepared, seeded) = match prepared {
            Some(prepared) => (
                Some(prepared.heads),
                Some(prepared.heads_stop),
                Some(prepared.inputs),
            ),
            None => (None, None, None),
        };
        let live = crate::pipeline::live::Live {
            rpc: Arc::clone(self.rpc),
            // a planned handover's successor carries its connected head trigger over (SYNC.md 7.8)
            heads: heads
                .unwrap_or_else(|| crate::live::heads::spawn(Arc::clone(self.rpc), chain, &parts)),
            settings: chain.live_settings(),
        };
        // SYNC.md 6.2: the task holds one connection for its commits as long as it runs
        let held = crate::store::Held::new(self.pool);
        // SYNC.md 5.3: the tokens whose metadata is not read yet are read beside this run of the pipeline
        let pending = Pending::default();
        pending.spawn(Arc::clone(self.rpc), parts.clone());
        let mut pipeline = self.pipeline_of(
            (deployment, publisher),
            (&state, status, unavailable),
            (&held, &pending),
        );
        let path = started((chain, self.handover), &state, seeded.as_deref());
        let clock: &dyn Clock = &SystemClock;
        let on_round = || self.share.report();
        let last_verified = std::sync::Mutex::new(None::<u64>);
        let first = std::sync::atomic::AtomicBool::new(true);
        let from = state.book().cursor().block;
        let after_commit = |state: &DeploymentState, status: CursorStatus| {
            // the first block published: a commit of fc alone publishes none
            if state.book().cursor().block > from && first.swap(false, Ordering::AcqRel) {
                first_published((chain, self.handover), state, path);
            }
            if status != CursorStatus::Live {
                return;
            }
            self.verify_if_due(state, (deployment.config.book, &last_verified));
            let Some(exporting) = exporting.as_ref() else {
                return;
            };
            // the view's generation, the deployment's while it runs (SYNC.md 6.3)
            self.export_if_due(exporting, state, (publisher, publisher.view().generation));
        };
        let mut hooks = Hooks {
            on_round: &on_round,
            after_commit: &after_commit,
            controls: Some(controls),
            stopped: None,
        };
        let waits = waits_of(chain);
        let (_, ended) = run::run_from(
            &mut pipeline,
            (state, seeded),
            clock,
            (waits, Some(&live)),
            self.cancel,
            &mut hooks,
        )
        .await;
        match ended {
            Ok(Ended::Paused(_)) => RoundsEnd::Paused,
            Ok(Ended::Stopped) => match hooks.stopped.take() {
                Some(reply) => RoundsEnd::Stopped(reply),
                None => RoundsEnd::End(TaskEnd::Defect("stopped with no request".to_owned())),
            },
            Ok(ended) => RoundsEnd::End(TaskEnd::Ended(ended)),
            Err(error) => RoundsEnd::End(TaskEnd::Defect(format!(
                "deployment {}: {error}",
                deployment.dep
            ))),
        }
    }
}

/// The deployment's exporter when `[snapshots.export]` is configured, its manifest and pointer read (STATE.md 8.2);
/// none when its store or signer does not load (the export then waits for the next start, with an alert).
pub(crate) async fn exporting_for(
    export: Option<&Arc<ExportSetup>>,
    chain: &ChainConfig,
    dep: i16,
    pool: &PgPool,
) -> Option<Arc<Exporting>> {
    let setup = export?;
    let loaded = async {
        let objects =
            Objects::of(&setup.config.bucket, setup.aws.as_ref()).map_err(|e| e.to_string())?;
        let signer = Signer::of(&setup.config.kms_key, setup.aws.as_ref())
            .await
            .map_err(|e| e.to_string())?;
        let at =
            parse_export_at(&setup.config.at).ok_or_else(|| "snapshots.export.at".to_owned())?;
        Ok::<_, String>((objects, signer, u64::from(at)))
    };
    let (objects, signer, at) = match loaded.await {
        Ok(loaded) => loaded,
        Err(error) => {
            tracing::error!(
                error,
                alert = "export_failed",
                "the export's store or signer does not load"
            );
            return None;
        }
    };
    let exporter = Exporter {
        objects,
        signer,
        config: setup.config.clone(),
        chain: chain.clone(),
        dep,
        pool: pool.clone(),
        daily: std::sync::Mutex::new(Daily::default()),
    };
    if let Err(error) = exporter.refresh().await {
        tracing::warn!(%error, "the export's manifest and pointer did not read: the first export reads them again");
    }
    Some(Arc::new(Exporting {
        exporter,
        busy: Arc::new(tokio::sync::Mutex::new(())),
        at,
    }))
}

/// The publisher a started deployment is served with (SYNC.md 7.3): the one held, a former follower's, or the writer's
/// own when the deployment is started again in the same process (an unpause), when its state was kept, else a new one,
/// the held one's streams closed with 4410 first.
fn publisher_for(
    share: &TaskShare,
    (view, state): (PublishedView, &DeploymentState),
    kept: bool,
    window_secs: u32,
) -> Arc<Publisher> {
    let held = share
        .shared
        .registry
        .get(&share.path)
        .map(|served| Arc::clone(&served.publisher));
    Publisher::at_start(held, (view, state), kept, u64::from(window_secs))
}

/// Serves a started deployment's reads (API.md 1.3).
fn register(
    share: &TaskShare,
    chain: &ChainConfig,
    deployment: &Deployment,
    publisher: &Arc<Publisher>,
    providers: Option<Arc<dyn ProvidersHealth>>,
) {
    share.shared.registry.insert(Served {
        target: Target {
            dep: deployment.dep,
            chain_id: deployment.config.chain_id,
            book: deployment.config.book,
            book_start: deployment.book_start,
        },
        path: share.path.clone(),
        chain: chain.clone(),
        publisher: Arc::clone(publisher),
        providers,
        snapshot: std::sync::Mutex::new(None),
    });
}

/// The waits of a chain's pipeline task (`fetch.poll_ms`, `max_disagreement_secs`).
fn waits_of(chain: &ChainConfig) -> Waits {
    Waits {
        poll: crate::pipeline::round::poll(chain.poll_ms()),
        max_disagreement_secs: u64::from(chain.max_disagreement_secs),
    }
}

/// The view of a started deployment at its cursor.
fn view_of(
    deployment: &Deployment,
    state: &DeploymentState,
    status: CursorStatus,
) -> PublishedView {
    let cursor = state.book().cursor();
    PublishedView {
        generation: deployment.generation,
        block: cursor.block,
        hash: cursor.hash,
        time: cursor.time,
        finalized_block: cursor.finalized_block,
        status,
        chain_head: cursor.block,
    }
}

#[cfg(test)]
#[path = "task_tests.rs"]
mod tests;
