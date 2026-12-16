//! The writer role (SYNC.md 1, 7.2, 7.6, 7.8): once the advisory lock is granted, the `instance_writer` row and its
//! heartbeat, then one task per deployment, which starts it (7.3) and runs its rounds; each deployment's failure or
//! pause leaves the others running. The process stops its pipelines and exits with code 3 when the lock's connection
//! drops, its heartbeat or a commit finds a newer epoch, or the command executor ends the role (a fencing failure, a
//! write of unknown outcome, 7.4); with `reducer_mismatch` when a deployment was written by another reducer version
//! (7.7); and with 0 after a shutdown, each pipeline stopped between two rounds, its streams closed once they sent what
//! it published, and the lock released (7.6). A planned stop (`SIGTERM`) hands over first (7.8): the announcement, the
//! wait for a prepared successor while the pipelines go on, the stop at a block boundary. A writer that takes over
//! from a planned handover starts with what its successor's side prepared: providers, head triggers, inputs, the
//! export's clients, the months whose partitions exist.

use sqlx::PgPool;
use sqlx::postgres::PgConnectOptions;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::time::Duration;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::api::state::{Liveness, Registry, paths};
use crate::clock::{Clock, SystemClock};
use crate::config::{ChainConfig, Config};
use crate::follow::Following;
use crate::handover::ChainTakeover;
use crate::handover::Prepared;
use crate::handover::writer::{Handed, Writer as HandOver};
use crate::leader::{self, Lock};
use crate::pipeline::run::Ended;
use crate::rpc::agree::{Pool, Settings};
use crate::rpc::{HttpTransport, Provider};
use crate::shutdown::Shutdown;
use crate::store::{StoreError, writer};
use crate::task::{ExportSetup, TaskEnd, TaskShare, deployment_task};

/// How the writer role ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Exit {
    /// A shutdown: every pipeline stopped, the lock released (exit code 0).
    Shutdown,
    /// No longer the writer, or unable to tell: the lock's connection dropped, a newer epoch was found, or a command's
    /// write of unknown outcome (SYNC.md 7.4) leaves it to the writer that takes over (exit code 3).
    Deposed,
    /// A deployment's state was written by another reducer version (SYNC.md 7.7).
    ReducerMismatch(String),
    /// A defect of a deployment's journal or of a publish after a commit: the process restarts from the database.
    Defect(String),
}

/// How often the lock's connection is checked.
const LOCK_CHECK: Duration = Duration::from_secs(1);

/// The providers of `chain`, each over HTTP with the client's 30 s timeout (SYNC.md 2.5, 3.1).
pub fn providers(
    chain: &ChainConfig,
    client: &reqwest::Client,
) -> Result<Pool<HttpTransport>, String> {
    let providers = chain
        .rpc_http
        .iter()
        .enumerate()
        .map(|(index, url)| {
            // the URL is a secret: only the provider's index is named (CONFIG.md 1)
            let url = url
                .parse::<reqwest::Url>()
                .map_err(|_| format!("rpc_http[{index}] is not a URL"))?;
            Ok(Provider::new(
                index,
                HttpTransport::new(client.clone(), url),
            ))
        })
        .collect::<Result<Vec<_>, String>>()?;
    Ok(
        Pool::new(providers, Settings::of(chain), Arc::new(SystemClock))
            .labeled(&crate::metrics::chain(chain.chain_id)),
    )
}

/// What the writer shares with the API (API.md 1.3, 2.2): the deployments it serves and its liveness.
#[derive(Clone)]
pub struct Shared {
    /// The deployments served, registered as each starts.
    pub registry: Arc<Registry>,
    /// `/v1/live`'s inputs.
    pub liveness: Arc<Liveness>,
    /// The wall clock.
    pub clock: Arc<dyn Clock>,
    /// The process's role: a follower until the lock is granted (SYNC.md 7.2).
    pub role: Arc<std::sync::RwLock<crate::api::state::Role>>,
    /// The started deployments, as the command executor reaches them (SYNC.md 7.4).
    pub controls: Arc<crate::pipeline::control::Controls>,
    /// The API's streams, which a stopping writer closes after its last publish (SYNC.md 7.6).
    pub streams: Arc<crate::api::state::Streams>,
}

/// Runs the writer role until it is deposed, a deployment refuses this reducer version, or `cancel` fires.
pub async fn run(
    config: Arc<Config>,
    pool: PgPool,
    options: PgConnectOptions,
    (endpoint, shared): (&str, Shared),
    cancel: CancellationToken,
) -> Result<Exit, StoreError> {
    let instance = config.service.instance.clone();
    let Some(lock) = Lock::acquire(&options, &instance, &cancel).await? else {
        return Ok(Exit::Shutdown);
    };
    run_locked(
        config,
        pool,
        lock,
        (endpoint, shared),
        (Shutdown::at_once(cancel), Takeover::default()),
    )
    .await
}

/// What a takeover brings beside the lock: what a planned handover's successor prepared (SYNC.md 7.8), and the
/// follower whose following of each deployment its start stops.
#[derive(Default)]
pub struct Takeover {
    /// What this process prepared as a planned handover's successor.
    pub prepared: Option<Prepared>,
    /// The follower, still following the deployments a successor prepared.
    pub following: Option<Arc<Following>>,
}

/// Runs the writer role with the lock granted (SYNC.md 7.2 steps 1 to 5), until it is deposed, a deployment refuses
/// this reducer version, or it is stopped: a planned stop hands over first (7.8), with `service.handover_wait_ms`
/// above 0.
pub async fn run_locked(
    config: Arc<Config>,
    pool: PgPool,
    mut lock: Lock,
    (endpoint, shared): (&str, Shared),
    (shutdown, mut takeover): (Shutdown, Takeover),
) -> Result<Exit, StoreError> {
    let instance = config.service.instance.clone();
    let from = takeover.prepared.as_ref().map(|prepared| prepared.epoch);
    tracing::info!(instance, handover = from, step = "granted", "handover");
    *shared
        .role
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = crate::api::state::Role::Writer;
    let epoch = writer::register(&mut *pool.acquire().await?, &instance, endpoint).await?;
    tracing::info!(
        instance,
        epoch,
        handover = from,
        step = "registered",
        "handover"
    );
    if let Some(from) = from {
        spawn_taken(&pool, (&instance, from), endpoint);
    }
    crate::metrics::zero::instance();
    // the pipelines stop when the role ends, not at the stop's request: a planned stop hands over first (SYNC.md 7.8)
    let tasks = CancellationToken::new();
    let mut set: JoinSet<TaskEnd> = JoinSet::new();
    spawn_heartbeat(&mut set, (&pool, &instance, epoch), &tasks);
    spawn_counted(&mut set, (&pool, &instance, epoch), &tasks);
    // SCHEMA.md 5: a new writer starts with no month remembered, but those a successor found complete
    let months = Arc::new(crate::store::partitions::Months::default());
    if let Some(prepared) = &takeover.prepared {
        months.remember(&prepared.months);
    }
    let idle = Arc::new(AtomicBool::new(false));
    spawn_executor(
        &mut set,
        (&config, &pool, &shared),
        (&instance, epoch, &months),
        (&idle, &tasks),
    );
    let export = match takeover.prepared.as_mut().and_then(|p| p.export.take()) {
        Some(export) => export,
        None => export_setup(&config).await,
    };
    let share = (shared.clone(), export, Arc::clone(&months));
    spawn_deployments(&mut set, (&config, &pool), share, &mut takeover, &tasks)?;
    let handing = (config.service.handover_wait_ms > 0).then(|| HandOver {
        pool: &pool,
        instance: &instance,
        epoch,
        wait: Duration::from_millis(u64::from(config.service.handover_wait_ms)),
        streams: &shared.streams,
        registry: &shared.registry,
        executor_idle: &idle,
    });
    let exit = supervise(&mut lock, &mut set, &shutdown, handing).await;
    // SYNC.md 9: the stop's steps name the handover this writer announced, its executor idle from then on
    let handover = idle
        .load(std::sync::atomic::Ordering::Acquire)
        .then_some(epoch);
    let role = (instance.as_str(), epoch, handover);
    // SYNC.md 7.6: a release of the commands that fails still closes the streams before the lock goes; its error after
    let stopped = stop(&pool, role, (exit.clone(), &tasks, &mut set)).await;
    for served in shared.registry.all() {
        let block = served.publisher.view().block;
        tracing::info!(
            chain = served.target.chain_id,
            block,
            epoch,
            handover,
            step = "stopped",
            "handover"
        );
    }
    if exit != Exit::Deposed {
        close_streams(&shared.streams, (&instance, epoch)).await;
        lock.release().await?;
        tracing::info!(instance, epoch, handover, step = "released", "handover");
    }
    stopped?;
    Ok(exit)
}

/// SYNC.md 7.2 step 2: a planned handover's successor marks its row taken, beside the next steps.
fn spawn_taken(pool: &PgPool, (instance, from): (&str, i64), me: &str) {
    let (pool, instance, me) = (pool.clone(), instance.to_owned(), me.to_owned());
    tokio::spawn(async move {
        let taken = async {
            let mut conn = pool.acquire().await?;
            crate::store::handovers::taken(&mut conn, (&instance, from), &me).await
        };
        if let Err(error) = taken.await {
            tracing::warn!(handover = from, %error, "handover: the row could not be marked taken");
        }
    });
}

/// The planned handovers before this writer's epoch counted (SYNC.md 9), a task beside the pipelines whose end ends
/// nothing.
fn spawn_counted(
    set: &mut JoinSet<TaskEnd>,
    (pool, instance, epoch): (&PgPool, &str, i64),
    tasks: &CancellationToken,
) {
    let (pool, instance, tasks) = (pool.clone(), instance.to_owned(), tasks.clone());
    set.spawn(async move {
        crate::handover::count_planned(&pool, (&instance, epoch), &tasks).await;
        TaskEnd::Cancelled
    });
}

/// The heartbeat (SYNC.md 7.4, "Without a writer"), a task beside the pipelines; a newer epoch ends the role.
fn spawn_heartbeat(
    set: &mut JoinSet<TaskEnd>,
    (pool, instance, epoch): (&PgPool, &str, i64),
    tasks: &CancellationToken,
) {
    let (pool, instance, tasks) = (pool.clone(), instance.to_owned(), tasks.clone());
    set.spawn(async move {
        match leader::heartbeat(&pool, &instance, epoch, &tasks).await {
            Ok(()) => TaskEnd::Cancelled,
            Err(error) => {
                tracing::error!(%error, "heartbeat fenced");
                TaskEnd::Ended(Ended::Fenced)
            }
        }
    });
}

/// One task per deployment (SYNC.md 1), each with the providers, head trigger and inputs a successor prepared for it
/// when it did (7.8).
fn spawn_deployments(
    set: &mut JoinSet<TaskEnd>,
    (config, pool): (&Arc<Config>, &PgPool),
    (shared, export, months): (
        Shared,
        Option<Arc<ExportSetup>>,
        Arc<crate::store::partitions::Months>,
    ),
    takeover: &mut Takeover,
    tasks: &CancellationToken,
) -> Result<(), StoreError> {
    let client = reqwest::Client::new();
    let tried = Arc::new(AtomicUsize::new(0));
    shared.liveness.begin_takeover(
        shared.clock.unix_now(),
        u64::from(config.service.takeover_grace_secs),
        config.chains.len(),
    );
    if config.chains.is_empty() {
        shared.liveness.loaded();
    }
    for (chain, path) in config.chains.iter().zip(paths(&config.chains)) {
        let prepared = takeover
            .prepared
            .as_mut()
            .and_then(|prepared| prepared.chains.remove(&path));
        let rpc = match &prepared {
            Some(prepared) => Arc::clone(&prepared.rpc),
            None => Arc::new(
                providers(chain, &client)
                    .map_err(|error| StoreError::Column("rpc_http", error.to_string()))?,
            ),
        };
        let share = TaskShare {
            shared: shared.clone(),
            path,
            tried: Arc::clone(&tried),
            total: config.chains.len(),
            export: export.clone(),
            months: Arc::clone(&months),
        };
        let following = takeover.prepared.as_ref().and(takeover.following.clone());
        set.spawn(deployment_task(
            pool.clone(),
            rpc,
            (chain.clone(), share),
            config.service.events_window_secs,
            tasks.clone(),
            ChainTakeover {
                handover: takeover.prepared.as_ref().map(|prepared| prepared.epoch),
                prepared,
                following,
            },
        ));
    }
    Ok(())
}

/// The role's end: the pipelines stopped (at once when deposed: a commit whose outcome it is still reading is the next
/// writer's to find, SYNC.md 6.2, 7.3), and after a stop the commands it runs released for the next writer (7.6).
async fn stop(
    pool: &PgPool,
    (instance, epoch, handover): (&str, i64, Option<i64>),
    (exit, tasks, set): (Exit, &CancellationToken, &mut JoinSet<TaskEnd>),
) -> Result<(), StoreError> {
    tracing::info!(instance, epoch, handover, step = "stopping", "handover");
    tasks.cancel();
    if exit == Exit::Deposed {
        set.abort_all();
    }
    while set.join_next().await.is_some() {}
    if exit == Exit::Shutdown {
        let released =
            crate::store::commands::release(&mut *pool.acquire().await?, instance, epoch).await?;
        tracing::info!(released, "commands released");
    }
    Ok(())
}

/// How long a stopping writer waits for its streams' closes to be sent (SYNC.md 7.6).
pub const CLOSES_WITHIN: Duration = Duration::from_secs(1);

/// SYNC.md 7.6: every stream closed with 1012 once it has sent every message published before, new ones refused, and
/// the closes sent (at most [`CLOSES_WITHIN`]) before the lock is free: a follower that takes over then holds every
/// block published.
async fn close_streams(streams: &crate::api::state::Streams, (instance, epoch): (&str, i64)) {
    streams.close_all(true);
    if !streams.closed(CLOSES_WITHIN).await {
        tracing::warn!(
            instance,
            epoch,
            open = streams.open(),
            "streams still open after their closes were asked"
        );
    }
}

/// The command executor (SYNC.md 7.4), a task beside the pipelines; a fencing failure of it, or a write of its whose
/// outcome is unknown, ends the role.
fn spawn_executor(
    set: &mut JoinSet<TaskEnd>,
    (config, pool, shared): (&Arc<Config>, &PgPool, &Shared),
    (instance, epoch, months): (&str, i64, &Arc<crate::store::partitions::Months>),
    (idle, tasks): (&Arc<AtomicBool>, &CancellationToken),
) {
    let executor = Arc::new(crate::commands::executor::Executor {
        pool: pool.clone(),
        config: Arc::clone(config),
        instance: instance.to_owned(),
        epoch,
        controls: Arc::clone(&shared.controls),
        liveness: Arc::clone(&shared.liveness),
        clock: Arc::clone(&shared.clock),
        months: Arc::clone(months),
        idle: Arc::clone(idle),
    });
    let tasks = tasks.clone();
    set.spawn(async move {
        let (epoch, instance) = (executor.epoch, executor.instance.clone());
        match crate::commands::executor::run(executor, tasks).await {
            Ok(()) => TaskEnd::Cancelled,
            Err(error) => {
                tracing::error!(%error, epoch, instance, "command executor: the writer role ends");
                TaskEnd::Ended(Ended::Fenced)
            }
        }
    });
}

/// `[snapshots.export]` with the AWS configuration its S3 and KMS clients use: none for a local stand-in of both
/// (a `fault-injection` build's), loaded once otherwise.
pub(crate) async fn export_setup(config: &Config) -> Option<Arc<ExportSetup>> {
    let export = config.snapshots.export.clone()?;
    let local = export.bucket.starts_with("file://") && export.kms_key.starts_with("file://");
    let aws = if local {
        None
    } else {
        Some(
            aws_config::defaults(aws_config::BehaviorVersion::latest())
                .load()
                .await,
        )
    };
    Some(Arc::new(ExportSetup {
        config: export,
        aws,
    }))
}

/// Waits for the end: a stop, a lost lock, or a task that ends the role. A planned stop hands over first when
/// `handing` is given (SYNC.md 7.8), unless a stop at once comes before or meanwhile (7.6).
async fn supervise(
    lock: &mut Lock,
    set: &mut JoinSet<TaskEnd>,
    shutdown: &Shutdown,
    handing: Option<HandOver<'_>>,
) -> Exit {
    let mut check = tokio::time::interval(LOCK_CHECK);
    loop {
        tokio::select! {
            () = shutdown.asked().cancelled() => break,
            _ = check.tick() => if let Some(exit) = checked(lock).await { return exit },
            Some(joined) = set.join_next() => if let Some(exit) = ended(joined) { return exit },
        }
    }
    let Some(handing) = handing.filter(|_| !shutdown.is_now()) else {
        return Exit::Shutdown;
    };
    let hand_over = handing.hand_over();
    let mut hand_over = std::pin::pin!(hand_over);
    loop {
        tokio::select! {
            () = shutdown.now().cancelled() => return Exit::Shutdown,
            // the next writer counts the handover (SYNC.md 9): this process's metrics are not scraped again
            handed = &mut hand_over => return exit_after(handed),
            _ = check.tick() => if let Some(exit) = checked(lock).await { return exit },
            Some(joined) = set.join_next() => if let Some(exit) = ended(joined) { return exit },
        }
    }
}

/// The role's end after the writer's part of a planned handover (SYNC.md 7.8, the writer's step 1): an announcement
/// that found another writer's epoch deposes it (exit code 3); any other end is a stop (7.6).
fn exit_after(handed: Handed) -> Exit {
    match handed {
        Handed::Fenced => Exit::Deposed,
        Handed::Ready | Handed::NotReady | Handed::Unclaimed | Handed::Failed => Exit::Shutdown,
    }
}

/// The lock's connection checked: deposed when it no longer answers (SYNC.md 7.2).
async fn checked(lock: &mut Lock) -> Option<Exit> {
    match lock.check().await {
        Ok(()) => None,
        Err(error) => {
            tracing::error!(%error, "writer lock lost");
            Some(Exit::Deposed)
        }
    }
}

/// What a task's end means for the role: none when it goes on.
fn ended(joined: Result<TaskEnd, tokio::task::JoinError>) -> Option<Exit> {
    match joined {
        Ok(TaskEnd::Ended(Ended::Fenced)) => Some(Exit::Deposed),
        Ok(TaskEnd::ReducerMismatch(message)) => Some(Exit::ReducerMismatch(message)),
        Ok(TaskEnd::Defect(message)) => Some(Exit::Defect(message)),
        Ok(
            TaskEnd::Ended(Ended::Paused(_) | Ended::Cancelled | Ended::Stopped)
            | TaskEnd::Cancelled,
        ) => None,
        // a task's panic is a defect: the process stops and restarts from the database
        Err(join) => std::panic::resume_unwind(join.into_panic()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Spec: SYNC 7.8 (the writer's step 1: an announcement that inserts no row finds the writer no longer the writer,
    /// exit code 3; any other end of the handover stops it by 7.6, exit code 0)
    #[test]
    fn a_fenced_announcement_deposes_the_writer() {
        assert_eq!(exit_after(Handed::Fenced), Exit::Deposed);
        for handed in [
            Handed::Ready,
            Handed::NotReady,
            Handed::Unclaimed,
            Handed::Failed,
        ] {
            assert_eq!(exit_after(handed), Exit::Shutdown, "{handed:?}");
        }
    }
}
