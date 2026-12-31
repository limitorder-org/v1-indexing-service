//! One process of an instance (SYNC.md 1, 7.2, 7.5, 7.6, 7.8): it serves the API from the start, follows the writer until
//! it gets the lock (SYNC.md 7.5), claiming and preparing a planned handover it finds (7.8), then is the writer (7.2),
//! until its stop or its deposition.

use sqlx::PgPool;
use sqlx::postgres::PgConnectOptions;
use std::sync::{Arc, RwLock};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::api::limit::RateLimiter;
use crate::api::server;
use crate::api::state::{ApiState, Liveness, Registry, Role};
use crate::clock::SystemClock;
use crate::config::Config;
use crate::handover::successor::Successor;
use crate::shutdown::Shutdown;
use crate::store::StoreError;
use crate::{follow, leader, writer};

/// Runs the process: the API on `listener`, the follower, then the writer role, until it is stopped or deposed (a
/// planned stop hands the writer role over first, SYNC.md 7.8). `endpoint` is the address its followers
/// reach it at as the writer; `version` the release it is, which its API reports (API.md 2.1).
pub async fn run(
    config: Arc<Config>,
    version: String,
    (pool, options): (PgPool, PgConnectOptions),
    (endpoint, listener): (String, TcpListener),
    shutdown: impl Into<Shutdown>,
) -> Result<writer::Exit, StoreError> {
    let shutdown = shutdown.into();
    let shared = writer::Shared {
        registry: Arc::new(Registry::default()),
        liveness: Arc::new(Liveness::default()),
        clock: Arc::new(SystemClock),
        role: Arc::new(RwLock::new(Role::Follower)),
        controls: Arc::default(),
        streams: Arc::default(),
    };
    // SYNC.md 7.6: the API serves until the process ends, after a writer's stop has closed its streams
    let end = CancellationToken::new();
    let api = api_state(&config, &pool, &shared, &end, version);
    let server = tokio::spawn(server::serve(listener, server::router(api), end.clone()));
    let exit =
        follow_then_write(config, pool, options, (&endpoint, shared), shutdown.clone()).await;
    shutdown.stop_now();
    end.cancel();
    match server.await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => tracing::error!(%error, "the API server failed"),
        Err(join) => tracing::error!(%join, "the API server's task failed"),
    }
    exit
}

/// The follower's side of a process until the lock (SYNC.md 7.5, 7.8): the writer's row read, the deployments
/// followed, a planned handover claimed and prepared.
struct Following {
    following: Arc<follow::Following>,
    successor: Arc<Successor>,
    tokens: [CancellationToken; 3],
    tasks: (
        tokio::task::JoinHandle<()>,
        tokio::task::JoinHandle<Result<(), follow::FollowError>>,
        tokio::task::JoinHandle<()>,
    ),
}

impl Following {
    /// Stops what follows, but the deployments' following when `keep` holds (a successor's start stops it); waits for
    /// the follower's end then.
    async fn stop(self, keep: bool) -> tokio::task::JoinHandle<Result<(), follow::FollowError>> {
        let [rows, follow, successor] = self.tokens;
        rows.cancel();
        successor.cancel();
        let (rows_task, mut following, successor_task) = self.tasks;
        for task in [rows_task, successor_task] {
            if let Err(join) = task.await {
                tracing::error!(%join, "a follower's task failed");
            }
        }
        if !keep {
            follow.cancel();
            if let Err(join) = (&mut following).await {
                tracing::error!(%join, "the follower's task failed");
            }
        }
        following
    }
}

/// The follower's side started: the writer's row read, the deployments followed, the successor's side watching for a
/// planned handover; the lock is waited for queued while it prepares one.
fn start_following(
    (config, pool, client): (&Arc<Config>, &PgPool, reqwest::Client),
    (endpoint, shared): (&str, &writer::Shared),
    (shutdown, queued): (&Shutdown, watch::Sender<bool>),
) -> Following {
    let asked = shutdown.asked();
    let following = Arc::new(follow::Following::default());
    let tokens = [
        asked.child_token(),
        asked.child_token(),
        asked.child_token(), // the successor's: a leaving one goes on with what it claimed (SYNC.md 7.6)
    ];
    let rows = tokio::spawn(follow::read_rows(
        pool.clone(),
        config.service.instance.clone(),
        Arc::clone(&following),
        tokens[0].clone(),
    ));
    let follower = follow::Follower {
        pool: pool.clone(),
        config: Arc::clone(config),
        shared: shared.clone(),
        client,
        following: Arc::clone(&following),
    };
    let follow = tokio::spawn(follow::run(follower, tokens[1].clone()));
    let successor = Arc::new(Successor::new(
        (Arc::clone(config), pool.clone()),
        (Arc::clone(&shared.registry), Arc::clone(&following)),
        endpoint.to_owned(),
        (queued, shutdown.leaving().clone()),
    ));
    let watching = tokio::spawn(Arc::clone(&successor).run(tokens[2].clone()));
    Following {
        following,
        successor,
        tokens,
        tasks: (rows, follow, watching),
    }
}

/// SYNC.md 7.2, 7.5, 7.7, 7.8: a follower until the lock is granted, then the writer; a follower of a writer of another
/// reducer version never takes the lock, and waits for its shutdown. A planned handover's successor waits for the lock
/// queued, and takes over with what it prepared.
pub async fn follow_then_write(
    config: Arc<Config>,
    pool: sqlx::PgPool,
    options: sqlx::postgres::PgConnectOptions,
    (endpoint, shared): (&str, writer::Shared),
    shutdown: Shutdown,
) -> Result<writer::Exit, StoreError> {
    let asked = shutdown.asked().clone();
    let (queued, queue) = watch::channel(false);
    // the follower's HTTP client, its connections and reads bounded (SYNC.md 7.5)
    let client = follow::client()
        .map_err(|error| StoreError::Column("follower HTTP client", error.to_string()))?;
    let mut side = start_following(
        (&config, &pool, client),
        (endpoint, &shared),
        (&shutdown, queued),
    );
    let instance = config.service.instance.clone();
    let lock = tokio::select! {
        lock = leader::Lock::acquire_or_queue(&options, &instance, &asked, queue) => lock,
        ended = &mut side.tasks.1 => {
            if let Ok(Err(refused)) = ended {
                tracing::error!(%refused, "not following and never taking over");
                shared.liveness.refuse(refused.to_string());
                asked.cancelled().await;
            }
            // the follower's task has ended, and is not awaited again
            drop(side.stop(true).await);
            return Ok(writer::Exit::Shutdown);
        }
    };
    let prepared = match &lock {
        Ok(Some(_)) => side.successor.take(),
        Ok(None) | Err(_) => None,
    };
    let following = Arc::clone(&side.following);
    let mut follower = side.stop(prepared.is_some()).await;
    let Some(lock) = lock? else {
        return Ok(writer::Exit::Shutdown);
    };
    let takeover = writer::Takeover {
        following: prepared.is_some().then_some(following),
        prepared,
    };
    let exit =
        writer::run_locked(config, pool, lock, (endpoint, shared), (shutdown, takeover)).await;
    asked.cancel();
    if !follower.is_finished()
        && let Err(join) = (&mut follower).await
    {
        tracing::error!(%join, "the follower's task failed");
    }
    exit
}

/// What the API serves from (API.md 1.3, 2): the writer's registry, liveness, clock and role, and the process's version.
fn api_state(
    config: &Config,
    pool: &sqlx::PgPool,
    shared: &writer::Shared,
    cancel: &CancellationToken,
    version: String,
) -> Arc<ApiState> {
    Arc::new(ApiState {
        pool: pool.clone(),
        registry: Arc::clone(&shared.registry),
        api_key: config.service.api_key.clone(),
        role: Arc::clone(&shared.role),
        liveness: Arc::clone(&shared.liveness),
        clock: Arc::clone(&shared.clock),
        chains: config.chains.clone(),
        cancel: cancel.clone(),
        streams: Arc::clone(&shared.streams),
        max_streams: usize::try_from(config.service.max_stream_connections).unwrap_or(usize::MAX),
        limiter: RateLimiter::new(config.service.rate_per_sec),
        version,
        instance: config.service.instance.clone(),
    })
}
