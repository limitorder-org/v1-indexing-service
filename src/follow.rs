//! The follower (SYNC.md 7.5, 7.7, 7.8): until it gets the lock, a process holds each deployment's state by following
//! the writer. It reads `instance_writer.endpoint` (every second until there is one), refuses a writer of another
//! reducer version or rebuild epoch (7.7), loads each deployment's snapshot (`/snapshot`) with the status the writer
//! last wrote and subscribes to its stream from the snapshot's block, applying every message through its own publisher
//! as the writer applied it, the hashes checked, and each heartbeat's head and status. A dropped stream resumes from
//! its last applied block at the endpoint the writer's row names then, at once after a close with 1012 and a second
//! later otherwise; a hash mismatch, a `4410 reload_snapshot`, a message over the limit or a second failed read at one
//! block reloads the snapshot, closing its own streams with 4410 first (stream.rs). A deployment the writer answers
//! with `503 syncing`, or with `404 not_found` (one it does not serve: a release adds its chain), is asked again every
//! 10 s; a snapshot answered any other way, `503 busy` among them, is a failed load, asked again a second later. Every
//! message from the writer, and every answer about a deployment not live there yet, is a report for `/v1/live`. What it
//! shares with a planned handover's successor (SYNC.md 7.8) is [`Following`]: the writer's row with its handover, read
//! every second and at once after a close with 1012, which deployments' streams are up, whether every deployment is
//! loaded, and a stop of each deployment's following, which a takeover makes one at a time.

use alloy_primitives::B256;
use olobook_core::state::DeploymentState;
use sqlx::PgPool;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use tokio::sync::{Notify, watch};
use tokio_util::sync::CancellationToken;

use crate::api::meta::Target;
use crate::api::state::{Registry, Served, paths};
use crate::config::{ChainConfig, Config};
use crate::store::cursor::CursorStatus;
use crate::store::deployments::{self, Stored};
use crate::store::handovers::WriterRow;
use crate::view::{PublishedView, Publisher};
use crate::writer::Shared;
use stream::{Session, resume_after, session};

mod stream;

/// SYNC.md 7.5: the writer's row is read again every second, a syncing deployment asked again every 10 s.
const ENDPOINT_EVERY: Duration = Duration::from_secs(1);
const SYNCING_EVERY: Duration = Duration::from_secs(10);
/// The wait before a dropped stream or a failed load is tried again.
const RETRY: Duration = Duration::from_secs(1);
/// How long a connection to the writer, its stream's or a request's, may take to open (CONTRIBUTING.md R24).
pub const CONNECT_WITHIN: Duration = Duration::from_secs(5);
/// How long a request to the writer may wait for a part of its answer: a snapshot's body comes in many.
pub const READ_WITHIN: Duration = Duration::from_secs(30);

/// The HTTP client a follower reaches the writer with: its connections and every read bounded. An error when it cannot
/// be built: with no TLS crypto provider installed (the binary installs one before it runs a process).
pub fn client() -> Result<reqwest::Client, reqwest::Error> {
    reqwest::Client::builder()
        .connect_timeout(CONNECT_WITHIN)
        .read_timeout(READ_WITHIN)
        .build()
}

/// Why the follower stopped.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum FollowError {
    /// The writer runs another reducer version or rebuild epoch: never follow, never take over (SYNC.md 7.7).
    #[error("reducer_mismatch: {0}")]
    ReducerMismatch(String),
}

/// What the follower needs.
#[derive(Clone)]
pub struct Follower {
    /// The database (the writer's row, nothing else).
    pub pool: PgPool,
    /// The service's config.
    pub config: Arc<Config>,
    /// What it shares with the API.
    pub shared: Shared,
    /// The HTTP client to the writer.
    pub client: reqwest::Client,
    /// What it shares with the successor's side and the takeover: the writer's row, its streams (SYNC.md 7.8).
    pub following: Arc<Following>,
}

/// What a process's follower shares (SYNC.md 7.5, 7.8): the writer's row as last read, every second and at once after a
/// close with 1012; the deployments whose stream from the writer is up; whether every deployment it can follow is
/// loaded; and a stop of each deployment's following, which a successor's takeover makes one deployment at a time.
#[derive(Debug)]
pub struct Following {
    rows: watch::Sender<Option<WriterRow>>,
    read_now: Notify,
    up: Mutex<BTreeSet<String>>,
    loaded: AtomicBool,
    stops: Mutex<BTreeMap<String, Stop>>,
}

/// One deployment's following: its stop, and whether it has ended.
#[derive(Debug)]
struct Stop {
    token: CancellationToken,
    ended: watch::Receiver<bool>,
}

impl Default for Following {
    fn default() -> Self {
        Self {
            rows: watch::channel(None).0,
            read_now: Notify::new(),
            up: Mutex::default(),
            loaded: AtomicBool::new(false),
            stops: Mutex::default(),
        }
    }
}

/// How often a takeover looks whether the state it follows reached the cursor (SYNC.md 7.8, the successor's step 4).
const CAUGHT_UP_EVERY: Duration = Duration::from_millis(10);

impl Following {
    /// The writer's row, as it is read: a change at every read.
    pub fn rows(&self) -> watch::Receiver<Option<WriterRow>> {
        self.rows.subscribe()
    }

    /// Whether the stream of the deployment at `path` from the writer is up.
    pub fn up(&self, path: &str) -> bool {
        self.up
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains(path)
    }

    /// Whether every deployment the follower can follow has loaded the writer's snapshot (SYNC.md 7.8: the claim).
    pub fn loaded(&self) -> bool {
        self.loaded.load(Ordering::Acquire)
    }

    /// Marks the stream of the deployment at `path` from the writer up or down.
    pub(crate) fn set_up(&self, path: &str, up: bool) {
        let mut paths = self.up.lock().unwrap_or_else(PoisonError::into_inner);
        if up {
            paths.insert(path.to_owned());
        } else {
            paths.remove(path);
        }
    }

    /// Stops the following of the deployment at `path` and waits until it has ended: it applies nothing from then on.
    /// Its task drops what it was doing at its next poll, whatever it awaited (a connect, a snapshot's body), so the
    /// wait is that poll's (SYNC.md 7.8, the successor's step 4).
    pub async fn stop(&self, path: &str) {
        let stop = self
            .stops
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(path);
        if let Some(mut stop) = stop {
            stop.token.cancel();
            drop(stop.ended.wait_for(|ended| *ended).await);
        }
    }

    /// The stop of the following of the deployment at `path`, a child of `cancel`, and the sender of its end.
    pub(crate) fn register(
        &self,
        path: &str,
        cancel: &CancellationToken,
    ) -> (CancellationToken, watch::Sender<bool>) {
        let (stop, (ended, receiver)) = (cancel.child_token(), watch::channel(false));
        self.stops
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(
                path.to_owned(),
                Stop {
                    token: stop.clone(),
                    ended: receiver,
                },
            );
        (stop, ended)
    }

    /// Waits until the state the follower holds of the deployment at `path` is at `(block, hash)` under `generation`,
    /// at most `within`; whether it is (SYNC.md 7.8, the successor's step 4).
    pub async fn caught_up(
        &self,
        registry: &Registry,
        path: &str,
        ((block, hash), generation): ((u64, B256), i64),
        within: Duration,
    ) -> bool {
        let deadline = tokio::time::Instant::now().checked_add(within);
        loop {
            let at = registry.get(path).is_some_and(|served| {
                let view = served.publisher.view();
                (view.block, view.hash, view.generation) == (block, hash, generation)
            });
            if at {
                return true;
            }
            if deadline.is_some_and(|deadline| tokio::time::Instant::now() >= deadline) {
                return false;
            }
            tokio::time::sleep(CAUGHT_UP_EVERY).await;
        }
    }
}

/// Reads the writer's row of `instance`, with its handover, every second and at once when a stream's close asks
/// (SYNC.md 7.5 step 1), until `cancel` fires.
pub async fn read_rows(
    pool: PgPool,
    instance: String,
    following: Arc<Following>,
    cancel: CancellationToken,
) {
    loop {
        let read = match pool.acquire().await {
            Ok(mut conn) => crate::store::handovers::writer_row(&mut conn, &instance).await,
            Err(error) => Err(error.into()),
        };
        match read {
            Ok(row) => {
                following.rows.send_replace(row);
            }
            Err(error) => tracing::warn!(%error, "follower: the writer's row could not be read"),
        }
        tokio::select! {
            () = cancel.cancelled() => return,
            () = following.read_now.notified() => {}
            () = tokio::time::sleep(ENDPOINT_EVERY) => {}
        }
    }
}

/// Why one load failed.
enum Load {
    /// The writer answered `503 syncing`, or `404 not_found`: it has no snapshot of the deployment yet.
    Syncing,
    /// Anything else, tried again.
    Failed(String),
}

/// An answer to a snapshot's request other than a success, told apart by its status and its code (API.md 1.5): `503
/// syncing`, the deployment not live; `404 not_found`, one the writer does not serve (a release adds its chain);
/// anything else a failed load, tried again after [`RETRY`] (SYNC.md 7.5), a `503 busy` among them (the view moved
/// during every attempt, 1.3), and a `404` without the code, which is not the API's (a proxy's).
async fn refused(response: reqwest::Response) -> Load {
    let status = response.status();
    let body = match response.bytes().await {
        Ok(bytes) => serde_json::from_slice::<serde_json::Value>(&bytes).map_err(|e| e.to_string()),
        Err(error) => Err(error.to_string()),
    };
    match body {
        Ok(body) => match (
            status.as_u16(),
            body.pointer("/error/code")
                .and_then(serde_json::Value::as_str),
        ) {
            (503, Some("syncing")) | (404, Some("not_found")) => Load::Syncing,
            (_, code) => Load::Failed(format!(
                "snapshot: HTTP {status} {}",
                code.unwrap_or("without a code")
            )),
        },
        Err(error) => Load::Failed(format!("snapshot: HTTP {status}: {error}")),
    }
}

impl Follower {
    fn request(&self, url: String) -> reqwest::RequestBuilder {
        let request = self.client.get(url);
        match &self.config.service.api_key {
            Some(key) => request.header("x-api-key", key),
            None => request,
        }
    }

    /// The writer's API base URL as the row was last read, waiting until a writer has registered (SYNC.md 7.5 step 1).
    async fn endpoint(&self, cancel: &CancellationToken) -> Option<String> {
        let mut rows = self.following.rows();
        tokio::select! {
            () = cancel.cancelled() => None,
            row = rows.wait_for(Option::is_some) => row.ok()?.as_ref().map(|row| row.endpoint.clone()),
        }
    }

    /// The deployment's row, and the status its writer last wrote with the cursor's block (`chain_cursor`, SYNC.md
    /// 7.5 step 2); none before the writer's first start of it, or when they do not read (an unknown status, say).
    async fn standing(&self, chain: &ChainConfig) -> Option<(Stored, (CursorStatus, u64))> {
        let found = async {
            let mut conn = self.pool.acquire().await?;
            let (chain_id, book) = (chain.chain_id, chain.book.address.0);
            let Some(stored) = deployments::find(&mut conn, chain_id, book).await? else {
                return Ok(None);
            };
            let cursor = crate::store::cursor::read(&mut conn, stored.row.dep).await?;
            Ok::<_, crate::store::StoreError>(cursor.map(|c| (stored, (c.status, c.block))))
        };
        match found.await {
            Ok(found) => found,
            Err(error) => {
                tracing::warn!(chain = chain.chain_id, %error, "follower: the deployment's row could not be read");
                None
            }
        }
    }

    /// SYNC.md 7.7: the writer's reducer version and rebuild epoch MUST be this build's.
    async fn check_writer(&self, endpoint: &str) -> Result<Result<(), FollowError>, String> {
        let response = self
            .request(format!("{endpoint}/v1/info"))
            .send()
            .await
            .map_err(|e| e.to_string())?;
        let info: serde_json::Value =
            serde_json::from_slice(&response.bytes().await.map_err(|e| e.to_string())?)
                .map_err(|e| e.to_string())?;
        let field = |name: &str| {
            info.pointer(&format!("/service/{name}"))
                .and_then(serde_json::Value::as_u64)
        };
        let theirs = (field("reducerVersion"), field("rebuildEpoch"));
        let ours = (
            Some(u64::from(olobook_core::REDUCER_VERSION)),
            crate::store::migrate::rebuild_epoch().ok().map(u64::from),
        );
        Ok(if theirs == ours {
            Ok(())
        } else {
            Err(FollowError::ReducerMismatch(format!(
                "the writer runs {theirs:?}, this build {ours:?}"
            )))
        })
    }

    /// SYNC.md 7.5 step 2: the deployment's snapshot at the writer, imported, and its generation.
    async fn snapshot(
        &self,
        endpoint: &str,
        chain: &ChainConfig,
        path: &str,
    ) -> Result<(DeploymentState, i64), Load> {
        let failed = |e: String| Load::Failed(e);
        let response = self
            .request(format!("{endpoint}/v1/{path}/snapshot"))
            .send()
            .await
            .map_err(|e| failed(e.to_string()))?;
        if !response.status().is_success() {
            return Err(refused(response).await);
        }
        let header = |name: &str| {
            response
                .headers()
                .get(name)
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned)
        };
        let generation = header("x-olobook-generation").and_then(|g| g.parse::<i64>().ok());
        let generation = generation.ok_or_else(|| failed("snapshot: no generation".to_owned()))?;
        let bytes = response.bytes().await.map_err(|e| failed(e.to_string()))?;
        let raw = zstd::stream::decode_all(&bytes[..]).map_err(|e| failed(e.to_string()))?;
        let config = chain.core_config();
        let (state, _carries) = tokio::task::spawn_blocking(move || {
            DeploymentState::import_snapshot(config, &raw).map_err(|e| e.to_string())
        })
        .await
        .map_err(|e| failed(e.to_string()))?
        .map_err(failed)?;
        Ok((state, generation))
    }
}

/// The view a snapshot's state rests at, under its `generation`, with the `status` its writer last wrote (7.5 step 2),
/// and the block up to which a pause stands ([`stream::apply`]): the cursor's `block`, which may be above the
/// snapshot's.
fn loaded_at(
    state: &DeploymentState,
    generation: i64,
    (status, block): (CursorStatus, u64),
) -> (PublishedView, Option<u64>) {
    let cursor = state.book().cursor();
    let view = PublishedView {
        generation,
        block: cursor.block,
        hash: cursor.hash,
        time: cursor.time,
        finalized_block: cursor.finalized_block,
        status,
        chain_head: cursor.block,
    };
    (view, (status == CursorStatus::Paused).then_some(block))
}

/// One deployment, followed until `cancel` fires; then its task no longer reports (API.md 2.2: a takeover's writer
/// is not failed by its follower's silence).
async fn follow_chain(
    follower: Follower,
    (chain, path): (ChainConfig, String),
    cancel: CancellationToken,
    loaded: Arc<dyn Fn() + Send + Sync>,
) {
    let name = format!("follow {path}");
    let liveness = Arc::clone(&follower.shared.liveness);
    // SYNC.md 7.8, the successor's step 4: a takeover stops each deployment's following on its own
    let (stop, ended) = follower.following.register(&path, &cancel);
    // its stream's mark goes with the following's future, which a stop drops before it is marked ended (`Up`)
    until_stopped(
        &stop,
        follow_one(follower, (chain, path), stop.clone(), loaded),
    )
    .await;
    liveness.forget(&name);
    ended.send_replace(true);
}

/// Runs `work` until it ends or `stop` fires, then drops it at its next poll whatever it awaits: a frame already
/// received is applied first (`connected`), as `work` is polled before the stop.
async fn until_stopped(stop: &CancellationToken, work: impl std::future::Future<Output = ()>) {
    tokio::select! {
        biased;
        () = work => {}
        () = stop.cancelled() => {}
    }
}

/// One deployment, followed until `cancel` fires.
async fn follow_one(
    follower: Follower,
    (chain, path): (ChainConfig, String),
    cancel: CancellationToken,
    loaded: Arc<dyn Fn() + Send + Sync>,
) {
    let name = format!("follow {path}");
    let liveness = Arc::clone(&follower.shared.liveness);
    let clock = Arc::clone(&follower.shared.clock);
    let report = move || liveness.report(&name, clock.unix_now());
    let mut first = true;
    while let Some(endpoint) = follower.endpoint(&cancel).await {
        let (state, generation) = match follower.snapshot(&endpoint, &chain, &path).await {
            Ok(loaded) => loaded,
            Err(Load::Syncing) => {
                report();
                if std::mem::take(&mut first) {
                    tracing::info!(
                        path,
                        "follower: the writer does not serve the deployment yet"
                    );
                    loaded();
                }
                tokio::select! { () = cancel.cancelled() => return, () = tokio::time::sleep(SYNCING_EVERY) => {} }
                continue;
            }
            Err(Load::Failed(error)) => {
                tracing::warn!(path, error, "follower: snapshot load failed");
                tokio::select! { () = cancel.cancelled() => return, () = tokio::time::sleep(RETRY) => {} }
                continue;
            }
        };
        // read once the snapshot is in: the status as new as the snapshot, or newer
        let Some((stored, standing)) = follower.standing(&chain).await else {
            tokio::select! { () = cancel.cancelled() => return, () = tokio::time::sleep(RETRY) => {} }
            continue;
        };
        let (view, mut paused) = loaded_at(&state, generation, standing);
        let window = u64::from(follower.config.service.events_window_secs);
        let publisher = Arc::new(Publisher::new(view, state, window));
        if let Some(old) = follower.shared.registry.get(&path) {
            // its clients hold a state the new snapshot does not continue (SYNC.md 7.5 step 4)
            old.publisher.reload_streams();
        }
        follower.shared.registry.insert(Served {
            target: Target {
                dep: stored.row.dep,
                chain_id: chain.chain_id,
                book: chain.book.address.0,
                book_start: stored.book_start,
            },
            path: path.clone(),
            chain: chain.clone(),
            publisher: Arc::clone(&publisher),
            providers: None,
            snapshot: std::sync::Mutex::new(None),
        });
        report();
        if std::mem::take(&mut first) {
            loaded();
        }
        let (mut endpoint, mut broken) = (endpoint, None);
        loop {
            let (from, followed) = ((&*endpoint, &*path), (&*publisher, &mut paused));
            match session(&follower, from, followed, &mut broken, &cancel, &report).await {
                Session::Resume { at_once } => {
                    if let Some(wait) = resume_after(at_once) {
                        tokio::select! { () = cancel.cancelled() => return, () = tokio::time::sleep(wait) => {} }
                    }
                    // SYNC.md 7.2, 7.5 step 4: the writer may have changed; its row names the one to resume at
                    match follower.endpoint(&cancel).await {
                        Some(current) => endpoint = current,
                        None => return,
                    }
                }
                Session::Reload => break,
                Session::Cancelled => return,
            }
        }
    }
}

/// Follows every deployment until `cancel` fires (the lock was granted, or a shutdown); an error when the writer must
/// never be followed (SYNC.md 7.7).
pub async fn run(follower: Follower, cancel: CancellationToken) -> Result<(), FollowError> {
    let Some(mut endpoint) = follower.endpoint(&cancel).await else {
        return Ok(());
    };
    loop {
        // a stop does not wait for the writer's answer
        let checking = follower.check_writer(&endpoint);
        let Some(checked) = cancel.run_until_cancelled(checking).await else {
            return Ok(());
        };
        match checked {
            Ok(Ok(())) => break,
            Ok(Err(mismatch)) => return Err(mismatch),
            Err(error) => {
                tracing::warn!(error, "follower: the writer's info failed");
                tokio::select! { () = cancel.cancelled() => return Ok(()), () = tokio::time::sleep(RETRY) => {} }
                // SYNC.md 7.5: tried again at the endpoint the writer's row names then
                match follower.endpoint(&cancel).await {
                    Some(named) => endpoint = named,
                    None => return Ok(()),
                }
            }
        }
    }
    let chains = follower.config.chains.clone();
    let remaining = Arc::new(std::sync::atomic::AtomicUsize::new(chains.len()));
    let liveness = Arc::clone(&follower.shared.liveness);
    let following = Arc::clone(&follower.following);
    let loaded: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
        if remaining.fetch_sub(1, std::sync::atomic::Ordering::AcqRel) == 1 {
            liveness.loaded();
            following.loaded.store(true, Ordering::Release);
        }
    });
    if chains.is_empty() {
        follower.following.loaded.store(true, Ordering::Release);
    }
    let mut tasks = tokio::task::JoinSet::new();
    for chain in chains.iter().cloned().zip(paths(&chains)) {
        tasks.spawn(follow_chain(
            follower.clone(),
            chain,
            cancel.clone(),
            Arc::clone(&loaded),
        ));
    }
    while tasks.join_next().await.is_some() {}
    Ok(())
}

/// A deployment's state as the follower holds it at block `block` and hash `hash`, with the generation it follows, for
/// a takeover (SYNC.md 7.3); none when the follower holds it elsewhere or not at all.
pub fn held_at(
    shared: &Shared,
    path: &str,
    (block, hash): (u64, B256),
) -> Option<(DeploymentState, i64)> {
    let served = shared.registry.get(path)?;
    let generation = served.publisher.view().generation;
    served.publisher.with_served(|s| {
        let cursor = s.state().book().cursor();
        ((cursor.block, cursor.hash) == (block, hash)).then(|| (s.state().clone(), generation))
    })
}

#[cfg(test)]
#[path = "follow_tests.rs"]
pub(crate) mod tests;
