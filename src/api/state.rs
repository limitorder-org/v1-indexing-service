//! What the API serves from (API.md 1.3, 1.7, 2): each deployment the process holds, by its path, with its publisher
//! (the published view, the served state, the events window, the stream), and what `/v1/info`, `/v1/health` and
//! `/v1/live` report: the role, and the liveness of the process's tasks. The process's streams: their admission, and
//! the close rounds a writer asks for when it announces a planned handover or stops (API.md 4.3; SYNC.md 7.6, 7.8).

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::Duration;

use super::meta::Target;
use crate::clock::Clock;
use crate::config::ChainConfig;
use crate::rpc::agree::ProvidersHealth;
use crate::view::Publisher;

/// The process's role (API.md 2.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    /// It holds the lock.
    Writer,
    /// It follows the writer's stream.
    Follower,
}

impl Role {
    /// Its name in `/v1/info` and `/v1/live`.
    pub fn name(self) -> &'static str {
        match self {
            Role::Writer => "writer",
            Role::Follower => "follower",
        }
    }
}

/// A deployment the API serves.
#[derive(Debug)]
pub struct Served {
    /// Its database identity, chain and book.
    pub target: Target,
    /// Its path (API.md 1.7).
    pub path: String,
    /// Its configured chain.
    pub chain: ChainConfig,
    /// Its publisher.
    pub publisher: Arc<Publisher>,
    /// Its providers' health, on the writer (API.md 2.1 `providers`).
    pub providers: Option<Arc<dyn ProvidersHealth>>,
    /// The snapshot file of the last block it was asked at (API.md 4.1).
    pub snapshot: Mutex<Option<CachedSnapshot>>,
}

/// A snapshot file, by the `(generation, block, hash)` it is of.
#[derive(Debug)]
pub struct CachedSnapshot {
    /// The view it is of.
    pub key: (i64, u64, alloy_primitives::B256),
    /// The file, compressed.
    pub bytes: Arc<Vec<u8>>,
    /// The hashes of the state it holds (API.md 4.1 `x-olobook-book-hash`, `x-olobook-full-hash`).
    pub hashes: olobook_core::state::StateHashes,
}

impl std::fmt::Debug for dyn ProvidersHealth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ProvidersHealth")
    }
}

/// The deployments the process holds, by path.
#[derive(Debug, Default)]
pub struct Registry {
    deployments: RwLock<BTreeMap<String, Arc<Served>>>,
}

impl Registry {
    /// Serves `deployment` from now on, in place of any earlier one at its path. An earlier one's publisher, when
    /// another, is retired: a stream that took it, its handshake under way, closes with 4410 (API.md 4.3).
    pub fn insert(&self, deployment: Served) {
        let publisher = Arc::clone(&deployment.publisher);
        let earlier = self
            .deployments
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(deployment.path.clone(), Arc::new(deployment));
        if let Some(earlier) = earlier
            && !Arc::ptr_eq(&earlier.publisher, &publisher)
        {
            earlier.publisher.retire();
        }
    }

    /// Stops serving the deployment at `path`.
    pub fn remove(&self, path: &str) {
        self.deployments
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(path);
    }

    /// The deployment at `path`.
    pub fn get(&self, path: &str) -> Option<Arc<Served>> {
        self.deployments
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(path)
            .cloned()
    }

    /// Every deployment, by path.
    pub fn all(&self) -> Vec<Arc<Served>> {
        self.deployments
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .cloned()
            .collect()
    }
}

/// The path of each chain of `chains` (API.md 1.7): its chain id, or `{chainId}:{book}` when the instance has more
/// than one deployment on that chain.
pub fn paths(chains: &[ChainConfig]) -> Vec<String> {
    chains
        .iter()
        .map(|chain| {
            let shared = chains
                .iter()
                .filter(|other| other.chain_id == chain.chain_id)
                .count()
                > 1;
            if shared {
                format!("{}:{:#x}", chain.chain_id, chain.book.address.0)
            } else {
                chain.chain_id.to_string()
            }
        })
        .collect()
}

/// How long a task may go without reporting before `/v1/live` fails (API.md 2.2).
pub const REPORT_WITHIN_SECS: u64 = 60;

/// The process's liveness (API.md 2.2): whether it has loaded its state, and when each of its tasks last reported.
#[derive(Debug, Default)]
pub struct Liveness {
    inner: Mutex<LivenessState>,
}

#[derive(Debug, Default)]
struct LivenessState {
    loaded: bool,
    reports: BTreeMap<String, u64>,
    refused: Option<String>,
    takeover: Option<Takeover>,
}

/// A takeover's load (SYNC.md 7.3; API.md 2.2): when the lock was taken, for how long the load may run, and how many
/// deployments it has loaded of how many.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Takeover {
    since: u64,
    grace: u64,
    done: usize,
    total: usize,
}

/// What `/v1/live` answers (API.md 2.2).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Live {
    /// `200`; during a takeover's load, its progress `(done, total)`.
    Ok(Option<(usize, usize)>),
    /// `503` with the reason.
    Failing(String),
}

impl Liveness {
    /// The process refuses to work, for good (SYNC.md 7.7: a follower of a writer of another reducer version).
    pub fn refuse(&self, reason: String) {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .refused = Some(reason);
    }

    /// The process has loaded its state and serves the API; a takeover's load is over.
    pub fn loaded(&self) {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        inner.loaded = true;
        inner.takeover = None;
    }

    /// The lock was taken at `now` and `total` deployments load (SYNC.md 7.3): a process that has answered `200`
    /// before keeps answering it, with its progress, for at most `grace` seconds; one that never has still loads.
    pub fn begin_takeover(&self, now: u64, grace: u64, total: usize) {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if inner.loaded {
            inner.takeover = Some(Takeover {
                since: now,
                grace,
                done: 0,
                total,
            });
        }
    }

    /// A takeover's load has loaded `done` deployments.
    pub fn progress(&self, done: usize) {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(takeover) = inner.takeover.as_mut() {
            takeover.done = done;
        }
    }

    /// The task `name` is moving, at `now`.
    pub fn report(&self, name: &str, now: u64) {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        inner.reports.insert(name.to_owned(), now);
    }

    /// The task `name` ended normally: it no longer reports.
    pub fn forget(&self, name: &str) {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .reports
            .remove(name);
    }

    /// What `/v1/live` answers at `now` (API.md 2.2).
    pub fn status(&self, now: u64) -> Live {
        let inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(reason) = &inner.refused {
            return Live::Failing(reason.clone());
        }
        if !inner.loaded {
            return Live::Failing("loading".to_owned());
        }
        if let Some(takeover) = inner.takeover {
            // a clock set back reads as the lock just taken
            if now.saturating_sub(takeover.since) > takeover.grace {
                return Live::Failing("takeover_too_long".to_owned());
            }
            return Live::Ok(Some((takeover.done, takeover.total)));
        }
        inner
            .reports
            .iter()
            .find(|(_, at)| now.saturating_sub(**at) > REPORT_WITHIN_SECS) // a clock set back reads as just reported
            .map_or(Live::Ok(None), |(name, _)| {
                Live::Failing(format!("{name} stopped reporting"))
            })
    }
}

/// The closes asked of the process's streams (API.md 4.3; SYNC.md 7.6, 7.8): each round closes every stream open then
/// with 1012, once it has sent every message published before; a stopping writer's round also refuses new streams.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Closes {
    /// The rounds asked so far.
    pub round: u64,
    /// New streams are refused: the writer is stopping.
    pub refusing: bool,
}

/// Why a stream was not admitted (API.md 4.3, 7): both answer `503 busy`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refused {
    /// `max_stream_connections` are open.
    Full,
    /// The writer is stopping (SYNC.md 7.6).
    Stopping,
}

/// How many streams are open and whether new ones are refused, under one lock: a stream is either counted before the
/// refusal, and so waited for, or refused (SYNC.md 7.6).
#[derive(Debug, Default)]
struct Admission {
    open: usize,
    refusing: bool,
}

/// The process's streams (API.md 4.3, 7): how many are open, and the closes a writer asks for (SYNC.md 7.6, 7.8).
#[derive(Debug)]
pub struct Streams {
    admission: Mutex<Admission>,
    /// Notified at each stream's end: what a stop waits on.
    left: tokio::sync::Notify,
    closes: tokio::sync::watch::Sender<Closes>,
}

impl Default for Streams {
    fn default() -> Self {
        Self {
            admission: Mutex::default(),
            left: tokio::sync::Notify::new(),
            closes: tokio::sync::watch::channel(Closes::default()).0,
        }
    }
}

/// An admitted stream: counted until it is dropped, whether its connection ran or its upgrade failed.
#[derive(Debug)]
pub struct Admitted {
    streams: Arc<Streams>,
    /// How many were open before it.
    pub before: usize,
}

impl Drop for Admitted {
    fn drop(&mut self) {
        self.streams.leave();
    }
}

impl Streams {
    fn admission(&self) -> std::sync::MutexGuard<'_, Admission> {
        self.admission
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// One stream more (API.md 4.3, 7), unless the writer is stopping or `max` are open; counted until the guard is
    /// dropped.
    pub fn enter(self: &Arc<Self>, max: usize) -> Result<Admitted, Refused> {
        let before = {
            let mut admission = self.admission();
            if admission.refusing {
                return Err(Refused::Stopping);
            }
            if admission.open >= max {
                return Err(Refused::Full);
            }
            let before = admission.open;
            // below max, which is a usize
            admission.open = admission.open.saturating_add(1);
            before
        };
        Ok(Admitted {
            streams: Arc::clone(self),
            before,
        })
    }

    /// One stream fewer.
    fn leave(&self) {
        {
            let mut admission = self.admission();
            // the one leaving was counted
            admission.open = admission.open.saturating_sub(1);
        }
        self.left.notify_waiters();
    }

    /// How many streams are open.
    pub fn open(&self) -> usize {
        self.admission().open
    }

    /// The closes asked, as they change.
    pub fn closes(&self) -> tokio::sync::watch::Receiver<Closes> {
        self.closes.subscribe()
    }

    /// Whether new streams are refused.
    pub fn refusing(&self) -> bool {
        self.admission().refusing
    }

    /// Closes every open stream with 1012, each once it has sent the messages published before (SYNC.md 7.6, 7.8);
    /// with `refuse`, new streams are refused from then on, a stream counted before it being closed by the round.
    pub fn close_all(&self, refuse: bool) {
        if refuse {
            self.admission().refusing = true;
        }
        self.closes.send_modify(|closes| {
            // a count of rounds: only its change matters
            closes.round = closes.round.wrapping_add(1);
            closes.refusing |= refuse;
        });
    }

    /// Waits until no stream is open, at most `within`; whether none is (SYNC.md 7.6).
    pub async fn closed(&self, within: Duration) -> bool {
        let waited = tokio::time::timeout(within, async {
            loop {
                // registered before the count is read: a stream that leaves in between wakes it
                let left = self.left.notified();
                if self.open() == 0 {
                    return;
                }
                left.await;
            }
        });
        waited.await.is_ok()
    }
}

/// What every handler shares.
pub struct ApiState {
    /// The database.
    pub pool: sqlx::PgPool,
    /// The deployments served.
    pub registry: Arc<Registry>,
    /// `service.api_key`.
    pub api_key: Option<String>,
    /// Writer or follower.
    pub role: Arc<RwLock<Role>>,
    /// `/v1/live`'s inputs.
    pub liveness: Arc<Liveness>,
    /// The wall clock.
    pub clock: Arc<dyn Clock>,
    /// The configured chains, for `/v1/info` and `/v1/health`.
    pub chains: Vec<ChainConfig>,
    /// The process's end: the server stops, and a stream still open closes with 1012 at once.
    pub cancel: tokio_util::sync::CancellationToken,
    /// The open streams and the closes asked of them (SYNC.md 7.6).
    pub streams: Arc<Streams>,
    /// `service.max_stream_connections` (API.md 7).
    pub max_streams: usize,
    /// `service.rate_per_sec` (API.md 7).
    pub limiter: super::limit::RateLimiter,
    /// The release this process is (API.md 2.1; `crate::version`).
    pub version: String,
    /// `service.instance`: whose commands `/v1/info` reports (API.md 2.1; SYNC.md 7.4).
    pub instance: String,
}

impl ApiState {
    /// The current role.
    pub fn role(&self) -> Role {
        *self.role.read().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::cursor::CursorStatus;
    use crate::view::PublishedView;
    use alloy_primitives::{Address, B256};
    use olobook_core::state::DeploymentConfig;
    use olobook_core::state::DeploymentState;
    use olobook_core::state::types::Cursor;

    /// The deployment at path `1`, served by `publisher`, or by a new one.
    fn served(publisher: Option<&Arc<Publisher>>) -> Served {
        let text = "[database]\nurl = \"postgres://localhost:1/none\"\n[[chains]]\nchain_id = 1\nname = \"a\"\n\
                    rpc_http = [\"http://127.0.0.1:1\"]\n[chains.book]\n\
                    address = \"0x1111111111111111111111111111111111111111\"\nstart_block = 1\n";
        let chain = crate::config::parse(text, &BTreeMap::<String, String>::new())
            .unwrap()
            .chains
            .remove(0);
        let publisher = publisher.map_or_else(
            || {
                let cursor = Cursor {
                    block: 1,
                    hash: B256::ZERO,
                    time: 1,
                    finalized_block: 1,
                    finalized_hash: B256::ZERO,
                };
                let config = DeploymentConfig {
                    chain_id: 1,
                    book: chain.book.address.0,
                };
                let view = PublishedView {
                    generation: 1,
                    block: 1,
                    hash: B256::ZERO,
                    time: 1,
                    finalized_block: 1,
                    status: CursorStatus::Live,
                    chain_head: 1,
                };
                let state = DeploymentState::new(
                    config,
                    olobook_core::state::Sources::default(),
                    Address::ZERO,
                    cursor,
                );
                Arc::new(Publisher::new(view, state, 3_600))
            },
            Arc::clone,
        );
        Served {
            target: Target {
                dep: 1,
                chain_id: 1,
                book: chain.book.address.0,
                book_start: chain.book.start_block,
            },
            path: "1".to_owned(),
            chain,
            publisher,
            providers: None,
            snapshot: Mutex::new(None),
        }
    }

    /// Spec: API 4.3 (a new publisher closes the streams open before it with 4410, SYNC 7.3 and 7.5: a stream that took
    /// the deployment before another publisher replaced its own closes, however late it subscribes; one served again by
    /// the same publisher, an unpause, goes on), SYNC 7.4 step 2 (a resync's stop closes the streams open before it, not
    /// one that comes after)
    #[test]
    fn a_stream_that_took_a_replaced_publisher_closes_however_late_it_subscribes() {
        let registry = Registry::default();
        registry.insert(served(None));
        let taken = registry.get("1").unwrap();
        registry.insert(served(None));
        let kept = registry.get("1").unwrap();
        registry.insert(served(Some(&kept.publisher)));
        kept.publisher.reload_streams();
        assert_eq!(
            [&taken, &kept].map(|s| s.publisher.reloads().has_changed().unwrap()),
            [true, false]
        );
    }

    /// Spec: SYNC 7.6 (a stopping writer refuses new streams and waits until the closes are sent, at most 1 s), API 4.3
    /// (`503 busy`), 7 (`max_stream_connections`)
    #[tokio::test]
    async fn a_stream_is_counted_until_it_ends_or_refused() {
        let streams = Arc::new(Streams::default());
        let first = streams.enter(1).unwrap();
        assert_eq!(first.before, 0);
        assert_eq!(streams.enter(1).unwrap_err(), Refused::Full);
        streams.close_all(false);
        assert!(
            !streams.refusing(),
            "an announcement's round refuses nothing"
        );
        streams.close_all(true);
        assert_eq!(
            streams.enter(2).unwrap_err(),
            Refused::Stopping,
            "counted before the refusal, or refused"
        );
        assert!(
            !streams.closed(Duration::from_millis(50)).await,
            "a stream still open holds the stop until its cap"
        );
        let waiting = {
            let streams = Arc::clone(&streams);
            tokio::spawn(async move { streams.closed(Duration::from_secs(10)).await })
        };
        // the test's runtime has one thread: the stop runs until it waits, then the stream leaves
        tokio::task::yield_now().await;
        drop(first);
        assert!(waiting.await.unwrap(), "woken as the last stream leaves");
        assert_eq!(streams.open(), 0);
        assert_eq!(
            *streams.closes().borrow(),
            Closes {
                round: 2,
                refusing: true
            }
        );
    }

    /// Spec: API 2.2 (`/v1/live`: `503 loading` before the state is loaded; a takeover's load answers `200` with its
    /// progress for at most `takeover_grace_secs` from taking the lock, then `503 takeover_too_long`; a task silent
    /// for 60 s fails it, one that ended is forgotten); SYNC 7.3 ("Liveness while loading")
    #[test]
    fn liveness_answers_loading_takeovers_and_silent_tasks() {
        let first = Liveness::default();
        first.begin_takeover(100, 60, 2);
        assert_eq!(
            first.status(100),
            Live::Failing("loading".to_owned()),
            "a first start loads"
        );
        let taking = Liveness::default();
        taking.loaded();
        taking.report("follow 1", 90);
        taking.forget("follow 1");
        taking.begin_takeover(100, 60, 2);
        assert_eq!(taking.status(150), Live::Ok(Some((0, 2))));
        taking.progress(1);
        assert_eq!(taking.status(160), Live::Ok(Some((1, 2))));
        assert_eq!(
            taking.status(161),
            Live::Failing("takeover_too_long".to_owned())
        );
        taking.loaded();
        assert_eq!(
            taking.status(161),
            Live::Ok(None),
            "loaded: the takeover is over"
        );
        taking.report("deployment 1", 161);
        assert_eq!(taking.status(221), Live::Ok(None));
        assert_eq!(
            taking.status(222),
            Live::Failing("deployment 1 stopped reporting".to_owned())
        );
    }
}
