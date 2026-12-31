//! A planned handover, the successor's side (SYNC.md 7.8): a follower that finds a handover of the current epoch that
//! no one has claimed claims it, once it has loaded the writer's snapshot of every deployment it can follow, while it
//! does not hold the lock and was not asked to stop (7.6); it then waits for the lock queued (`leader.rs`), prepares
//! each deployment whose `chain_cursor.status` is `live` and whose state it follows (`prepare.rs`), builds the export's
//! clients and reads which months' partitions exist, and declares itself ready once every deployment that can be
//! prepared is prepared at once ([`Readiness`]), the deployments it carries over fixed then. At the lock, what it
//! prepared is carried over to the writer role and nothing more is claimed; when the row names another epoch, after
//! `handover_wait_ms` + 60 s without the lock, or at its shutdown, it abandons the preparation, which closes what it
//! opened and retires its providers' quarantine gauges (SYNC.md 9). A failed read or write is logged and counts as not
//! ready.

use sqlx::PgPool;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::Instant;
use tokio_util::sync::{CancellationToken, DropGuard};

use super::prepare::{Diagnosed, Diagnosis, Inputs, Preparation, Stamped};
use super::{Prepared, PreparedChain};
use crate::api::state::{Registry, paths};
use crate::config::{ChainConfig, Config};
use crate::follow::Following;
use crate::live::heads::Heads;
use crate::rpc::HttpTransport;
use crate::rpc::agree::Pool;
use crate::snapshot::export::Exporting;
use crate::store::cursor::{CursorStatus, Standing};
use crate::store::handovers::WriterRow;
use crate::store::partitions::Month;
use crate::store::{StoreError, handovers};
use crate::task::ExportSetup;

/// How long past `service.handover_wait_ms` a successor waits for the lock before it abandons the preparation (SYNC.md
/// 7.8, the successor's step 5): past the writer's longest stay, its wait, its stop at a block boundary at most 1 s
/// later, its pipelines' last commits and its streams' closes.
pub const ABANDON_MARGIN: Duration = Duration::from_secs(60);
/// From this long after its claim, a deployment not prepared within the last this long cannot be prepared: the
/// readiness no longer waits for it (SYNC.md 7.8, the successor's step 3).
pub const LEFT_OUT_AFTER: Duration = Duration::from_secs(2);
/// How long a failed read or write of the successor waits before it is made again.
const AGAIN_AFTER: Duration = Duration::from_millis(250);

/// One prepared deployment's parts, shared with its preparation's task until the takeover takes them.
struct Parts {
    path: String,
    rpc: Arc<Pool<HttpTransport>>,
    heads: Heads,
    /// Stops the head trigger when dropped: with the preparation, or with the deployment's first run.
    heads_stop: DropGuard,
    inputs: Inputs,
    stamp: Stamped,
    exporting: Option<Option<Arc<Exporting>>>,
}

/// What a preparation fills in, shared with its task.
#[derive(Clone, Default)]
struct Filled {
    parts: Arc<Mutex<Vec<Parts>>>,
    export: Arc<Mutex<Option<Option<Arc<ExportSetup>>>>>,
    months: Arc<Mutex<BTreeSet<Month>>>,
    /// The deployments carried over as prepared, by path, fixed as the readiness is written: none while the successor
    /// is not ready.
    carried: Arc<Mutex<Option<BTreeSet<String>>>>,
}

/// A claimed handover being prepared. Dropped without being taken, it stops every task and connection it opened.
struct Preparing {
    epoch: i64,
    since: Instant,
    filled: Filled,
    /// Stops the preparation's tasks (not the head triggers, which the parts stop) when dropped.
    stop: DropGuard,
}

impl Preparing {
    /// The preparation given up (SYNC.md 7.8, the successor's step 5): its tasks stopped, then every deployment's
    /// providers retired (SYNC.md 9: their `olobook_rpc_quarantined` 0, set by none of their looks again), so that a
    /// follower that stays one reports none of them quarantined beside the writer's. A deployment whose providers open
    /// after this retires them itself, the stop having fired ([`Context::prepare_chain`]).
    fn give_up(self) {
        let Self { filled, stop, .. } = self;
        drop(stop);
        for parts in locked(&filled.parts).iter() {
            parts.rpc.retire();
        }
    }
}

/// The successor's side as it stands: the handover it prepares, and whether the lock was granted (nothing is claimed
/// or prepared from then on).
#[derive(Default)]
struct Claimed {
    preparing: Option<Preparing>,
    closed: bool,
}

/// A deployment the successor prepares: its path, its chain and its `dep`.
struct Chain {
    path: String,
    chain: ChainConfig,
    dep: i16,
    /// The book's deployment block, of its row.
    book_start: u64,
}

/// What a preparation reads: shared with its task, which holds nothing of the successor, so that the successor's end
/// drops the preparation.
#[derive(Clone)]
struct Context {
    config: Arc<Config>,
    pool: PgPool,
    registry: Arc<Registry>,
    following: Arc<Following>,
    me: String,
}

/// The successor's side of a process: its claim and its preparation.
pub struct Successor {
    context: Context,
    queued: watch::Sender<bool>,
    leaving: CancellationToken,
    claimed: Mutex<Claimed>,
}

fn locked<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// What one read of the writer's row asks of the successor (SYNC.md 7.8).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Act {
    Nothing,
    /// Claim the handover of this epoch.
    Claim(i64),
    /// Abandon the one it prepares: the row names another epoch.
    Abandon,
}

/// SYNC.md 7.8: what the successor does on a read of the writer's row, `claimed` the epoch of the handover it
/// prepares: abandons it once the row names another epoch; claims a handover of the row's epoch that no follower has
/// claimed once the follower has `loaded` every deployment, unless the lock was granted (`closed`) or the process is
/// `leaving` (7.6), about to stop itself.
fn act(
    claimed: Option<i64>,
    (closed, leaving): (bool, bool),
    row: Option<&WriterRow>,
    loaded: bool,
) -> Act {
    if let Some(epoch) = claimed {
        return if row.map(|row| row.epoch) == Some(epoch) {
            Act::Nothing
        } else {
            Act::Abandon
        };
    }
    let open = row.filter(|row| {
        row.handover
            .as_ref()
            .is_some_and(|handover| handover.successor.is_none())
    });
    match open {
        Some(row) if loaded && !closed && !leaving => Act::Claim(row.epoch),
        Some(_) | None => Act::Nothing,
    }
}

/// SYNC.md 7.8, the successor's step 5: when a preparation claimed at `since` is abandoned without the lock, `wait`
/// being `service.handover_wait_ms`.
fn abandon_at(since: Instant, wait: Duration) -> Option<Instant> {
    since.checked_add(wait)?.checked_add(ABANDON_MARGIN)
}

/// SYNC.md 7.8, the successor's step 2: a deployment is prepared only when its `chain_cursor.status` is `live`.
fn preparable(standing: Option<&Standing>) -> bool {
    standing.is_some_and(|standing| standing.status == CursorStatus::Live)
}

/// When a successor is ready, and with which deployments (SYNC.md 7.8, the successor's step 3): the first time every
/// deployment it prepares is prepared at once (at once with none to prepare); from [`LEFT_OUT_AFTER`] after its claim,
/// the first time at least one is prepared and every one prepared within the last [`LEFT_OUT_AFTER`] is too, any other
/// being one that cannot be prepared. It is ready with the deployments prepared then.
#[derive(Debug)]
pub(crate) struct Readiness {
    since: Instant,
    /// Per deployment: whether it was prepared at the last look, and the last look at which it was or had just been.
    seen: Vec<(bool, Option<Instant>)>,
}

impl Readiness {
    /// The readiness of `deployments` deployments, the handover claimed at `since`.
    pub(crate) fn new(since: Instant, deployments: usize) -> Self {
        Self {
            since,
            seen: vec![(false, None); deployments],
        }
    }

    /// A look at `now`, `prepared` saying which deployments are prepared: the indices of those it is ready with, none
    /// while it is not ready.
    pub(crate) fn at(&mut self, now: Instant, prepared: &[bool]) -> Option<Vec<usize>> {
        for ((was, last), is) in self.seen.iter_mut().zip(prepared) {
            // prepared at this look, or until it: it was at the last
            if *is || *was {
                *last = Some(now);
            }
            *was = *is;
        }
        if prepared.iter().all(|is| *is) {
            return Some((0..prepared.len()).collect());
        }
        if self
            .since
            .checked_add(LEFT_OUT_AFTER)
            .is_none_or(|first| now < first)
        {
            return None;
        }
        let counted: Vec<usize> = self
            .seen
            .iter()
            .enumerate()
            .filter(|(_, (_, last))| {
                last.is_some_and(|last| now.saturating_duration_since(last) < LEFT_OUT_AFTER)
            })
            .map(|(index, _)| index)
            .collect();
        let ready = !counted.is_empty()
            && counted
                .iter()
                .all(|index| prepared.get(*index) == Some(&true));
        ready.then_some(counted)
    }

    /// The next moment after `now` at which a look may answer otherwise with nothing prepared or unprepared meanwhile:
    /// the end of the first [`LEFT_OUT_AFTER`], or a deployment no longer counted.
    pub(crate) fn next(&self, now: Instant) -> Option<Instant> {
        let first = self.since.checked_add(LEFT_OUT_AFTER);
        let left_out = self
            .seen
            .iter()
            .filter(|(was, _)| !*was)
            .filter_map(|(_, last)| last.and_then(|last| last.checked_add(LEFT_OUT_AFTER)));
        first
            .into_iter()
            .chain(left_out)
            .filter(|at| *at > now)
            .min()
    }
}

impl Successor {
    /// A successor's side with nothing claimed: `me` is its `service.advertise`; `queued` holds while the lock is
    /// waited for queued; `leaving` fires once the process is asked to stop.
    pub fn new(
        (config, pool): (Arc<Config>, PgPool),
        (registry, following): (Arc<Registry>, Arc<Following>),
        me: String,
        (queued, leaving): (watch::Sender<bool>, CancellationToken),
    ) -> Self {
        Self {
            context: Context {
                config,
                pool,
                registry,
                following,
                me,
            },
            queued,
            leaving,
            claimed: Mutex::default(),
        }
    }

    /// Follows the writer's row until `cancel` fires: claims a handover it may claim, abandons one it may no longer
    /// prepare; at its end, it abandons what it prepares.
    pub async fn run(self: Arc<Self>, cancel: CancellationToken) {
        let mut rows = self.context.following.rows();
        let wait = Duration::from_millis(u64::from(self.context.config.service.handover_wait_ms));
        loop {
            let deadline = locked(&self.claimed)
                .preparing
                .as_ref()
                .and_then(|preparing| abandon_at(preparing.since, wait));
            tokio::select! {
                () = cancel.cancelled() => break,
                changed = rows.changed() => if changed.is_err() { break },
                () = sleep_until(deadline) => {
                    self.abandon("no lock in time");
                    continue;
                }
            }
            let row = rows.borrow_and_update().clone();
            self.step(row.as_ref()).await;
        }
        self.abandon("shutdown");
    }

    /// One read of the writer's row acted on.
    async fn step(&self, row: Option<&WriterRow>) {
        let next = {
            let claimed = locked(&self.claimed);
            let epoch = claimed.preparing.as_ref().map(|preparing| preparing.epoch);
            act(
                epoch,
                (claimed.closed, self.leaving.is_cancelled()),
                row,
                self.context.following.loaded(),
            )
        };
        match next {
            Act::Nothing => {}
            Act::Abandon => self.abandon("another writer"),
            Act::Claim(epoch) => match self.context.claim(epoch).await {
                Ok(true) => self.start(epoch),
                Ok(false) => {}
                Err(error) => {
                    tracing::warn!(handover = epoch, %error, "handover: the claim failed")
                }
            },
        }
    }

    /// The claimed handover of `epoch` prepared from now on, the lock waited for queued; nothing once the lock was
    /// granted meanwhile.
    fn start(&self, epoch: i64) {
        let mut claimed = locked(&self.claimed);
        if claimed.closed || claimed.preparing.is_some() {
            return;
        }
        tracing::info!(
            handover = epoch,
            step = "claimed",
            successor = self.context.me,
            "handover"
        );
        let (stop, filled, since) = (CancellationToken::new(), Filled::default(), Instant::now());
        claimed.preparing = Some(Preparing {
            epoch,
            since,
            filled: filled.clone(),
            stop: stop.clone().drop_guard(),
        });
        self.queued.send_replace(true);
        tokio::spawn(self.context.clone().prepare((epoch, since), filled, stop));
    }

    /// Gives the preparation up: what it opened closes, its providers' quarantine gauges are retired, and the lock is
    /// tried every second again.
    fn abandon(&self, why: &str) {
        let preparing = locked(&self.claimed).preparing.take();
        if let Some(preparing) = preparing {
            tracing::info!(
                handover = preparing.epoch,
                step = "abandoned",
                why,
                "handover"
            );
            preparing.give_up();
        }
        self.queued.send_replace(false);
    }

    /// At the lock: what this process prepared, when it claimed a handover; its preparation's tasks stop, and nothing
    /// is claimed from then on. The deployments it was ready with, with their head triggers, providers, exporters and
    /// inputs, are carried over (SYNC.md 7.8, the successor's step 4); every other starts by 7.3.
    pub fn take(&self) -> Option<Prepared> {
        let preparing = {
            let mut claimed = locked(&self.claimed);
            claimed.closed = true;
            claimed.preparing.take()
        };
        self.queued.send_replace(false);
        let preparing = preparing?;
        let carried = locked(&preparing.filled.carried)
            .clone()
            .unwrap_or_default();
        let mut parts = std::mem::take(&mut *locked(&preparing.filled.parts));
        parts.retain(|parts| carried.contains(&parts.path));
        let chains: BTreeMap<String, PreparedChain> = parts
            .into_iter()
            .map(|parts| {
                // taken with the state they are in step with, under the inputs' lock
                let (inputs, stamp) = {
                    let mut inputs = locked(&parts.inputs);
                    (std::mem::take(&mut *inputs), locked(&parts.stamp).take())
                };
                let chain = PreparedChain {
                    rpc: parts.rpc,
                    heads: parts.heads,
                    heads_stop: parts.heads_stop,
                    inputs: inputs.into_values().collect(),
                    stamp,
                    exporting: parts.exporting,
                };
                (parts.path, chain)
            })
            .collect();
        let export = locked(&preparing.filled.export).take();
        let months = std::mem::take(&mut *locked(&preparing.filled.months));
        Some(Prepared {
            epoch: preparing.epoch,
            chains,
            export,
            months,
        })
    }
}

impl Context {
    async fn claim(&self, epoch: i64) -> Result<bool, StoreError> {
        let mut conn = self.pool.acquire().await?;
        handovers::claim(&mut conn, (&self.config.service.instance, epoch), &self.me).await
    }

    async fn write_ready(&self, epoch: i64) -> Result<bool, StoreError> {
        let mut conn = self.pool.acquire().await?;
        handovers::ready(&mut conn, (&self.config.service.instance, epoch), &self.me).await
    }

    /// The successor's steps 2 and 3 for the handover of `epoch` claimed at `since`: each deployment prepared, the
    /// export's clients built, the months read, then the readiness written with the deployments it carries over.
    async fn prepare(
        self,
        (epoch, since): (i64, Instant),
        filled: Filled,
        stop: CancellationToken,
    ) {
        let Some(chains) = self.chains_until_read(epoch, &stop).await else {
            return;
        };
        let (mut watched, mut diagnosed) = (Vec::new(), Vec::new());
        for chain in &chains {
            match self.prepare_chain(chain, &filled, &stop) {
                Ok((receiver, diagnosis)) => {
                    watched.push((chain.path.clone(), receiver));
                    diagnosed.push((chain.path.clone(), chain.chain.chain_id, diagnosis));
                }
                Err(error) => {
                    tracing::warn!(
                        handover = epoch,
                        chain = chain.chain.chain_id,
                        error,
                        "handover: the deployment's providers could not be opened: it is not prepared"
                    );
                    // left out with nothing seen, as SYNC.md 9's `left_out` logs every deployment not carried over
                    diagnosed.push((
                        chain.path.clone(),
                        chain.chain.chain_id,
                        Diagnosed::default(),
                    ));
                }
            }
        }
        // the readiness looks from the claim on, while the export's clients and the months are read, and across the
        // write's retries: its memory of the last 2 s is the deployments' own
        let mut readiness = Readiness::new(since, watched.len());
        let beside = std::pin::pin!(self.beside(epoch, &chains, &filled));
        let mut beside = (beside, false);
        loop {
            let besides = (&mut beside.0, &mut beside.1);
            let Some(carried) = ready_with(&mut watched, &mut readiness, besides, &stop).await
            else {
                return;
            };
            // fixed before the write: a takeover that reads it carries over these deployments
            *locked(&filled.carried) = Some(carried.clone());
            let written = tokio::select! {
                () = stop.cancelled() => return,
                written = self.write_ready(epoch) => written,
            };
            match written {
                Ok(true) => {
                    tracing::info!(
                        handover = epoch,
                        step = "ready",
                        carried = ?carried,
                        of = chains.len(),
                        "handover"
                    );
                    left_out(epoch, &diagnosed, &carried, Instant::now());
                    return;
                }
                Ok(false) => {
                    *locked(&filled.carried) = None;
                    tracing::warn!(
                        handover = epoch,
                        "handover: the readiness was not written: the row is another follower's or of an old epoch"
                    );
                    return;
                }
                Err(error) => {
                    *locked(&filled.carried) = None;
                    tracing::warn!(handover = epoch, %error, "handover: the readiness could not be written");
                    tokio::select! {
                        () = stop.cancelled() => return,
                        () = tokio::time::sleep(AGAIN_AFTER) => {}
                    }
                }
            }
        }
    }

    /// The deployments to prepare, read again after each failure; none once `stop` fired.
    async fn chains_until_read(&self, epoch: i64, stop: &CancellationToken) -> Option<Vec<Chain>> {
        loop {
            match self.chains().await {
                Ok(chains) => return Some(chains),
                Err(error) => {
                    tracing::warn!(handover = epoch, %error, "handover: the deployments to prepare could not be read");
                    tokio::select! {
                        () = stop.cancelled() => return None,
                        () = tokio::time::sleep(AGAIN_AFTER) => {}
                    }
                }
            }
        }
    }

    /// The deployments to prepare: each the config names that the follower holds, that has its row and that is `live`.
    async fn chains(&self) -> Result<Vec<Chain>, StoreError> {
        let mut conn = self.pool.acquire().await?;
        let mut chains = Vec::new();
        for (chain, path) in self.config.chains.iter().zip(paths(&self.config.chains)) {
            if self.registry.get(&path).is_none() {
                continue;
            }
            let found =
                crate::store::deployments::find(&mut conn, chain.chain_id, chain.book.address.0)
                    .await?;
            let Some(found) = found else { continue };
            let dep = found.row.dep;
            let standing = crate::store::cursor::standing(&mut conn, dep).await?;
            if preparable(standing.as_ref()) {
                chains.push(Chain {
                    path,
                    chain: chain.clone(),
                    dep,
                    book_start: found.book_start,
                });
            }
        }
        Ok(chains)
    }

    /// One deployment's providers and head trigger opened and its preparation started; whether it is prepared, as it
    /// changes, and what it sees.
    fn prepare_chain(
        &self,
        chain: &Chain,
        filled: &Filled,
        stop: &CancellationToken,
    ) -> Result<(watch::Receiver<bool>, Diagnosed), String> {
        let rpc = Arc::new(crate::writer::providers(
            &chain.chain,
            &reqwest::Client::new(),
        )?);
        // the head trigger outlives the preparation when the takeover carries it over
        let heads_token = CancellationToken::new();
        let heads = crate::live::heads::spawn(Arc::clone(&rpc), &chain.chain, &heads_token);
        let (inputs, stamp) = (Inputs::default(), Stamped::default());
        let (prepared, receiver) = watch::channel(false);
        let diagnosis = Diagnosed::default();
        let preparation = Preparation {
            path: chain.path.clone(),
            chain: chain.chain.clone(),
            book_start: chain.book_start,
            rpc: Arc::clone(&rpc),
            heads: heads.clone(),
            inputs: Arc::clone(&inputs),
            stamp: Arc::clone(&stamp),
            prepared,
            diagnosis: Arc::clone(&diagnosis),
            registry: Arc::clone(&self.registry),
            following: Arc::clone(&self.following),
        };
        tokio::spawn(preparation.run(stop.child_token()));
        {
            let mut parts = locked(&filled.parts);
            // the stop fired before they opened (given up, or taken without them): retired here, under the lock a
            // give-up retires the others under, so that it misses none (`Preparing::give_up`)
            if stop.is_cancelled() {
                rpc.retire();
            }
            parts.push(Parts {
                path: chain.path.clone(),
                rpc,
                heads,
                heads_stop: heads_token.drop_guard(),
                inputs,
                stamp,
                exporting: None,
            });
        }
        Ok((receiver, diagnosis))
    }

    /// Beside the deployments (SYNC.md 7.8, the successor's step 2): the export's clients built, each deployment's
    /// exporter with them, and whether the four partitions of the month of each one's cursor time exist. A month that
    /// cannot be read is not remembered: the first commit in it runs its partitions' DDL.
    async fn beside(&self, epoch: i64, chains: &[Chain], filled: &Filled) {
        let setup = crate::writer::export_setup(&self.config).await;
        for chain in chains {
            let exporting =
                crate::task::exporting_for(setup.as_ref(), &chain.chain, chain.dep, &self.pool)
                    .await;
            if let Some(parts) = locked(&filled.parts)
                .iter_mut()
                .find(|parts| parts.path == chain.path)
            {
                parts.exporting = Some(exporting);
            }
        }
        *locked(&filled.export) = Some(setup);
        let mut conn = match self.pool.acquire().await {
            Ok(conn) => conn,
            Err(error) => {
                tracing::warn!(handover = epoch, %error, "handover: the months' partitions could not be read");
                return;
            }
        };
        for chain in chains {
            let Some(served) = self.registry.get(&chain.path) else {
                continue;
            };
            let read = match Month::of(served.publisher.view().time) {
                Ok(month) => crate::store::partitions::complete(&mut conn, month)
                    .await
                    .map(|complete| complete.then_some(month)),
                Err(error) => Err(error),
            };
            match read {
                Ok(Some(month)) => {
                    locked(&filled.months).insert(month);
                }
                Ok(None) => {}
                Err(error) => tracing::warn!(
                    handover = epoch,
                    chain = chain.chain.chain_id,
                    %error,
                    "handover: the month's partitions could not be read"
                ),
            }
        }
    }
}

/// SYNC.md 9 ("A handover's logs": `left_out`): each deployment the successor prepared and the readiness left out, with
/// what its preparation saw at `now`, so that the log says why it was not prepared: the stream down and for how long,
/// the head not read, the fetch not answered and how its fetches went, a known head too far above the cursor.
fn left_out(
    handover: i64,
    diagnosed: &[(String, u64, Diagnosed)],
    carried: &BTreeSet<String>,
    now: Instant,
) {
    for (_, chain, diagnosis) in diagnosed
        .iter()
        .filter(|(path, _, _)| !carried.contains(path))
    {
        let seen: Diagnosis = locked(diagnosis).clone();
        // a look's time is never after `now`, and a stream down for u64::MAX ms is beyond any process
        let down_ms = (seen.down_since).map(|since| {
            u64::try_from(now.saturating_duration_since(since).as_millis()).unwrap_or(u64::MAX)
        });
        tracing::info!(
            handover,
            chain,
            block = seen.block,
            known = seen.known,
            inputs = seen.inputs,
            up = seen.up,
            down_ms,
            head_read = seen.head_read,
            answered = seen.answered,
            fetching = seen.fetching,
            fetched = seen.fetched,
            late = seen.late,
            failed = seen.failed,
            error = seen.error,
            reloads = seen.reloads,
            rollbacks = seen.rollbacks,
            looks = seen.looks,
            prepared_looks = seen.prepared_looks,
            step = "left_out",
            "handover"
        );
    }
}

/// Waits until the successor is ready ([`Readiness`]) and `beside`, the export's clients and the months, is done
/// (`done`): the paths of the deployments it is ready with; none once `stop` fired. The deployments are looked at
/// meanwhile, so that the readiness remembers which were prepared while `beside` ran.
async fn ready_with<F: std::future::Future<Output = ()>>(
    watched: &mut [(String, watch::Receiver<bool>)],
    readiness: &mut Readiness,
    (beside, done): (&mut std::pin::Pin<&mut F>, &mut bool),
    stop: &CancellationToken,
) -> Option<BTreeSet<String>> {
    loop {
        let prepared: Vec<bool> = watched
            .iter_mut()
            .map(|(_, receiver)| *receiver.borrow_and_update())
            .collect();
        let now = Instant::now();
        let ready = readiness.at(now, &prepared);
        if let Some(ready) = ready.filter(|_| *done) {
            return Some(
                ready
                    .into_iter()
                    .filter_map(|index| watched.get(index).map(|(path, _)| path.clone()))
                    .collect(),
            );
        }
        let next = readiness.next(now);
        let changed = async {
            if watched.is_empty() {
                return std::future::pending().await;
            }
            let changes = watched
                .iter_mut()
                .map(|(_, receiver)| Box::pin(receiver.changed()));
            futures_util::future::select_all(changes).await.0
        };
        tokio::select! {
            () = stop.cancelled() => return None,
            () = beside.as_mut(), if !*done => *done = true,
            // a preparation ends only at its stop
            changed = changed => if changed.is_err() { return None },
            () = sleep_until(next) => {}
        }
    }
}

async fn sleep_until(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
#[path = "successor_tests.rs"]
pub(crate) mod tests;
