//! One deployment's preparation by a planned handover's successor (SYNC.md 7.8, the successor's step 2): with providers
//! and a head trigger of its own, the head read once, it fetches on its own (10.4) every block above the cursor of the
//! state it follows, up to the known head and at most `live.max_lag_blocks` above that cursor, as the live mode would:
//! on the parent hash the block below it has, read with every clone and strategy registered below it and the hash a
//! provider named, resting on the held `fc` as its `Fz` (4.1), reason `prepared`. As the follower applies the writer's
//! blocks, the inputs at or below its cursor go; at a rollback or a reload, every input above the new cursor, and a
//! fetch asked for before it is not kept; an input that no longer rests on the block below it is fetched again. It is
//! **prepared** while the stream from the writer is up, the known head is at most `live.max_lag_blocks` above the held
//! cursor, and its per-block fetch has answered since the follower last loaded its snapshot, or every block between the
//! cursor and the known head is held. What it saw is kept for the log of a deployment the readiness leaves out (SYNC.md
//! 9, "A handover's logs").

use alloy_primitives::B256;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::api::state::Registry;
use crate::config::ChainConfig;
use crate::fetch::plan::{Contracts, Created};
use crate::follow::Following;
use crate::live::block_fetch::{BlockRequest, FetchError, Fetcher, Hedge};
use crate::live::heads::Heads;
use crate::live::heads::HeadsView;
use crate::pipeline::instructions::{BlockInput, Reason};
use crate::rpc::RpcTransport;
use crate::rpc::agree::{AgreeError, Pool};
use crate::view::Publisher;

/// How long a failed read waits before it is made again.
const AGAIN_AFTER: Duration = Duration::from_millis(250);
/// How often the preparation looks again with nothing new: the stream's state is not watched.
const LOOK_EVERY: Duration = Duration::from_millis(100);

/// The inputs a preparation holds, by block number.
pub type Inputs = Arc<Mutex<BTreeMap<u64, BlockInput>>>;
/// The follower's state the inputs were last kept in step with, set under the inputs' lock.
pub type Stamped = Arc<Mutex<Option<Stamp>>>;

/// The follower's state a preparation last kept its inputs in step with (SYNC.md 7.8, the successor's step 4): its
/// publisher and count of rollbacks.
#[derive(Clone)]
pub struct Stamp {
    /// The publisher the follower served the deployment with.
    pub publisher: Arc<Publisher>,
    /// The rollbacks it had applied, counted before the cursor was read.
    pub rollbacks: u64,
}

impl Stamp {
    /// Whether `publisher` serves the state the inputs are in step with: the same publisher, and no rollback since. One
    /// applied after the takeover took the inputs (the writer's last messages, still on their way) leaves an input of
    /// the branch it left, which may still rest on the cursor.
    pub fn current(&self, publisher: &Arc<Publisher>) -> bool {
        Arc::ptr_eq(&self.publisher, publisher) && publisher.rollbacks() == self.rollbacks
    }
}

/// What a preparation took from its successor's side, for its deployment's first run (SYNC.md 7.8, the successor's step
/// 4): `inputs`, and the headers pushed above the cursor (10.4), dropped when the state the follower serves with
/// `publisher` moved since the `stamp` they were last kept in step with (a rollback the follower applied before its
/// stop, or another publisher); whether they stay.
pub fn in_step_with(
    publisher: &Arc<Publisher>,
    stamp: Option<&Stamp>,
    (heads, inputs): (&Heads, &mut Vec<BlockInput>),
) -> bool {
    let current = stamp.is_some_and(|stamp| stamp.current(publisher));
    if !current {
        heads.rolled_back(publisher.view().block);
        inputs.clear();
    }
    current
}

/// The fetch in flight: the era it was requested in, its block and its task.
type Fetching = Option<(u64, u64, JoinHandle<()>)>;
/// What a fetch answered: its input, or the kind of its failure ([`error_kind`]).
type Answer = Result<BlockInput, &'static str>;
/// Where fetches send their answers, each with the era it was requested in.
type Results = tokio::sync::mpsc::Sender<(u64, Answer)>;
/// What a preparation saw, shared with the successor's readiness.
pub type Diagnosed = Arc<Mutex<Diagnosis>>;

/// What a preparation saw (SYNC.md 9, "A handover's logs": `left_out`), so that a deployment the readiness leaves out
/// says why it was not prepared. Its counts run from the preparation's start.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Diagnosis {
    /// Whether the head was read once (SYNC.md 7.8, the successor's step 2): no look comes before.
    pub head_read: bool,
    /// The held cursor at the last look; none while the follower holds no state.
    pub block: Option<u64>,
    /// The known head at the last look.
    pub known: Option<u64>,
    /// The inputs held at the last look.
    pub inputs: usize,
    /// Whether the stream from the writer was up at the last look.
    pub up: bool,
    /// From when the looks have seen the stream down, while they do.
    pub down_since: Option<Instant>,
    /// Whether the per-block fetch has answered with an input since the follower last loaded its snapshot.
    pub answered: bool,
    /// The block whose fetch is in flight, or failed and waits out its delay before it is made again.
    pub fetching: Option<u64>,
    /// The fetches that answered with an input.
    pub fetched: u64,
    /// Those whose input came at or below the follower's cursor: the writer published the block first.
    pub late: u64,
    /// The fetches that failed.
    pub failed: u64,
    /// The kind of the last failure, of a fetch or of the head read ([`error_kind`]); never a provider's own text.
    pub error: Option<&'static str>,
    /// The reloads seen: the follower serving the deployment with another publisher.
    pub reloads: u64,
    /// The looks that dropped the inputs after a rollback.
    pub rollbacks: u64,
    /// The looks.
    pub looks: u64,
    /// The looks that found the deployment prepared.
    pub prepared_looks: u64,
}

/// The kind of a failed read (SYNC.md 9, `left_out`): a fixed name, never the error's text, so that nothing a provider
/// answered reaches the log (CONTRIBUTING R26).
pub fn error_kind(error: &FetchError) -> &'static str {
    match error {
        FetchError::NotChained { .. } => "not_chained",
        FetchError::Agree(error) => agree_kind(error),
    }
}

/// The kind of a read that did not agree (SYNC.md 3.6).
fn agree_kind(error: &AgreeError) -> &'static str {
    match error {
        AgreeError::Split { .. } => "split",
        AgreeError::Disagreement { .. } => "disagreement",
        AgreeError::TooBig { .. } => "too_big",
        AgreeError::Unavailable { .. } => "unavailable",
    }
}

/// One count more.
fn more(count: &mut u64) {
    // a preparation's looks and fetches stay far below u64::MAX
    *count = count.saturating_add(1);
}

/// One deployment's preparation, over its providers' transport `T`.
pub struct Preparation<T> {
    /// Its path (API.md 1.7).
    pub path: String,
    /// Its chain.
    pub chain: ChainConfig,
    /// Its book's deployment block, its `deployments` row's.
    pub book_start: u64,
    /// Its providers, opened for it.
    pub rpc: Arc<Pool<T>>,
    /// Its head trigger, opened for it.
    pub heads: Heads,
    /// The inputs it holds.
    pub inputs: Inputs,
    /// The follower's state they were last kept in step with.
    pub stamp: Stamped,
    /// Whether it is prepared, as it changes.
    pub prepared: watch::Sender<bool>,
    /// What it saw.
    pub diagnosis: Diagnosed,
    /// The deployments the follower serves.
    pub registry: Arc<Registry>,
    /// The follower's streams.
    pub following: Arc<Following>,
}

/// What the state the follower holds says: its cursor from its view, its `fc` and what it registers from its state. A
/// publish between the two reads pairs a view with the next block's state; the input fetched on it is for that block,
/// which the next look drops.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Held {
    /// Its cursor block.
    pub block: u64,
    /// Its cursor hash.
    pub hash: B256,
    /// Its `fc` and hash.
    pub finalized: (u64, B256),
    /// The contracts it goes by.
    pub contracts: Contracts,
    /// The clones and strategies it registers.
    pub watched: Created,
}

/// Drops the inputs at or below the cursor `(block, hash)`, and every one from the first that is not the next block
/// resting on the one below it: what stays is a chain from the cursor + 1, with no gap.
pub fn keep_chained(inputs: &mut BTreeMap<u64, BlockInput>, (block, hash): (u64, B256)) {
    inputs.retain(|number, _| *number > block);
    let (mut next, mut parent) = (block.checked_add(1), hash);
    let mut broken = None;
    for (number, input) in inputs.iter() {
        if Some(*number) != next || input.parent_hash != parent {
            broken = Some(*number);
            break;
        }
        (next, parent) = (number.checked_add(1), input.hash);
    }
    if let Some(from) = broken {
        drop(inputs.split_off(&from));
    }
}

/// Whether a deployment is prepared (SYNC.md 7.8, the successor's step 2): its stream up, a known head at most
/// `max_lag` above the held cursor `block`, and its per-block fetch `answered` with an input since the follower last
/// loaded its snapshot, or every block between the cursor and the known head held (`held` of them, a chain from the
/// cursor + 1). The inputs need not reach the known head: on a chain whose blocks come about as fast as the writer
/// publishes them, the successor's fetch of the newest block races the writer's own.
pub fn is_prepared(
    (up, answered): (bool, bool),
    known: Option<u64>,
    (block, held): (u64, usize),
    max_lag: u64,
) -> bool {
    let held = u64::try_from(held).unwrap_or(u64::MAX);
    // block numbers and counts stay far below u64::MAX
    up && known.is_some_and(|known| {
        known <= block.saturating_add(max_lag) && (answered || known <= block.saturating_add(held))
    })
}

/// What the preparation reads of the follower's state of a deployment.
fn held_of(publisher: &Publisher) -> Held {
    let view = publisher.view();
    publisher.with_served(|served| {
        let cursor = served.state().book().cursor();
        Held {
            block: view.block,
            hash: view.hash,
            finalized: (cursor.finalized_block, cursor.finalized_hash),
            contracts: Contracts::of(served.state()),
            watched: Created::of(served.state()),
        }
    })
}

/// The preparation's view of the follower: its publisher, whose moves it waits on, the count of rollbacks it saw last,
/// and the era of its inputs, which changes at each drop above the cursor: a fetch is tagged with the era it was
/// requested in. Whether the per-block fetch has answered since the publisher was last replaced, and the reloads and
/// rollbacks it saw.
#[derive(Default)]
struct Seen {
    publisher: Option<Arc<Publisher>>,
    moves: Option<watch::Receiver<u64>>,
    last: Option<u64>,
    era: u64,
    answered: bool,
    reloads: u64,
    rollbacks: u64,
}

impl Seen {
    fn next_era(&mut self) {
        // an era is only compared for equality, and wraps far beyond any preparation's drops
        self.era = self.era.wrapping_add(1);
    }

    /// [`keep_in_step`] on this view: a new era when it dropped the inputs above the cursor.
    fn in_step(&mut self, inputs: &mut BTreeMap<u64, BlockInput>, held: &Held, rollbacks: u64) {
        if keep_in_step(inputs, held, rollbacks, &mut self.last) {
            self.next_era();
            more(&mut self.rollbacks);
        }
    }

    /// A fetched input kept, only when fetched in the era it is still (SYNC.md 7.8, the successor's step 2): one
    /// requested before the last reload or rollback rests on a state the follower no longer holds, though it may still
    /// rest on the cursor. Any era's input shows that the per-block fetch answers.
    fn fetched(&mut self, (era, input): (u64, BlockInput), inputs: &mut BTreeMap<u64, BlockInput>) {
        self.answered = true;
        if era == self.era {
            inputs.insert(input.number, input);
        }
    }

    /// A reload when the follower serves the deployment with a publisher other than the last one seen (a new snapshot
    /// loaded): its moves are waited on from then on, every input is dropped, and the per-block fetch has to answer
    /// again (SYNC.md 7.8, the successor's step 2).
    fn reloaded(&mut self, publisher: &Arc<Publisher>, inputs: &mut BTreeMap<u64, BlockInput>) {
        if self
            .publisher
            .as_ref()
            .is_none_or(|seen| !Arc::ptr_eq(seen, publisher))
        {
            if self.publisher.is_some() {
                more(&mut self.reloads);
            }
            self.answered = false;
            self.publisher = Some(Arc::clone(publisher));
            self.moves = Some(publisher.moves());
            self.last = None;
            inputs.clear();
            self.next_era();
        }
    }
}

/// The inputs kept in step with the follower's state `held`, its publisher having applied `rollbacks` rollbacks
/// (SYNC.md 7.8, the successor's step 2): every one above its cursor dropped after a rollback since the look that saw
/// `last`, those at or below it, and those that no longer chain. A rollback the looks did not see apart, the writer's
/// block and its rollback between two of them, still drops the inputs resting on the block it replaced. Whether it
/// dropped the inputs above the cursor.
pub fn keep_in_step(
    inputs: &mut BTreeMap<u64, BlockInput>,
    held: &Held,
    rollbacks: u64,
    last: &mut Option<u64>,
) -> bool {
    let moved = last.is_some_and(|last| last != rollbacks);
    if moved {
        inputs.retain(|number, _| *number <= held.block);
    }
    *last = Some(rollbacks);
    keep_chained(inputs, (held.block, held.hash));
    moved
}

impl<T: RpcTransport> Preparation<T> {
    /// Runs until `cancel` fires.
    pub async fn run(self, cancel: CancellationToken) {
        if !self.read_head(&cancel).await {
            return;
        }
        self.diagnosis().head_read = true;
        let mut view = self.heads.view();
        let mut seen = Seen::default();
        let (results, mut fetched) = tokio::sync::mpsc::channel(1);
        let mut fetch: Fetching = None;
        let mut logged = false;
        loop {
            let prepared = self.turn(&mut seen, (&mut fetch, &results), &mut logged, &view);
            self.prepared
                .send_if_modified(|was| std::mem::replace(was, prepared) != prepared);
            tokio::select! {
                () = cancel.cancelled() => {
                    if let Some((_, _, fetch)) = fetch.take() {
                        fetch.abort();
                    }
                    return;
                }
                Some(answer) = fetched.recv() => self.received(&mut seen, answer),
                () = moved(&mut seen.moves) => {}
                _ = view.changed() => {}
                () = tokio::time::sleep(LOOK_EVERY) => {}
            }
        }
    }

    /// SYNC.md 7.8: the head read once, which starts the known head before any notification; false once `cancel` fired.
    async fn read_head(&self, cancel: &CancellationToken) -> bool {
        // the head poll stands for the notifications while no WebSocket is connected (SYNC.md 10.3)
        self.heads.poll_while_live(true);
        loop {
            let read = tokio::select! {
                () = cancel.cancelled() => return false,
                head = self.rpc.head() => head,
            };
            match read {
                Ok(head) => {
                    self.heads.raise_known(head);
                    return true;
                }
                Err(error) => {
                    self.diagnosis().error = Some(agree_kind(&error));
                    tracing::warn!(chain = self.chain.chain_id, %error, "handover: the head could not be read");
                    tokio::select! {
                        () = cancel.cancelled() => return false,
                        () = tokio::time::sleep(AGAIN_AFTER) => {}
                    }
                }
            }
        }
    }

    /// One look at the follower's state and the head: the inputs dropped that no longer hold, the next block fetched,
    /// whether the deployment is prepared.
    fn turn(
        &self,
        seen: &mut Seen,
        (fetch, results): (&mut Fetching, &Results),
        logged: &mut bool,
        view: &watch::Receiver<HeadsView>,
    ) -> bool {
        let up = self.following.up(&self.path);
        let Some(held) = self.follow(seen) else {
            let known = view.borrow().known;
            let look = (None, known, 0, up, false);
            self.note(seen, look, fetch);
            return false;
        };
        // a fetch of an era gone would be dropped on its return: the next block is fetched at once instead
        if let Some((_, _, gone)) = fetch.take_if(|(era, _, _)| *era != seen.era) {
            gone.abort();
        }
        let max_lag = u64::from(self.chain.live_settings().max_lag_blocks);
        let known = view.borrow().known;
        let inputs = self.lock().clone();
        // the inputs are a chain from the cursor + 1, the next block above them: block numbers and the inputs' count
        // stay far below u64::MAX
        let next = held
            .block
            .saturating_add(1)
            .saturating_add(u64::try_from(inputs.len()).unwrap_or(u64::MAX));
        let top = known.map(|known| known.min(held.block.saturating_add(max_lag)));
        if fetch
            .as_ref()
            .is_none_or(|(_, _, fetch)| fetch.is_finished())
            && top.is_some_and(|top| next <= top)
        {
            let fetching = self.fetch((&held, &inputs, view), next, (seen.era, results.clone()));
            *fetch = Some((seen.era, next, fetching));
        }
        let shape = (held.block, inputs.len());
        let prepared = is_prepared((up, seen.answered), known, shape, max_lag);
        self.note(
            seen,
            (Some(held.block), known, inputs.len(), up, prepared),
            fetch,
        );
        if prepared && !*logged {
            *logged = true;
            tracing::info!(
                chain = self.chain.chain_id,
                block = held.block,
                known,
                inputs = inputs.len(),
                answered = seen.answered,
                step = "prepared",
                "handover"
            );
        }
        prepared
    }

    /// A look's findings kept in the diagnosis: the held cursor, the known head, the inputs held, whether the stream
    /// was up, and whether it found the deployment prepared.
    fn note(
        &self,
        seen: &Seen,
        (block, known, inputs, up, prepared): (Option<u64>, Option<u64>, usize, bool, bool),
        fetch: &Fetching,
    ) {
        let fetching = fetch
            .as_ref()
            .filter(|(_, _, task)| !task.is_finished())
            .map(|(_, block, _)| *block);
        let mut diagnosis = self.diagnosis();
        more(&mut diagnosis.looks);
        if prepared {
            more(&mut diagnosis.prepared_looks);
        }
        diagnosis.down_since = if up {
            None
        } else {
            diagnosis.down_since.or_else(|| Some(Instant::now()))
        };
        diagnosis.block = block;
        diagnosis.known = known;
        diagnosis.inputs = inputs;
        diagnosis.up = up;
        diagnosis.fetching = fetching;
        diagnosis.answered = seen.answered;
        diagnosis.reloads = seen.reloads;
        diagnosis.rollbacks = seen.rollbacks;
    }

    /// A fetch's answer: its input kept by [`Seen::fetched`], and counted, as late when the follower's cursor is
    /// already at or above its block; or its failure counted, with its kind.
    fn received(&self, seen: &mut Seen, (era, answer): (u64, Answer)) {
        match answer {
            Ok(input) => {
                let cursor =
                    (self.registry.get(&self.path)).map(|served| served.publisher.view().block);
                {
                    let mut diagnosis = self.diagnosis();
                    more(&mut diagnosis.fetched);
                    if cursor.is_some_and(|cursor| input.number <= cursor) {
                        more(&mut diagnosis.late);
                    }
                }
                seen.fetched((era, input), &mut self.lock());
            }
            Err(kind) => {
                let mut diagnosis = self.diagnosis();
                more(&mut diagnosis.failed);
                diagnosis.error = Some(kind);
            }
        }
    }

    /// The follower's state of the deployment, the inputs kept in step with it: all of them dropped at a reload (a new
    /// publisher), the rest by [`keep_in_step`]; no header pushed above the cursor stands after a drop of those above
    /// it (10.4, "Pushed headers"). The latest `Fz` the preparation's reads go by is the held `fc`, as the live mode's
    /// is never below it (3.6). None while the follower holds none.
    fn follow(&self, seen: &mut Seen) -> Option<Held> {
        let served = self.registry.get(&self.path)?;
        let era = seen.era;
        seen.reloaded(&served.publisher, &mut self.lock());
        // counted before the cursor is read: a rollback between the two is seen at the next look
        let rollbacks = served.publisher.rollbacks();
        let held = held_of(&served.publisher);
        let mut inputs = self.lock();
        seen.in_step(&mut inputs, &held, rollbacks);
        *self.stamp.lock().unwrap_or_else(PoisonError::into_inner) = Some(Stamp {
            publisher: Arc::clone(&served.publisher),
            rollbacks,
        });
        drop(inputs);
        if seen.era != era {
            self.heads.rolled_back(held.block);
        }
        self.rpc.never_back(held.finalized);
        Some(held)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<u64, BlockInput>> {
        self.inputs.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn diagnosis(&self) -> std::sync::MutexGuard<'_, Diagnosis> {
        self.diagnosis
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Block `number` fetched on its own (SYNC.md 10.4), with hedged asks as in the live mode, resting on the chain the
    /// held state and the inputs below it make, read with every clone and strategy they register, and sent on
    /// `results` with the era it was requested in; a failed read sends the kind of its failure, and is made again
    /// later.
    fn fetch(
        &self,
        (held, inputs, view): (
            &Held,
            &BTreeMap<u64, BlockInput>,
            &watch::Receiver<HeadsView>,
        ),
        number: u64,
        (era, results): (u64, Results),
    ) -> JoinHandle<()> {
        let mut watched = held.watched.clone();
        for input in inputs.values() {
            watched.extend(&input.creations);
        }
        let parent = inputs
            .values()
            .next_back()
            .map_or(held.hash, |input| input.hash);
        let request = BlockRequest {
            number,
            parent: Some(parent),
            watched,
        };
        let (rpc, contracts, finalized) = (
            Arc::clone(&self.rpc),
            held.contracts.clone(),
            held.finalized,
        );
        let book_start = self.book_start;
        let chain = self.chain.chain_id;
        let settings = self.chain.live_settings();
        let push_headers = settings.push_headers;
        let hedge = successors_hedge(view, settings.fetch_hedge_ms);
        tokio::spawn(async move {
            let fetcher = Fetcher {
                pool: &rpc,
                contracts: &contracts,
                book_start,
                // a successor reads every block's logs (SYNC.md 10.4, "The logs bloom")
                logs_bloom: None,
                push_headers,
            };
            match fetcher.block(&request, finalized, &hedge).await {
                Ok(input) => {
                    let input = BlockInput {
                        reason: Reason::Prepared,
                        ..input
                    };
                    drop(results.send((era, Ok(input))).await);
                }
                Err(error) => {
                    tracing::debug!(chain, block = number, %error, "handover: a block could not be fetched");
                    drop(results.send((era, Err(error_kind(&error)))).await);
                    tokio::time::sleep(AGAIN_AFTER).await;
                }
            }
        })
    }
}

/// A successor's hedged asks (SYNC.md 7.8, 10.4): as the live mode's, but not counted: it fetches the blocks the writer
/// applies, and the hedged asks are read against the blocks applied (SYNC.md 9).
fn successors_hedge(view: &watch::Receiver<HeadsView>, fetch_hedge_ms: u32) -> Hedge {
    Hedge::new(view.clone(), fetch_hedge_ms).uncounted()
}

/// The follower's next publish or rollback; never without a publisher.
async fn moved(moves: &mut Option<watch::Receiver<u64>>) {
    match moves.as_mut() {
        Some(moves) => {
            if moves.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        }
        None => std::future::pending().await,
    }
}

#[cfg(test)]
#[path = "prepare_tests.rs"]
pub(crate) mod tests;

#[cfg(test)]
#[path = "prepare_race_tests.rs"]
mod race_tests;
