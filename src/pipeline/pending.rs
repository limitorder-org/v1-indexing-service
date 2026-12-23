//! The tokens whose metadata is not read yet (SYNC.md 5.3, "Pending tokens"): those with `metadata_block` 0 in the
//! state, whose batch committed before their fields were agreed. A deployment reads them again beside its task, up to
//! [`AT_ONCE`] at a time, the one tried least first: 1 s after it became pending, then 2 s, 4 s, ... up to 1 h after
//! its last try, [`TRIES`] in all, each within [`TRY`] for the fields still open. A token whose fields are all agreed,
//! or whose tries are used, is settled: the next batch sets it as a change of its last block (`chain_reads.rs`). The
//! pending tokens are the state's after each commit and rollback, so a rollback of that block, a restart or a takeover
//! reads them on, their tries counted anew. No try starts while the deployment is paused.

use alloy_primitives::{Address, B256};
use futures_util::StreamExt;
use futures_util::future::BoxFuture;
use futures_util::stream::FuturesUnordered;
use olobook_core::protocol::ids::TokenId;
use olobook_core::state::{DeploymentState, TokenMetadata};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use tokio::sync::Notify;
use tokio::time::{Instant, sleep_until, timeout_at};
use tokio_util::sync::CancellationToken;

use super::metadata::{self, Fields};
use crate::rpc::RpcTransport;
use crate::rpc::agree::Pool;

/// SYNC.md 5.3: the tries a pending token has, about 5 h with the waits between them.
pub const TRIES: u32 = 16;
/// SYNC.md 5.3: the pending tokens read at a time.
pub const AT_ONCE: usize = 4;
/// SYNC.md 5.3: the time a try has for its token's open fields together.
pub const TRY: Duration = Duration::from_secs(5);
/// SYNC.md 5.3: the longest wait before a try.
const LONGEST: Duration = Duration::from_secs(3_600);

/// The wait before the next try after `tries`: 1 s, 2 s, 4 s, ... up to 1 h.
fn wait(tries: u32) -> Duration {
    let seconds = 1_u64.checked_shl(tries).unwrap_or(u64::MAX);
    Duration::from_secs(seconds).min(LONGEST)
}

/// The token that metadata is read for. Its id alone does not name it: after a rollback the state can give the id to
/// another token, or to the same one registered at another height.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Key {
    /// Its id.
    pub id: TokenId,
    /// Its address.
    pub address: Address,
    /// The number of the block that registered it.
    pub registered: u64,
}

impl Key {
    /// Whether `state` holds this token, its metadata not read yet.
    pub fn is_pending_in(&self, state: &DeploymentState) -> bool {
        state.book().token(self.id).is_some_and(|token| {
            token.metadata_block == 0
                && token.address == self.address
                && token.registered_block == self.registered
        })
    }
}

/// The block a try reads at: its number, and its hash when the deployment holds it, else agreed by the try.
pub type At = (u64, Option<B256>);

/// What the pipeline and the tries share.
#[derive(Default)]
struct Shared {
    /// The state's pending tokens, with what it holds of them.
    tokens: BTreeMap<Key, Fields>,
    /// Those settled, until a batch that sets them is committed.
    settled: BTreeMap<Key, TokenMetadata>,
    /// Where the next try reads; none before the pipeline starts.
    at: Option<At>,
    paused: bool,
}

/// A deployment's pending tokens, as its pipeline holds them.
#[derive(Default)]
pub struct Pending {
    shared: Arc<(Mutex<Shared>, Notify)>,
}

fn lock(shared: &(Mutex<Shared>, Notify)) -> MutexGuard<'_, Shared> {
    shared.0.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Pending {
    /// Reads the pending tokens from `rpc`'s providers until `cancel` fires.
    pub fn spawn<T: RpcTransport>(&self, rpc: Arc<Pool<T>>, cancel: CancellationToken) {
        let shared = Arc::clone(&self.shared);
        tokio::spawn(async move {
            tokio::select! {
                () = cancel.cancelled() => {}
                () = tries(&shared, &rpc) => {}
            }
        });
    }

    /// The pending tokens are `state`'s from here on, read at `at`: at a start, and after each commit and rollback. A
    /// settled token that is no longer pending is set, and one whose registration was undone is gone: both are
    /// forgotten. How many are pending.
    pub fn follow(&self, state: &DeploymentState, at: At) -> usize {
        let tokens: BTreeMap<Key, Fields> = (state.book().tokens())
            .filter(|(_, token)| token.metadata_block == 0)
            .map(|(id, token)| {
                let key = Key {
                    id: *id,
                    address: token.address,
                    registered: token.registered_block,
                };
                (key, Fields::of(token))
            })
            .collect();
        let count = tokens.len();
        self.hold(tokens, at);
        count
    }

    /// The pending tokens are `tokens` from here on, read at `at`; a settled one not among them is forgotten.
    fn hold(&self, tokens: BTreeMap<Key, Fields>, at: At) {
        let mut shared = lock(&self.shared);
        shared.settled.retain(|key, _| tokens.contains_key(key));
        shared.tokens = tokens;
        shared.at = Some(at);
        drop(shared);
        self.shared.1.notify_one();
    }

    /// The deployment paused, or its pause was lifted: no try starts while it is paused.
    pub fn pause(&self, paused: bool) {
        lock(&self.shared).paused = paused;
        self.shared.1.notify_one();
    }

    /// The settled tokens, for the batch about to commit. They stay settled until [`Pending::follow`] sees them set in
    /// the committed state, so a batch that fails leaves them to the next one.
    pub fn settled(&self) -> Vec<(Key, TokenMetadata)> {
        (lock(&self.shared).settled.iter())
            .map(|(key, metadata)| (*key, metadata.clone()))
            .collect()
    }
}

/// A pending token between its tries.
struct Token {
    fields: Fields,
    tries: u32,
    /// When its next try is due.
    due: Instant,
    /// A try of it is in flight.
    reading: bool,
}

/// A try's end: its token, what is known of it after, and the block it read at.
type Tried = (Key, Fields, u64);

/// Tries the pending tokens as they come and go.
async fn tries<T: RpcTransport>(shared: &(Mutex<Shared>, Notify), rpc: &Pool<T>) {
    let mut tokens: BTreeMap<Key, Token> = BTreeMap::new();
    let mut reading: FuturesUnordered<BoxFuture<'_, Tried>> = FuturesUnordered::new();
    loop {
        let due = {
            let shared = lock(shared);
            let now = Instant::now();
            take(&mut tokens, &shared, now);
            match shared.at.filter(|_| !shared.paused) {
                Some(at) => {
                    while reading.len() < AT_ONCE
                        && let Some((key, fields)) = next(&mut tokens, now)
                    {
                        reading.push(Box::pin(tried(rpc, key, fields, at)));
                    }
                    (tokens.values().filter(|token| !token.reading))
                        .map(|token| token.due)
                        .min()
                        .filter(|_| reading.len() < AT_ONCE)
                }
                None => None,
            }
        };
        tokio::select! {
            () = shared.1.notified() => {}
            Some(tried) = reading.next() => ended(&mut tokens, shared, tried),
            () = until(due) => {}
        }
    }
}

/// Takes the pending tokens that are not settled: a new one is due after the first wait, and one no longer pending is
/// forgotten.
fn take(tokens: &mut BTreeMap<Key, Token>, shared: &Shared, now: Instant) {
    let open = |key: &Key| shared.tokens.contains_key(key) && !shared.settled.contains_key(key);
    tokens.retain(|key, _| open(key));
    for (key, fields) in shared.tokens.iter().filter(|(key, _)| open(key)) {
        tokens.entry(*key).or_insert_with(|| Token {
            fields: fields.clone(),
            tries: 0,
            due: later(now, wait(0)),
            reading: false,
        });
    }
}

/// `now` and `wait` after it; a clock that cannot hold it, `now`.
fn later(now: Instant, wait: Duration) -> Instant {
    now.checked_add(wait).unwrap_or(now)
}

/// The token to try next of those due, the one tried least first, marked as being read.
fn next(tokens: &mut BTreeMap<Key, Token>, now: Instant) -> Option<(Key, Fields)> {
    let (key, token) = tokens
        .iter_mut()
        .filter(|(_, token)| !token.reading && token.due <= now)
        .min_by_key(|(_, token)| (token.tries, token.due))?;
    token.reading = true;
    Some((*key, token.fields.clone()))
}

/// One try of a token's open fields at `at`, within [`TRY`], the agreement on its block's hash included.
async fn tried<T: RpcTransport>(
    rpc: &Pool<T>,
    key: Key,
    fields: Fields,
    (block, hash): At,
) -> Tried {
    let until = later(Instant::now(), TRY);
    let hash = match hash {
        Some(hash) => Some(hash),
        None => (timeout_at(until, rpc.agree_hash(block)).await)
            .ok()
            .and_then(Result::ok),
    };
    let fields = match hash {
        Some(hash) => metadata::read(rpc, key.address, fields, (hash, until)).await,
        None => fields,
    };
    (key, fields, block)
}

/// A try ended: its token is settled when nothing is open or its tries are used, else tried again after its wait. The
/// try of one no longer pending is dropped, one that a rollback took a moment ago included.
fn ended(
    tokens: &mut BTreeMap<Key, Token>,
    shared: &(Mutex<Shared>, Notify),
    (key, fields, block): Tried,
) {
    let Some(token) = tokens.get_mut(&key) else {
        return;
    };
    // at most TRIES
    token.tries = token.tries.saturating_add(1);
    token.reading = false;
    if fields.is_open() && token.tries < TRIES {
        token.due = later(Instant::now(), wait(token.tries));
        token.fields = fields;
        return;
    }
    if fields.is_open() {
        tracing::warn!(token = %key.address, token_id = key.id.0, "token metadata not read in {TRIES} tries: what is not read stays null");
    }
    tokens.remove(&key);
    let mut shared = lock(shared);
    if shared.tokens.contains_key(&key) {
        shared.settled.insert(key, fields.metadata(block));
    }
}

/// Sleeps until `due`, or for ever without one.
async fn until(due: Option<Instant>) {
    match due {
        Some(due) => sleep_until(due).await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
#[path = "pending_tests.rs"]
mod tests;
