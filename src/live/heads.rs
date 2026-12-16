//! The head trigger (SYNC.md 10.3): one connection per provider with an `rpc_ws` entry (`rpc/ws.rs`), its `newHeads`
//! parsed; the known head `h`, the highest number any provider names, set back to the round's head at an entry into the
//! live mode when it is more than `live.max_lag_blocks` above it (10.1); for each recent number, the hash each provider
//! named for it, which the per-block fetch uses to read a block's logs with its header and the rollback handler as
//! hints (10.5), and the logs bloom it gave with it, the per-block fetch's hint of whether to ask for the logs at all
//! (10.4, "The logs bloom"). The first notice of a number starts its clock (`olobook_head_to_api_seconds`, SYNC.md 9). While no
//! provider's WebSocket is connected and the live mode runs, the latest header of the first `T` healthy providers is
//! read every `fetch.poll_ms` instead (the head poll): the lowest of their numbers is a head, and each provider's hash
//! is kept as a notification's. A notice is data only for a block taken from its pushed headers (10.3; 10.4, "Pushed
//! blocks"), on a chain with `live.push_empty_blocks`, whose notices are watched for what is inconsistent in them.

use alloy_primitives::{B256, Bloom};
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Notify, mpsc, watch};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::push::{self, Pushes};
use crate::config::ChainConfig;
use crate::rpc::RpcTransport;
use crate::rpc::agree::Pool;
use crate::rpc::ws::{Connection, Endpoint, Link, NewHead};

/// How many recent numbers keep the hashes providers named: a fork deeper than this is still found by the next block
/// that does not chain (SYNC.md 10.5).
const RECENT: usize = 256;

/// How many parsed notices wait for the trigger's task; a provider's connection waits while they are this many.
const NOTICES: usize = 1_024;

/// What the head trigger knows.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HeadsView {
    /// The known head `h`; none before the first notice.
    pub known: Option<u64>,
    /// For each recent number, the hash each provider (by its index) named for it.
    pub seen: BTreeMap<u64, BTreeMap<usize, B256>>,
    /// For each recent number, the notification each provider named its hash with; none when the head poll did.
    pub pushed: BTreeMap<u64, BTreeMap<usize, HeadNotice>>,
    /// The providers whose WebSocket is connected and subscribed.
    pub connected: usize,
}

impl HeadsView {
    /// A hash a provider named for `number` (the first provider's in list order), if any.
    pub fn hash_of(&self, number: u64) -> Option<B256> {
        self.seen
            .get(&number)
            .and_then(|by| by.values().next().copied())
    }

    /// The hash provider `index` named for `number`, if it named one (SYNC.md 10.4: it is asked with its own).
    pub fn hash_by(&self, index: usize, number: u64) -> Option<B256> {
        self.seen.get(&number)?.get(&index).copied()
    }

    /// The logs bloom given with [`Self::hash_of`]'s hash, by the same provider, if it gave one (SYNC.md 10.4, "The
    /// logs bloom").
    pub fn bloom_of(&self, number: u64) -> Option<Bloom> {
        let first = *self.seen.get(&number)?.keys().next()?;
        self.bloom_by(first, number)
    }

    /// The logs bloom provider `index` gave for `number`, if it gave one (SYNC.md 10.4: it is asked with its own).
    pub fn bloom_by(&self, index: usize, number: u64) -> Option<Bloom> {
        self.pushed.get(&number)?.get(&index)?.head.logs_bloom
    }

    /// Whether provider `index` has named `number` (SYNC.md 10.4, "Hedged asks"): its own notifications named it or a
    /// higher number, among the recent numbers kept.
    pub fn has_named(&self, index: usize, number: u64) -> bool {
        self.seen
            .range(number..)
            .any(|(_, by)| by.contains_key(&index))
    }
}

/// One provider's `newHeads` notification, parsed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HeadNotice {
    /// The provider's index in `rpc_http`.
    pub provider: usize,
    /// The header.
    pub head: NewHead,
    /// When it was received.
    pub received: Instant,
}

/// One deployment's head trigger. It stops when the token it was started with is cancelled.
#[derive(Clone, Debug)]
pub struct Heads {
    view: watch::Receiver<HeadsView>,
    /// The view's sender, shared with the trigger's task, so that a reset is in effect at once.
    known: Arc<watch::Sender<HeadsView>>,
    /// The deployment's chain, the label of its metrics.
    label: String,
    wake: Arc<Notify>,
    polling: Arc<watch::Sender<bool>>,
}

impl Heads {
    /// The view, as it changes.
    pub fn view(&self) -> watch::Receiver<HeadsView> {
        self.view.clone()
    }

    /// Notified at each new known head: an idle catch-up round's wake (SYNC.md 2.1).
    pub fn wake(&self) -> Arc<Notify> {
        Arc::clone(&self.wake)
    }

    /// Turns the head poll on while the live mode runs, off when it ends (SYNC.md 10.3).
    pub fn poll_while_live(&self, live: bool) {
        self.polling.send_replace(live);
    }

    /// SYNC.md 7.8: the head a successor read once, which starts the known head before any notification; a lower one
    /// changes nothing.
    pub fn raise_known(&self, head: u64) {
        self.known.send_if_modified(|view| {
            let higher = view.known.is_none_or(|known| head > known);
            if higher {
                view.known = Some(head);
            }
            higher
        });
    }

    /// SYNC.md 10.1: a known head more than `max_lag` above `head`, the head the round that hands over to the live
    /// mode agreed on, is set back to it, and the first notices above it are forgotten (SYNC.md 9); a higher one comes
    /// only with a later notice. One provider's number named in error thus hands the live mode back once, not at every
    /// entry, while a head the last round's notices raised within reach stays.
    pub fn reset_known(&self, head: u64, max_lag: u64) {
        let reset = self.known.send_if_modified(|view| {
            // a block number stays far below u64::MAX
            let far = view
                .known
                .is_some_and(|known| known > head.saturating_add(max_lag));
            if far {
                view.known = Some(head);
            }
            far
        });
        if reset {
            crate::metrics::forget_heads_above(&self.label, head);
        }
    }
}

/// Starts the head trigger of `chain` over `rpc`, its providers; it stops when `cancel` fires.
pub fn spawn<T: RpcTransport>(
    rpc: Arc<Pool<T>>,
    chain: &ChainConfig,
    cancel: &CancellationToken,
) -> Heads {
    let label = crate::metrics::chain(chain.chain_id);
    let silence = Duration::from_millis(u64::from(chain.live_settings().ws_silence_ms));
    let (sender, receiver) = mpsc::channel(NOTICES);
    let mut links = Vec::new();
    for (provider, url) in chain.rpc_ws.entries().iter().enumerate() {
        // a provider without a WebSocket has no connection, and so no `olobook_ws_connected` (SYNC.md 9)
        let Some(url) = url else { continue };
        let connection = Connection::spawn(
            Endpoint {
                provider,
                url: url.clone(),
                chain_id: chain.chain_id,
                silence,
                label: label.clone(),
            },
            cancel.child_token(),
        );
        links.push(connection.link());
        tokio::spawn(forward(connection, sender.clone()));
    }
    drop(sender);
    let (view, viewed) = watch::channel(HeadsView::default());
    let view = Arc::new(view);
    let (polling, live) = watch::channel(false);
    let wake = Arc::new(Notify::new());
    let follow = Follow {
        rpc,
        label: label.clone(),
        pushes: Pushes::of(chain.chain_id, chain.live_settings().push_empty_blocks),
        view: Arc::clone(&view),
        wake: Arc::clone(&wake),
    };
    let poll = Duration::from_millis(u64::from(chain.poll_ms()));
    tokio::spawn(follow.run((receiver, links, live), poll, cancel.clone()));
    Heads {
        view: viewed,
        known: view,
        label,
        wake,
        polling: Arc::new(polling),
    }
}

/// One provider's `newHeads`, parsed, to the trigger, until its connection stops.
async fn forward(connection: Connection, notices: mpsc::Sender<HeadNotice>) {
    let provider = connection.provider();
    let mut subscription = connection.subscribe(json!(["newHeads"]), 64);
    while let Some(note) = subscription.next().await {
        let Some(head) = NewHead::parse(&note.result) else {
            tracing::warn!(provider, "rpc_ws: a newHeads notification without a header");
            continue;
        };
        let notice = HeadNotice {
            provider,
            head,
            received: note.received,
        };
        if notices.send(notice).await.is_err() {
            return;
        }
    }
}

struct Follow<T> {
    rpc: Arc<Pool<T>>,
    label: String,
    /// The chain's pushed blocks, when its config has them.
    pushes: Option<Pushes>,
    view: Arc<watch::Sender<HeadsView>>,
    wake: Arc<Notify>,
}

impl<T: RpcTransport> Follow<T> {
    /// `provider` named `hash` for `number` at `received`, by `notice` or by the head poll; `head` whether `number` is a
    /// head (a poll's lowest is).
    fn named(
        &self,
        provider: usize,
        (number, hash, notice): (u64, B256, Option<HeadNotice>),
        received: Instant,
        head: bool,
    ) {
        if head {
            crate::metrics::head_seen_at(&self.label, number, received.into_std());
        }
        let mut moved = false;
        self.view.send_modify(|view| {
            view.seen.entry(number).or_default().insert(provider, hash);
            match notice {
                Some(notice) => {
                    view.pushed
                        .entry(number)
                        .or_default()
                        .insert(provider, notice);
                }
                None => {
                    if let Some(by) = view.pushed.get_mut(&number) {
                        by.remove(&provider);
                    }
                }
            }
            while view.seen.len() > RECENT {
                view.seen.pop_first();
            }
            if let Some(&oldest) = view.seen.keys().next() {
                view.pushed.retain(|kept, _| *kept >= oldest);
            }
            if head && view.known.is_none_or(|known| number > known) {
                view.known = Some(number);
                moved = true;
            }
        });
        if moved {
            self.wake.notify_one();
        }
    }

    /// A WebSocket notice: counted, and timed against the number's first notice (SYNC.md 9); one that is inconsistent
    /// turns the chain's pushed blocks off before any reader sees it (10.4, "Pushed blocks").
    fn notice(&self, notice: HeadNotice) {
        crate::metrics::head_notice(&self.label, notice.provider);
        let number = notice.head.number;
        if let Some(pushes) = self.pushes.filter(|pushes| pushes.active())
            && let Some((reason, what)) = push::inconsistency(&self.view.borrow(), &notice)
        {
            pushes.inconsistent(reason, number, &what);
        }
        self.named(
            notice.provider,
            (number, notice.head.hash, Some(notice)),
            notice.received,
            true,
        );
        if let Some(first) = crate::metrics::first_seen(&self.label, number) {
            let after = notice.received.into_std().saturating_duration_since(first);
            crate::metrics::head_arrival(&self.label, notice.provider, after.as_secs_f64());
        }
    }

    /// The head poll, unless the shutdown comes first (SYNC.md 7.6: a read in flight is abandoned): whether it ran.
    async fn polled(&self, cancel: &CancellationToken) -> bool {
        tokio::select! {
            () = cancel.cancelled() => false,
            () = self.poll() => true,
        }
    }

    /// The head poll (SYNC.md 10.3, "No WebSocket").
    async fn poll(&self) {
        match self.rpc.latest().await {
            Ok(latest) => {
                let received = Instant::now();
                let lowest = latest
                    .iter()
                    .map(|(_, header)| header.number.to::<u64>())
                    .min();
                for (provider, header) in &latest {
                    let number: u64 = header.number.to();
                    self.named(
                        *provider,
                        (number, header.hash, None),
                        received,
                        Some(number) == lowest,
                    );
                }
            }
            Err(error) => tracing::warn!(chain = self.label, %error, "head poll failed"),
        }
    }

    async fn run(
        self,
        (mut notices, mut links, mut live): (
            mpsc::Receiver<HeadNotice>,
            Vec<watch::Receiver<Link>>,
            watch::Receiver<bool>,
        ),
        every: Duration,
        cancel: CancellationToken,
    ) {
        let mut ticker = tokio::time::interval(every);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut open = true;
        loop {
            let connected = links
                .iter()
                .filter(|link| matches!(*link.borrow(), Link::Up))
                .count();
            self.view.send_if_modified(|view| {
                let changed = view.connected != connected;
                view.connected = connected;
                changed
            });
            let polling = connected == 0 && *live.borrow();
            let any_link = async {
                if links.is_empty() {
                    std::future::pending::<()>().await;
                }
                let changes = links.iter_mut().map(|link| Box::pin(link.changed()));
                let (changed, index, _) = futures_util::future::select_all(changes).await;
                // a connection that stopped for good changes no more
                changed.err().map(|_| index)
            };
            tokio::select! {
                () = cancel.cancelled() => return,
                notice = notices.recv(), if open => match notice {
                    Some(notice) => self.notice(notice),
                    None => open = false,
                },
                stopped = any_link => {
                    if let Some(index) = stopped {
                        links.remove(index);
                    }
                }
                changed = live.changed() => {
                    if changed.is_err() {
                        return;
                    }
                }
                _ = ticker.tick(), if polling => {
                    if !self.polled(&cancel).await {
                        return;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "heads_tests.rs"]
mod tests;
