//! The head trigger (SYNC.md 10.3): one connection per provider with an `rpc_ws` entry (`rpc/ws.rs`), its `newHeads`
//! parsed; the known head `h`, the highest of the heads the providers' latest pushes name, set back to the round's head
//! at an entry into the live mode when it is more than `live.max_lag_blocks` above it (10.1); for each recent number,
//! the hash each provider named for it, which the rollback handler uses as hints (10.5) and the live mode's reads to
//! ask the providers that have the block (10.4, "Hedged asks"); and the headers each provider pushed that stand
//! (`push`), which the per-block fetch takes once enough of them are alike (10.4, "Pushed headers"). The first notice
//! of a number starts its clock (`olobook_head_to_api_seconds`, SYNC.md 9). While the live mode runs and no provider
//! has pushed a head since it was connected, the latest header of the first `T` healthy providers is read every
//! `fetch.poll_ms` instead (the head poll): the lowest of their numbers is the known head, and each provider's hash is
//! kept as a notification's.

use alloy_primitives::B256;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Notify, mpsc, watch};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::push::Pushes;
use crate::config::ChainConfig;
use crate::rpc::RpcTransport;
use crate::rpc::agree::Pool;
use crate::rpc::ws::{Connection, Endpoint, Link, NewHead};

/// How many recent numbers keep the hashes providers named: a fork deeper than this is still found by the next block
/// that does not chain (SYNC.md 10.5).
pub const RECENT: usize = 256;

/// How many parsed notices wait for the trigger's task; a provider's connection waits while they are this many.
const NOTICES: usize = 1_024;

/// What the head trigger knows.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HeadsView {
    /// The known head `h`; none before the first notice.
    pub known: Option<u64>,
    /// For each recent number, the hash each provider (by its index) named for it.
    pub seen: BTreeMap<u64, BTreeMap<usize, B256>>,
    /// The headers each provider pushed that stand (SYNC.md 10.4, "Pushed headers"); none of one that is not connected.
    pub pushes: BTreeMap<usize, Pushes>,
    /// The providers whose WebSocket is connected and subscribed.
    pub connected: BTreeSet<usize>,
}

impl HeadsView {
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

    /// SYNC.md 4.3 step 5: the deployment rolled back to `to`: no header pushed above it stands any more, whichever
    /// provider's (10.4, "Pushed headers").
    pub fn rolled_back(&self, to: u64) {
        self.known.send_if_modified(|view| {
            for pushes in view.pushes.values_mut() {
                pushes.rolled_back(to);
            }
            // nothing new for those that wait on the view
            false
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
                (view.pushes).retain(|_, pushes| pushes.head() <= head.saturating_add(max_lag));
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
        links.push((provider, connection.link()));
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

/// Each provider's connection's state, as it changes.
type Links = Vec<(usize, watch::Receiver<Link>)>;

struct Follow<T> {
    rpc: Arc<Pool<T>>,
    label: String,
    view: Arc<watch::Sender<HeadsView>>,
    wake: Arc<Notify>,
}

impl<T: RpcTransport> Follow<T> {
    /// `provider` named `hash` for `number` at `received`, by `notice` or by the head poll; `head` whether `number` is a
    /// head (a poll's lowest is). The known head is then the highest of the providers' latest pushes, or the poll's: it
    /// falls with them, after a reorg to a lower head.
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
            let mut known = head.then_some(number);
            if let Some(notice) = notice {
                view.pushes.entry(provider).or_default().push(notice);
                known = view.pushes.values().map(Pushes::head).max();
            }
            while view.seen.len() > RECENT {
                view.seen.pop_first();
            }
            if known.is_some() {
                moved = known > view.known;
                view.known = known;
            }
        });
        if moved {
            self.wake.notify_one();
        }
    }

    /// The next WebSocket notice; whether there was one: none comes once every connection has stopped.
    fn heard(&self, notice: Option<HeadNotice>) -> bool {
        notice.map(|notice| self.notice(notice)).is_some()
    }

    /// A WebSocket notice: counted, and timed against the number's first notice (SYNC.md 9).
    fn notice(&self, notice: HeadNotice) {
        crate::metrics::head_notice(&self.label, notice.provider);
        let number = notice.head.number;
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
            Links,
            watch::Receiver<bool>,
        ),
        every: Duration,
        cancel: CancellationToken,
    ) {
        let mut ticker = tokio::time::interval(every);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut open = true;
        loop {
            let connected: BTreeSet<usize> = links
                .iter()
                .filter(|(_, link)| matches!(*link.borrow(), Link::Up))
                .map(|(provider, _)| *provider)
                .collect();
            let mut polling = *live.borrow();
            self.view.send_if_modified(|view| {
                // at each turn: a push may still come here after its connection ended
                view.pushes
                    .retain(|provider, _| connected.contains(provider));
                polling &= view.pushes.is_empty();
                let changed = view.connected != connected;
                view.connected = connected;
                changed
            });
            let any_link = async {
                if links.is_empty() {
                    std::future::pending::<()>().await;
                }
                let changes = links.iter_mut().map(|(_, link)| Box::pin(link.changed()));
                let (changed, index, _) = futures_util::future::select_all(changes).await;
                // a connection that stopped for good changes no more
                changed.err().map(|_| index)
            };
            tokio::select! {
                () = cancel.cancelled() => return,
                notice = notices.recv(), if open => open = self.heard(notice),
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
                // SYNC.md 7.6: a read in flight is abandoned at the shutdown; and at a push, which it stands in for
                _ = ticker.tick(), if polling => tokio::select! {
                    () = cancel.cancelled() => return,
                    notice = notices.recv(), if open => open = self.heard(notice),
                    () = self.poll() => {}
                },
            }
        }
    }
}

#[cfg(test)]
#[path = "heads_tests.rs"]
pub(crate) mod tests;
