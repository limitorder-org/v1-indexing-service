//! What a deployment has published (SYNC.md 6.3; STATE.md 4.2; API.md 1.3, 4): the published view every API handler
//! reads, replaced atomically after each commit and publish; the events window of the last `events_window_secs` of
//! block time, which serves `/events` and stream resumes; and the broadcast to the stream's subscribers. Only a batch
//! known committed is published, so a client never sees a block the database does not hold. A reload closes every
//! stream with 4410 (SYNC.md 7.3, 7.5).

pub mod message;
pub mod served;
pub mod wire;

use alloy_primitives::B256;
use arc_swap::ArcSwap;
use olobook_core::state::{DeploymentState, StateHashes};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use tokio::sync::broadcast;

pub use message::{
    BlockMessage, FinalizedMessage, MessageFlipFactory, MessageLog, MessageSources, MessageToken,
    RollbackMessage,
};
pub use served::{Served, ServedError};

use crate::store::cursor::CursorStatus;

/// API.md 4.3 (flow control): a connection keeps up to 1,000 unsent messages.
pub const STREAM_BUFFER: usize = 1_000;

/// The published view (API.md 1.3): the block every response of the deployment is read at.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishedView {
    /// The deployment's generation (SCHEMA.md 2.1).
    pub generation: i64,
    /// The last published block.
    pub block: u64,
    /// Its hash.
    pub hash: B256,
    /// Its time.
    pub time: u64,
    /// The finalized block.
    pub finalized_block: u64,
    /// The status.
    pub status: CursorStatus,
    /// The latest agreed head the writer saw (API.md 1.3 `chainHead`).
    pub chain_head: u64,
}

/// A published block in the events window: its number, hash, time and message text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WindowBlock {
    /// The block number.
    pub number: u64,
    /// Its hash.
    pub hash: B256,
    /// Its time.
    pub time: u64,
    /// The `block` message, as sent.
    pub json: Arc<str>,
}

/// The events window (STATE.md 4.2): published blocks, oldest first, within `events_window_secs` of block time of the
/// newest, and its base, the block just before its first: the cursor it started at, then each block it dropped as
/// too old. A resume from the base or from a block in the window continues (API.md 4.2, case 1).
#[derive(Debug, Default)]
pub struct EventsWindow {
    base: Option<(u64, B256)>,
    blocks: VecDeque<WindowBlock>,
}

/// A page of a resume (API.md 4.2): the messages after the client's block, and the last one's number when more follow.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Resume {
    /// The blocks, in order.
    pub blocks: Vec<WindowBlock>,
    /// The last block's number when more follow.
    pub next: Option<u64>,
}

/// What a resume finds (API.md 4.2).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Resumed {
    /// Case 1: the page after the client's block.
    Page(Resume),
    /// Case 2: `410 reload_snapshot`.
    Reload,
    /// The window's last block at or below the response's view is not the view's block: the window moved since the
    /// view was read, a rollback and the blocks after it (API.md 1.3: the read starts again from the published view).
    Moved,
}

impl EventsWindow {
    /// An empty window whose base is the cursor `(block, hash)` it starts at.
    pub fn starting_at(block: u64, hash: B256) -> Self {
        EventsWindow {
            base: Some((block, hash)),
            blocks: VecDeque::new(),
        }
    }

    /// Appends a published block and drops the blocks older than `window_secs` before it, the last dropped becoming
    /// the base.
    pub fn push(&mut self, block: WindowBlock, window_secs: u64) {
        let oldest = block.time.saturating_sub(window_secs); // block times are far above any window
        self.blocks.push_back(block);
        while self
            .blocks
            .front()
            .is_some_and(|front| front.time <= oldest)
        {
            if let Some(dropped) = self.blocks.pop_front() {
                self.base = Some((dropped.number, dropped.hash));
            }
        }
    }

    /// Drops the blocks above `to` (a rollback to `(to, to_hash)`, SYNC.md 4.3 step 3). A base above `to` went with
    /// them: the rollback's target becomes the base, from which a client that applied the rollback resumes.
    pub fn truncate_above(&mut self, to: u64, to_hash: B256) {
        while self.blocks.back().is_some_and(|back| back.number > to) {
            self.blocks.pop_back();
        }
        if self.base.is_some_and(|(block, _)| block > to) {
            self.base = Some((to, to_hash));
        }
    }

    /// Empties the window, its base the cursor `(block, hash)` (a takeover or a reload, SYNC.md 7.3, 7.5).
    pub fn clear(&mut self, block: u64, hash: B256) {
        self.blocks.clear();
        self.base = Some((block, hash));
    }

    /// The blocks, oldest first.
    pub fn blocks(&self) -> impl Iterator<Item = &WindowBlock> {
        self.blocks.iter()
    }

    /// API.md 4.2: the blocks after `(after, hash)` up to the response's view `upto` (`(block, hash)`; none for every
    /// block of the window, a stream's start), when `(after, hash)` is the base or a block in the window with that
    /// hash, at most `limit`. The view is the whole read's target, whatever page this is: the window's last block at or
    /// below its height MUST be the view's block, else the window moved since the view was read.
    pub fn resume(
        &self,
        after: u64,
        hash: B256,
        upto: Option<(u64, B256)>,
        limit: usize,
    ) -> Resumed {
        let last = upto.map_or(u64::MAX, |(block, _)| block);
        if upto.is_some_and(|view| self.newest_up_to(last) != Some(view)) {
            return Resumed::Moved;
        }
        let start = if self.base == Some((after, hash)) {
            0
        } else {
            let Some(at) = self
                .blocks
                .iter()
                .position(|block| block.number == after && block.hash == hash)
            else {
                return Resumed::Reload;
            };
            // an index below the window's length, so one more fits
            at.saturating_add(1)
        };
        let rest = self
            .blocks
            .iter()
            .skip(start)
            .take_while(|block| block.number <= last);
        let page: Vec<&WindowBlock> = rest.clone().take(limit).collect();
        let more = rest.count() > page.len();
        Resumed::Page(Resume {
            next: if more {
                page.last().map(|block| block.number)
            } else {
                None
            },
            blocks: page.into_iter().cloned().collect(),
        })
    }

    /// The window's last block at or below `block`, else its base when that is: `(number, hash)`.
    fn newest_up_to(&self, block: u64) -> Option<(u64, B256)> {
        let newest = self.blocks.iter().rev().find(|b| b.number <= block);
        newest
            .map(|b| (b.number, b.hash))
            .or(self.base.filter(|(base, _)| *base <= block))
    }
}

/// Why a committed batch or rollback could not be published: a defect, after which the process restarts from the
/// database (SYNC.md 6.3).
#[derive(Debug, thiserror::Error)]
pub enum PublishError {
    /// A message did not encode.
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    /// The served state refused a message.
    #[error(transparent)]
    Served(#[from] ServedError),
}

/// One deployment's publisher: its view, its served state, its events window and its subscribers.
#[derive(Debug)]
pub struct Publisher {
    view: ArcSwap<PublishedView>,
    /// Held only synchronously, never across an `.await` (CONTRIBUTING.md R22).
    served: RwLock<Served>,
    window: Mutex<EventsWindow>,
    window_secs: u64,
    stream: broadcast::Sender<Arc<str>>,
    /// Raised to close every stream with 4410 `reload_snapshot` (a takeover or a reload, SYNC.md 7.3, 7.5); its value
    /// says whether the publisher is retired: another serves in its place (`retire`).
    reload: tokio::sync::watch::Sender<bool>,
    /// Raised at each publish and rollback: what a planned handover waits for (SYNC.md 7.8).
    moves: tokio::sync::watch::Sender<u64>,
    /// The rollbacks applied: a planned handover's successor drops its inputs above the cursor after one (SYNC.md 7.8).
    rollbacks: AtomicU64,
}

impl Publisher {
    /// A publisher whose view starts at `view` and whose served state at `state` (the loaded cursor), with an empty
    /// window (STATE.md 4.2).
    pub fn new(view: PublishedView, state: DeploymentState, window_secs: u64) -> Self {
        let (stream, _) = broadcast::channel(STREAM_BUFFER);
        let window = EventsWindow::starting_at(view.block, view.hash);
        let (reload, _) = tokio::sync::watch::channel(false);
        let served = Served::new(state);
        Self {
            reload,
            moves: tokio::sync::watch::channel(0).0,
            rollbacks: AtomicU64::new(0),
            view: ArcSwap::from_pointee(view),
            served: RwLock::new(served),
            window: Mutex::new(window),
            window_secs,
            stream,
        }
    }

    /// The publisher a writer serves a started deployment with (SYNC.md 7.3): `held`, a former follower's, or the
    /// writer's own when the deployment is started again in the same process (an unpause), when its state was kept, its
    /// window and streams going on, the view now `view`; else a new one at `view` and `state`, `held`'s streams closed
    /// with 4410 `reload_snapshot` and its window emptied first: its clients hold a state of another generation, or one
    /// the writer did not keep.
    pub fn at_start(
        held: Option<Arc<Publisher>>,
        (view, state): (PublishedView, &DeploymentState),
        kept: bool,
        window_secs: u64,
    ) -> Arc<Publisher> {
        match held {
            Some(publisher) if kept => {
                publisher.update_view(|current| {
                    *current = PublishedView {
                        chain_head: current.chain_head.max(view.chain_head),
                        ..view
                    }
                });
                publisher
            }
            held => {
                if let Some(old) = held {
                    old.reload_streams();
                }
                Arc::new(Publisher::new(view, state.clone(), window_secs))
            }
        }
    }

    /// The current view.
    pub fn view(&self) -> Arc<PublishedView> {
        self.view.load_full()
    }

    /// The served state's hashes (STATE.md 9.1).
    pub fn served_hashes(&self) -> StateHashes {
        self.served
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .state()
            .hashes()
    }

    /// Runs `read` on the served state, under its read lock: `read` MUST NOT block or await.
    pub fn with_served<R>(&self, read: impl FnOnce(&Served) -> R) -> R {
        read(&self.served.read().unwrap_or_else(PoisonError::into_inner))
    }

    /// Closes every stream with 4410 `reload_snapshot` and empties the events window, its base the view's block
    /// (SYNC.md 7.3, 7.5): its clients hold a state the service cannot continue.
    pub fn reload_streams(&self) {
        let view = self.view();
        self.window
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear(view.block, view.hash);
        // a send notifies whatever the value: only its change matters
        self.reload.send_modify(|_| ());
    }

    /// Closes every stream with 4410 as `reload_streams` does, for good: another publisher serves in this one's place
    /// (SYNC.md 7.3, 7.5), so a stream that took this one before, its handshake under way, closes too, however late it
    /// subscribes (API.md 4.3).
    pub fn retire(&self) {
        self.reload.send_modify(|retired| *retired = true);
    }

    /// A watch that changes when the streams must close with 4410; a retired publisher's has changed already.
    pub fn reloads(&self) -> tokio::sync::watch::Receiver<bool> {
        let mut reloads = self.reload.subscribe();
        // read after the subscription: a retirement this read does not show comes after it, and changes the watch
        if *reloads.borrow() {
            reloads.mark_changed();
        }
        reloads
    }

    /// A watch that changes at each publish and rollback (SYNC.md 7.8: a writer's stop at a block boundary, a
    /// successor's inputs following the writer's blocks).
    pub fn moves(&self) -> tokio::sync::watch::Receiver<u64> {
        self.moves.subscribe()
    }

    /// How many rollbacks it applied (SYNC.md 7.8, the successor's step 2), counted before the view moves to the
    /// rollback's target: a look that reads the count before the view sees a rollback at the latest at the next look,
    /// which the rollback's move wakes.
    pub fn rollbacks(&self) -> u64 {
        self.rollbacks.load(Ordering::Acquire)
    }

    fn moved(&self) {
        // a count of moves: only its change matters
        self.moves
            .send_modify(|moves| *moves = moves.wrapping_add(1));
    }

    /// Replaces the view's fields `update` changes (a follower's heartbeat: the writer's head).
    pub fn update_view(&self, update: impl FnOnce(&mut PublishedView)) {
        let mut view = (*self.view()).clone();
        update(&mut view);
        self.view.store(Arc::new(view));
    }

    /// A subscription to the messages published from now on.
    pub fn subscribe(&self) -> broadcast::Receiver<Arc<str>> {
        self.stream.subscribe()
    }

    /// API.md 4.2: the window's blocks after the client's `(after, hash)` up to the response's view `upto` (none: every
    /// block), at most `limit`, read under the window's lock ([`EventsWindow::resume`]).
    pub fn resume(
        &self,
        after: u64,
        hash: B256,
        upto: Option<(u64, B256)>,
        limit: usize,
    ) -> Resumed {
        self.window
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .resume(after, hash, upto, limit)
    }

    /// The time of a published block still in the events window (the daily export's finalized block, STATE.md 8.2).
    pub fn block_time(&self, number: u64) -> Option<u64> {
        let window = self.window.lock().unwrap_or_else(PoisonError::into_inner);
        window.blocks().find(|b| b.number == number).map(|b| b.time)
    }

    /// The events window's blocks, oldest first.
    pub fn window(&self) -> Vec<WindowBlock> {
        let window = self.window.lock().unwrap_or_else(PoisonError::into_inner);
        window.blocks().cloned().collect()
    }

    /// Publishes a committed batch (SYNC.md 6.3): each block message in order, then a `finalized` message when the
    /// finalized block moved, then the new view.
    pub fn publish(
        &self,
        blocks: &[BlockMessage],
        finalized: Option<FinalizedMessage>,
        view: PublishedView,
    ) -> Result<(), PublishError> {
        let mut texts = Vec::with_capacity(blocks.len().saturating_add(1));
        for block in blocks {
            texts.push((Some(block), Arc::<str>::from(serde_json::to_string(block)?)));
        }
        if let Some(message) = &finalized {
            texts.push((None, Arc::<str>::from(serde_json::to_string(message)?)));
        }
        {
            // the served state follows the messages, as a follower's does (SYNC.md 6.3, 7.5)
            let mut served = self.served.write().unwrap_or_else(PoisonError::into_inner);
            for block in blocks {
                served.apply(block)?;
            }
            if let Some(message) = &finalized {
                served.finalize(message.block, message.hash)?;
            }
        }
        {
            let mut window = self.window.lock().unwrap_or_else(PoisonError::into_inner);
            for (block, json) in &texts {
                if let Some(block) = block {
                    let entry = WindowBlock {
                        number: block.number,
                        hash: block.hash,
                        time: block.time,
                        json: Arc::clone(json),
                    };
                    window.push(entry, self.window_secs);
                }
            }
        }
        for (_, json) in texts {
            // No subscriber is not an error: the window keeps the blocks for a later resume.
            let _receivers = self.stream.send(json).unwrap_or(0);
        }
        self.view.store(Arc::new(view));
        self.moved();
        Ok(())
    }

    /// Publishes a committed rollback (SYNC.md 4.3 steps 3 and 4): the events window drops the blocks above its
    /// target, then the `rollback` message, then the new view.
    pub fn rollback(
        &self,
        message: &RollbackMessage,
        view: PublishedView,
    ) -> Result<(), PublishError> {
        let json = Arc::<str>::from(serde_json::to_string(message)?);
        self.served
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .rollback(message.to_block)?;
        self.window
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .truncate_above(message.to_block, message.to_hash);
        // No subscriber is not an error.
        let _receivers = self.stream.send(json).unwrap_or(0);
        // a count: only its change matters, and it wraps far beyond any process's rollbacks
        self.rollbacks.fetch_add(1, Ordering::AcqRel);
        self.view.store(Arc::new(view));
        self.moved();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_primitives::Address;
    use olobook_core::state::DeploymentConfig;
    use olobook_core::state::types::Cursor;

    fn block(number: u64, time: u64) -> WindowBlock {
        WindowBlock {
            number,
            hash: B256::repeat_byte(u8::try_from(number % 256).unwrap()),
            time,
            json: Arc::from("{}"),
        }
    }

    /// Spec: STATE 4.2 (the block messages of the last events_window_secs of block time; a rollback drops the blocks
    /// above its target)
    #[test]
    fn the_window_keeps_its_seconds_and_truncates() {
        let mut window = EventsWindow::default();
        for (number, time) in [(1, 100), (2, 160), (3, 200), (4, 260)] {
            window.push(block(number, time), 100);
        }
        // (260 − 100, 260]: block 2 at exactly 160 is outside.
        let kept: Vec<u64> = window.blocks().map(|b| b.number).collect();
        assert_eq!(kept, vec![3, 4]);
        window.truncate_above(3, B256::repeat_byte(3));
        let kept: Vec<u64> = window.blocks().map(|b| b.number).collect();
        assert_eq!(kept, vec![3]);
    }

    /// Spec: API 4.2 (case 1: the block just before the window's first, or a block in it, with its hash, continues
    /// after it; anything else is `410 reload_snapshot`; `next` when more follow); SYNC 7.3 (an empty window begins
    /// after the cursor block)
    #[test]
    fn a_resume_continues_from_the_base_or_a_block_in_the_window() {
        let hash = |n: u64| B256::repeat_byte(u8::try_from(n % 256).unwrap());
        let page = |resumed: Resumed| match resumed {
            Resumed::Page(page) => Some(page),
            Resumed::Reload | Resumed::Moved => None,
        };
        let mut window = EventsWindow::starting_at(1, hash(1));
        assert_eq!(
            page(window.resume(1, hash(1), None, 10)).map(|r| r.blocks.len()),
            Some(0),
            "the cursor, nothing yet"
        );
        for (number, time) in [(2, 100), (3, 160), (4, 200), (5, 260)] {
            window.push(block(number, time), 100);
        }
        // 2 and 3 dropped as too old: 3 is the base
        assert_eq!(
            page(window.resume(1, hash(1), None, 10)),
            None,
            "older than the window"
        );
        let from_base = page(window.resume(3, hash(3), None, 1)).unwrap();
        assert_eq!((from_base.blocks.len(), from_base.next), (1, Some(4)));
        let from_four = page(window.resume(4, hash(4), None, 10)).unwrap();
        assert_eq!((from_four.blocks.len(), from_four.next), (1, None));
        assert_eq!(
            page(window.resume(4, B256::repeat_byte(0xaa), None, 10)),
            None,
            "a hash never published"
        );
        window.truncate_above(4, hash(4));
        assert_eq!(
            page(window.resume(5, hash(5), None, 10)),
            None,
            "a block rolled back"
        );
        // a rollback below the base: the base, a block no longer on the chain, gives way to the target
        let mut started = EventsWindow::starting_at(7, hash(7));
        started.truncate_above(6, hash(6));
        assert_eq!(
            page(started.resume(7, hash(7), None, 10)),
            None,
            "the old base"
        );
        assert_eq!(
            page(started.resume(6, hash(6), None, 10)).map(|r| r.blocks.len()),
            Some(0),
            "the rollback's target"
        );
        window.clear(9, hash(9));
        assert_eq!(
            page(window.resume(9, hash(9), None, 10)).map(|r| r.blocks.len()),
            Some(0)
        );
    }

    /// Spec: API 4.2, 1.3 (a page is of the response's view, whatever page of the read it is: when the window's block
    /// at the view's height is not the view's, a rollback and another branch's blocks since the view was read, the read
    /// starts again; blocks published above the view are not served; the view at the window's base serves nothing)
    #[test]
    fn a_resume_serves_the_view_or_finds_the_window_moved() {
        let base = B256::repeat_byte(0x64);
        let on = |branch: u8, number: u64| WindowBlock {
            number,
            hash: B256::repeat_byte(branch.wrapping_add(u8::try_from(number).unwrap())),
            time: number,
            json: Arc::from(format!("{branch}:{number}")),
        };
        let hash = |branch: u8, number: u64| on(branch, number).hash;
        let page = |blocks: &[(u8, u64)], next: Option<u64>| {
            Resumed::Page(Resume {
                blocks: blocks
                    .iter()
                    .map(|(branch, number)| on(*branch, *number))
                    .collect(),
                next,
            })
        };
        let mut window = EventsWindow::starting_at(100, base);
        window.push(on(0, 101), 3_600);
        window.push(on(0, 102), 3_600);
        let a102 = Some((102, hash(0, 102)));
        assert_eq!(
            window.resume(100, base, a102, 1),
            page(&[(0, 101)], Some(101))
        );
        assert_eq!(
            window.resume(101, hash(0, 101), a102, 1),
            page(&[(0, 102)], None)
        );
        // a rollback to 100, then another branch at the same heights
        window.truncate_above(100, base);
        assert_eq!(window.resume(100, base, a102, 1), Resumed::Moved);
        window.push(on(1, 101), 3_600);
        window.push(on(1, 102), 3_600);
        assert_eq!(window.resume(100, base, a102, 1), Resumed::Moved);
        assert_eq!(
            window.resume(101, hash(0, 101), a102, 1),
            Resumed::Moved,
            "a moved window before the client's block"
        );
        let b102 = Some((102, hash(1, 102)));
        assert_eq!(
            window.resume(100, base, b102, 1),
            page(&[(1, 101)], Some(101))
        );
        window.push(on(1, 103), 3_600);
        assert_eq!(
            window.resume(100, base, b102, 10),
            page(&[(1, 101), (1, 102)], None),
            "a block published above the view"
        );
        assert_eq!(
            window.resume(100, base, Some((100, base)), 10),
            page(&[], None)
        );
        assert_eq!(
            window.resume(101, hash(0, 101), b102, 10),
            Resumed::Reload,
            "the client's block rolled back"
        );
    }

    /// The state of a book with no log at `block`, and the view of it under `generation`.
    fn at(block: u64, generation: i64) -> (PublishedView, DeploymentState) {
        let hash = B256::repeat_byte(u8::try_from(block % 256).unwrap());
        let config = DeploymentConfig {
            chain_id: 31_337,
            book: Address::repeat_byte(0xb0),
        };
        let cursor = Cursor {
            block,
            hash,
            time: 1_000 + block,
            finalized_block: block,
            finalized_hash: hash,
        };
        let view = PublishedView {
            generation,
            block,
            hash,
            time: cursor.time,
            finalized_block: block,
            status: CursorStatus::Live,
            chain_head: block,
        };
        (
            view,
            DeploymentState::new(
                config,
                olobook_core::state::Sources::default(),
                Address::ZERO,
                cursor,
            ),
        )
    }

    /// Spec: SYNC 7.8 (the successor's step 2: at a `rollback` message, every input above the new cursor, a rollback
    /// that came with the block it rolls back between two of its looks included)
    #[test]
    fn a_rollback_is_counted() {
        let (view, state) = at(12, 5);
        let publisher = Publisher::new(view.clone(), state, 3_600);
        assert_eq!(publisher.rollbacks(), 0);
        let message = RollbackMessage {
            kind: "rollback",
            to_block: 12,
            to_hash: view.hash,
        };
        publisher.rollback(&message, view).unwrap();
        assert_eq!(publisher.rollbacks(), 1);
    }

    /// Spec: SYNC 7.3 (a writer that takes over from a follower whose state it does not keep, here one of another
    /// generation, serves with a new publisher: the follower's streams close with 4410 and its events window empties;
    /// one whose state it keeps goes on with the follower's publisher, its window and streams, under the writer's view)
    #[test]
    fn a_takeover_of_another_generation_closes_the_followers_streams() {
        let (follower_view, follower_state) = at(12, 5);
        let follower = Arc::new(Publisher::new(follower_view, follower_state, 3_600));
        follower
            .window
            .lock()
            .unwrap()
            .push(block(12, 1_012), 3_600);
        let closes = follower.reloads();
        let (writer_view, writer_state) = at(12, 6);
        let started = Publisher::at_start(
            Some(Arc::clone(&follower)),
            (writer_view.clone(), &writer_state),
            false,
            3_600,
        );
        assert_eq!(
            (
                Arc::ptr_eq(&started, &follower),
                closes.has_changed().unwrap(),
                follower.window().len(),
                started.view().generation,
            ),
            (false, true, 0, 6)
        );
        let (kept_view, kept_state) = at(12, 5);
        let kept = Arc::new(Publisher::new(kept_view.clone(), kept_state.clone(), 3_600));
        kept.window.lock().unwrap().push(block(12, 1_012), 3_600);
        let kept_closes = kept.reloads();
        let started = Publisher::at_start(
            Some(Arc::clone(&kept)),
            (kept_view, &kept_state),
            true,
            3_600,
        );
        assert_eq!(
            (
                Arc::ptr_eq(&started, &kept),
                kept_closes.has_changed().unwrap(),
                kept.window().len(),
            ),
            (true, false, 1)
        );
    }

    /// Spec: API 1.3 (every value of a response comes from one view: the served state is at a view only at its block
    /// and its hash; a read that agreed on another is refused)
    #[test]
    fn the_served_state_is_at_a_view_only_at_its_block_and_hash() {
        let (view, state) = at(12, 5);
        let publisher = Publisher::new(view, state, 3_600);
        let hash = |n: u8| B256::repeat_byte(n);
        let at_views = publisher.with_served(|served| {
            [
                served.is_at((12, hash(12))),
                served.is_at((12, hash(11))),
                served.is_at((11, hash(12))),
            ]
        });
        assert_eq!(at_views, [true, false, false]);
    }
}
