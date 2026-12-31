//! A block's header from the providers' notifications, with no request (SYNC.md 10.4, "Pushed headers"; CONFIG.md 3.4
//! `live.push_headers`). A push says what its provider's head was when it came, not what the chain has at that number
//! now, so a provider's pushes stand only as one chain, [`Pushes`]: every way a push stops counting is there. The
//! header is the one that as many healthy providers as the threshold have standing alike, each proven by its hash
//! (`rpc/seal.rs`). The providers push a block some time apart, so the others are waited for a while after the first.

use std::collections::VecDeque;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::Instant;

use super::heads::{HeadNotice, HeadsView, RECENT};
use crate::rpc::RpcTransport;
use crate::rpc::agree::{Pool, ProvidersHealth};
use crate::rpc::ws::NewHead;

/// How long after a block's first push the others are waited for.
pub const WAIT: Duration = Duration::from_millis(250);

/// One provider's pushes since it was connected (SYNC.md 10.3, 10.4, "Pushed headers"). Dropped whole when its
/// connection ends.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Pushes {
    /// The block of its latest, its head as far as it said, whether or not that push still stands.
    head: u64,
    /// Those that stand: its latest, and those below it as far as each is the parent of the one above it, the lowest
    /// first.
    chain: VecDeque<HeadNotice>,
}

impl Pushes {
    /// `notice`, the provider's head now: of those before it, the ones it rests on stand.
    pub fn push(&mut self, notice: HeadNotice) {
        let head = notice.head;
        self.head = head.number;
        self.end_from(head.number);
        let last = self.chain.back();
        let rests = last.is_some_and(|below| below.head.hash == head.parent_hash);
        if !rests {
            self.chain.clear();
        }
        self.chain.push_back(notice);
        if self.chain.len() > RECENT {
            self.chain.pop_front();
        }
    }

    /// The block of its latest.
    pub fn head(&self) -> u64 {
        self.head
    }

    /// Those of block `number` and above stand no longer.
    fn end_from(&mut self, number: u64) {
        while (self.chain.back()).is_some_and(|push| push.head.number >= number) {
            self.chain.pop_back();
        }
    }

    /// The deployment rolled back to `to`: those above it stand no longer.
    pub fn rolled_back(&mut self, to: u64) {
        // a block number stays far below u64::MAX
        self.end_from(to.saturating_add(1));
    }

    /// The one of block `number`.
    pub fn at(&self, number: u64) -> Option<&HeadNotice> {
        (self.chain.iter().rev()).find(|push| push.head.number == number)
    }
}

/// What a block's pushes make of its header.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Pushed {
    /// It is this one.
    Alike(Box<NewHead>),
    /// The other providers' pushes are waited for, until then.
    Wait(Instant),
    /// It is read over HTTP.
    No,
}

/// Block `number`'s header by the pushes in `view`, `threshold` of the providers `healthy` having to push it alike. The
/// others are waited for only while they can still be so many: one whose connection is down, or whose latest push is of
/// the block or a later one, will not push it.
fn pushed(view: &HeadsView, (healthy, threshold): (&[usize], usize), number: u64) -> Pushed {
    let proven: Vec<&HeadNotice> = (healthy.iter())
        .filter_map(|provider| view.pushes.get(provider)?.at(number))
        .filter(|push| push.head.proven())
        .collect();
    let alike = |push: &HeadNotice| {
        let same = proven.iter().filter(|o| o.head.hash == push.head.hash);
        same.count()
    };
    let (Some(most), Some(first)) = (
        proven.iter().max_by_key(|push| alike(push)),
        proven.iter().map(|push| push.received).min(),
    ) else {
        return Pushed::No;
    };
    if alike(most) >= threshold {
        return Pushed::Alike(Box::new(most.head));
    }
    let coming = healthy.iter().filter(|provider| {
        let head = view.pushes.get(provider).map(Pushes::head);
        view.connected.contains(provider) && head.is_none_or(|head| head < number)
    });
    // counts of at most the providers' 16
    let most = alike(most).saturating_add(coming.count());
    match first.checked_add(WAIT) {
        Some(until) if most >= threshold => Pushed::Wait(until),
        Some(_) | None => Pushed::No,
    }
}

/// Block `number`'s header by the pushes of `pool`'s providers, waited for as they come in `view`; none when it is to be
/// read over HTTP.
pub async fn header<T: RpcTransport>(
    pool: &Pool<T>,
    number: u64,
    mut view: watch::Receiver<HeadsView>,
) -> Option<NewHead> {
    let threshold = pool.threshold().max(1);
    loop {
        let found = pushed(
            &view.borrow_and_update(),
            (&pool.healthy(), threshold),
            number,
        );
        match found {
            Pushed::Alike(header) => return Some(*header),
            Pushed::No => return None,
            Pushed::Wait(until) => tokio::select! {
                changed = view.changed() => changed.ok()?,
                () = tokio::time::sleep_until(until) => return None,
            },
        }
    }
}

#[cfg(test)]
#[path = "push_tests.rs"]
mod tests;
