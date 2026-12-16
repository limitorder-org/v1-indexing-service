//! The discovery watermark (SYNC.md 2.1): ranges fetched ahead send their Q2 only once Q1 of every earlier range is
//! agreed and its creations are in the address lists, so a clone or a strategy created in an earlier range is never
//! missed by a later one (EVENTS.md 2: F5 and F7 list the registered clones and strategies). A reorg discards the
//! reads above the fork point, with the creations they found.

use alloy_primitives::Address;
use std::collections::BTreeMap;
use std::sync::{Mutex, PoisonError};
use tokio::sync::Notify;

/// The address lists of a deployment's ranges in flight.
#[derive(Debug, Default)]
pub struct Discovery {
    state: Mutex<State>,
    changed: Notify,
}

#[derive(Debug, Default)]
struct State {
    /// The clones and strategies registered by the applied state.
    registered: Vec<Address>,
    /// The ranges in flight, by their first block: the creations their Q1 found, once agreed.
    ranges: BTreeMap<u64, Option<Vec<Address>>>,
}

impl Discovery {
    /// The watermark at the applied state, whose registered clones and strategies are `registered`.
    pub fn new(registered: Vec<Address>) -> Self {
        Self {
            state: Mutex::new(State {
                registered,
                ranges: BTreeMap::new(),
            }),
            changed: Notify::new(),
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// A range starting at `from` is being fetched (ranges are opened in block order).
    pub fn open(&self, from: u64) {
        self.state().ranges.insert(from, None);
    }

    /// The range starting at `from` agreed its Q1, which found `creations`.
    pub fn found(&self, from: u64, creations: Vec<Address>) {
        self.state().ranges.insert(from, Some(creations));
        self.changed.notify_waiters();
    }

    /// The addresses Q2 of the range starting at `from` may use: the registered ones and the creations of every
    /// earlier range, once each of those agreed its Q1.
    pub async fn watched(&self, from: u64) -> Vec<Address> {
        loop {
            let notified = self.changed.notified();
            {
                let state = self.state();
                let earlier: Vec<&Option<Vec<Address>>> =
                    state.ranges.range(..from).map(|(_, found)| found).collect();
                if earlier.iter().all(|found| found.is_some()) {
                    let mut watched = state.registered.clone();
                    for found in earlier.into_iter().flatten() {
                        watched.extend(found.iter().copied());
                    }
                    return watched;
                }
            }
            notified.await;
        }
    }

    /// The range starting at `from` was applied: the state registered its creations.
    pub fn applied(&self, from: u64) {
        let mut state = self.state();
        if let Some(Some(found)) = state.ranges.remove(&from) {
            state.registered.extend(found);
        }
        self.changed.notify_waiters();
    }

    /// A reorg rolled the state back to `block` (SYNC.md 2.1, 4.3): the ranges above it are discarded with what they
    /// found, and the registered addresses are the rolled-back state's.
    pub fn rolled_back(&self, block: u64, registered: Vec<Address>) {
        let mut state = self.state();
        state.ranges.retain(|from, _| *from <= block);
        state.registered = registered;
        self.changed.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::time::Duration;

    /// Spec: SYNC 2.1 (a range's Q2 waits until Q1 of every earlier range is agreed, and uses their creations)
    #[tokio::test]
    async fn a_later_range_waits_for_earlier_creations() {
        let discovery = Arc::new(Discovery::new(vec![Address::repeat_byte(1)]));
        discovery.open(100);
        discovery.open(200);
        assert_eq!(discovery.watched(100).await, vec![Address::repeat_byte(1)]);
        let waiting = {
            let discovery = Arc::clone(&discovery);
            tokio::spawn(async move { discovery.watched(200).await })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!waiting.is_finished(), "range 200 waits for range 100's Q1");
        discovery.found(100, vec![Address::repeat_byte(2)]);
        assert_eq!(
            waiting.await.unwrap(),
            vec![Address::repeat_byte(1), Address::repeat_byte(2)]
        );
        discovery.applied(100);
        discovery.open(300);
        discovery.found(200, Vec::new());
        assert_eq!(
            discovery.watched(300).await,
            vec![Address::repeat_byte(1), Address::repeat_byte(2)]
        );
    }

    /// Spec: SYNC 2.1 (a reorg discards the reads above the fork point with the creations they found)
    #[tokio::test]
    async fn a_rollback_discards_later_ranges() {
        let discovery = Discovery::new(Vec::new());
        discovery.open(100);
        discovery.found(100, vec![Address::repeat_byte(9)]);
        discovery.rolled_back(50, Vec::new());
        discovery.open(51);
        discovery.found(51, Vec::new());
        assert_eq!(
            discovery.watched(150).await,
            Vec::<Address>::new(),
            "range 100's clone is gone"
        );
    }
}
