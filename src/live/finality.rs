//! The confirmed block `fc` (SYNC.md 4.1), by one rule in either mode: a commit whose last block is `L` sets it to
//! `min(Fz, L)` when that is above it, `Fz` the finalized block agreed before `L`'s header was taken. And `Fz` on the
//! live mode's timer (SYNC.md 3.4): every `live.finalized_poll_ms`, by a tag, from the first `T` healthy providers at
//! once, or by a depth, from the journal with no request; used only to move `fc`: at the next block's commit, or between
//! two blocks in a commit of its own when it names a block at or below the cursor on the deployment's chain.

use alloy_primitives::B256;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::config::Finality;
use crate::pipeline::instructions::Journal;
use crate::rpc::RpcTransport;
use crate::rpc::agree::Pool;

/// SYNC.md 4.1: `fc` after a commit whose last block is `last`, from `fc` before it (`before`) and the `Fz` agreed
/// before `last`'s header was taken (`finalized`), each a block and its hash: the lower of the two when it is above
/// `before`, else `before` (`fc` moves only forward). Two of the same number are one block; its hash is taken from
/// `last`, the block applied, never from a plan that names the number alone.
pub fn confirmed(before: (u64, B256), finalized: (u64, B256), last: (u64, B256)) -> (u64, B256) {
    let lowest = [last, finalized]
        .into_iter()
        .min_by_key(|(number, _)| *number)
        .unwrap_or(last);
    if lowest.0 > before.0 { lowest } else { before }
}

/// SYNC.md 4.1: the `Fz` a block of the live mode rests on: `finalized`, the latest agreed, when it is at or below the
/// cursor `cursor` on the hash the journal holds there (`journal`), so that the block, which rests on the cursor, is on
/// its chain; else `fc` itself (`confirmed`).
pub fn ancestor(
    finalized: (u64, B256),
    (cursor, journal): (u64, Option<B256>),
    confirmed: (u64, B256),
) -> (u64, B256) {
    if finalized.0 <= cursor && journal == Some(finalized.1) {
        finalized
    } else {
        confirmed
    }
}

/// SYNC.md 3.4, 4.1: whether the timer's `Fz` (`finalized`) moves `fc` in a commit of its own, with no block: it is
/// above `fc`, at or below the cursor (`cursor`), and its hash is the one the journal holds at its number (`journal`),
/// so every block up to it is on the chain `Fz` is on. One above the cursor moves it once the cursor has reached it; one
/// on another hash moves nothing, and goes to the rollback handler (`off_the_journal`).
pub fn moves_alone(fc: u64, finalized: (u64, B256), cursor: u64, journal: Option<B256>) -> bool {
    finalized.0 > fc && finalized.0 <= cursor && journal == Some(finalized.1)
}

/// SYNC.md 3.4: whether the timer's `Fz` (`finalized`), at or below the cursor, is on another hash than the one the
/// journal holds at its number (`journal`): a fork nothing else saw, for the rollback handler (10.5), whose fork point
/// below `fc` is 4.4's.
pub fn off_the_journal(finalized: (u64, B256), cursor: u64, journal: Option<B256>) -> bool {
    finalized.0 <= cursor && journal.is_some_and(|hash| hash != finalized.1)
}

/// Starts the live mode's `Fz` (SYNC.md 3.4): taken every `every`, at once first, then published whenever it moves: by a
/// tag, read from the providers; by a depth, the block that far below the cursor of `journal`, which the providers agreed
/// on with the cursor. It starts at `seed` (the confirmed block, which `Fz` is never below) and stops when `cancel`
/// fires. A read that does not agree leaves `Fz` where it is until the next.
pub fn spawn<T: RpcTransport>(
    rpc: Arc<Pool<T>>,
    (every, journal): (Duration, watch::Receiver<Journal>),
    seed: (u64, B256),
    cancel: CancellationToken,
) -> watch::Receiver<(u64, B256)> {
    // a read of a block above `fc` touches no finalized one before the first `Fz` is taken (SYNC.md 3.6)
    rpc.never_back(seed);
    let (sender, receiver) = watch::channel(seed);
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(every);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                () = cancel.cancelled() => return,
                _ = ticker.tick() => {}
            }
            let finalized = match rpc.finality() {
                Finality::Depth(depth) => {
                    match at_depth(&journal.borrow(), depth) {
                        Some(block) => rpc.never_back(block),
                        // the cursor is less than the depth above `fc`: nothing moves yet
                        None => continue,
                    }
                }
                Finality::Tag(tag) => {
                    let held = |number| journal.borrow().hash_at(number);
                    let read = tokio::select! {
                        () = cancel.cancelled() => return,
                        read = rpc.finalized_live(tag, held) => read,
                    };
                    match read {
                        Ok(finalized) => finalized,
                        Err(error) => {
                            tracing::warn!(chain = rpc.label(), %error, "the finalized block did not agree");
                            continue;
                        }
                    }
                }
            };
            crate::metrics::chain_finalized(rpc.label(), finalized.0);
            sender.send_if_modified(|current| {
                let moved = finalized.0 > current.0;
                if moved {
                    *current = finalized;
                }
                moved
            });
        }
    });
    receiver
}

/// The block `depth` below `journal`'s cursor, with its hash; none below `fc`, whose hashes the journal no longer has.
fn at_depth(journal: &Journal, depth: u32) -> Option<(u64, B256)> {
    let number = journal.cursor().0.checked_sub(u64::from(depth))?;
    Some((number, journal.hash_at(number)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(number: u64) -> (u64, B256) {
        (number, B256::repeat_byte(u8::try_from(number).unwrap()))
    }

    /// Spec: SYNC 4.1 (a commit whose last block is L sets fc to min(Fz, L) when that is above it; fc moves only
    /// forward)
    #[test]
    fn the_confirmed_block_is_the_lower_of_fz_and_l() {
        assert_eq!(confirmed(at(10), at(20), at(40)), at(20));
        assert_eq!(confirmed(at(10), at(50), at(40)), at(40));
        assert_eq!(confirmed(at(10), at(5), at(40)), at(10));
        assert_eq!(confirmed(at(10), at(50), at(8)), at(10));
    }

    /// Spec: SYNC 3.4, 4.1 (between two blocks `Fz` moves `fc` alone when it is above `fc`, at or below the cursor and
    /// on the journal's chain; one above the cursor waits for the next block's commit; one on another hash moves
    /// nothing)
    #[test]
    fn fz_moves_fc_alone_only_on_the_chain_at_or_below_the_cursor() {
        let journal = |number: u64| Some(at(number).1);
        assert!(moves_alone(10, at(20), 30, journal(20)));
        assert!(moves_alone(10, at(30), 30, journal(30)));
        assert!(!moves_alone(10, at(10), 30, journal(10)), "not above fc");
        assert!(!moves_alone(10, at(31), 30, None), "above the cursor");
        assert!(
            !moves_alone(10, at(20), 30, Some(B256::ZERO)),
            "another hash"
        );
        assert!(!moves_alone(10, at(20), 30, None), "no hash at its number");
    }

    /// Spec: SYNC 4.1 (a block of the live mode rests on the latest `Fz` agreed when it is at or below the cursor on the
    /// journal's chain, else `fc`)
    #[test]
    fn a_block_rests_on_an_fz_of_its_own_chain() {
        let rests = |finalized, journal| ancestor(finalized, (30, journal), at(10));
        assert_eq!(rests(at(20), Some(at(20).1)), at(20));
        assert_eq!(rests(at(30), Some(at(30).1)), at(30));
        assert_eq!(rests(at(20), Some(B256::ZERO)), at(10), "another hash");
        assert_eq!(rests(at(20), None), at(10), "no hash at its number");
        assert_eq!(rests(at(31), Some(at(31).1)), at(10), "above the cursor");
    }

    /// Spec: SYNC 4.1 (`fc` is a block: when `Fz` names `L`'s number, `fc` is `L` with its hash, even when the plan
    /// carries no hash for it, as a final range's does)
    #[test]
    fn a_tie_takes_the_applied_blocks_hash() {
        assert_eq!(confirmed(at(10), (40, B256::ZERO), at(40)), at(40));
    }

    /// Spec: SYNC 3.4 (each time `Fz` moves to a block at or below the cursor, its hash is compared with the journal's at
    /// that number: another hash goes to the rollback handler; the same hash, or a block above the cursor, does not)
    #[test]
    fn an_fz_off_the_journal_goes_to_the_rollback_handler() {
        let other = (25, B256::repeat_byte(0xee));
        assert_eq!(
            [
                off_the_journal(other, 30, Some(at(25).1)),
                off_the_journal(at(25), 30, Some(at(25).1)),
                off_the_journal(other, 24, None),
            ],
            [true, false, false]
        );
    }

    /// A transport no request may reach.
    struct Unasked;

    impl RpcTransport for Unasked {
        async fn post(&self, _: Vec<u8>) -> Result<Vec<u8>, crate::rpc::TransportError> {
            panic!("a request")
        }
    }

    /// Spec: SYNC 3.4 (with `finality` a depth, `Fz` is the block that far below the cursor, its hash the journal's, with
    /// no request; none while that block is below `fc`, which the latest `Fz` is from the start, 3.6)
    #[tokio::test(start_paused = true)]
    async fn an_fz_by_depth_follows_the_cursor_with_no_request() {
        let settings = crate::rpc::agree::Settings {
            threshold: 1,
            quarantine: Duration::from_secs(60),
            max_head_age: 60,
            max_head_lag: 20,
            finality: Finality::Depth(3),
        };
        let provider = crate::rpc::Provider::new(0, Unasked);
        let clock = Arc::new(crate::test_support::ManualClock::new_for_test(1_000));
        let rpc = Arc::new(Pool::new(vec![provider], settings, clock));
        let journal = |fc: u64, cursor: u64| Journal {
            confirmed: at(fc),
            tail: (fc + 1..=cursor).map(at).collect(),
        };
        let (moves, journaled) = watch::channel(journal(10, 12));
        let mut finalized = spawn(
            Arc::clone(&rpc),
            (Duration::from_secs(1), journaled),
            at(10),
            CancellationToken::new(),
        );
        assert_eq!(rpc.never_back(at(5)), at(10), "never below fc");
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        assert!(!finalized.has_changed().unwrap(), "9 is below fc");
        moves.send_replace(journal(10, 17));
        finalized.changed().await.unwrap();
        assert_eq!(*finalized.borrow_and_update(), at(14));
        // a cursor rolled back moves nothing back
        moves.send_replace(journal(10, 15));
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        assert!(!finalized.has_changed().unwrap());
    }
}
