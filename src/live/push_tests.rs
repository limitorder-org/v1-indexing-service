//! Tests of a header taken from the providers' pushes (SYNC.md 10.4, "Pushed headers"): what a block's pushes make of it,
//! and the wait for them on tokio's paused clock.

use super::*;
use crate::config::{Finality, FinalityTag};
use crate::rpc::agree::Settings;
use crate::rpc::seal::Seal;
use crate::rpc::{Provider, TransportError};
use crate::test_support::ManualClock;
use alloy_primitives::{B256, Bloom};
use std::sync::Arc;

const NUMBER: u64 = 200;
const HASH: B256 = B256::repeat_byte(0xc8);

/// The block's header as a push gives it, proven.
fn head() -> NewHead {
    NewHead {
        number: NUMBER,
        hash: HASH,
        parent_hash: B256::repeat_byte(0xc7),
        timestamp: 1_000,
        logs_bloom: Some(Bloom::ZERO),
        seal: Seal::Proven,
    }
}

/// Another block's of the same number.
fn other() -> NewHead {
    NewHead {
        hash: B256::repeat_byte(0xf0),
        ..head()
    }
}

/// `head` pushed by `provider`, `ms` after `start`.
fn push(start: Instant, provider: usize, head: NewHead, ms: u64) -> HeadNotice {
    HeadNotice {
        provider,
        head,
        received: start + Duration::from_millis(ms),
    }
}

/// What the head trigger knows after `notices`, the WebSockets of the providers `connected` up.
fn view(connected: &[usize], notices: &[HeadNotice]) -> HeadsView {
    let mut view = HeadsView {
        connected: connected.iter().copied().collect(),
        ..HeadsView::default()
    };
    for notice in notices {
        let pushes = view.pushes.entry(notice.provider).or_default();
        pushes.push(*notice);
    }
    view
}

/// What `notices` make of the block: three healthy providers, all connected, two of which must have pushed it alike.
fn of(notices: &[HeadNotice]) -> Pushed {
    pushed(&view(&[0, 1, 2], notices), (&[0, 1, 2], 2), NUMBER)
}

fn alike(head: NewHead) -> Pushed {
    Pushed::Alike(Box::new(head))
}

/// Spec: SYNC 10.4 ("Pushed headers": the header is the block's as soon as `rpc_threshold` healthy providers pushed it
/// alike, whatever another pushed; a provider's latest push for the number is the one that counts)
#[test]
fn a_header_enough_providers_pushed_alike_is_the_blocks() {
    let start = Instant::now();
    let (one, two) = (push(start, 0, head(), 0), push(start, 1, head(), 5));
    assert_eq!(of(&[one, two]), alike(head()));
    assert_eq!(of(&[push(start, 2, head(), 200), one]), alike(head()));
    let forked = push(start, 2, other(), 3);
    assert_eq!(of(&[forked, one, two]), alike(head()), "two of three");
    assert_eq!(
        of(&[one, two, push(start, 0, other(), 9), forked]),
        alike(other()),
        "provider 0 moved to the other branch"
    );
    let three = pushed(&view(&[0, 1, 2], &[one, two]), (&[0, 1, 2], 3), NUMBER);
    assert!(matches!(three, Pushed::Wait(_)), "a threshold of 3");
}

/// Spec: SYNC 10.4 ("Pushed headers": the others are waited for until 250 ms after the first, while `rpc_threshold` can
/// still be alike: a provider that is quarantined, whose connection is down or whose latest push is of the block or a
/// later one will not push it; a number no provider pushed is not waited for)
#[test]
fn the_others_are_waited_for_only_while_enough_can_still_push_it() {
    let start = Instant::now();
    let wait = Pushed::Wait(start + Duration::from_millis(350));
    let lone = push(start, 1, head(), 100);
    assert_eq!(of(&[lone]), wait);
    let fork = push(start, 0, other(), 120);
    assert_eq!(of(&[lone, fork]), wait, "from the first push of either");
    let below = |provider| push(start, provider, at(NUMBER - 1, HASH), 0);
    assert_eq!(of(&[below(0), below(2), lone]), wait, "2 is at the parent");
    let after = |provider| push(start, provider, at(NUMBER + 1, HASH), 130);
    assert_eq!(of(&[lone, after(2)]), wait, "0 may push it yet");
    assert_eq!(of(&[lone, after(2), fork]), Pushed::No, "2 is past it");
    let with = |connected: &[usize], healthy: &[usize]| {
        pushed(&view(connected, &[lone]), (healthy, 2), NUMBER)
    };
    assert_eq!(with(&[1, 2], &[0, 1, 2]), wait);
    assert_eq!(with(&[1], &[0, 1, 2]), Pushed::No, "two are down");
    assert_eq!(with(&[0, 1], &[1, 2]), Pushed::No, "0 is quarantined");
    assert_eq!(of(&[]), Pushed::No);
    // a push that a rollback ended was the provider's all the same: it pushes the block no more
    let mut ended = view(&[0, 1, 2], &[lone, push(start, 2, head(), 110)]);
    for provider in [1, 2] {
        let pushes = ended.pushes.get_mut(&provider).unwrap();
        pushes.rolled_back(NUMBER - 1);
    }
    ended.pushes.get_mut(&1).unwrap().push(lone);
    let again = |healthy: &[usize]| pushed(&ended, (healthy, 2), NUMBER);
    assert_eq!([again(&[1, 2]), again(&[0, 1, 2])], [Pushed::No, wait]);
}

/// The header of block `number` hashed `hash`, on `HASH`; proven.
fn at(number: u64, hash: B256) -> NewHead {
    NewHead {
        number,
        hash,
        parent_hash: HASH,
        ..head()
    }
}

/// The blocks of `pushes`, each with the byte its hash repeats, that stand after `then` came on the chain 10 to 14,
/// block `n` hashed `n`.
fn standing(then: &[(u64, u8, u8)]) -> Vec<(u64, u8)> {
    let mut pushes = Pushes::default();
    let chain = (10..=14).map(|n: u8| (u64::from(n), n, n - 1));
    for (number, hash, parent) in chain.chain(then.iter().copied()) {
        let head = NewHead {
            number,
            hash: B256::repeat_byte(hash),
            parent_hash: B256::repeat_byte(parent),
            ..head()
        };
        pushes.push(push(Instant::now(), 0, head, 0));
    }
    held(&pushes)
}

fn held(pushes: &Pushes) -> Vec<(u64, u8)> {
    (0..=20)
        .filter_map(|number| Some((number, pushes.at(number)?.head.hash.0[0])))
        .collect()
}

/// Spec: SYNC 10.4 ("Pushed headers": a provider's pushes stand as one chain: its latest, and those below it as far as
/// each is the parent of the one above it; a push ends those at its number or above, and all of them when the one below
/// it is not its parent or never came), 10.3 (the 256 most recent)
#[test]
fn a_providers_pushes_stand_as_far_as_they_rest_on_each_other() {
    let ours = |to: u64| (10..=to).map(|n| (n, u8::try_from(n).unwrap()));
    let with = |to: u64, new: &[(u64, u8)]| ours(to).chain(new.iter().copied()).collect::<Vec<_>>();
    assert_eq!(standing(&[]), with(14, &[]));
    assert_eq!(standing(&[(15, 15, 14)]), with(15, &[]));
    assert_eq!(
        standing(&[(14, 0xf4, 13)]),
        with(13, &[(14, 0xf4)]),
        "one block"
    );
    assert_eq!(
        standing(&[(13, 0xf3, 12)]),
        with(12, &[(13, 0xf3)]),
        "two, one pushed"
    );
    let both = [(13, 0xf3, 12), (14, 0xf4, 0xf3)];
    assert_eq!(
        standing(&both),
        with(12, &[(13, 0xf3), (14, 0xf4)]),
        "both pushed"
    );
    // the new branch's head alone, on a block of it that was not pushed
    assert_eq!(standing(&[(14, 0xf4, 0xf3)]), [(14, 0xf4)]);
    assert_eq!(standing(&[(15, 0xf5, 0xf4)]), [(15, 0xf5)]);
    assert_eq!(standing(&[(16, 16, 15)]), [(16, 16)], "a gap");

    let mut pushes = Pushes::default();
    for number in 1_000..1_300 {
        pushes.push(push(Instant::now(), 0, at(number, HASH), 0));
    }
    let kept = |number: u64| pushes.at(number).is_some();
    assert_eq!([1_043, 1_044, 1_299].map(kept), [false, true, true]);
}

/// Spec: SYNC 10.4 ("Pushed headers": a rollback to `Y` ends every push above `Y`), 4.3 step 5
#[test]
fn no_push_above_a_rollbacks_target_stands() {
    let start = Instant::now();
    let mut pushes = Pushes::default();
    for (number, hash) in [(10, 10), (11, 11), (12, 12)] {
        let head = NewHead {
            number,
            hash: B256::repeat_byte(hash),
            parent_hash: B256::repeat_byte(hash - 1),
            ..head()
        };
        pushes.push(push(start, 0, head, 0));
    }
    pushes.rolled_back(12);
    assert_eq!(held(&pushes), [(10, 10), (11, 11), (12, 12)]);
    pushes.rolled_back(10);
    assert_eq!(held(&pushes), [(10, 10)]);
    pushes.rolled_back(9);
    assert_eq!(held(&pushes), []);
}

/// Spec: SYNC 10.4 ("Pushed headers": a header counts when its fields give the hash it states, from a healthy provider)
#[test]
fn only_proven_headers_of_healthy_providers_count() {
    let start = Instant::now();
    let first = push(start, 0, head(), 0);
    for seal in [Seal::Lacking, Seal::Broken] {
        let unproven = |provider| push(start, provider, NewHead { seal, ..head() }, 1);
        assert!(
            matches!(of(&[first, unproven(1)]), Pushed::Wait(_)),
            "{seal:?}"
        );
        assert_eq!(of(&[unproven(0), unproven(1)]), Pushed::No, "{seal:?}");
    }
    let both = view(&[0, 1, 2], &[first, push(start, 1, head(), 1)]);
    let healthy = |healthy: &[usize]| pushed(&both, (healthy, 2), NUMBER);
    assert_eq!(healthy(&[0, 1]), alike(head()));
    assert!(matches!(healthy(&[0, 2]), Pushed::Wait(_)), "1 quarantined");
    assert_eq!(healthy(&[2]), Pushed::No);
}

/// A transport no request may reach.
struct Unasked;

impl RpcTransport for Unasked {
    async fn post(&self, _: Vec<u8>) -> Result<Vec<u8>, TransportError> {
        panic!("a request")
    }
}

/// The header taken from two providers' pushes, provider 0's there at once and `later` after so many ms; and how long
/// it took.
async fn taken(later: Option<(u64, HeadNotice)>) -> (Option<NewHead>, Duration) {
    let settings = Settings {
        threshold: 2,
        quarantine: Duration::from_secs(60),
        max_head_age: u64::MAX,
        max_head_lag: u64::MAX,
        finality: Finality::Tag(FinalityTag::Finalized),
    };
    let providers = (0..2).map(|index| Provider::new(index, Unasked)).collect();
    let clock = Arc::new(ManualClock::new_for_test(1_000));
    let pool = Pool::new(providers, settings, clock);
    let start = Instant::now();
    let mut notices = vec![push(start, 0, head(), 0)];
    let (sender, receiver) = watch::channel(view(&[0, 1], &notices));
    let trigger = async {
        if let Some((ms, notice)) = later {
            tokio::time::sleep(Duration::from_millis(ms)).await;
            notices.push(notice);
            sender.send_replace(view(&[0, 1], &notices));
        }
        // the trigger holds the view's sender on
        std::future::pending::<()>().await;
    };
    let header = tokio::select! {
        header = header(&pool, NUMBER, receiver) => header,
        () = trigger => unreachable!(),
    };
    (header, start.elapsed())
}

/// Spec: SYNC 10.4 ("Pushed headers": taken at the push that makes enough alike, with no request; a push that comes
/// later than 250 ms or never leaves the header to be read over HTTP, at 250 ms; one of another block, after which none
/// is to come, at once)
#[tokio::test(start_paused = true)]
async fn a_header_is_taken_at_its_second_push_or_given_up_after_a_while() {
    let second = |head: NewHead, ms: u64| Some((ms, push(Instant::now(), 1, head, ms)));
    let ms = Duration::from_millis;
    assert_eq!(taken(second(head(), 20)).await, (Some(head()), ms(20)));
    assert_eq!(taken(second(head(), 249)).await, (Some(head()), ms(249)));
    assert_eq!(taken(second(head(), 251)).await, (None, ms(250)), "late");
    assert_eq!(taken(None).await, (None, ms(250)), "never");
    assert_eq!(taken(second(other(), 20)).await, (None, ms(20)), "a fork");
}
