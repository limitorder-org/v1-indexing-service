//! The pending tokens' tries (SYNC.md 5.3): when each comes and how long it lasts, how many at a time and which first,
//! what settles a token, and what a commit, a rollback and a pause change.

use super::*;
use crate::pipeline::paced::{self, NOW, Paced, Says};

/// The state's pending tokens are `tokens` from here on, read at `at`: what [`Pending::follow`] takes from a state.
fn want(pending: &Pending, tokens: &[u8], at: At) {
    let tokens = (tokens.iter()).map(|&n| (key(n), Fields::OPEN)).collect();
    pending.hold(tokens, at);
}

/// Token `n`, registered in block 5.
fn key(n: u8) -> Key {
    Key {
        id: TokenId(u32::from(n)),
        address: paced::token(n),
        registered: 5,
    }
}

/// The cursor, block 7.
const CURSOR: At = (7, Some(B256::repeat_byte(7)));

/// `tokens` pending, read from `node` alone.
fn reading(node: &Paced, tokens: &[u8]) -> Pending {
    let pending = Pending::default();
    want(&pending, tokens, CURSOR);
    let (pool, _) = paced::pool(std::slice::from_ref(node), 1);
    pending.spawn(pool, CancellationToken::new());
    pending
}

/// The settled tokens' numbers and metadata.
fn settled(pending: &Pending) -> Vec<(u32, TokenMetadata)> {
    (pending.settled().into_iter())
        .map(|(token, metadata)| {
            assert_eq!(token, key(u8::try_from(token.id.0).unwrap()));
            (token.id.0, metadata)
        })
        .collect()
}

/// Token `n`'s metadata as [`Paced`] answers it, read at `block`.
fn metadata_of(n: u8, block: u64) -> TokenMetadata {
    TokenMetadata {
        symbol: Some(format!("S{n}")),
        name: Some(format!("N{n}")),
        decimals: Some(n),
        block,
    }
}

async fn sleep(seconds: u64) {
    tokio::time::sleep(Duration::from_secs(seconds)).await;
}

/// Spec: SYNC 5.3 (the first try after 1 s, then 2 s, 4 s, ... up to 1 h after the last one, 16 in all, about 5 h; the
/// token is then settled with what is known, the rest null, its metadata block the last try's)
#[tokio::test(start_paused = true)]
async fn a_token_has_sixteen_tries_and_is_then_settled_with_what_is_known() {
    let node = Paced::new(|_, field| match field {
        "name" => NOW,
        _ => Says::Fails,
    });
    let pending = reading(&node, &[1]);
    sleep(18_494).await;
    assert_eq!(settled(&pending), vec![]);
    sleep(2).await;
    let mut due = 0;
    let expected: Vec<u128> = (0..16)
        .map(|tries| {
            due += (1_000 << tries).min(3_600_000);
            due
        })
        .collect();
    assert_eq!(due, 18_495_000);
    assert_eq!(node.tries(1), expected);
    let known = TokenMetadata {
        name: Some("N1".to_owned()),
        symbol: None,
        decimals: None,
        block: 7,
    };
    assert_eq!(settled(&pending), vec![(1, known)]);
    let names = (node.asked().iter())
        .filter(|asked| asked.field == "name")
        .count();
    assert_eq!(names, 1, "a field agreed is not asked again");
    sleep(100_000).await;
    assert_eq!(node.tries(1).len(), 16);
}

/// Spec: SYNC 5.3 (a try has 5 s for its token's open fields together, whatever does not answer; what is agreed by then
/// is kept, and a token whose fields are all agreed is settled)
#[tokio::test(start_paused = true)]
async fn a_try_has_five_seconds() {
    let node = Paced::new(|_, field| match field {
        "symbol" => Says::After(Duration::from_millis(4_900)),
        _ => Says::Never,
    });
    let pending = reading(&node, &[1]);
    sleep(7).await;
    node.answer(|_, _| NOW);
    sleep(2).await;
    // 1 s, then 5 s of the first try and 2 s after it
    assert_eq!(node.tries(1), vec![1_000, 8_000]);
    let fields: Vec<_> = (node.asked().iter())
        .filter(|asked| asked.at == 8_000)
        .map(|asked| asked.field)
        .collect();
    assert_eq!(fields, vec!["name", "decimals"]);
    assert_eq!(settled(&pending), vec![(1, metadata_of(1, 7))]);
}

/// Spec: SYNC 5.3 (4 tokens at a time)
#[tokio::test(start_paused = true)]
async fn four_tokens_are_read_at_a_time() {
    let node = Paced::new(|_, _| Says::Never);
    let _pending = reading(&node, &[1, 2, 3, 4, 5, 6]);
    sleep(7).await;
    let tries: Vec<_> = (1..=6).map(|n| node.tries(n)).collect();
    let (first, second) = (vec![1_000], vec![6_000]);
    assert_eq!(
        tries,
        [&first, &first, &first, &first, &second, &second].map(Clone::clone)
    );
}

/// Spec: SYNC 5.3 (of the tokens due, the one tried least first)
#[tokio::test(start_paused = true)]
async fn the_token_tried_least_is_read_first() {
    let now = later(Instant::now(), Duration::from_secs(60));
    let token = |tries: u32, due_in: i64| Token {
        fields: Fields::OPEN,
        tries,
        due: match u64::try_from(due_in) {
            Ok(ahead) => now + Duration::from_secs(ahead),
            Err(_) => now - Duration::from_secs(due_in.unsigned_abs()),
        },
        reading: false,
    };
    let mut tokens = BTreeMap::from([
        (key(1), token(3, -50)),
        (key(2), token(1, -5)),
        (key(3), token(1, -9)),
        (key(4), token(0, 1)),
    ]);
    let order: Vec<_> = std::iter::from_fn(|| next(&mut tokens, now))
        .map(|(key, _)| key.id.0)
        .collect();
    assert_eq!(order, vec![3, 2, 1], "the fourth is not due yet");
}

/// Spec: SYNC 5.3 (a settled token stays so until a batch that sets it is committed; one that a rollback made pending
/// again is read anew, its tries from the first)
#[tokio::test(start_paused = true)]
async fn a_token_pending_again_after_a_rollback_is_read_anew() {
    let node = Paced::new(|_, _| NOW);
    let pending = reading(&node, &[1, 2]);
    sleep(2).await;
    let both = vec![(1, metadata_of(1, 7)), (2, metadata_of(2, 7))];
    assert_eq!(settled(&pending), both);
    // a commit that did not set them, as after a batch that failed: they are neither read again nor lost
    want(&pending, &[1, 2], (8, Some(paced::hash(8))));
    sleep(10).await;
    assert_eq!(settled(&pending), both);
    assert_eq!(node.tries(1), vec![1_000]);
    // committed: no longer pending; then the block that set the first is rolled back
    want(&pending, &[], (9, Some(paced::hash(9))));
    assert_eq!(settled(&pending), vec![]);
    want(&pending, &[1], (8, Some(paced::hash(8))));
    sleep(2).await;
    assert_eq!(settled(&pending), vec![(1, metadata_of(1, 8))]);
    assert_eq!(node.tries(1), vec![1_000, 13_000]);
    assert_eq!(node.tries(2), vec![1_000]);
}

/// Spec: SYNC 5.3 (a try still running for a token no longer pending is dropped: it settles nothing)
#[tokio::test(start_paused = true)]
async fn a_try_of_a_token_no_longer_pending_settles_nothing() {
    let node = Paced::new(|_, _| Says::After(Duration::from_secs(3)));
    let pending = reading(&node, &[1]);
    sleep(2).await;
    want(&pending, &[], CURSOR);
    sleep(10).await;
    assert_eq!(node.tries(1), vec![1_000]);
    assert_eq!(settled(&pending), vec![]);
}

/// Spec: SYNC 5.3 (which tokens are pending is the state's to say: one no longer so between two tries has no other, and
/// one pending again after it has its tries from the first)
#[tokio::test(start_paused = true)]
async fn a_token_no_longer_pending_is_tried_no_more() {
    let node = Paced::new(|_, _| Says::Fails);
    let pending = reading(&node, &[1]);
    sleep(2).await;
    want(&pending, &[], CURSOR);
    sleep(100).await;
    assert_eq!(node.tries(1), vec![1_000]);
    want(&pending, &[1], CURSOR);
    sleep(4).await;
    assert_eq!(node.tries(1), vec![1_000, 103_000, 105_000]);
}

/// Spec: SYNC 5.3 (a try that ends as a rollback takes its token settles nothing: the tasks beside each other see the
/// rollback one after the other)
#[tokio::test(start_paused = true)]
async fn a_try_that_ends_as_its_token_goes_settles_nothing() {
    let pending = Pending::default();
    want(&pending, &[1, 2], CURSOR);
    let mut tokens = BTreeMap::new();
    take(&mut tokens, &lock(&pending.shared), Instant::now());
    want(&pending, &[2], CURSOR);
    let read = |n| {
        let agreed = Fields {
            symbol: metadata::Field::Agreed(None),
            name: metadata::Field::Agreed(None),
            decimals: metadata::Field::Agreed(Some(n)),
        };
        (key(n), agreed, 7)
    };
    for n in [1, 2] {
        ended(&mut tokens, &pending.shared, read(n));
    }
    let left: Vec<u32> = settled(&pending).into_iter().map(|(n, _)| n).collect();
    assert_eq!(left, vec![2]);
}

/// Spec: SYNC 5.3 (a token is the one its address and its registering block's number name: the same address registered
/// in another height after a rollback has nothing of what was read before, and its tries from the first)
#[tokio::test(start_paused = true)]
async fn a_token_registered_again_at_another_height_is_read_anew() {
    let node = Paced::new(|_, _| NOW);
    let pending = reading(&node, &[1]);
    sleep(2).await;
    assert_eq!(settled(&pending), vec![(1, metadata_of(1, 7))]);
    let again = Key {
        registered: 6,
        ..key(1)
    };
    pending.hold(BTreeMap::from([(again, Fields::OPEN)]), CURSOR);
    assert_eq!(pending.settled(), vec![]);
    sleep(2).await;
    assert_eq!(pending.settled(), vec![(again, metadata_of(1, 7))]);
    assert_eq!(node.tries(1), vec![1_000, 3_000]);
}

/// Spec: SYNC 5.3 (no try starts while the deployment is paused, and those due then start once it is not)
#[tokio::test(start_paused = true)]
async fn no_try_starts_while_the_deployment_is_paused() {
    let node = Paced::new(|_, _| NOW);
    let pending = reading(&node, &[1]);
    pending.pause(true);
    sleep(60).await;
    assert_eq!(node.asked(), vec![]);
    pending.pause(false);
    sleep(1).await;
    assert_eq!(node.tries(1), vec![60_000]);
}

/// Spec: SYNC 5.3 (a try reads at the cursor's block in the live mode, pinned by its hash; at the round's head in
/// catch-up mode, whose hash it agrees on first, within its 5 s; each try at the latest one)
#[tokio::test(start_paused = true)]
async fn a_try_reads_at_the_latest_block_the_deployment_agreed() {
    let node = Paced::new(|_, _| Says::Fails);
    let pending = reading(&node, &[1]);
    sleep(2).await;
    want(&pending, &[1], (9, None));
    sleep(2).await;
    let blocks: Vec<_> = (node.asked().iter())
        .filter(|asked| asked.field == "decimals")
        .map(|asked| asked.block)
        .collect();
    assert_eq!(blocks, vec![paced::hash(7), paced::hash(9)]);
    node.answer(|_, _| NOW);
    node.serve_headers(false);
    // a head not agreed in the try's 5 s: nothing asked, one try used
    sleep(11).await;
    assert_eq!(node.tries(1), vec![1_000, 3_000]);
    node.serve_headers(true);
    sleep(8).await;
    assert_eq!(settled(&pending), vec![(1, metadata_of(1, 9))]);
}

/// Spec: SYNC 5.3 (the tries end with the pipeline)
#[tokio::test(start_paused = true)]
async fn the_tries_end_with_the_pipeline() {
    let node = Paced::new(|_, _| Says::Fails);
    let pending = Pending::default();
    want(&pending, &[1], CURSOR);
    let cancel = CancellationToken::new();
    let (pool, _) = paced::pool(std::slice::from_ref(&node), 1);
    pending.spawn(pool, cancel.clone());
    sleep(2).await;
    cancel.cancel();
    sleep(100).await;
    assert_eq!(node.tries(1), vec![1_000]);
}
