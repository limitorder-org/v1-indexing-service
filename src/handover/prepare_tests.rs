//! Tests of one deployment's preparation (SYNC.md 7.8, the successor's step 2): its inputs kept in step with the state
//! the follower holds, when it is prepared, whether its fetch has answered, and the kind of a failed read (SYNC.md 9).

use super::*;
use crate::live::heads;
use alloy_primitives::Address;

pub(crate) fn input(number: u64, hash: u8, parent: u8) -> BlockInput {
    BlockInput {
        number,
        hash: B256::repeat_byte(hash),
        parent_hash: B256::repeat_byte(parent),
        time: number,
        logs: Vec::new(),
        senders: BTreeMap::new(),
        reason: Reason::Prepared,
        finalized: (0, B256::ZERO),
        watched: Created::default(),
        creations: Created::default(),
    }
}

/// Spec: SYNC 7.8 (the successor's step 2: as the follower applies the writer's blocks, the inputs at or below its
/// cursor go; an input that no longer rests on the block below it goes, and every one above it)
#[test]
fn inputs_stay_a_chain_from_the_cursor() {
    let mut inputs: BTreeMap<u64, BlockInput> =
        [input(11, 11, 10), input(12, 12, 11), input(13, 13, 12)]
            .into_iter()
            .map(|i| (i.number, i))
            .collect();
    keep_chained(&mut inputs, (11, B256::repeat_byte(11)));
    assert_eq!(
        inputs.keys().copied().collect::<Vec<_>>(),
        vec![12, 13],
        "11 applied"
    );
    keep_chained(&mut inputs, (11, B256::repeat_byte(99)));
    assert!(
        inputs.is_empty(),
        "12 no longer rests on the cursor: it and 13 go"
    );
    let mut gap: BTreeMap<u64, BlockInput> = [input(12, 12, 11), input(14, 14, 13)]
        .into_iter()
        .map(|i| (i.number, i))
        .collect();
    keep_chained(&mut gap, (11, B256::repeat_byte(11)));
    assert_eq!(
        gap.keys().copied().collect::<Vec<_>>(),
        vec![12],
        "a gap ends the chain"
    );
}

/// Spec: SYNC 7.8 (the successor's step 2: at a `rollback` message or a reload, every input above the new cursor is
/// dropped; what it covers: a rollback during the preparation, the inputs above the new cursor dropped and fetched
/// again)
#[test]
fn a_rollback_drops_the_inputs_above_the_cursor() {
    let held = Held {
        block: 9,
        hash: B256::repeat_byte(9),
        finalized: (0, B256::ZERO),
        contracts: book(),
        watched: Created::default(),
    };
    let mut first: BTreeMap<u64, BlockInput> = [input(10, 10, 9), input(11, 11, 10)]
        .into_iter()
        .map(|i| (i.number, i))
        .collect();
    let mut last = None;
    keep_in_step(&mut first, &held, 0, &mut last);
    assert_eq!(first.len(), 2, "the first look");
    keep_in_step(&mut first, &held, 0, &mut last);
    assert_eq!(
        first.len(),
        2,
        "no rollback: 10 and 11 rest on the cursor 9"
    );
    // the writer's block 10 and its rollback to 9 between two looks: 10 rested on 9 but is the branch left
    keep_in_step(&mut first, &held, 1, &mut last);
    assert!(first.is_empty(), "a rollback");
}

/// Spec: SYNC 7.8 (the successor's step 2: at a `rollback` message or a reload, every input above the new cursor is
/// dropped, and fetched again from there: a fetch in flight across the drop is not kept, though it rests on the
/// cursor)
#[test]
fn a_fetch_requested_before_a_drop_is_not_kept() {
    let held = Held {
        block: 9,
        hash: B256::repeat_byte(9),
        finalized: (0, B256::ZERO),
        contracts: book(),
        watched: Created::default(),
    };
    let mut seen = Seen::default();
    let mut inputs = BTreeMap::new();
    seen.reloaded(&publisher(), &mut inputs);
    seen.in_step(&mut inputs, &held, 0);
    let before = seen.era;
    seen.fetched((before, input(10, 10, 9)), &mut inputs);
    assert_eq!(inputs.len(), 1, "fetched in the era it is");
    // the writer's 10 and its rollback to 9 between two looks
    seen.in_step(&mut inputs, &held, 1);
    assert!(inputs.is_empty(), "the rollback");
    assert_eq!(seen.rollbacks, 1, "counted");
    seen.fetched((before, input(10, 10, 9)), &mut inputs);
    assert!(
        inputs.is_empty(),
        "a fetch in flight across the rollback, though 10 rests on 9"
    );
    seen.fetched((seen.era, input(10, 11, 9)), &mut inputs);
    assert_eq!(inputs.len(), 1, "one fetched after it");
}

/// Spec: SYNC 7.8 (the successor's step 4: the inputs it carried over are the taken inputs only while they are in
/// step with the state the follower left: when that state moved since the preparation last kept them in step, a
/// rollback the follower applied before its stop, or another publisher, they are dropped)
#[test]
fn carried_inputs_are_in_step_only_with_the_state_they_were_kept_with() {
    let (served, other) = (publisher(), publisher());
    let stamp = Stamp {
        publisher: Arc::clone(&served),
        rollbacks: 0,
    };
    assert!(stamp.current(&served));
    assert!(!stamp.current(&other), "a reload: another publisher");
    // the writer's last rollback, applied by the follower after the take
    let view = (*served.view()).clone();
    let message = crate::view::RollbackMessage {
        kind: "rollback",
        to_block: 9,
        to_hash: view.hash,
    };
    served.rollback(&message, view).unwrap();
    assert!(!stamp.current(&served), "a rollback after the take");
}

/// Spec: SYNC 7.8 (the successor's step 2: at a `rollback` message, every input above the new cursor is dropped:
/// the writer's block and its rollback to the block below, applied by the follower between two looks of the
/// preparation, included; and no header pushed for a block above it stands, 10.4)
#[tokio::test]
async fn a_look_drops_the_inputs_after_a_rollback_it_did_not_see() {
    drop(rustls::crypto::ring::default_provider().install_default());
    let text = "[database]\nurl = \"postgres://localhost:1/none\"\n[[chains]]\nchain_id = 31337\nname = \"a\"\n\
                rpc_http = [\"http://127.0.0.1:1\"]\n[chains.book]\naddress = \"0x1111111111111111111111111111111111111111\"\n\
                start_block = 1\n";
    let chain = crate::config::parse(text, &BTreeMap::<String, String>::new())
        .unwrap()
        .chains
        .remove(0);
    let publisher = publisher();
    let registry = Arc::new(Registry::default());
    registry.insert(crate::api::state::Served {
        target: crate::api::meta::Target {
            dep: 1,
            chain_id: chain.chain_id,
            book: chain.book.address.0,
            book_start: chain.book.start_block,
        },
        path: "31337".to_owned(),
        chain: chain.clone(),
        publisher: Arc::clone(&publisher),
        providers: None,
        snapshot: Mutex::new(None),
    });
    let rpc = Arc::new(crate::writer::providers(&chain, &reqwest::Client::new()).unwrap());
    let token = CancellationToken::new();
    let heads = crate::live::heads::spawn(Arc::clone(&rpc), &chain, &token);
    let preparation = Preparation {
        path: "31337".to_owned(),
        book_start: chain.book.start_block,
        chain,
        rpc,
        heads,
        inputs: Inputs::default(),
        stamp: Stamped::default(),
        prepared: watch::channel(false).0,
        diagnosis: Diagnosed::default(),
        registry,
        following: Arc::default(),
    };
    let mut seen = Seen::default();
    let at = |held: Option<Held>| held.map(|held| held.block);
    assert_eq!(at(preparation.follow(&mut seen)), Some(9));
    seen.fetched((seen.era, input(10, 10, 9)), &mut preparation.lock());
    heads::tests::push(&preparation.heads, 8..=10).await;
    assert_eq!(at(preparation.follow(&mut seen)), Some(9));
    assert_eq!(heads::tests::stand(&preparation.heads), [8, 9, 10]);
    // the writer's block 10 and its rollback to 9: the follower is at 9 again
    let view = (*publisher.view()).clone();
    let rollback = crate::view::RollbackMessage {
        kind: "rollback",
        to_block: 9,
        to_hash: view.hash,
    };
    publisher.rollback(&rollback, view).unwrap();
    assert_eq!(at(preparation.follow(&mut seen)), Some(9));
    assert!(
        preparation.lock().is_empty(),
        "10 rests on 9, but is the branch the writer left"
    );
    assert_eq!(heads::tests::stand(&preparation.heads), [8, 9]);
    token.cancel();
}

/// The publisher's book, with no source.
fn book() -> Contracts {
    Contracts {
        book: Address::repeat_byte(0xb0),
        sources: olobook_core::state::Sources::default(),
    }
}

/// A publisher of a book with no log at block 9.
pub(crate) fn publisher() -> Arc<Publisher> {
    let config = olobook_core::state::DeploymentConfig {
        chain_id: 31_337,
        book: Address::repeat_byte(0xb0),
    };
    let cursor = olobook_core::state::types::Cursor {
        block: 9,
        hash: B256::repeat_byte(9),
        time: 1_009,
        finalized_block: 9,
        finalized_hash: B256::repeat_byte(9),
    };
    let view = crate::view::PublishedView {
        generation: 5,
        block: 9,
        hash: cursor.hash,
        time: cursor.time,
        finalized_block: 9,
        status: crate::store::cursor::CursorStatus::Live,
        chain_head: 9,
    };
    let state = olobook_core::state::DeploymentState::new(
        config,
        olobook_core::state::Sources::default(),
        Address::ZERO,
        cursor,
    );
    Arc::new(Publisher::new(view, state, 3_600))
}

/// Spec: SYNC 7.8 (the successor's step 2: at a reload, a 4410 or a hash mismatch, every input above the new cursor
/// is dropped; what it covers: a reload leaves the deployment unprepared until its snapshot is loaded again)
#[test]
fn a_reload_drops_every_input() {
    let inputs = || -> BTreeMap<u64, BlockInput> {
        [input(10, 10, 9)]
            .into_iter()
            .map(|i| (i.number, i))
            .collect()
    };
    let (first, reloaded) = (publisher(), publisher());
    let mut seen = Seen::default();
    let mut held = inputs();
    seen.reloaded(&first, &mut held);
    held = inputs();
    seen.reloaded(&first, &mut held);
    assert_eq!(held.len(), 1, "the same publisher");
    seen.reloaded(&reloaded, &mut held);
    assert!(held.is_empty(), "a new snapshot loaded");
}

/// Spec: SYNC 7.8 (the successor's step 2: prepared while its stream from the writer is up, the known head at most
/// `live.max_lag_blocks` above the held cursor, and its per-block fetch answered since the follower last loaded its
/// snapshot, or every block between the cursor and the known head held: the inputs need not reach the known head)
#[test]
fn prepared_once_the_fetch_answers_or_every_block_to_the_known_head_is_held() {
    let (up, answered) = ((true, false), (true, true));
    assert!(
        is_prepared(up, Some(10), (10, 0), 8),
        "at the head, nothing to fetch"
    );
    assert!(is_prepared(up, Some(12), (10, 2), 8), "every block held");
    assert!(
        !is_prepared(up, Some(12), (10, 1), 8),
        "12 missing, no fetch answered"
    );
    assert!(
        is_prepared(answered, Some(11), (10, 0), 8),
        "the writer's next block not held, the fetch answers"
    );
    assert!(
        is_prepared(answered, Some(18), (10, 0), 8),
        "max_lag_blocks above the cursor"
    );
    assert!(
        !is_prepared(answered, Some(19), (10, 9), 8),
        "past max_lag_blocks, though every block is held"
    );
    assert!(
        !is_prepared((false, false), Some(10), (10, 0), 8),
        "the stream down"
    );
    assert!(
        !is_prepared((false, true), Some(11), (10, 0), 8),
        "the stream down, though the fetch answers"
    );
    assert!(!is_prepared(answered, None, (10, 0), 8), "no known head");
}

/// Spec: SYNC 7.8 (the successor's step 2: its per-block fetch answered since the follower last loaded its snapshot:
/// a fetch asked for before a rollback or a reload answers too, though its input is not kept; a reload asks for
/// another answer)
#[test]
fn the_fetch_has_answered_until_the_next_reload() {
    let mut seen = Seen::default();
    let mut inputs = BTreeMap::new();
    let first = publisher();
    seen.reloaded(&first, &mut inputs);
    assert!(!seen.answered, "nothing answered yet");
    let gone = seen.era.wrapping_sub(1);
    seen.fetched((gone, input(10, 10, 9)), &mut inputs);
    assert!(seen.answered, "an answer of an era gone");
    assert!(inputs.is_empty(), "its input is not kept");
    seen.reloaded(&first, &mut inputs);
    assert!(seen.answered, "the same publisher");
    assert_eq!(seen.reloads, 0);
    seen.reloaded(&publisher(), &mut inputs);
    assert!(!seen.answered, "a new snapshot loaded");
    assert_eq!(seen.reloads, 1);
}

/// Spec: SYNC 9 ("A handover's logs": `left_out` names the kind of the last failure, `not_chained`, `disagreement`,
/// `unavailable`, `split` or `too_big`, never its text), CONTRIBUTING R26 (no RPC URL is logged)
#[test]
fn a_failures_kind_holds_none_of_its_text() {
    let url = "https://rpc.example/v1/0123456789abcdef0123456789abcdef";
    let errors = [
        (
            FetchError::Agree(AgreeError::Unavailable {
                read: url.to_owned(),
            }),
            "unavailable",
        ),
        (
            FetchError::Agree(AgreeError::Disagreement {
                finalized: false,
                read: url.to_owned(),
            }),
            "disagreement",
        ),
        (
            FetchError::Agree(AgreeError::Split { hint: Some(7) }),
            "split",
        ),
        (
            FetchError::Agree(AgreeError::TooBig { block: 7 }),
            "too_big",
        ),
        (
            FetchError::NotChained {
                number: 10,
                parent: B256::repeat_byte(1),
                expected: B256::repeat_byte(2),
            },
            "not_chained",
        ),
    ];
    for (error, kind) in errors {
        assert_eq!(error_kind(&error), kind);
        assert!(!error_kind(&error).contains("rpc.example"));
    }
}

/// Spec: SYNC 7.8 (the successor's step 2: its fetches make hedged asks as the live mode's, 10.4, but it does not
/// count them), 9 (`olobook_fetch_hedges_total` is the writer's: a successor counts none of its preparation's)
#[test]
fn a_successors_hedged_asks_are_not_counted() {
    let (_heads, view) = watch::channel(HeadsView::default());
    let hedge = successors_hedge(&view, 1_000);
    assert_eq!(
        (hedge.delay, hedge.counted),
        (Some(std::time::Duration::from_millis(1_000)), false)
    );
}
