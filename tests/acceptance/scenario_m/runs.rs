//! Scenario M's runs (ACCEPTANCE.md 8, "Runs"): writers and followers under the three configurations (processes.rs),
//! each run beside a reference that lists every address from the start and follows the chain live on a database of its
//! own, so that both publish every block. Ma to Md; and, of one writer, Me, and which pair an order two pairs name is
//! flip-pending by.

use alloy_primitives::{Address, U256};
use serde_json::json;

use super::processes::{
    Configuration, EXPORT_AT, Member, Stage, after_m4b, command, config, current, end_alike,
    followed_as, info, lists, live_at, missing, registration,
};
use super::script::{Clones, PAIRS, Script, Y};
use super::{agree, one_flip_gets_the_fills, pages, traded};
use crate::scenario_a::outcome;
use crate::scenario_h::in_time;
use crate::support::actions;
use crate::support::anvil::{Anvil, Fixture};
use crate::support::client::{Client, Seen};
use crate::support::pg::TestDb;
use crate::support::recorder::Heard;
use crate::support::service::{Options, scratch, store_and_key, wait_for_finalized};
use crate::support::tcp_hold::TcpHold;

/// Ma: `P1` live under configuration 1 hands over to `P2`, which adds set 2.
async fn ma() -> Option<Result<(), String>> {
    let fixture = Fixture::load();
    let anvil = Anvil::start(&fixture).await?;
    let (mut stage, mut p1) = Stage::new("ma", &fixture, &anvil).await?;
    let p2 = stage
        .follower("p2", Configuration::Two, Options::default())
        .await;
    let k = stage.client(&stage.front).await;
    // `P1`'s own blocks, before its stream closes
    p1.heard(stage.start + 1).await;
    let under_set_1 = p1.recorder.standing();
    if let Err(late) = stage.hand_over(&mut p1.process, &p2).await {
        return Some(Err(late));
    }
    stage
        .script
        .chain
        .follow(&[stage.reference.base(), p2.base()]);
    let listing = stage.list_set_2(&p2).await;
    assert_eq!(missing(&p2).await, 0);

    let clones = stage.play(&p2, true).await;
    // the first block `P2` applied listed set 2, and no other message has sources
    stage.published_as_the_reference(&p2, listing).await;
    assert_eq!(agree::listings(&p2.recorder), [listing]);
    // before that block the full hash is another state's, the book hash the same
    let theirs = stage.reference.recorder.standing();
    agree::same_book_alone(&theirs, &under_set_1, stage.start + 1, listing - 1);
    let head = anvil.head().await;
    followed_as(&k, &stage.reference, listing, head).await;
    stage
        .ends_as(
            &p2,
            (&stage.reference, &stage.reference_db),
            &clones,
            "Ma after M6",
        )
        .await;

    m7(&mut stage, p2, &k, &clones).await
}

/// M7 of Ma: the configuration changed to 3 by a planned restart of `p2`, then a clone of `B2` with a strategy of `F3`
/// and a trade through `R3`; at the end as a replay from the start under configuration 3.
async fn m7(
    stage: &mut Stage<'_>,
    mut p2: Member,
    k: &Client,
    clones: &Clones,
) -> Option<Result<(), String>> {
    let (fixture, anvil) = (stage.fixture, stage.anvil);
    let p3 = stage
        .follower("p3", Configuration::Three, Options::default())
        .await;
    // the last block before the restart, as `p2` published it before its stream closes
    let last = p2.heard(anvil.head().await).await;
    if let Err(late) = stage.hand_over(&mut p2.process, &p3).await {
        return Some(Err(late));
    }
    stage
        .script
        .chain
        .follow(&[stage.reference.base(), p3.base()]);
    stage.script.chain.mine(1).await;
    stage.script.chain.caught_up().await;
    let changed = anvil.head().await;
    // the block that takes configuration 3 changes `sources` and no other state
    let message = p3.heard(changed).await;
    assert_eq!(agree::listings(&p3.recorder), [changed]);
    assert_eq!(message["logs"], json!([]), "{message}");
    assert_eq!(message["tokens"], json!([]), "{message}");
    assert_eq!(message["bookHash"], last["bookHash"], "{message}");
    assert_eq!(last["number"], changed - 1, "{last}");
    let two = stage.script.set2;
    assert_eq!(
        current(&p3).await,
        [
            stage.script.parts.r3,
            two.broker_factory,
            stage.script.flip3
        ]
    );

    let (c3, s4) = stage.script.m7().await;
    stage.script.chain.caught_up().await;
    let mut clones_of_o = registration(&stage.script, clones);
    clones_of_o.push((c3, two.broker_factory, vec![(s4, stage.script.flip3)]));
    agree::registered(p3.base(), stage.script.o, clones_of_o).await;
    let strategies = [clones.strategies.as_slice(), &[s4]].concat();
    agree::chain_agrees(&stage.db, anvil, &stage.script, &strategies).await;
    followed_as(k, &p3, changed, anvil.head().await).await;
    traded::all_that_stayed(&stage.db, &stage.script).await;

    let replay_db = TestDb::new().await?;
    let three = lists(fixture, &stage.script, Configuration::Three);
    let replay_config = config((fixture, anvil, &replay_db), three, Options::default());
    let log = stage.dir.join("replay.log");
    let replay = Member::start(&replay_config, &log, anvil.head().await).await;
    stage
        .ends_as(&p3, (&replay, &replay_db), clones, "Ma after M7")
        .await;
    Some(Ok(()))
}

/// Mb: as Ma, and the block that lists set 2 is replaced before it is final.
async fn mb() -> Option<Result<(), String>> {
    let fixture = Fixture::load();
    let anvil = Anvil::start(&fixture).await?;
    let (mut stage, mut p1) = Stage::new("mb", &fixture, &anvil).await?;
    let p2 = stage
        .follower("p2", Configuration::Two, Options::default())
        .await;
    let k = stage.client(&stage.front).await;
    if let Err(late) = stage.hand_over(&mut p1.process, &p2).await {
        return Some(Err(late));
    }
    stage
        .script
        .chain
        .follow(&[stage.reference.base(), p2.base()]);
    let (o, w2) = (stage.script.o, stage.script.w2);
    let dropped = actions::approve(o, stage.script.base, w2);
    stage.script.chain.send(&dropped.json()).await;
    stage.script.chain.caught_up().await;
    let listing = anvil.head().await;
    assert!(!p2.heard(listing).await["sources"].is_null());
    let replacement = actions::approve(o, stage.script.quote, w2).json();
    anvil.reorg(1, &[&replacement]).await;
    for member in [&p2, &stage.reference] {
        member.replaced(listing).await;
    }
    // the rollback undid the lists, and the new block set them again
    assert_eq!(agree::listings(&p2.recorder), [listing, listing]);
    assert!(!p2.heard(listing).await["sources"].is_null());
    stage.finalize(&p2, listing).await;

    let clones = stage.play(&p2, false).await;
    stage.published_as_the_reference(&p2, listing).await;
    let head = anvil.head().await;
    followed_as(&k, &stage.reference, listing, head).await;
    let rolled = (k.seen().into_iter()).any(|s| s == Seen::Rollback { to: listing - 1 });
    assert!(rolled, "K follows the rollback");
    stage
        .ends_as(&p2, (&stage.reference, &stage.reference_db), &clones, "Mb")
        .await;
    Some(Ok(()))
}

/// Mc: as Ma, with `P1` a follower again under configuration 1, a second thick client away across the block that lists
/// set 2, and a process of configuration 1 that imports an export made after that block.
async fn mc() -> Option<Result<(), String>> {
    let fixture = Fixture::load();
    let anvil = Anvil::start(&fixture).await?;
    let (mut stage, mut p1) = Stage::new("mc", &fixture, &anvil).await?;
    let pem = store_and_key(&stage.dir, 7);
    let export = Options {
        export: Some((stage.dir.clone(), EXPORT_AT.to_owned())),
        ..Options::default()
    };
    let p2 = stage
        .follower("p2", Configuration::Two, export.clone())
        .await;
    let k = stage.client(&stage.front).await;
    let second = TcpHold::start().await;
    second.forward_to(p1.base());
    let away = stage.client(&second).await;
    second.forward_to(p2.base());
    if let Err(late) = stage.hand_over(&mut p1.process, &p2).await {
        return Some(Err(late));
    }
    let again = stage
        .follower("p1-again", Configuration::One, Options::default())
        .await;
    stage
        .script
        .chain
        .follow(&[stage.reference.base(), p2.base(), again.base()]);
    second.cut();
    let listing = stage.list_set_2(&p2).await;
    assert_eq!(missing(&p2).await, 0);
    second.release();

    let (importer, importer_db) = stage.importer((export, pem), listing).await?;
    stage.script.chain.follow(&[
        stage.reference.base(),
        p2.base(),
        again.base(),
        importer.base(),
    ]);

    let clones = stage.play(&p2, true).await;
    let head = anvil.head().await;
    for member in [&p2, &again] {
        stage.published_as_the_reference(member, listing).await;
    }
    // the importer published from the block it had synced to when its subscriber loaded it
    let Some(Heard::Loaded { block, full, .. }) = importer.recorder.heard().first().cloned() else {
        panic!("the importer's subscriber loaded nothing");
    };
    let theirs = stage.reference.heard(block).await;
    assert_eq!(theirs["fullHash"], format!("{full:#x}"), "block {block}");
    stage.published_as_the_reference(&importer, block + 1).await;
    // each process moves its confirmed block on its own timer
    for base in [importer.base(), stage.reference.base()] {
        wait_for_finalized(base, anvil.finalized().await).await;
    }
    // the importer's lists stay the snapshot's, which are the writer's
    assert_eq!(agree::listings(&importer.recorder), Vec::<u64>::new());
    assert_eq!(
        info(&importer).await["sources"],
        info(&stage.reference).await["sources"]
    );
    assert_eq!(
        outcome(&importer_db, &fixture).await.encoding,
        outcome(&stage.reference_db, &fixture).await.encoding,
        "the importer's state"
    );
    for client in [&k, &away] {
        followed_as(client, &stage.reference, listing, head).await;
    }
    stage
        .ends_as(&p2, (&stage.reference, &stage.reference_db), &clones, "Mc")
        .await;
    Some(Ok(()))
}

/// Md: as Ma, but M1 is sent before `P2` starts: set 2's addresses have code, and are refused until a resync from the
/// start.
async fn md() -> Option<Result<(), String>> {
    let fixture = Fixture::load();
    let anvil = Anvil::start(&fixture).await?;
    let (mut stage, mut p1) = Stage::new("md", &fixture, &anvil).await?;
    stage.script.m1().await;
    let p2 = stage
        .follower("p2", Configuration::Two, Options::default())
        .await;
    let k = stage.client(&stage.front).await;
    if let Err(late) = stage.hand_over(&mut p1.process, &p2).await {
        return Some(Err(late));
    }
    stage
        .script
        .chain
        .follow(&[stage.reference.base(), p2.base()]);
    stage.script.chain.mine(1).await;
    stage.script.chain.caught_up().await;
    let from = anvil.head().await;
    let script = &stage.script;
    // set 1's current ones, under its lists
    let set_1 = [
        script.set1.router,
        script.set1.broker_factory,
        script.set1.flip_factory,
    ];
    let refused = async || {
        script.chain.caught_up().await;
        assert_eq!(info(&p2).await["status"], "live");
        assert_eq!(missing(&p2).await, 5);
        assert_eq!(current(&p2).await, set_1);
    };
    refused().await;
    let clones = script.m2().await;
    refused().await;
    script.m3(&clones).await;
    refused().await;
    script.m4().await;
    refused().await;
    script.m4b(&clones).await;
    refused().await;
    script.m5(&clones).await;
    refused().await;
    let [s1, s2, _] = clones.strategies;
    one_flip_gets_the_fills(script, (s1, 0, PAIRS[0].ask.0), (s2, 1)).await;
    refused().await;
    script.m6c(&clones).await;
    refused().await;
    let head = anvil.head().await;
    p2.heard(head).await;
    stage.reference.heard(head).await;
    let (theirs, ours) = (stage.reference.recorder.standing(), p2.recorder.standing());
    agree::same_book_alone(&theirs, &ours, from, head);
    k.until_at(head).await;

    let two = lists(&fixture, script, Configuration::Two);
    let writers = config((&fixture, &anvil, &stage.db), two, Options::default());
    command(&writers, &["resync-chain", "--from-start"]).await;
    live_at(&p2, head).await;
    assert_eq!(missing(&p2).await, 0);
    agree::chain_agrees(&stage.db, &anvil, script, &clones.strategies).await;
    agree::registered(p2.base(), script.o, registration(script, &clones)).await;
    stage
        .ends_as(&p2, (&stage.reference, &stage.reference_db), &clones, "Md")
        .await;
    Some(Ok(()))
}

/// Me: a reorg replaces a block with a swap of both kinds by one with others; and the histories of its end, page by page.
///
/// Spec: ACCEPTANCE 8 (Me); SCHEMA 6 (a rollback deletes the swaps above its target, and their takes); EVENTS 7.3; API 6.3
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn me_a_reorg_takes_back_swaps_of_both_kinds() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let (Some(db), Some(replay_db)) = (TestDb::new().await, TestDb::new().await) else {
        return;
    };
    let (script, clones, writer) = after_m4b((&fixture, &anvil, &db), "scenario-me").await;
    let [replaced, replacement] = script.mixed();
    script.chain.send(&replaced).await;
    script.chain.caught_up().await;
    let at = anvil.head().await;
    let swaps = async || -> Vec<(i32, i32, Vec<u8>)> {
        sqlx::query_as(
            "SELECT s.log_index, count(t)::integer, s.owner FROM swaps s LEFT JOIN takes t
                 ON t.block_number = s.block_number AND t.swap_log_index = s.log_index
              WHERE s.block_number = $1 GROUP BY 1, 3 ORDER BY 1",
        )
        .bind(i64::try_from(at).unwrap())
        .fetch_all(&db.pool)
        .await
        .unwrap()
    };
    let owners = |rows: Vec<(i32, i32, Vec<u8>)>| -> Vec<(i32, Address)> {
        rows.into_iter()
            .map(|(_, takes, owner)| (takes, Address::from_slice(&owner)))
            .collect()
    };
    assert_eq!(owners(swaps().await), [(1, script.w2), (1, script.z)]);
    anvil.reorg(1, &[&replacement]).await;
    writer.replaced(at).await;
    assert_eq!(owners(swaps().await), [(2, script.z), (1, script.w2)]);

    // the same as a service that never saw the block replaced
    let two = lists(&fixture, &script, Configuration::Two);
    let config = config((&fixture, &anvil, &replay_db), two, Options::default());
    let log = scratch("scenario-me-replay").join("replay.log");
    let replay = Member::start(&config, &log, anvil.head().await).await;
    let ours = (&script, &fixture, &clones);
    end_alike(ours, (&writer, &db), (&replay, &replay_db), "Me").await;
    pages::are_the_whole_lists(writer.base(), &script, &clones).await;
}

/// Spec: ACCEPTANCE 8 (Ma and M7: "Registration", "The pairs are apart", "Takes and swaps", "One order, two pairs", M6a
/// and M6c, "The chain agrees", "M7", "Runs"), 1 ("What 'equal' means"); SYNC 7.8, 7.9, 5.4; API 2.1, 4.3, 6.1 to 6.7;
/// ALGORITHMS 7.3, 10.1
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ma_a_follower_takes_over_and_adds_set_2_then_makes_it_current() {
    in_time("Ma", ma).await;
}

/// Spec: ACCEPTANCE 8 (Mb; M6b); SYNC 7.9 ("The block that changes the lists"), 6.3 (the rollback); API 4.3
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mb_a_reorg_of_the_block_that_adds_set_2_sets_the_lists_again() {
    in_time("Mb", mb).await;
}

/// Spec: ACCEPTANCE 8 (Mc); SYNC 7.9 (every holder of the state takes the lists from it); STATE 8.3; API 4.3
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mc_followers_clients_and_an_import_take_the_lists_from_the_state() {
    in_time("Mc", mc).await;
}

/// Spec: ACCEPTANCE 8 (Md); SYNC 7.9 ("What is refused"), 7.4 (`resync-chain --from-start`)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn md_an_address_with_code_is_refused_until_a_resync_from_the_start() {
    in_time("Md", md).await;
}

/// Spec: ACCEPTANCE 8 ("One order, two pairs": with `S2` disabled, or its seat on `C1` retired, the order is
/// flip-pending by `X`); ALGORITHMS 7.3; API 3.1, 6.1, 6.7
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn with_s2_disabled_or_its_seat_retired_the_order_is_flip_pending_by_x() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let Some(db) = TestDb::new().await else {
        return;
    };
    let dir = scratch("scenario-m-flip-pending");
    let mut script = Script::new(&anvil, &fixture).await;
    let two = lists(&fixture, &script, Configuration::Two);
    let writers = config((&fixture, &anvil, &db), two, Options::default());
    let writer = Member::start(&writers, &dir.join("writer.log"), anvil.head().await).await;
    script.chain.follow(&[writer.base()]);
    script.list_market().await;
    script.m1().await;
    let clones = script.m2().await;
    script.m3(&clones).await;
    script.m5(&clones).await;
    let [s1, s2, _] = clones.strategies;
    let by = async |pair: (Address, u32, (u32, u32))| {
        script.chain.caught_up().await;
        let writer = (writer.base(), &db);
        agree::flip_pending_once(writer, &fixture, &script, &clones, pair).await;
    };
    let (by_x, by_y) = ((s1, 0, PAIRS[0].ask), (s2, 1, Y.ask));
    by(by_y).await;
    script.set_enabled(s2, false).await;
    by(by_x).await;
    script.set_enabled(s2, true).await;
    by(by_y).await;
    script.retire_seat(clones.c1, s2).await;
    by(by_x).await;
}

/// Spec: EVENTS 5.6 ("Whose cancel it was": a cancel that ended a leg two strategies share belongs to the first
/// `PairCancelled` after it whose pair had the leg, and the later one found the leg empty; "Pair rows")
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leg_two_strategies_share_is_cancelled_once() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let Some(db) = TestDb::new().await else {
        return;
    };
    let dir = scratch("scenario-m-shared-cancel");
    let mut script = Script::new(&anvil, &fixture).await;
    let two = lists(&fixture, &script, Configuration::Two);
    let writers = config((&fixture, &anvil, &db), two, Options::default());
    let writer = Member::start(&writers, &dir.join("writer.log"), anvil.head().await).await;
    script.chain.follow(&[writer.base()]);
    script.list_market().await;
    script.m1().await;
    let clones = script.m2().await;
    script.m3(&clones).await;
    script.rest_y(&clones).await;
    // what each leg holds, on chain, right before the cancels; `X`'s bid leg is `Y`'s order
    let y_bid = script.order(Y.bid.0).await.1;
    let y_ask = script.order(Y.ask.0).await.1;
    let x_ask = script.order(PAIRS[0].ask.0).await.1;
    assert!(!y_bid.is_zero() && !y_ask.is_zero() && !x_ask.is_zero());
    script.cancel_y_then_x(&clones).await;
    for pos in [Y.bid.0, Y.ask.0, PAIRS[0].ask.0] {
        assert!(script.order(pos).await.1.is_zero(), "position {pos}");
    }
    script.chain.caught_up().await;
    let [s1, s2, _] = clones.strategies;
    // `PairCancelled` rows (kind 3), in the logs' order
    let rows: Vec<(Vec<u8>, i64, String, String)> = sqlx::query_as(
        "SELECT strategy, pair_id, bid_amount::text, ask_amount::text FROM flip_pair_events
          WHERE kind = 3 ORDER BY block_number, log_index",
    )
    .fetch_all(&db.pool)
    .await
    .unwrap();
    let row = |strategy: Address, pair_id, bid: U256, ask: U256| {
        (strategy.to_vec(), pair_id, bid.to_string(), ask.to_string())
    };
    assert_eq!(
        rows,
        [row(s2, 1, y_bid, y_ask), row(s1, 0, U256::ZERO, x_ask)]
    );
}
