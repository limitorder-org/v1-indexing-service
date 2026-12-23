//! Ranges read ahead in backfill (SYNC.md 2.1) on scenario A's chain, all of it final: up to `fetch.concurrency`
//! ranges after the one being applied are read; a range's Q2 waits for Q1 of every earlier range and watches the
//! clones and strategies it found (the discovery watermark); a failure drops the reads in flight with what they found.
//! Every run reaches the reference run's full hash (ACCEPTANCE.md 2, "Invariances").

use alloy_primitives::Address;
use olobook_core::state::DeploymentState;
use olobook_indexer::fetch::sizer::RangeSizer;
use olobook_indexer::pipeline::batch::Context;
use olobook_indexer::pipeline::first_start::from_start;
use olobook_indexer::pipeline::round::Pipeline;
use olobook_indexer::rpc::RpcTransport;
use olobook_indexer::rpc::agree::Pool;
use olobook_indexer::store::cursor::CursorStatus;
use tokio_util::sync::CancellationToken;

use crate::pipeline::{start_blocks, until_idle_tolerating, writer_of};
use crate::reads::{config, http, pool};
use crate::support::anvil::{Anvil, Fixture};
use crate::support::pg::TestDb;
use crate::support::recording::Shared;

/// Scenario A and D1, then `finalLag + 1` empty blocks: every scenario block is final.
async fn scenario_a(fixture: &Fixture, anvil: &Anvil) {
    for label in fixture.params["scenarioA"].as_array().unwrap() {
        anvil.send(fixture.step(label.as_str().unwrap())).await;
    }
    anvil.send(fixture.step("D1")).await;
    anvil
        .mine(fixture.params["anvil"]["finalLag"].as_u64().unwrap() + 1)
        .await;
}

/// A new deployment run to the head on `db`, ranges of `size` blocks, `concurrency` read ahead; its state there and
/// the rounds that failed (each retried).
async fn run<T: RpcTransport>(
    db: &TestDb,
    fixture: &Fixture,
    rpc: &Pool<T>,
    (size, concurrency): (u64, usize),
) -> (DeploymentState, Vec<String>) {
    let starts = start_blocks(&fixture.deployment["startBlocks"]);
    let started = from_start(&db.pool, rpc, config(fixture), &starts)
        .await
        .unwrap();
    let (deployment, publisher) = writer_of(&started, &starts);
    let mut pipeline = Pipeline {
        context: Context {
            pool: &db.pool,
            rpc,
            deployment: &deployment,
            publisher: &publisher,
            cancel: CancellationToken::new(),
            held: Box::leak(Box::new(olobook_indexer::store::Held::new(&db.pool))),
            months: Box::leak(Box::default()),
            pending: Box::leak(Box::default()),
        },
        sizer: RangeSizer::new(size, size),
        status: CursorStatus::Backfill,
        reconcile_in_backfill: false,
        unavailable: false,
        concurrency,
    };
    let (state, _, errors) = until_idle_tolerating(&mut pipeline, started.state).await;
    (state, errors)
}

/// The reference: one range over every block, nothing ahead.
async fn reference(fixture: &Fixture, anvil: &Anvil) -> DeploymentState {
    let db = TestDb::new().await.unwrap();
    let (state, errors) = run(&db, fixture, &pool(vec![http(&anvil.url)], 1), (100_000, 1)).await;
    assert!(errors.is_empty(), "{errors:?}");
    state
}

fn address(fixture: &Fixture, name: &str) -> Address {
    fixture.deployment[name].as_str().unwrap().parse().unwrap()
}

/// Spec: SYNC 2.1 (up to `fetch.concurrency` ranges read ahead, applied in order); CONFIG 4 (`fetch.concurrency`);
/// ACCEPTANCE 2 ("Invariances": batches of every size equal the reference run; here ranges of 1, 4 and 12 blocks,
/// with 1 and 4 ranges read ahead)
#[tokio::test]
async fn ranges_read_ahead_reach_the_reference_state_at_every_size_and_concurrency() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    if TestDb::new().await.is_none() {
        return;
    }
    scenario_a(&fixture, &anvil).await;
    let reference = reference(&fixture, &anvil).await;
    assert_eq!(reference.book().cursor().block, anvil.head().await);
    for concurrency in [1, 4] {
        for size in [1, 4, 12] {
            let db = TestDb::new().await.unwrap();
            let (state, errors) = run(
                &db,
                &fixture,
                &pool(vec![http(&anvil.url)], 1),
                (size, concurrency),
            )
            .await;
            assert!(errors.is_empty(), "{errors:?}");
            // the full hash leaves out what differs by batch: token metadata, read at the registering round's head
            // (STATE.md 9.1)
            assert_eq!(
                state.hashes(),
                reference.hashes(),
                "ranges of {size}, {concurrency} ahead"
            );
        }
    }
}

/// Spec: SYNC 2.1 (the discovery watermark: a range's Q2 is sent once Q1 of every earlier range is agreed, its
/// creations added to the address list, so a clone or strategy created in an earlier range is never missed by a later
/// one); EVENTS 2 (F5, F7)
#[tokio::test]
async fn a_creation_in_an_earlier_range_is_watched_by_a_later_range_read_ahead() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let Some(db) = TestDb::new().await else {
        return;
    };
    scenario_a(&fixture, &anvil).await;
    let recording = Shared::new(http(&anvil.url));
    // ranges of 12 from block 2: A2 creates the clone and the strategy in [26, 37]; A14 logs the strategy in [38, 49],
    // read ahead while [26, 37] is in flight
    let (state, errors) = run(&db, &fixture, &pool(vec![recording.clone()], 1), (12, 4)).await;
    assert!(errors.is_empty(), "{errors:?}");
    let (clone, strategy) = (address(&fixture, "clone"), address(&fixture, "strategy"));
    let q2_of_38 = recording
        .0
        .recorded()
        .into_iter()
        .find(|r| r.from == 38 && r.addresses.contains(&address(&fixture, "book")));
    let q2_of_38 = q2_of_38.expect("Q2 of [38, 49]");
    assert!(
        q2_of_38.addresses.contains(&clone) && q2_of_38.addresses.contains(&strategy),
        "{q2_of_38:?}"
    );
    assert_eq!(state.hashes(), reference(&fixture, &anvil).await.hashes());
}

/// Spec: SYNC 2.1 (reads already made for the ranges that are not applied are discarded, with the creations they
/// found; the next round reads from its cursor), 6.1 (a failed batch is retried from the fetch)
#[tokio::test]
async fn reads_in_flight_are_dropped_with_their_creations_when_a_range_fails() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let Some(db) = TestDb::new().await else {
        return;
    };
    scenario_a(&fixture, &anvil).await;
    let recording = Shared::new(http(&anvil.url));
    let book = address(&fixture, "book");
    // [26, 37]'s Q1 finds A2's clone and strategy, then its Q2 fails: the ranges after it, which watched them, go too
    recording
        .0
        .fail_once(move |r| r.from == 26 && r.addresses.contains(&book));
    let (state, errors) = run(&db, &fixture, &pool(vec![recording.clone()], 1), (12, 4)).await;
    assert_eq!(errors.len(), 1, "one round failed: {errors:?}");
    let factories = vec![
        address(&fixture, "brokerFactory"),
        address(&fixture, "flipFactory"),
    ];
    let q1_of_26 = (recording.0.recorded().iter())
        .filter(|r| r.from == 26 && r.addresses == factories)
        .count();
    assert_eq!(
        q1_of_26, 2,
        "[26, 37] read again from its Q1, its creations found again"
    );
    assert_eq!(state.hashes(), reference(&fixture, &anvil).await.hashes());
}

/// Spec: SYNC 7.6 (on the shutdown: stop fetching; a batch not yet in its commit is undone, the commits made stay),
/// 2.1 (the reads in flight are dropped)
#[tokio::test]
async fn the_shutdown_abandons_the_reads_in_flight() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let Some(db) = TestDb::new().await else {
        return;
    };
    scenario_a(&fixture, &anvil).await;
    let recording = Shared::new(http(&anvil.url));
    // every read from block 26 on hangs: ranges below it commit, the rest wait forever
    recording.0.stall(|r| r.from >= 26);
    let rpc = pool(vec![recording.clone()], 1);
    let starts = start_blocks(&fixture.deployment["startBlocks"]);
    let started = from_start(&db.pool, &rpc, config(&fixture), &starts)
        .await
        .unwrap();
    let (deployment, publisher) = writer_of(&started, &starts);
    let cancel = CancellationToken::new();
    let mut pipeline = Pipeline {
        context: Context {
            pool: &db.pool,
            rpc: &rpc,
            deployment: &deployment,
            publisher: &publisher,
            cancel: cancel.clone(),
            held: Box::leak(Box::new(olobook_indexer::store::Held::new(&db.pool))),
            months: Box::leak(Box::default()),
            pending: Box::leak(Box::default()),
        },
        sizer: RangeSizer::new(12, 12),
        status: CursorStatus::Backfill,
        reconcile_in_backfill: false,
        unavailable: false,
        concurrency: 4,
    };
    let stopper = {
        let (cancel, recording) = (cancel.clone(), recording.clone());
        tokio::spawn(async move {
            while !recording.0.recorded().iter().any(|r| r.from >= 26) {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            cancel.cancel();
        })
    };
    let (state, step) = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        pipeline.step(started.state),
    )
    .await
    .expect("the round ends on the shutdown");
    stopper.await.unwrap();
    assert!(step.is_ok(), "{step:?}");
    let committed: i64 = sqlx::query_scalar("SELECT block_number FROM chain_cursor")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert!(
        committed < 26,
        "nothing at or after the hanging reads committed: {committed}"
    );
    assert_eq!(
        i64::try_from(state.book().cursor().block).unwrap(),
        committed,
        "the state is the committed one, nothing applied past it"
    );
}
