//! The rollback handler's rollbacks run again and its checks that fail (SYNC.md 10.5, 10.6, 3.6): the live mode on the
//! devnet chain laid on consecutive numbers, driven block by block by a scripted head source, or beside two providers
//! that stop agreeing.

use olobook_indexer::config::{Finality, FinalityTag};
use olobook_indexer::pipeline::run::Ended;
use olobook_indexer::store::cursor::PauseRow;
use olobook_indexer::test_support::ManualClock;
use serde_json::Value;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;

use crate::live::{
    Harness, confirmed, devnet_chain, harness, is_block, until_confirmed, until_cursor,
    until_header_read, until_message,
};
use crate::live_modes::{at, caught_up, hash_of, status, until_hash};
use crate::pipeline_failures::{assert_paused, pause, row, run_until, run_with, until};
use crate::sample_batch::FIXTURE;
use crate::support::fake_chain::{StreamBlock, contiguous, read_stream};
use crate::support::metrics::{recorder, until_live_mode, value_of};
use crate::support::pg::TestDb;
use crate::support::scripted::{Scripted, forked, forked_as};

/// Runs each statement on `db`.
async fn execute(db: &TestDb, statements: &[&'static str]) {
    for statement in statements {
        sqlx::query(*statement).execute(&db.pool).await.unwrap();
    }
}

/// Waits until `query`, a sequence's value, is at least `least`, at most 30 s.
async fn until_at_least(db: &TestDb, query: &'static str, least: i64) {
    let start = Instant::now();
    loop {
        let (value, called): (i64, bool) = sqlx::query_as(query).fetch_one(&db.pool).await.unwrap();
        if called && value >= least {
            return;
        }
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "{query}: {value}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// The `toBlock` of every rollback message published, in order.
fn rollbacks(h: &Harness) -> Vec<Value> {
    (h.received.messages.lock().unwrap().iter())
        .filter(|message| message["type"] == "rollback")
        .map(|message| message["toBlock"].clone())
        .collect()
}

/// Drives `h` into the live mode at 30 and on to 34, its chain's blocks one by one.
async fn at_34(h: &Harness, chain: &[StreamBlock]) {
    let caught = at(chain, 30);
    caught_up(h, chain, caught).await;
    for index in caught + 1..=at(chain, 34) {
        h.grow(chain, index);
        until_cursor(&h.db, h.deployment.dep, chain[index].number).await;
    }
}

/// The database fails the first four tries of a rollback and lets the fifth through; sequences count the tries and keep
/// when each of the first three came, by the server's clock in microseconds, across the rolled back transactions.
const ROLLBACKS_FAIL: [&str; 6] = [
    "CREATE SEQUENCE rollback_tries",
    "CREATE SEQUENCE try_1_at",
    "CREATE SEQUENCE try_2_at",
    "CREATE SEQUENCE try_3_at",
    "CREATE FUNCTION rollbacks_fail() RETURNS trigger LANGUAGE plpgsql AS $$ \
     DECLARE try bigint; BEGIN IF NEW.block_number < OLD.block_number THEN \
     try := nextval('rollback_tries'); \
     IF try <= 3 THEN PERFORM setval(('try_' || try || '_at')::regclass, \
     (extract(epoch FROM clock_timestamp()) * 1000000)::bigint); END IF; \
     IF try < 5 THEN RAISE EXCEPTION 'the database is down'; END IF; \
     END IF; RETURN NEW; END $$",
    "CREATE TRIGGER rollbacks_fail BEFORE UPDATE ON chain_cursor FOR EACH ROW \
     EXECUTE FUNCTION rollbacks_fail()",
];

/// Spec: SYNC 10.6 (Failures: a rollback whose commit fails is run again after the backoff, one waiting at a time, a
/// later failure's replacing it, and another that runs meanwhile dropping it), 2.5 (`min(15 s, 250 ms × 2^n) ×
/// uniform[0.5, 1)`, `n` the failures so far), 10.4 (a block that does not chain goes to the rollback handler), 10.5
#[tokio::test]
async fn a_rollback_failing_for_long_is_run_again_one_try_at_a_time() {
    let metrics = recorder();
    let chain = devnet_chain();
    let Some(mut h) = harness(&chain, at(&chain, 30), "").await else {
        return;
    };
    h.scripted.set_finality_lag(5);
    let state = h.take_state();
    let fork = &forked(&chain, 33);
    let (h, top, next) = (&h, at(&chain, 34), at(&chain, 35));
    let ended = h
        .run((state, None), |cancel| async move {
            at_34(h, &chain).await;
            execute(&h.db, &ROLLBACKS_FAIL).await;
            h.scripted.serve(&fork[..=top]);
            h.source.send(&fork[top]);
            // three tries, each after the backoff of the failures before it
            until_at_least(&h.db, "SELECT last_value, is_called FROM rollback_tries", 3).await;
            // the chain grows meanwhile: its next block does not chain, so the handler sends "roll back to 32" again,
            // which runs at once and fails in its turn, replacing the one waiting; the fifth try commits
            h.scripted.serve(&fork[..=next]);
            h.source.send(&fork[next]);
            until_hash(&h.db, h.deployment.dep, hash_of(&fork[next])).await;
            until_message(h, |message| is_block(message, 35, &fork[next].hash)).await;
            // past the time any retry was due: the fourth failure's backoff is under 2 s
            tokio::time::sleep(Duration::from_secs(3)).await;
            cancel.cancel();
        })
        .await;
    assert_eq!(ended.unwrap(), Ended::Cancelled);
    let tries: i64 = sqlx::query_scalar("SELECT last_value FROM rollback_tries")
        .fetch_one(&h.db.pool)
        .await
        .unwrap();
    assert_eq!(
        tries, 5,
        "four failures, then the commit, and no try after it"
    );
    let times: Vec<i64> = sqlx::query_scalar(
        "SELECT ARRAY[(SELECT last_value FROM try_1_at), (SELECT last_value FROM try_2_at), \
         (SELECT last_value FROM try_3_at)]",
    )
    .fetch_one(&h.db.pool)
    .await
    .unwrap();
    // each try after the backoff of the failures before it: 125 and 250 ms at least, less 5 for the clocks
    for (failures, pair) in times.windows(2).enumerate() {
        let least = (125_000_i64 << failures) - 5_000;
        let waited = pair[1] - pair[0];
        assert!(
            waited >= least,
            "after {} failures: {waited} microseconds",
            failures + 1
        );
    }
    assert_eq!(
        rollbacks(h),
        vec![Value::from(32)],
        "published once, at its commit"
    );
    assert_eq!(
        value_of(
            &metrics.render(),
            "olobook_live_handovers_total{chain=\"31337\",reason=\"failure\"}"
        ),
        None,
        "the live mode kept"
    );
}

/// Spec: SYNC 10.6 (Failures: a rollback whose commit fails is run again after the backoff unless 10.2 drops it by
/// then; another rollback that runs meanwhile drops it: the chain the handler agreed on has the deployment's block at
/// that rollback's `Y`, and so every block below it), 10.5, 4.3
#[tokio::test]
async fn a_rollback_waiting_to_run_again_is_dropped_by_a_shallower_one() {
    let chain = devnet_chain();
    let Some(mut h) = harness(&chain, at(&chain, 30), "").await else {
        return;
    };
    h.scripted.set_finality_lag(5);
    let state = h.take_state();
    let (deep, shallow) = (&forked_as(&chain, 31, "f0"), &forked_as(&chain, 33, "f1"));
    let (h, top) = (&h, at(&chain, 34));
    let ended = h
        .run((state, None), |cancel| async move {
            at_34(h, &chain).await;
            // a rollback to 30 always fails; a sequence counts its tries
            execute(
                &h.db,
                &[
                    "CREATE SEQUENCE deep_tries",
                    "CREATE FUNCTION deep_fails() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
                     IF NEW.block_number = 30 AND OLD.block_number > 30 THEN PERFORM nextval('deep_tries'); \
                     RAISE EXCEPTION 'the rollback to 30'; END IF; RETURN NEW; END $$",
                    "CREATE TRIGGER deep_fails BEFORE UPDATE ON chain_cursor FOR EACH ROW \
                     EXECUTE FUNCTION deep_fails()",
                ],
            )
            .await;
            // the chain switches at 31: "roll back to 30", whose commit fails, waits to run again
            h.scripted.serve(&deep[..=top]);
            h.source.send(&deep[top]);
            until_at_least(&h.db, "SELECT last_value, is_called FROM deep_tries", 1).await;
            // then the chain is the deployment's up to 32 and another from 33: "roll back to 32" runs meanwhile, and
            // the new chain's blocks follow
            h.scripted.serve(&shallow[..=top]);
            h.source.send(&shallow[top]);
            until_hash(&h.db, h.deployment.dep, hash_of(&shallow[top])).await;
            until_message(h, |message| is_block(message, 34, &shallow[top].hash)).await;
            let tries: i64 = sqlx::query_scalar("SELECT last_value FROM deep_tries")
                .fetch_one(&h.db.pool)
                .await
                .unwrap();
            // past the time the retry of the rollback to 30 was due: its last failure's backoff, under 250 ms × 2^(n -
            // 1) after its `n`th failure
            let due = 250_u64 << (tries - 1);
            tokio::time::sleep(Duration::from_millis(due + 1_000)).await;
            let after: i64 = sqlx::query_scalar("SELECT last_value FROM deep_tries")
                .fetch_one(&h.db.pool)
                .await
                .unwrap();
            assert_eq!(after, tries, "the rollback to 30 not tried again");
            cancel.cancel();
        })
        .await;
    assert_eq!(ended.unwrap(), Ended::Cancelled);
    assert_eq!(rollbacks(h), vec![Value::from(32)]);
}

/// Spec: SYNC 10.2 (a deep reorg's finding is dropped, unrun, when `fc` is no longer the block the handler compared),
/// 10.5 (the chain's block at `fc` not `fc`'s: a reorg deeper than finality), 3.4 (the timer's `Fz` moves `fc` in a
/// commit of its own)
#[tokio::test]
async fn a_deep_reorg_found_at_an_fc_since_moved_is_dropped() {
    let chain = devnet_chain();
    let caught = at(&chain, 30);
    let Some(mut h) = harness(&chain, caught, "").await else {
        return;
    };
    h.scripted.set_finality_lag(5);
    let state = h.take_state();
    let (h, top) = (&h, at(&chain, 33));
    let ended = h
        .run((state, None), |cancel| async move {
            caught_up(h, &chain, caught).await;
            // Fz held at 25 while the chain grows, so that no commit moves fc: the timer's Fz never goes back (3.4),
            // and a block's commit moves fc to the Fz agreed before its request (4.1)
            h.scripted.set_finality_lag(10);
            for index in caught + 1..=top {
                h.grow(&chain, index);
                until_cursor(&h.db, h.deployment.dep, chain[index].number).await;
            }
            assert_eq!(confirmed(&h.db, h.deployment.dep).await.0, 25, "fc held");
            // a commit of fc alone holds until `fc_release` is called; the timer's Fz, 28, then moves fc in one
            execute(
                &h.db,
                &[
                    "CREATE SEQUENCE slow_commits",
                    "CREATE SEQUENCE fc_release",
                    "CREATE FUNCTION slow_commit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
                     IF NEW.block_number = OLD.block_number AND NEW.finalized_number <> OLD.finalized_number THEN \
                     PERFORM nextval('slow_commits'); FOR i IN 1..6000 LOOP \
                     EXIT WHEN (SELECT is_called FROM fc_release); PERFORM pg_sleep(0.01); END LOOP; END IF; \
                     RETURN NEW; END $$",
                    "CREATE TRIGGER slow_commit BEFORE UPDATE ON chain_cursor FOR EACH ROW \
                     EXECUTE FUNCTION slow_commit()",
                ],
            )
            .await;
            h.scripted.set_finality_lag(5);
            until_at_least(&h.db, "SELECT last_value, is_called FROM slow_commits", 1).await;
            // meanwhile the chain replaces fc's block: at the hint, the handler reads the chain's hash at fc, another,
            // and finds a reorg deeper than finality; the chain is the deployment's again once it has
            let replaced = forked(&chain, 25);
            let read = h.scripted.header_reads(25);
            h.scripted.serve(&replaced[..=top]);
            h.source.send(&replaced[top]);
            until_header_read(h, 25, read).await;
            h.scripted.serve(&chain[..=top]);
            // the commit moves fc to 28: the finding names 25, no longer fc, and is dropped; the next block, taken
            // after it on the queue, is committed
            execute(&h.db, &["SELECT nextval('fc_release')"]).await;
            until_confirmed(&h.db, h.deployment.dep, 28).await;
            h.grow(&chain, top + 1);
            until_cursor(&h.db, h.deployment.dep, chain[top + 1].number).await;
            assert_eq!(status(&h.db, h.deployment.dep).await, (1, None), "not paused");
            cancel.cancel();
        })
        .await;
    assert_eq!(ended.unwrap(), Ended::Cancelled);
}

/// Spec: SYNC 10.5 (when there is no tail block to read, the cursor `fc`, the chain's hash at `fc` is compared with
/// `chain_cursor.finalized_hash` at once: another, 4.4), 4.4 (the deployment pauses with `deep_reorg`, no position),
/// 3.4 (`Fz` the head: the timer's commits of `fc` alone bring `fc` to the cursor)
#[tokio::test]
async fn a_confirmed_block_replaced_with_no_tail_pauses_with_deep_reorg() {
    let chain = devnet_chain();
    let Some(mut h) = harness(&chain, at(&chain, 30), "").await else {
        return;
    };
    let state = h.take_state();
    let fork = &forked(&chain, 25);
    let (h, top) = (&h, at(&chain, 34));
    let ended = tokio::time::timeout(
        Duration::from_secs(120),
        h.run((state, None), |_| async move {
            at_34(h, &chain).await;
            // no tail: fc is the cursor
            until_confirmed(&h.db, h.deployment.dep, 34).await;
            // the chain switches below fc: its head, 34 on another hash, is a hint
            h.scripted.serve(&fork[..=top]);
            h.source.send(&fork[top]);
        }),
    )
    .await
    .expect("the task pauses by itself");
    let paused = PauseRow {
        reason: "deep_reorg",
        at_block: None,
        at_log: None,
    };
    assert_eq!(ended.unwrap(), Ended::Paused(paused));
    assert_eq!(
        row(&h.db, h.deployment.dep).await,
        ((2, Some("deep_reorg".to_owned()), None, None), 34),
        "paused, nothing rolled back"
    );
}

/// Spec: SYNC 10.5 (when there is no tail block to read, the cursor `fc`, and the chain's hash at `fc` is
/// `chain_cursor.finalized_hash`, nothing rolls back), 10.4 (a header that does not chain goes to the rollback handler,
/// and the block is fetched again)
#[tokio::test]
async fn with_no_tail_a_check_that_finds_fcs_hash_rolls_nothing_back() {
    let chain = devnet_chain();
    let Some(mut h) = harness(&chain, at(&chain, 30), "").await else {
        return;
    };
    let state = h.take_state();
    let (h, next) = (&h, at(&chain, 35));
    let ended = h
        .run((state, None), |cancel| async move {
            at_34(h, &chain).await;
            until_confirmed(&h.db, h.deployment.dep, 34).await;
            // Fz below fc from now on: once the timer has read Fz's block, 32, by number (3.4), any read of 34 it had
            // in flight is over, and only the handler reads 34's header by number
            h.scripted.set_finality_lag(2);
            let timer = h.scripted.header_reads(32);
            until_header_read(h, 32, timer).await;
            // 35 on another parent: it does not chain, and the handler's check finds fc's hash on the chain
            let mut odd = chain[..=next].to_vec();
            odd[next].parent_hash = format!("0x{}", "ee".repeat(32));
            let read = h.scripted.header_reads(34);
            h.scripted.serve(&odd);
            h.source.send(&odd[next]);
            until_header_read(h, 34, read).await;
            // nothing rolls back; once the chain is whole again, 35 is taken
            h.grow(&chain, next);
            until_cursor(&h.db, h.deployment.dep, 35).await;
            until_message(h, |message| is_block(message, 35, &chain[next].hash)).await;
            assert_eq!(
                status(&h.db, h.deployment.dep).await,
                (1, None),
                "not paused"
            );
            cancel.cancel();
        })
        .await;
    assert_eq!(ended.unwrap(), Ended::Cancelled);
    assert_eq!(rollbacks(h), Vec::<Value>::new(), "nothing rolled back");
}

/// The devnet chain up to 126 and two providers serving it.
fn two_providers() -> (Vec<StreamBlock>, Vec<StreamBlock>, [Scripted; 2]) {
    let chain = contiguous(&read_stream(&format!("{FIXTURE}/blocks.jsonl")));
    let upto: Vec<StreamBlock> = chain.iter().filter(|b| b.number <= 126).cloned().collect();
    let providers = [Scripted::new(&upto), Scripted::new(&upto)];
    (chain, upto, providers)
}

/// Spec: SYNC 3.6 (a read that touches a finalized block and does not agree pauses the deployment at once with
/// `rpc_disagreement_finalized`; the pause ends the live mode, 10.1), 10.5 (a check of the rollback handler goes by
/// 3.6: its read of headers from at or below the latest `Fz` touches a finalized block, though `fc` is below them),
/// 10.3 (the head poll's hashes compared as notifications: a hint)
#[tokio::test]
async fn a_check_whose_headers_from_fz_do_not_agree_pauses_at_once() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let (chain, upto, providers) = two_providers();
    for provider in &providers {
        provider.set_finality_lag(2);
    }
    let clock = Arc::new(ManualClock::new_for_test(chain[0].time));
    let driver = async |dep: i16| {
        until(&db, dep, "the head", |(_, cursor)| *cursor == 126).await;
        until_live_mode().await;
        // fc stays at 124, a commit of fc alone failing, while the live mode's Fz moves to 125
        execute(
            &db,
            &[
                "CREATE SEQUENCE fc_alone_tries",
                "CREATE FUNCTION no_fc_alone() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
                 IF NEW.block_number = OLD.block_number AND NEW.finalized_number <> OLD.finalized_number THEN \
                 PERFORM nextval('fc_alone_tries'); RAISE EXCEPTION 'fc alone'; END IF; RETURN NEW; END $$",
                "CREATE TRIGGER no_fc_alone BEFORE UPDATE ON chain_cursor FOR EACH ROW EXECUTE FUNCTION no_fc_alone()",
            ],
        )
        .await;
        for provider in &providers {
            provider.set_finality_lag(1);
        }
        until_at_least(&db, "SELECT last_value, is_called FROM fc_alone_tries", 1).await;
        // the second provider's chain from 126 on is another: its head is a hint, and the check's headers, from 125,
        // the latest Fz, to the cursor, do not agree
        providers[1].serve(&forked(&upto, 126));
    };
    let (after, ended) = run_with(
        &db,
        &chain,
        ((&providers, 2, Finality::Tag(FinalityTag::Finalized)), true),
        &clock,
        driver,
    )
    .await;
    assert_eq!(ended, pause("rpc_disagreement_finalized", None));
    assert_eq!(row(&db, after.dep).await.1, 126, "nothing rolled back");
    assert_paused(&db, &after, &ended).await;
}

/// Spec: SYNC 3.6 (too few answers pause the deployment with `rpc_unavailable`; the live mode hands over to catch-up
/// mode, 10.1), 10.5 (a check of the rollback handler goes by 3.6: its read of headers answered by fewer than `T`
/// providers), 10.3 (the head poll's hashes compared as notifications: a hint)
#[tokio::test]
async fn a_check_answered_by_too_few_providers_pauses_with_rpc_unavailable() {
    let metrics = recorder();
    let Some(db) = TestDb::new().await else {
        return;
    };
    let (chain, upto, providers) = two_providers();
    let clock = Arc::new(ManualClock::new_for_test(chain[0].time));
    let cancel = CancellationToken::new();
    let driver = async |dep: i16| {
        until(&db, dep, "the head", |(_, cursor)| *cursor == 126).await;
        until_live_mode().await;
        // the second provider answers no header by its number from now on, and its chain from 126 on is another: its
        // head is a hint, and the check's read of headers has one answer of the two it needs
        providers[1].refuse_numbered_headers(true);
        providers[1].serve(&forked(&upto, 126));
        let (paused, cursor) = until(&db, dep, "paused", |(paused, _)| paused.0 == 2).await;
        assert_eq!(paused, (2, Some("rpc_unavailable".to_owned()), None, None));
        assert_eq!(cursor, 126, "nothing rolled back");
        cancel.cancel();
    };
    let (_, ended) = run_until(
        &db,
        &chain,
        ((&providers, 2, Finality::Depth(2)), true),
        (&clock, &cancel),
        driver,
    )
    .await;
    assert_eq!(ended, Ended::Cancelled);
    assert_eq!(
        value_of(
            &metrics.render(),
            "olobook_live_handovers_total{chain=\"31337\",reason=\"failure\"}"
        ),
        Some(1.0),
        "handed over to catch-up mode"
    );
}
