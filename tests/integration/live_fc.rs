//! The confirmed block `fc` in the live mode (SYNC.md 3.4, 4.1, 6.2, 10.6): moved between two blocks by the timer's
//! `Fz` in a commit of its own, only to a block at or below the cursor on the deployment's chain; such a commit's
//! failures, retried and decided by the durable `fc`; on the devnet chain laid on consecutive numbers, driven block by
//! block by a scripted head source.

use olobook_indexer::pipeline::run::Ended;
use serde_json::json;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use crate::live::{
    confirmed, devnet_chain, harness, until_confirmed, until_cursor, until_header_read,
    until_message,
};
use crate::live_modes::{at, caught_up, hash_of};
use crate::support::pg::TestDb;
use crate::support::scripted::forked;

/// What a commit of `fc` alone may not touch: the cursor, the history tables' row counts, the tail rows above `fc`.
async fn blocks_written(db: &TestDb, dep: i16, above: u64) -> (u64, i64, Vec<i64>) {
    let history: i64 = sqlx::query_scalar(
        "SELECT (SELECT count(*) FROM takes) + (SELECT count(*) FROM fills) + (SELECT count(*) FROM order_events) \
         + (SELECT count(*) FROM batch_updates)",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let tail: Vec<i64> = sqlx::query_scalar(
        "SELECT block_number FROM tail_blocks WHERE dep = $1 AND block_number > $2 ORDER BY 1",
    )
    .bind(dep)
    .bind(i64::try_from(above).unwrap())
    .fetch_all(&db.pool)
    .await
    .unwrap();
    (crate::live::cursor(db, dep).await, history, tail)
}

/// Waits a few reads of the finalized block's timer (`finalized_poll_ms` 500 in the harness).
async fn some_reads_of_fz() {
    tokio::time::sleep(Duration::from_millis(1_600)).await;
}

/// Spec: SYNC 3.4, 4.1 (once the chain stops, the timer's `Fz` at or below the cursor, on the journal's chain, moves
/// `fc` in a commit of its own: the cursor's compare-and-set and the `tail_blocks` delete, no block written; published
/// as a `finalized` message, 6.3), SCHEMA 6 step 6, SYNC 9 (`olobook_finalized_block`; `olobook_chain_finalized_block`
/// as the timer reads it)
#[tokio::test]
async fn the_confirmed_block_follows_fz_once_the_chain_stops() {
    let chain = &devnet_chain();
    let caught = at(chain, 20);
    let Some(mut h) = harness(chain, caught, "").await else {
        return;
    };
    let state = h.take_state();
    let (h, last) = (&h, at(chain, 30));
    let ended = h
        .run((state, None), |cancel| async move {
            caught_up(h, chain, caught).await;
            // fc at 20; the finalized block, 15 below the head, stays below it while the chain grows
            h.scripted.set_finality_lag(15);
            for index in caught + 1..=last {
                h.grow(chain, index);
                until_cursor(&h.db, h.deployment.dep, chain[index].number).await;
            }
            let fc = confirmed(&h.db, h.deployment.dep).await;
            some_reads_of_fz().await;
            assert_eq!(
                confirmed(&h.db, h.deployment.dep).await,
                fc,
                "nothing final yet"
            );
            let before = blocks_written(&h.db, h.deployment.dep, 25).await;
            // the chain stopped at 30; its finalized block is now 25
            h.scripted.set_finality_lag(5);
            until_confirmed(&h.db, h.deployment.dep, 25).await;
            assert_eq!(
                confirmed(&h.db, h.deployment.dep).await,
                (25, hash_of(&chain[at(chain, 25)]))
            );
            // SYNC 9: published as any commit is; the Fz only the live mode's timer reads (the rounds read 20)
            crate::support::metrics::until_value("olobook_finalized_block{chain=\"31337\"}", 25.0)
                .await;
            crate::support::metrics::until_value(
                "olobook_chain_finalized_block{chain=\"31337\"}",
                25.0,
            )
            .await;
            assert_eq!(blocks_written(&h.db, h.deployment.dep, 25).await, before);
            let at_or_below: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM tail_blocks WHERE dep = $1 AND block_number <= 25",
            )
            .bind(h.deployment.dep)
            .fetch_one(&h.db.pool)
            .await
            .unwrap();
            assert_eq!(at_or_below, 0, "the tail rows at or below fc deleted");
            until_message(h, |message| {
                message["type"] == "finalized" && message["block"] == json!(25)
            })
            .await;
            cancel.cancel();
        })
        .await;
    assert_eq!(ended.unwrap(), Ended::Cancelled);
    let messages = h.received.messages.lock().unwrap().clone();
    let last_block = messages
        .iter()
        .rposition(|message| message["type"] == "block")
        .unwrap();
    assert_eq!(messages[last_block]["number"], json!(30));
    let after: Vec<&serde_json::Value> = messages[last_block + 1..].iter().collect();
    assert_eq!(
        after,
        vec![&json!({ "type": "finalized", "block": 25,
                      "hash": chain[at(chain, 25)].hash.to_lowercase() })]
    );
}

/// Spec: SYNC 3.4, 4.1 (an `Fz` whose hash is not the journal's at its number moves no `fc`: it goes to the rollback
/// handler, and `fc` reaches its block only once the deployment holds that block, so the `finalized` message for it
/// comes after the `rollback` message)
#[tokio::test]
async fn fz_on_another_hash_moves_no_confirmed_block() {
    let chain = devnet_chain();
    let caught = at(&chain, 20);
    let Some(mut h) = harness(&chain, caught, "").await else {
        return;
    };
    let state = h.take_state();
    let (h, last) = (&h, at(&chain, 30));
    let fork = forked(&chain[..=last], 24);
    let fork = &fork;
    let ended = h
        .run((state, None), |cancel| async move {
            caught_up(h, &chain, caught).await;
            // fc at 20; the finalized block, 15 below the head, stays below it while the chain grows
            h.scripted.set_finality_lag(15);
            for index in caught + 1..=last {
                h.grow(&chain, index);
                until_cursor(&h.db, h.deployment.dep, chain[index].number).await;
            }
            // the provider's chain from 24 on is another: its finalized block 25 has another hash
            h.scripted.serve(fork);
            h.scripted.set_finality_lag(5);
            until_confirmed(&h.db, h.deployment.dep, 25).await;
            // the message is published after the commit, and the stream's receiver runs a moment behind
            until_message(h, |message| {
                message["type"] == "finalized" && message["block"] == json!(25)
            })
            .await;
            cancel.cancel();
        })
        .await;
    assert_eq!(ended.unwrap(), Ended::Cancelled);
    let messages = h.received.messages.lock().unwrap().clone();
    let rollback = messages
        .iter()
        .position(|message| message["type"] == "rollback");
    let finalized = messages
        .iter()
        .position(|message| message["type"] == "finalized" && message["block"] == json!(25));
    assert_eq!(
        (
            rollback.map(|at| messages[at]["toBlock"].clone()),
            finalized.map(|at| messages[at]["hash"].clone()),
            rollback < finalized
        ),
        (
            Some(json!(23)),
            Some(json!(fork[at(fork, 25)].hash.to_lowercase())),
            true
        )
    );
}

/// Spec: SYNC 3.4, 4.1 (an `Fz` above the cursor moves no `fc` on its own: the next block's commit moves it, to
/// `min(Fz, L)`)
#[tokio::test]
async fn fz_above_the_cursor_waits_for_the_next_blocks_commit() {
    let chain = devnet_chain();
    let caught = at(&chain, 20);
    let Some(mut h) = harness(&chain, caught, "").await else {
        return;
    };
    let state = h.take_state();
    let (h, last, ahead) = (&h, at(&chain, 30), at(&chain, 40));
    let ended = h
        .run((state, None), |cancel| async move {
            caught_up(h, &chain, caught).await;
            // fc at 20; the finalized block, 15 below the head, stays below it while the chain grows
            h.scripted.set_finality_lag(15);
            for index in caught + 1..=last {
                h.grow(&chain, index);
                until_cursor(&h.db, h.deployment.dep, chain[index].number).await;
            }
            let fc = confirmed(&h.db, h.deployment.dep).await;
            // the provider is at 40, final, but no head names it: the cursor stays at 30
            h.scripted.serve(&chain[..=ahead]);
            h.scripted.set_finality_lag(0);
            some_reads_of_fz().await;
            assert_eq!(crate::live::cursor(&h.db, h.deployment.dep).await, 30);
            assert_eq!(confirmed(&h.db, h.deployment.dep).await, fc, "fc kept");
            // the head comes: the blocks' commits move fc
            h.source.send(&chain[ahead]);
            until_cursor(&h.db, h.deployment.dep, 40).await;
            until_confirmed(&h.db, h.deployment.dep, 40).await;
            cancel.cancel();
        })
        .await;
    assert_eq!(ended.unwrap(), Ended::Cancelled);
}

/// Spec: SYNC 3.4, 10.6 (a commit of `fc` alone that fails is tried again after the backoff of 2.5; once a block's
/// commit has moved `fc` to the same `Fz`, nothing is left to retry and the loop waits, as it does for any time that
/// has come and gone)
#[tokio::test]
async fn a_failed_commit_of_fc_alone_leaves_no_retry_once_a_block_moves_fc() {
    let chain = devnet_chain();
    let caught = at(&chain, 20);
    let Some(mut h) = harness(&chain, caught, "").await else {
        return;
    };
    let state = h.take_state();
    let (h, last) = (&h, at(&chain, 30));
    let ended = h
        .run((state, None), |cancel| async move {
            caught_up(h, &chain, caught).await;
            h.scripted.set_finality_lag(15);
            for index in caught + 1..=last {
                h.grow(&chain, index);
                until_cursor(&h.db, h.deployment.dep, chain[index].number).await;
            }
            // a commit that moves fc and no block fails in the database; a sequence counts the tries across the rolled
            // back transactions
            for statement in [
                "CREATE SEQUENCE fc_alone_tries",
                "CREATE FUNCTION no_fc_alone() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
                 IF NEW.block_number = OLD.block_number AND NEW.finalized_number <> OLD.finalized_number THEN \
                 PERFORM nextval('fc_alone_tries'); RAISE EXCEPTION 'fc alone'; END IF; RETURN NEW; END $$",
                "CREATE TRIGGER no_fc_alone BEFORE UPDATE ON chain_cursor FOR EACH ROW EXECUTE FUNCTION no_fc_alone()",
            ] {
                sqlx::query(statement).execute(&h.db.pool).await.unwrap();
            }
            h.scripted.set_finality_lag(5);
            let start = Instant::now();
            loop {
                let tried: bool = sqlx::query_scalar("SELECT is_called FROM fc_alone_tries")
                    .fetch_one(&h.db.pool)
                    .await
                    .unwrap();
                if tried {
                    break;
                }
                assert!(start.elapsed() < Duration::from_secs(30), "no try of fc alone");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            // at once after the first failure, the next block's commit moves fc to the same Fz, 25, which stays there
            // (31 less 6): its retry, due within a second (2.5), then finds nothing to do
            h.scripted.set_finality_lag(6);
            h.grow(&chain, last + 1);
            until_confirmed(&h.db, h.deployment.dep, 25).await;
            let turns = h.turns.load(std::sync::atomic::Ordering::SeqCst);
            tokio::time::sleep(Duration::from_secs(3)).await;
            let idle = h.turns.load(std::sync::atomic::Ordering::SeqCst) - turns;
            assert!(idle < 150, "{idle} turns in three seconds with nothing to do");
            cancel.cancel();
        })
        .await;
    assert_eq!(ended.unwrap(), Ended::Cancelled);
}

/// Spec: SYNC 3.4, 10.6 (a commit of `fc` alone that fails is tried again after the backoff of 2.5, with the timer's
/// latest `Fz`), 10.2 (the loop waits on `Fz` and the retries' times: an `Fz` that moves while the commit backs off
/// waits for its time, the loop idle)
#[tokio::test]
async fn an_fz_that_moves_while_a_commit_of_fc_alone_backs_off_waits_for_it() {
    let chain = devnet_chain();
    let caught = at(&chain, 20);
    let Some(mut h) = harness(&chain, caught, "").await else {
        return;
    };
    let state = h.take_state();
    let (h, last) = (&h, at(&chain, 30));
    let tries = async |h: &crate::live::Harness| -> i64 {
        let (value, called): (i64, bool) =
            sqlx::query_as("SELECT last_value, is_called FROM fc_alone_tries")
                .fetch_one(&h.db.pool)
                .await
                .unwrap();
        if called { value } else { 0 }
    };
    let until_tries = async |h: &crate::live::Harness, least: i64| {
        let start = Instant::now();
        while tries(h).await < least {
            assert!(
                start.elapsed() < Duration::from_secs(30),
                "fewer than {least} tries"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let ended = h
        .run((state, None), |cancel| async move {
            caught_up(h, &chain, caught).await;
            h.scripted.set_finality_lag(15);
            for index in caught + 1..=last {
                h.grow(&chain, index);
                until_cursor(&h.db, h.deployment.dep, chain[index].number).await;
            }
            // a commit that moves fc and no block fails in the database until `fc_back` is called; each try keeps the
            // fc it sets, then counts itself, across the rolled back transaction; the fourth holds until `fc_go` is
            // called
            for statement in [
                "CREATE SEQUENCE fc_alone_tries",
                "CREATE SEQUENCE fc_back",
                "CREATE SEQUENCE fc_go",
                "CREATE SEQUENCE tried_fc",
                "CREATE FUNCTION no_fc_alone() RETURNS trigger LANGUAGE plpgsql AS $$ DECLARE try bigint; BEGIN \
                 IF NEW.block_number = OLD.block_number AND NEW.finalized_number <> OLD.finalized_number THEN \
                 PERFORM setval('tried_fc', NEW.finalized_number); try := nextval('fc_alone_tries'); \
                 IF try = 4 THEN FOR i IN 1..6000 LOOP EXIT WHEN (SELECT is_called FROM fc_go); \
                 PERFORM pg_sleep(0.01); END LOOP; END IF; \
                 IF NOT (SELECT is_called FROM fc_back) THEN RAISE EXCEPTION 'fc alone'; END IF; END IF; \
                 RETURN NEW; END $$",
                "CREATE TRIGGER no_fc_alone BEFORE UPDATE ON chain_cursor FOR EACH ROW EXECUTE FUNCTION no_fc_alone()",
            ] {
                sqlx::query(statement).execute(&h.db.pool).await.unwrap();
            }
            // Fz 21: three failures, and a fourth try held
            h.scripted.set_finality_lag(9);
            until_tries(h, 4).await;
            // Fz moves to 25 while it is held, once the timer has read it (3.4); the fourth try then
            // fails and backs off 1 to 2 s (2.5): the loop waits for that time, idle, and the fifth try takes Fz 25
            h.scripted.set_finality_lag(5);
            crate::support::metrics::until_value(
                "olobook_chain_finalized_block{chain=\"31337\"}",
                25.0,
            )
            .await;
            let turns = h.turns.load(std::sync::atomic::Ordering::SeqCst);
            sqlx::query("SELECT nextval('fc_go')")
                .execute(&h.db.pool)
                .await
                .unwrap();
            until_tries(h, 5).await;
            let idle = h.turns.load(std::sync::atomic::Ordering::SeqCst) - turns;
            let fc: i64 = sqlx::query_scalar("SELECT last_value FROM tried_fc")
                .fetch_one(&h.db.pool)
                .await
                .unwrap();
            assert_eq!(fc, 25, "the retry with the latest Fz");
            assert!(idle < 50, "{idle} turns while the commit of fc alone backed off");
            // the commit goes through at its next try, with the latest Fz
            sqlx::query("SELECT nextval('fc_back')")
                .execute(&h.db.pool)
                .await
                .unwrap();
            until_confirmed(&h.db, h.deployment.dep, 25).await;
            cancel.cancel();
        })
        .await;
    assert_eq!(ended.unwrap(), Ended::Cancelled);
}

/// Spec: SYNC 3.4 (the timer reads `Fz` every `live.finalized_poll_ms`, and a moved `Fz` wakes the loop to move `fc`),
/// 10.6, 2.5 (a commit of `fc` alone that fails is tried again after the backoff), 10.2 (while a commit of `fc` alone
/// waits out its backoff, the timer's reads go on but wake no turn, those of an `Fz` that moves meanwhile as well: four
/// reads within one backoff, `Fz` one block higher from the first, wake no turn of the loop; the backoff's time does)
#[tokio::test]
async fn reads_of_fz_while_a_commit_of_fc_alone_backs_off_wake_no_turn() {
    let chain = devnet_chain();
    let caught = at(&chain, 20);
    let Some(mut h) = harness(&chain, caught, "").await else {
        return;
    };
    let state = h.take_state();
    let (h, last) = (&h, at(&chain, 30));
    let tries = async |h: &crate::live::Harness| -> i64 {
        let (value, called): (i64, bool) =
            sqlx::query_as("SELECT last_value, is_called FROM fc_alone_tries")
                .fetch_one(&h.db.pool)
                .await
                .unwrap();
        if called { value } else { 0 }
    };
    let ended = h
        .run((state, None), |cancel| async move {
            caught_up(h, &chain, caught).await;
            h.scripted.set_finality_lag(15);
            for index in caught + 1..=last {
                h.grow(&chain, index);
                until_cursor(&h.db, h.deployment.dep, chain[index].number).await;
            }
            // every commit that moves fc and no block fails in the database; a sequence counts the tries
            for statement in [
                "CREATE SEQUENCE fc_alone_tries",
                "CREATE FUNCTION no_fc_alone() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
                 IF NEW.block_number = OLD.block_number AND NEW.finalized_number <> OLD.finalized_number THEN \
                 PERFORM nextval('fc_alone_tries'); RAISE EXCEPTION 'fc alone'; END IF; RETURN NEW; END $$",
                "CREATE TRIGGER no_fc_alone BEFORE UPDATE ON chain_cursor FOR EACH ROW EXECUTE FUNCTION no_fc_alone()",
            ] {
                sqlx::query(statement).execute(&h.db.pool).await.unwrap();
            }
            // Fz 21: each try fails and backs off longer (2.5); from the sixth failure on, a backoff of at least 4 s
            // holds four of the timer's reads, 500 ms apart. A window of four reads begins as a try fails, Fz one block
            // higher within it, and counts only when no try came within it
            let mut lag = 9;
            h.scripted.set_finality_lag(lag);
            let start = Instant::now();
            let woken = loop {
                assert!(start.elapsed() < Duration::from_secs(60), "no backoff held four reads");
                let before = tries(h).await;
                while tries(h).await == before {
                    assert!(start.elapsed() < Duration::from_secs(60), "no try of fc alone");
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                let (tried, read) = (tries(h).await, h.scripted.finalized_reads());
                let turns = h.turns.load(Ordering::SeqCst);
                lag -= 1;
                assert!(lag > 0, "Fz reached the cursor before a backoff held four reads");
                h.scripted.set_finality_lag(lag);
                while h.scripted.finalized_reads() < read + 4 {
                    assert!(start.elapsed() < Duration::from_secs(60), "no read of Fz");
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                let woken = h.turns.load(Ordering::SeqCst) - turns;
                if tried >= 6 && tries(h).await == tried {
                    break woken;
                }
            };
            // the report's tick may come within the window
            assert!(woken <= 1, "{woken} turns over four reads of Fz while the commit backed off");
            cancel.cancel();
        })
        .await;
    assert_eq!(ended.unwrap(), Ended::Cancelled);
}

/// Spec: SYNC 6.2 (a `COMMIT` that fails leaves the outcome unknown and the durable cursor decides it; a commit of `fc`
/// alone, which moves no block, by the durable `fc`: one that did not land is not committed, publishes no `finalized`
/// message and is tried again), 3.4
#[tokio::test]
async fn a_commit_of_fc_alone_whose_commit_fails_is_decided_by_the_durable_fc() {
    let chain = devnet_chain();
    let caught = at(&chain, 20);
    let Some(mut h) = harness(&chain, caught, "").await else {
        return;
    };
    let state = h.take_state();
    let (h, last) = (&h, at(&chain, 30));
    let ended = h
        .run((state, None), |cancel| async move {
            caught_up(h, &chain, caught).await;
            h.scripted.set_finality_lag(15);
            for index in caught + 1..=last {
                h.grow(&chain, index);
                until_cursor(&h.db, h.deployment.dep, chain[index].number).await;
            }
            // a commit that moves fc and no block fails at its COMMIT, the check deferred to it; a sequence counts the
            // tries across the rolled back transactions
            for statement in [
                "CREATE SEQUENCE fc_alone_tries",
                "CREATE FUNCTION no_fc_alone() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
                 IF NEW.block_number = OLD.block_number AND NEW.finalized_number <> OLD.finalized_number THEN \
                 PERFORM nextval('fc_alone_tries'); RAISE EXCEPTION 'fc alone'; END IF; RETURN NULL; END $$",
                "CREATE CONSTRAINT TRIGGER no_fc_alone AFTER UPDATE ON chain_cursor DEFERRABLE INITIALLY DEFERRED \
                 FOR EACH ROW EXECUTE FUNCTION no_fc_alone()",
            ] {
                sqlx::query(statement).execute(&h.db.pool).await.unwrap();
            }
            let before = h.received.messages.lock().unwrap().len();
            h.scripted.set_finality_lag(5);
            let start = Instant::now();
            loop {
                let tried: bool = sqlx::query_scalar("SELECT is_called FROM fc_alone_tries")
                    .fetch_one(&h.db.pool)
                    .await
                    .unwrap();
                if tried {
                    break;
                }
                assert!(start.elapsed() < Duration::from_secs(30), "no try of fc alone");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            // past the decision on the failed COMMIT, nothing was committed or published
            some_reads_of_fz().await;
            assert_eq!(confirmed(&h.db, h.deployment.dep).await.0, 20, "not committed");
            let finalized = |from: usize| -> Vec<serde_json::Value> {
                let messages = h.received.messages.lock().unwrap();
                (messages[from..].iter())
                    .filter(|message| message["type"] == "finalized")
                    .cloned()
                    .collect()
            };
            assert_eq!(finalized(before), Vec::<serde_json::Value>::new(), "nothing published");
            // the database takes it again: the retry commits it
            sqlx::query("DROP TRIGGER no_fc_alone ON chain_cursor")
                .execute(&h.db.pool)
                .await
                .unwrap();
            until_confirmed(&h.db, h.deployment.dep, 25).await;
            // the stream's receiver a moment behind the publish; the rounds published fc 20 before
            until_message(h, |message| {
                message["type"] == "finalized" && message["block"] == json!(25)
            })
            .await;
            let published = finalized(before);
            assert_eq!(published.len(), 1);
            assert_eq!(published[0]["block"], json!(25));
            cancel.cancel();
        })
        .await;
    assert_eq!(ended.unwrap(), Ended::Cancelled);
}

/// Spec: SYNC 4.1 (`Fz` is the latest finalized block agreed when the task started to take `L`: one agreed while `L`'s
/// request is in flight does not count for `L`'s commit), 3.4 (an `Fz` above the cursor moves no
/// `fc` on its own)
#[tokio::test]
async fn the_fz_of_a_commit_is_the_one_agreed_before_its_request() {
    let chain = devnet_chain();
    let caught = at(&chain, 20);
    let Some(mut h) = harness(&chain, caught, "").await else {
        return;
    };
    let state = h.take_state();
    let (h, last) = (&h, at(&chain, 30));
    let ended = h
        .run((state, None), |cancel| async move {
            caught_up(h, &chain, caught).await;
            h.scripted.set_finality_lag(15);
            for index in caught + 1..=last {
                h.grow(&chain, index);
                until_cursor(&h.db, h.deployment.dep, chain[index].number).await;
            }
            // the provider is at 40, no head says so: Fz is 25, fc follows it alone
            h.scripted.serve(&chain[..=at(&chain, 40)]);
            until_confirmed(&h.db, h.deployment.dep, 25).await;
            // 31's request goes with Fz 25; while its header is late, Fz moves to 38
            h.scripted.delay_header(31, Duration::from_millis(2_000));
            let read = h.scripted.header_reads(31);
            h.source.send(&chain[at(&chain, 31)]);
            until_header_read(h, 31, read).await;
            h.scripted.set_finality_lag(2);
            until_cursor(&h.db, h.deployment.dep, 31).await;
            some_reads_of_fz().await;
            assert_eq!(
                confirmed(&h.db, h.deployment.dep).await.0,
                25,
                "min(25, 31), not min(38, 31)"
            );
            cancel.cancel();
        })
        .await;
    assert_eq!(ended.unwrap(), Ended::Cancelled);
}

/// Spec: SYNC 4.1 (an `Fz` agreed while block `N`'s request is in flight does not count for `N`'s commit, which sets
/// `fc` to the older one), 3.4 (`Fz` moves `fc` between two blocks when it is at or below the cursor: once `N` is
/// committed, the loop's next turn moves `fc` to that `Fz`, `N`, with no new read of `Fz` moving it, within a second
/// and a half, below the loop's 10 s report), 10.6
#[tokio::test]
async fn an_fz_that_reaches_a_block_in_flight_moves_fc_once_the_block_is_committed() {
    let chain = devnet_chain();
    let caught = at(&chain, 20);
    let Some(mut h) = harness(&chain, caught, "").await else {
        return;
    };
    let state = h.take_state();
    let (h, last) = (&h, at(&chain, 30));
    let ended = h
        .run((state, None), |cancel| async move {
            caught_up(h, &chain, caught).await;
            h.scripted.set_finality_lag(15);
            for index in caught + 1..=last {
                h.grow(&chain, index);
                until_cursor(&h.db, h.deployment.dep, chain[index].number).await;
            }
            // the provider is at 40, no head says so: Fz is 25, fc follows it alone
            h.scripted.serve(&chain[..=at(&chain, 40)]);
            until_confirmed(&h.db, h.deployment.dep, 25).await;
            // twice, so that the report's tick falling within the wait cannot pass it for the turn after a commit
            for (number, lag) in [(31, 9), (32, 8)] {
                // N's request goes with the Fz before it; while its header is late, the timer reads Fz at exactly N,
                // its own read of N's header answered at once, and the chain stops there
                h.scripted
                    .delay_header(number, Duration::from_millis(2_000));
                let read = h.scripted.header_reads(number);
                h.source.send(&chain[at(&chain, number)]);
                until_header_read(h, number, read).await;
                h.scripted.answer_headers_at_once();
                h.scripted.set_finality_lag(lag);
                crate::support::metrics::until_value(
                    "olobook_chain_finalized_block{chain=\"31337\"}",
                    f64::from(u32::try_from(number).unwrap()),
                )
                .await;
                assert!(
                    crate::live::cursor(&h.db, h.deployment.dep).await < number,
                    "Fz read at {number} before its commit"
                );
                until_cursor(&h.db, h.deployment.dep, number).await;
                let start = Instant::now();
                until_confirmed(&h.db, h.deployment.dep, number).await;
                assert!(
                    start.elapsed() < Duration::from_millis(1_500),
                    "fc reached {number} {:?} after its commit",
                    start.elapsed()
                );
            }
            cancel.cancel();
        })
        .await;
    assert_eq!(ended.unwrap(), Ended::Cancelled);
}
