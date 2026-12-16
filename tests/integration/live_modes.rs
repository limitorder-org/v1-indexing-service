//! The live mode's rollbacks, handovers, pauses, head trigger and metrics (SYNC.md 10.1 to 10.6, 3.6, 4.3, 4.4, 6.4,
//! 9) on the devnet chain laid on consecutive numbers, the deployment driven block by block by a scripted head source.

use alloy_primitives::B256;
use olobook_indexer::pipeline::control::Control;
use olobook_indexer::pipeline::run::Ended;
use olobook_indexer::store::cursor::PauseRow;
use serde_json::json;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};

use crate::live::{Harness, devnet_chain, harness, is_block, until_cursor, until_message};
use crate::support::fake_chain::StreamBlock;
use crate::support::metrics::{recorder, until_live_mode, value_of};
use crate::support::pg::TestDb;
use crate::support::scripted::forked;

/// The index of block `number` in `chain`.
pub(crate) fn at(chain: &[StreamBlock], number: u64) -> usize {
    chain
        .iter()
        .position(|block| block.number == number)
        .unwrap()
}

pub(crate) fn hash_of(block: &StreamBlock) -> B256 {
    block.hash.parse().unwrap()
}

/// Waits until the durable cursor's hash is `hash`, at most 30 s.
pub(crate) async fn until_hash(db: &TestDb, dep: i16, hash: B256) {
    let start = Instant::now();
    loop {
        let durable: Vec<u8> =
            sqlx::query_scalar("SELECT block_hash FROM chain_cursor WHERE dep = $1")
                .bind(dep)
                .fetch_one(&db.pool)
                .await
                .unwrap();
        if durable == hash.to_vec() {
            return;
        }
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "the cursor is not at {hash}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// The deployment's status and pause reason.
pub(crate) async fn status(db: &TestDb, dep: i16) -> (i16, Option<String>) {
    sqlx::query_as("SELECT status, paused_reason FROM chain_cursor WHERE dep = $1")
        .bind(dep)
        .fetch_one(&db.pool)
        .await
        .unwrap()
}

/// Drives `h` to `chain[caught]`, to its first subscriber and into the live mode (`olobook_live_mode` 1, SYNC.md 9):
/// what a test does next happens to the live mode, not to the catch-up round before it.
pub(crate) async fn caught_up(h: &Harness, chain: &[StreamBlock], caught: usize) {
    until_cursor(&h.db, h.deployment.dep, chain[caught].number).await;
    h.subscribed().await;
    until_live_mode().await;
}

/// Spec: SYNC 10.3 (Hints: a head at or below the cursor whose hash is not the deployment's goes to the rollback
/// handler), 10.5 (the fork point from the headers; "roll back to Y" to the task), 4.3 steps 2 to 5 (a `rollback`
/// message, then the new branch's blocks taken as any others), 9 (`olobook_cursor_block` after a rollback's publish)
#[tokio::test]
async fn a_fork_at_the_head_rolls_back_through_the_rollback_handler() {
    let chain = devnet_chain();
    let caught = at(&chain, 30);
    let Some(mut h) = harness(&chain, caught, "").await else {
        return;
    };
    h.scripted.set_finality_lag(5);
    let state = h.take_state();
    let fork = &forked(&chain, 33);
    let (h, top) = (&h, at(&chain, 34));
    let ended = h
        .run((state, None), |cancel| async move {
            caught_up(h, &chain, caught).await;
            for index in caught + 1..=top {
                h.grow(&chain, index);
                until_cursor(&h.db, h.deployment.dep, chain[index].number).await;
            }
            // the chain switches at 33: the provider serves the new branch, whose head 34 is pushed; 33's header is
            // late, so the rollback's publish is the last for a while
            h.scripted.delay_header(33, Duration::from_millis(1_500));
            h.scripted.serve(&fork[..=top]);
            h.source.send(&fork[top]);
            crate::support::metrics::until_value("olobook_cursor_block{chain=\"31337\"}", 32.0)
                .await;
            until_hash(&h.db, h.deployment.dep, hash_of(&fork[top])).await;
            until_message(h, |message| is_block(message, 34, &fork[top].hash)).await;
            cancel.cancel();
        })
        .await;
    assert_eq!(ended.unwrap(), Ended::Cancelled);
    let messages = h.received.messages.lock().unwrap().clone();
    let rollback = messages
        .iter()
        .position(|message| message["type"] == "rollback")
        .expect("a rollback message");
    assert_eq!(messages[rollback]["toBlock"], json!(32));
    let next: Vec<(u64, String)> = messages[rollback + 1..]
        .iter()
        .filter(|message| message["type"] == "block")
        .map(|message| {
            (
                message["number"].as_u64().unwrap(),
                message["hash"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    assert_eq!(
        next,
        vec![
            (33, fork[at(fork, 33)].hash.to_lowercase()),
            (34, fork[top].hash.to_lowercase())
        ]
    );
}

/// Spec: SYNC 10.6 (Failures: a rollback whose commit fails is run again after the backoff, as a batch is, and does
/// not hand over to catch-up mode), 10.5, 4.3
#[tokio::test]
async fn a_rollback_whose_commit_fails_is_run_again() {
    let metrics = recorder();
    let chain = devnet_chain();
    let caught = at(&chain, 30);
    let Some(mut h) = harness(&chain, caught, "").await else {
        return;
    };
    h.scripted.set_finality_lag(5);
    let state = h.take_state();
    let fork = &forked(&chain, 33);
    let (h, top) = (&h, at(&chain, 34));
    let ended = h
        .run((state, None), |cancel| async move {
            caught_up(h, &chain, caught).await;
            for index in caught + 1..=top {
                h.grow(&chain, index);
                until_cursor(&h.db, h.deployment.dep, chain[index].number).await;
            }
            // the first rollback's update of the cursor fails; a sequence counts across the failed transaction
            for statement in [
                "CREATE SEQUENCE rollback_tries",
                "CREATE FUNCTION first_rollback_fails() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
                 IF NEW.block_number < OLD.block_number AND nextval('rollback_tries') = 1 THEN \
                 RAISE EXCEPTION 'the first rollback'; END IF; RETURN NEW; END $$",
                "CREATE TRIGGER first_rollback_fails BEFORE UPDATE ON chain_cursor FOR EACH ROW \
                 EXECUTE FUNCTION first_rollback_fails()",
            ] {
                sqlx::query(statement).execute(&h.db.pool).await.unwrap();
            }
            h.scripted.serve(&fork[..=top]);
            h.source.send(&fork[top]);
            until_hash(&h.db, h.deployment.dep, hash_of(&fork[top])).await;
            until_message(h, |message| is_block(message, 34, &fork[top].hash)).await;
            cancel.cancel();
        })
        .await;
    assert_eq!(ended.unwrap(), Ended::Cancelled);
    let tries: i64 = sqlx::query_scalar("SELECT last_value FROM rollback_tries")
        .fetch_one(&h.db.pool)
        .await
        .unwrap();
    assert_eq!(tries, 2, "run again once");
    let messages = h.received.messages.lock().unwrap().clone();
    let rollbacks: Vec<&serde_json::Value> = (messages.iter())
        .filter(|message| message["type"] == "rollback")
        .collect();
    assert_eq!(rollbacks.len(), 1);
    assert_eq!(rollbacks[0]["toBlock"], json!(32));
    assert_eq!(
        value_of(
            &metrics.render(),
            "olobook_live_handovers_total{chain=\"31337\",reason=\"failure\"}"
        ),
        None
    );
}

/// Spec: SYNC 10.1 (in `live` status a round that ends at its head hands over to the live mode: the round whose last
/// range reaches the head does, at once, with no other round and so no other head read)
#[tokio::test]
async fn the_round_that_reaches_the_head_hands_over_at_once() {
    let chain = devnet_chain();
    let caught = at(&chain, 20);
    let Some(mut h) = harness(&chain, caught, "").await else {
        return;
    };
    // one round's head read is answered, none after: a second round before the live mode fails
    h.scripted.answer_block_number(1);
    let state = h.take_state();
    let h = &h;
    let ended = h
        .run((state, None), |cancel| async move {
            caught_up(h, &chain, caught).await;
            h.grow(&chain, caught + 1);
            until_cursor(&h.db, h.deployment.dep, chain[caught + 1].number).await;
            cancel.cancel();
        })
        .await;
    assert_eq!(ended.unwrap(), Ended::Cancelled);
}

/// Spec: SYNC 10.1 (the live mode hands over to catch-up mode when the known head is more than `live.max_lag_blocks`
/// above the cursor; the next round starts at the cursor and, at the head, hands over to the live mode again), 9
/// (`olobook_live_handovers_total{reason="lag"}`)
#[tokio::test]
async fn a_head_too_far_ahead_hands_over_to_catch_up_mode() {
    let metrics = recorder();
    let chain = devnet_chain();
    let caught = at(&chain, 20);
    let Some(mut h) = harness(&chain, caught, "max_lag_blocks = 5").await else {
        return;
    };
    let state = h.take_state();
    let (h, far) = (&h, at(&chain, 40));
    let ended = h
        .run((state, None), |cancel| async move {
            caught_up(h, &chain, caught).await;
            h.grow(&chain, far);
            until_cursor(&h.db, h.deployment.dep, 40).await;
            h.grow(&chain, far + 1);
            until_cursor(&h.db, h.deployment.dep, chain[far + 1].number).await;
            cancel.cancel();
        })
        .await;
    assert_eq!(ended.unwrap(), Ended::Cancelled);
    let rendered = metrics.render();
    assert_eq!(
        value_of(
            &rendered,
            "olobook_live_handovers_total{chain=\"31337\",reason=\"lag\"}"
        ),
        Some(1.0)
    );
}

/// Spec: SYNC 10.1, 10.2 (more than `live.queue_blocks` block inputs waiting hands over to catch-up mode: the commits
/// do not keep up), 9 (`olobook_live_handovers_total{reason="queue"}`)
#[tokio::test]
async fn a_full_queue_hands_over_to_catch_up_mode() {
    let metrics = recorder();
    let chain = devnet_chain();
    let caught = at(&chain, 20);
    let Some(mut h) = harness(&chain, caught, "queue_blocks = 4").await else {
        return;
    };
    // block 21 comes late: the inputs of 22 to 27 wait for it
    h.scripted.delay_header(21, Duration::from_secs(3));
    let state = h.take_state();
    let (h, last) = (&h, at(&chain, 27));
    let ended = h
        .run((state, None), |cancel| async move {
            caught_up(h, &chain, caught).await;
            h.grow(&chain, last);
            until_cursor(&h.db, h.deployment.dep, 27).await;
            cancel.cancel();
        })
        .await;
    assert_eq!(ended.unwrap(), Ended::Cancelled);
    assert_eq!(
        value_of(
            &metrics.render(),
            "olobook_live_handovers_total{chain=\"31337\",reason=\"queue\"}"
        ),
        Some(1.0)
    );
}

/// Spec: SYNC 3.6 (too few answers pause the deployment with `rpc_unavailable`), 6.4 (a pause ends the live mode; the
/// pipeline that runs again starts in catch-up mode), 10.1 (`failure`); the first round that agrees lifts the pause
#[tokio::test]
async fn a_provider_down_in_the_live_mode_pauses_and_hands_over() {
    let metrics = recorder();
    let chain = devnet_chain();
    let caught = at(&chain, 20);
    let Some(mut h) = harness(&chain, caught, "").await else {
        return;
    };
    let state = h.take_state();
    let (sender, mut controls) = mpsc::channel(8);
    let h = &h;
    let ended = h
        .run((state, Some(&mut controls)), |cancel| async move {
            caught_up(h, &chain, caught).await;
            h.scripted.set_down(true);
            h.grow(&chain, caught + 1);
            let start = Instant::now();
            while status(&h.db, h.deployment.dep).await != (2, Some("rpc_unavailable".to_owned())) {
                assert!(start.elapsed() < Duration::from_secs(30), "not paused");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            h.scripted.set_down(false);
            // a request between two rounds ends the 60 s wait of an rpc_unavailable pause
            let (reply, _answer) = oneshot::channel();
            sender.send(Control::ExportTarget(reply)).await.unwrap();
            until_cursor(&h.db, h.deployment.dep, chain[caught + 1].number).await;
            assert_eq!(status(&h.db, h.deployment.dep).await, (1, None));
            cancel.cancel();
        })
        .await;
    assert_eq!(ended.unwrap(), Ended::Cancelled);
    assert_eq!(
        value_of(
            &metrics.render(),
            "olobook_live_handovers_total{chain=\"31337\",reason=\"failure\"}"
        ),
        Some(1.0)
    );
}

/// Spec: SYNC 6.4 step 2 (`decode_error` at the log's block and index for a book log that does not decode, in the
/// live mode as in a round; the block is not committed), EVENTS 1.5
#[tokio::test]
async fn a_book_log_that_does_not_decode_pauses_the_live_mode_at_its_position() {
    let mut chain = devnet_chain();
    let bad = at(&chain, 136);
    chain[bad].logs[0]["data"] = json!("0x00");
    let log = u32::try_from(chain[bad].logs[0]["logIndex"].as_u64().unwrap()).unwrap();
    let caught = at(&chain, 130);
    let Some(mut h) = harness(&chain, caught, "").await else {
        return;
    };
    let state = h.take_state();
    let h = &h;
    let chain = &chain;
    let ended = tokio::time::timeout(
        Duration::from_secs(60),
        h.run((state, None), |_| async move {
            caught_up(h, chain, caught).await;
            for index in caught + 1..=bad {
                h.grow(chain, index);
                if index < bad {
                    until_cursor(&h.db, h.deployment.dep, chain[index].number).await;
                }
            }
        }),
    )
    .await
    .expect("the task pauses by itself");
    assert_eq!(
        ended.unwrap(),
        Ended::Paused(PauseRow {
            reason: "decode_error",
            at_block: Some(136),
            at_log: Some(log),
        })
    );
    assert_eq!(
        crate::live::cursor(&h.db, h.deployment.dep).await,
        chain[bad - 1].number,
        "nothing committed"
    );
}

/// Spec: SYNC 10.5 (no tail block on the chain and the chain's hash at `fc` not `fc`'s: a reorg deeper than finality),
/// 4.4 (the deployment pauses with `deep_reorg`), 10.2 (the handler's finding reaches the task as an instruction)
#[tokio::test]
async fn a_confirmed_block_replaced_in_the_live_mode_pauses_with_deep_reorg() {
    let chain = devnet_chain();
    let caught = at(&chain, 30);
    let Some(mut h) = harness(&chain, caught, "").await else {
        return;
    };
    // Fz 5 below the head: the live mode keeps a tail above fc for the check to read (10.5), however late it reads Fz
    h.scripted.set_finality_lag(5);
    let state = h.take_state();
    // the chain switches at 25, below every block the live mode took: fc is at or above it
    let fork = forked(&chain, 25);
    let (h, top) = (&h, at(&chain, 34));
    let ended = tokio::time::timeout(
        Duration::from_secs(60),
        h.run((state, None), |_| async move {
            caught_up(h, &chain, caught).await;
            for index in caught + 1..=top {
                h.grow(&chain, index);
                until_cursor(&h.db, h.deployment.dep, chain[index].number).await;
            }
            h.scripted.serve(&fork[..=top]);
            h.source.send(&fork[top]);
        }),
    )
    .await
    .expect("the task pauses by itself");
    assert_eq!(
        ended.unwrap(),
        Ended::Paused(PauseRow {
            reason: "deep_reorg",
            at_block: None,
            at_log: None,
        })
    );
}

/// Spec: SYNC 9 (`olobook_head_notices_total` and `olobook_head_arrival_seconds` for heads;
/// `olobook_live_blocks_total{reason="fetched"}` for every block the live mode fetched; `olobook_phase_seconds` for
/// each live commit's parts; `olobook_head_to_api_seconds` from the first notice of each block's number;
/// `olobook_live_mode` 1 in the live mode)
#[tokio::test]
async fn the_live_mode_counts_its_blocks_and_their_way_to_the_api() {
    let metrics = &recorder();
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
            for index in caught + 1..=last {
                h.grow(&chain, index);
                until_cursor(&h.db, h.deployment.dep, chain[index].number).await;
            }
            let rendered = metrics.render();
            assert_eq!(
                value_of(&rendered, "olobook_live_mode{chain=\"31337\"}"),
                Some(1.0)
            );
            cancel.cancel();
        })
        .await;
    assert_eq!(ended.unwrap(), Ended::Cancelled);
    let rendered = metrics.render();
    let blocks = value_of(
        &rendered,
        "olobook_live_blocks_total{chain=\"31337\",reason=\"fetched\"}",
    );
    assert_eq!(blocks, Some(10.0));
    assert_eq!(
        value_of(
            &rendered,
            "olobook_head_to_api_seconds_count{chain=\"31337\"}"
        ),
        Some(10.0)
    );
    for phase in ["fetch", "apply", "reads", "commit", "publish"] {
        let series = format!("olobook_phase_seconds_count{{chain=\"31337\",phase=\"{phase}\"}}");
        assert!(
            value_of(&rendered, &series).is_some_and(|count| count >= 1.0),
            "{phase}"
        );
    }
    assert_eq!(
        value_of(&rendered, "olobook_live_mode{chain=\"31337\"}"),
        Some(0.0)
    );
    the_gauges_and_heads_are_exported(&rendered);
}

/// The gauges of SYNC.md 9 after the live mode of `the_live_mode_counts_its_blocks_and_their_way_to_the_api` took
/// blocks 21 to 30: the cursor's gauges and each commit's batch metrics, live commits' as rounds'; each head counted
/// and timed. The chain's finalized block and the queue are checked where their values are known exactly (`live_fc.rs`,
/// `inputs_ready_together_are_committed_as_one_batch`).
fn the_gauges_and_heads_are_exported(rendered: &str) {
    assert_eq!(
        value_of(rendered, "olobook_cursor_block{chain=\"31337\"}"),
        Some(30.0)
    );
    for series in [
        "olobook_finalized_block",
        "olobook_head_block",
        "olobook_lag_blocks",
        "olobook_batch_logs",
    ] {
        assert!(
            value_of(rendered, &format!("{series}{{chain=\"31337\"}}")).is_some(),
            "{series}"
        );
    }
    assert!(
        value_of(rendered, "olobook_batch_seconds_count{chain=\"31337\"}")
            .is_some_and(|count| count >= 10.0)
    );
    let heads = "{chain=\"31337\",provider=\"0\"}";
    for series in [
        "olobook_head_notices_total",
        "olobook_head_arrival_seconds_count",
    ] {
        assert!(
            value_of(rendered, &format!("{series}{heads}")).is_some_and(|count| count >= 10.0),
            "{series}"
        );
    }
}

/// Waits until `condition` holds, at most 30 s.
async fn until(condition: impl Fn() -> bool, what: &str) {
    let start = Instant::now();
    while !condition() {
        assert!(start.elapsed() < Duration::from_secs(30), "{what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Spec: SYNC 10.3 (Connections: a connection silent for `live.ws_silence_ms` is closed, a closed one reconnected
/// after the backoff and `newHeads` subscribed again at each connect; No WebSocket: while none is connected the head is
/// read every `fetch.poll_ms`, so the live mode goes on without a notification)
#[tokio::test]
async fn a_silent_or_closed_websocket_leaves_the_head_to_the_poll_until_it_is_back() {
    let metrics = recorder();
    let chain = devnet_chain();
    let caught = at(&chain, 20);
    let Some(mut h) = harness(&chain, caught, "ws_silence_ms = 500").await else {
        return;
    };
    let state = h.take_state();
    let (h, silent_to, closed_to) = (&h, at(&chain, 23), at(&chain, 26));
    let last = at(&chain, 30);
    let ended = h
        .run((state, None), |cancel| async move {
            caught_up(h, &chain, caught).await;
            // silent: no head is pushed, and the connection is closed for its silence; the poll finds the blocks
            h.source.set_silent(true);
            for index in caught + 1..=silent_to {
                h.scripted.serve(&chain[..=index]);
                until_cursor(&h.db, h.deployment.dep, chain[index].number).await;
            }
            until(
                || h.source.connections() >= 2,
                "no connection after the silent one",
            )
            .await;
            let subscribes = h.source.subscribes();
            h.source.set_silent(false);
            until(
                || h.source.subscribes() > subscribes,
                "newHeads not subscribed again",
            )
            .await;
            // closed, and new connections refused: the poll again
            h.source.close(true);
            for index in silent_to + 1..=closed_to {
                h.scripted.serve(&chain[..=index]);
                until_cursor(&h.db, h.deployment.dep, chain[index].number).await;
            }
            let (connections, subscribes) = (h.source.connections(), h.source.subscribes());
            // accepted again: a new connection, subscribed, and its heads take the blocks
            h.source.close(false);
            until(
                || h.source.subscribes() > subscribes,
                "newHeads not subscribed again",
            )
            .await;
            assert!(h.source.connections() > connections, "a new connection");
            for index in closed_to + 1..=last {
                h.grow(&chain, index);
                until_cursor(&h.db, h.deployment.dep, chain[index].number).await;
            }
            cancel.cancel();
        })
        .await;
    assert_eq!(ended.unwrap(), Ended::Cancelled);
    // SYNC 9: the reconnects, the silence's and the close's
    assert!(
        value_of(
            &metrics.render(),
            "olobook_ws_reconnects_total{chain=\"31337\",provider=\"0\"}"
        )
        .is_some_and(|count| count >= 2.0)
    );
}

/// Spec: SYNC 10.6 (One block at a time: several consecutive inputs ready when the task comes to them are applied
/// together and committed as one batch, in one transaction), 9 (`olobook_phase_seconds{phase="commit"}` once per
/// commit; `olobook_writer_queue_blocks` the inputs waiting)
#[tokio::test]
async fn inputs_ready_together_are_committed_as_one_batch() {
    let metrics = recorder();
    let chain = devnet_chain();
    let caught = at(&chain, 20);
    let Some(mut h) = harness(&chain, caught, "").await else {
        return;
    };
    let state = h.take_state();
    let h = &h;
    let commits = |rendered: &str| {
        value_of(
            rendered,
            "olobook_phase_seconds_count{chain=\"31337\",phase=\"commit\"}",
        )
        .unwrap_or(0.0)
    };
    let ended = h
        .run((state, None), |cancel| async move {
            caught_up(h, &chain, caught).await;
            let before = commits(&metrics.render());
            // 21's header comes last: 22 and 23 wait for it, and the three are ready together
            h.scripted.delay_header(21, Duration::from_millis(1_000));
            h.grow(&chain, caught + 3);
            // SYNC 9, 10.2: the two inputs taken wait in the queue meanwhile
            crate::support::metrics::until_value(
                "olobook_writer_queue_blocks{chain=\"31337\"}",
                2.0,
            )
            .await;
            until_cursor(&h.db, h.deployment.dep, chain[caught + 3].number).await;
            // a commit is counted once it is published: wait for the count to move; three commits would have counted
            // two already by the time the cursor reached 23
            let start = Instant::now();
            while commits(&metrics.render()) - before < 1.0 {
                assert!(
                    start.elapsed() < Duration::from_secs(30),
                    "no commit counted"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(commits(&metrics.render()) - before, 1.0, "one commit");
            until_message(h, |message| is_block(message, 23, &chain[caught + 3].hash)).await;
            cancel.cancel();
        })
        .await;
    assert_eq!(ended.unwrap(), Ended::Cancelled);
    let published: Vec<u64> = (h.received.messages.lock().unwrap().iter())
        .filter(|message| message["type"] == "block")
        .filter_map(|message| message["number"].as_u64())
        .filter(|number| *number > 20)
        .collect();
    assert_eq!(published, vec![21, 22, 23]);
}

/// Spec: SYNC 10.6 (Failures: a batch whose commit fails before `COMMIT` is undone in memory and applied again from
/// the same inputs, its block not read again, after the backoff of 2.5), 6.2 (an error in steps 1 to 6 rolls the
/// transaction back); the block's full hash is the catch-up rounds' (the reference)
#[tokio::test]
async fn a_live_commit_that_fails_is_applied_again_from_its_inputs() {
    let chain = devnet_chain();
    let caught = at(&chain, 126);
    let Some(reference) = crate::live::reference(&chain).await else {
        return;
    };
    let Some(mut h) = harness(&chain, caught, "").await else {
        return;
    };
    // Fz 5 below the head: the timer, which reads its block's header by number every 500 ms (3.4), never reads 127
    h.scripted.set_finality_lag(5);
    let state = h.take_state();
    let h = &h;
    let ended = h
        .run((state, None), |cancel| async move {
            caught_up(h, &chain, caught).await;
            // the first commit of a block fails at the cursor's update; sequences count the tries and keep when each
            // came, by the server's clock in microseconds, across the rolled back transaction
            for statement in [
                "CREATE SEQUENCE commit_tries",
                "CREATE SEQUENCE try_1_at",
                "CREATE SEQUENCE try_2_at",
                "CREATE FUNCTION first_commit_fails() RETURNS trigger LANGUAGE plpgsql AS $$ \
                 DECLARE try bigint; BEGIN IF NEW.block_number > OLD.block_number THEN \
                 try := nextval('commit_tries'); \
                 PERFORM setval(('try_' || try || '_at')::regclass, \
                 (extract(epoch FROM clock_timestamp()) * 1000000)::bigint); \
                 IF try = 1 THEN RAISE EXCEPTION 'the first commit'; END IF; END IF; RETURN NEW; END $$",
                "CREATE TRIGGER first_commit_fails BEFORE UPDATE ON chain_cursor FOR EACH ROW \
                 EXECUTE FUNCTION first_commit_fails()",
            ] {
                sqlx::query(statement).execute(&h.db.pool).await.unwrap();
            }
            // 127 holds logs: its state changes are undone, then made again
            h.grow(&chain, caught + 1);
            until_cursor(&h.db, h.deployment.dep, 127).await;
            // the second try after the backoff of 2.5, 125 ms at least, less 5 for the two clocks
            let backoff: i64 = sqlx::query_scalar(
                "SELECT (SELECT last_value FROM try_2_at) - (SELECT last_value FROM try_1_at)",
            )
            .fetch_one(&h.db.pool)
            .await
            .unwrap();
            assert!(backoff >= 120_000, "after the backoff: {backoff} microseconds");
            // from the same input: block 127 read once
            assert_eq!(h.scripted.header_reads(127), 1, "the same input");
            until_message(h, |message| is_block(message, 127, &chain[caught + 1].hash)).await;
            cancel.cancel();
        })
        .await;
    assert_eq!(ended.unwrap(), Ended::Cancelled);
    let tries: i64 = sqlx::query_scalar("SELECT last_value FROM commit_tries")
        .fetch_one(&h.db.pool)
        .await
        .unwrap();
    assert_eq!(tries, 2, "applied again once");
    let ours = h.received.hashes.lock().unwrap().get(&127).copied();
    let theirs = reference.received.hashes.lock().unwrap().get(&127).copied();
    assert!(ours.is_some());
    assert_eq!(ours, theirs, "block 127's book and full hashes");
    let published = (h.received.messages.lock().unwrap().iter())
        .filter(|message| message["type"] == "block" && message["number"] == json!(127))
        .count();
    assert_eq!(published, 1, "published once");
}

/// Spec: SYNC 10.1 (a known head more than `live.max_lag_blocks` above the cursor hands over to catch-up mode; the
/// known head starts, at each entry into the live mode, at the head the round agreed on: a number one provider named
/// in error hands over once, not at every entry)
#[test]
fn a_head_named_in_error_hands_over_once() {
    // the task spawned beside the test on a runtime of its own: a live mode handed back at every entry, turning
    // without yielding, fails the test by its assertion, and the runtime is then let go without waiting for it
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        runtime.block_on(head_named_in_error());
    }));
    runtime.shutdown_background();
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

async fn head_named_in_error() {
    let metrics = &recorder();
    let chain = devnet_chain();
    let caught = at(&chain, 20);
    let Some(mut h) = harness(&chain, caught, "max_lag_blocks = 5").await else {
        return;
    };
    let state = h.take_state();
    let h = std::sync::Arc::new(h);
    let (stop, stopped) = oneshot::channel::<()>();
    let task = {
        let h = std::sync::Arc::clone(&h);
        tokio::spawn(async move {
            h.run((state, None), |cancel| async move {
                drop(stopped.await);
                cancel.cancel();
            })
            .await
        })
    };
    caught_up(&h, &chain, caught).await;
    // a header far above the chain, from the provider's WebSocket alone
    let mut wrong = chain[caught].clone();
    wrong.number = 1_000;
    wrong.hash = format!("0x{}", "ab".repeat(32));
    h.source.send(&wrong);
    let lag = "olobook_live_handovers_total{chain=\"31337\",reason=\"lag\"}";
    let start = std::time::Instant::now();
    while value_of(&metrics.render(), lag).is_none_or(|count| count < 1.0) {
        assert!(start.elapsed() < Duration::from_secs(30), "no handover");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        value_of(&metrics.render(), lag),
        Some(1.0),
        "handed over once"
    );
    // the live mode goes on at the chain's head
    h.grow(&chain, caught + 1);
    until_cursor(&h.db, h.deployment.dep, chain[caught + 1].number).await;
    stop.send(()).unwrap();
    assert_eq!(task.await.unwrap().unwrap(), Ended::Cancelled);
    assert_eq!(value_of(&metrics.render(), lag), Some(1.0));
}
