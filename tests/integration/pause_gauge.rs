//! `olobook_paused` while an `rpc_unavailable` pause runs its rounds (SYNC.md 9, 3.6): `run::run` on the devnet stream
//! against a scripted provider, its time a test clock, as in `pipeline_failures.rs`. A pipeline started under that
//! pause reads paused until a round agrees, and a pause an operator's `unpause` lifted while the provider was down
//! reads not paused once a round agrees, whoever lifted its row.

use olobook_indexer::config::{Finality, FinalityTag};
use olobook_indexer::pipeline::control::Hooks;
use olobook_indexer::pipeline::run::{self, Ended};
use olobook_indexer::store::cursor::CursorStatus;
use olobook_indexer::test_support::ManualClock;
use olobook_indexer::view::Publisher;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::pipeline_failures::{PAUSED, WAITS, pipeline, pool, until, until_view, wake};
use crate::sample_batch::{FIXTURE, first_start};
use crate::support::fake_chain::read_stream;
use crate::support::metrics::{recorder, until_value};
use crate::support::pg::TestDb;
use crate::support::scripted::Scripted;

/// Spec: SYNC 9 (`olobook_paused` 1 while paused with `rpc_unavailable`, from the start of a pipeline under that pause
/// until the first round that agrees lifts it), 3.6, 7.3 (a start under an `rpc_unavailable` pause runs its rounds)
#[tokio::test]
async fn a_pipeline_started_under_rpc_unavailable_is_paused_until_a_round_agrees() {
    drop(recorder());
    let Some(db) = TestDb::new().await else {
        return;
    };
    let stream = read_stream(&format!("{FIXTURE}/blocks.jsonl"));
    let (deployment, state, view) = first_start(&db, &stream).await;
    let dep = deployment.dep;
    let row = olobook_indexer::pipeline::pause::PauseReason::RpcUnavailable.row();
    let mut conn = db.pool.acquire().await.unwrap();
    let paused = olobook_indexer::store::cursor::pause(&mut conn, dep, deployment.epoch, &row);
    assert!(
        paused.await.unwrap(),
        "the start finds it paused with rpc_unavailable"
    );
    drop(conn);
    let publisher = Publisher::new(view, state.clone(), 3_600);
    let clock = Arc::new(ManualClock::new_for_test(stream[0].time));
    let scripted = Scripted::new(&stream);
    scripted.set_down(true);
    let rpc = pool(
        std::slice::from_ref(&scripted),
        1,
        Finality::Tag(FinalityTag::Finalized),
        &clock,
    );
    let cancel = CancellationToken::new();
    let mut pipeline = pipeline(&db, &rpc, &deployment, &publisher, &cancel);
    pipeline.unavailable = true;
    let (controls, mut received) = mpsc::channel(8);
    let mut hooks = Hooks {
        on_round: &|| {},
        after_commit: &|_, _| {},
        controls: Some(&mut received),
        stopped: None,
    };
    let task = run::run(
        &mut pipeline,
        state,
        &*clock,
        (WAITS, None),
        &cancel,
        &mut hooks,
    );
    let driver = async {
        until_value(PAUSED, 1.0).await;
        scripted.set_down(false);
        clock.set_for_test(stream[0].time + 3_600);
        wake(&controls).await;
        until(&db, dep, "resumed", |(r, _)| r.0 != 2).await;
        until_value(PAUSED, 0.0).await;
        cancel.cancel();
    };
    let ((_, ended), ()) = tokio::join!(task, driver);
    assert_eq!(ended.unwrap(), Ended::Cancelled);
}

/// Spec: SYNC 9 (`olobook_paused` 1 while paused with `rpc_unavailable`, 0 once the pause is over, lifted by an
/// operator or by the round that agrees), 3.6, 7.4 (`unpause` lifts a pause of any reason while the rounds go on; the
/// first round that agrees then finds no row to lift), 6.4 step 3 (the published view's status set back)
#[tokio::test]
async fn an_rpc_unavailable_pause_an_operator_lifted_reads_not_paused_once_a_round_agrees() {
    drop(recorder());
    let Some(db) = TestDb::new().await else {
        return;
    };
    let stream = read_stream(&format!("{FIXTURE}/blocks.jsonl"));
    let head = i64::try_from(stream.last().unwrap().number).unwrap();
    let (deployment, state, view) = first_start(&db, &stream).await;
    let dep = deployment.dep;
    let publisher = Publisher::new(view, state.clone(), 3_600);
    let clock = Arc::new(ManualClock::new_for_test(stream[0].time));
    let scripted = Scripted::new(&stream);
    let rpc = pool(
        std::slice::from_ref(&scripted),
        1,
        Finality::Tag(FinalityTag::Finalized),
        &clock,
    );
    let cancel = CancellationToken::new();
    let mut pipeline = pipeline(&db, &rpc, &deployment, &publisher, &cancel);
    let (controls, mut received) = mpsc::channel(8);
    let mut hooks = Hooks {
        on_round: &|| {},
        after_commit: &|_, _| {},
        controls: Some(&mut received),
        stopped: None,
    };
    let task = run::run(
        &mut pipeline,
        state,
        &*clock,
        (WAITS, None),
        &cancel,
        &mut hooks,
    );
    let driver = async {
        until(&db, dep, "live at the head", |(r, block)| {
            r.0 == 1 && *block == head
        })
        .await;
        scripted.set_down(true);
        until(&db, dep, "paused", |(r, _)| r.0 == 2).await;
        until_value(PAUSED, 1.0).await;
        // the operator's unpause lifts the row as the command does (SYNC.md 7.4), the provider still down
        sqlx::query(
            "UPDATE chain_cursor SET status = CASE WHEN live_since_block IS NULL THEN 0 ELSE 1 END,
                    paused_reason = NULL, paused_at_block = NULL, paused_at_log = NULL, updated_at = now()
              WHERE dep = $1 AND status = 2 AND paused_reason = 'rpc_unavailable'",
        )
        .bind(dep)
        .execute(&db.pool)
        .await
        .unwrap();
        scripted.set_down(false);
        clock.set_for_test(stream[0].time + 3_600);
        wake(&controls).await;
        until_value(PAUSED, 0.0).await;
        until_view(&publisher, CursorStatus::Live).await;
        cancel.cancel();
    };
    let ((_, ended), ()) = tokio::join!(task, driver);
    assert_eq!(ended.unwrap(), Ended::Cancelled);
}
