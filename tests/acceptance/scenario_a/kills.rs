//! Scenario A's kill invariance (ACCEPTANCE.md 2, "Invariances"): a run killed at every applied block boundary and
//! restarted equals the reference run. The kill points are split over five tests, each a range of applied blocks and
//! each against a reference run of its own, so that no test runs long; together they hold every applied block, the
//! last going on until a run reaches the head with fewer applied blocks. A test kills four runs at a time, the same
//! fours as one test over every kill point would.

use std::process::ExitStatus;
use std::time::Duration;

use futures_util::future::join_all;

use super::{Outcome, assert_equal, outcome, reference, replay_a};
use crate::support::anvil::{Anvil, Fixture};
use crate::support::pg::TestDb;
use crate::support::service::{
    self, Options, Process, Progress, Stepwise, aborted, database_url, scratch, wait_for_cursor_of,
    wait_for_synced,
};

/// Waits until `process` exits or the cursor is at `head`: its exit status, none when it reached the head.
async fn exit_or_head(process: &mut Process, db: &TestDb, head: u64) -> Option<ExitStatus> {
    let mut progress = Progress::new(format!(
        "the process on its way to block {head} or its fault"
    ));
    loop {
        if let Some(status) = process.exited(Duration::from_millis(50)).await {
            return Some(status);
        }
        let at: Option<i64> = sqlx::query_scalar("SELECT block_number FROM chain_cursor")
            .fetch_optional(&db.pool)
            .await
            .unwrap_or(None);
        if at == Some(i64::try_from(head).unwrap()) {
            return None;
        }
        progress.note(at);
    }
}

/// A run killed at its n-th applied block (`OLOBOOK_FAULT=applied_block:n`) and started again, to the head: its
/// database and outcome, none when the run reached the head with fewer applied blocks.
async fn killed_at(
    fixture: &Fixture,
    anvil: &Anvil,
    (n, head): (u64, u64),
) -> (TestDb, Option<Outcome>) {
    let db = TestDb::new().await.unwrap();
    let dir = scratch(&format!("kill-{n}-{}", db.name));
    let url = database_url(&db);
    // ranges of 3 blocks: the kills fall inside batches and at their ends
    let options = Options {
        range: Some(3),
        ..Options::default()
    };
    let config = service::config(fixture, (&anvil.url, &url), &options);
    let fault = format!("applied_block:{n}");
    let mut first = Process::start(
        &config,
        &[("OLOBOOK_FAULT", &fault)],
        &dir.join("first.log"),
    )
    .await;
    let Some(status) = exit_or_head(&mut first, &db, head).await else {
        first.terminate().await;
        return (db, None);
    };
    assert!(
        aborted(status),
        "run {n}: aborted at the fault, not {status}"
    );
    let config = service::config(fixture, (&anvil.url, &url), &options);
    let mut second = Process::start(&config, &[], &dir.join("second.log")).await;
    wait_for_cursor_of(&mut second, &db, head).await;
    wait_for_synced(&second.base, head).await;
    assert!(second.terminate().await.success());
    let ours = outcome(&db, fixture).await;
    (db, Some(ours))
}

/// The runs killed at the applied blocks `first` to `last`, four at a time, each started again and compared with the
/// reference run. `first` is one more than a multiple of 4. With no `last` the runs go on until one reaches the head
/// with fewer applied blocks: every applied block was then a kill point, the ones below `first` in the other tests.
async fn killed_from(first: u64, last: Option<u64>) {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    if TestDb::new().await.is_none() {
        return;
    }
    let head = replay_a(&fixture, &Stepwise::alone(&anvil)).await;
    let (_db, reference) = reference(&fixture, &anvil, head).await;
    let end = last.unwrap_or(u64::MAX);
    let mut killed = first - 1;
    'runs: for group in (first..=end).step_by(4) {
        // the runs' databases are dropped once all of them are done: a drop blocks the thread the other runs wait on,
        // their waits timed by the wall clock (support/pg.rs)
        let runs =
            join_all((group..=end.min(group + 3)).map(|n| killed_at(&fixture, &anvil, (n, head))))
                .await;
        for (n, (_db, run)) in (group..).zip(&runs) {
            let Some(ours) = run else {
                // only the last test reaches the head: a range below it is all applied blocks
                assert!(
                    last.is_none(),
                    "run {n} reached the head: kill points to {end} need {end} applied blocks"
                );
                break 'runs;
            };
            assert_equal(ours, &reference, &format!("killed at applied block {n}"));
            killed = n;
        }
    }
    if last.is_none() {
        // every block of scenario A's steps was among the kill points (a block without a source's log is not applied,
        // SYNC.md 6.1)
        let steps = fixture.params["scenarioA"].as_array().unwrap().len();
        assert!(killed > u64::try_from(steps).unwrap(), "{killed} kills");
    }
}

/// Spec: ACCEPTANCE 2 (Invariances: a run killed at every applied block boundary and restarted equals the reference
/// run; here the applied blocks 1 to 12), 1; STATE 1, 7; SYNC 6.2
#[tokio::test]
async fn runs_killed_at_applied_blocks_1_to_12_restart_to_the_reference() {
    killed_from(1, Some(12)).await;
}

/// Spec: ACCEPTANCE 2 (Invariances: a run killed at every applied block boundary and restarted equals the reference
/// run; here the applied blocks 13 to 24), 1; STATE 1, 7; SYNC 6.2
#[tokio::test]
async fn runs_killed_at_applied_blocks_13_to_24_restart_to_the_reference() {
    killed_from(13, Some(24)).await;
}

/// Spec: ACCEPTANCE 2 (Invariances: a run killed at every applied block boundary and restarted equals the reference
/// run; here the applied blocks 25 to 36), 1; STATE 1, 7; SYNC 6.2
#[tokio::test]
async fn runs_killed_at_applied_blocks_25_to_36_restart_to_the_reference() {
    killed_from(25, Some(36)).await;
}

/// Spec: ACCEPTANCE 2 (Invariances: a run killed at every applied block boundary and restarted equals the reference
/// run; here the applied blocks 37 to 48), 1; STATE 1, 7; SYNC 6.2
#[tokio::test]
async fn runs_killed_at_applied_blocks_37_to_48_restart_to_the_reference() {
    killed_from(37, Some(48)).await;
}

/// Spec: ACCEPTANCE 2 (Invariances: a run killed at every applied block boundary and restarted equals the reference
/// run; here the applied blocks from 49 on, to the last), 1; STATE 1, 7; SYNC 6.1, 6.2
#[tokio::test]
async fn runs_killed_at_applied_blocks_49_to_the_last_restart_to_the_reference() {
    killed_from(49, None).await;
}
