//! Scenario H's run H11 (ACCEPTANCE.md 7): a rolling release that adds a chain and drops another, and its rollback. The
//! follower of the new release configures a chain its writer does not serve: it passes its health check, claims the
//! writer's handover and takes over prepared, then first-starts the added chain; the dropped one's rows stay as they
//! were. Its rollback is the same the other way: a follower of the old release, which takes over the chain the writer
//! dropped from the database.

use serde_json::{Value, json};
use std::time::Duration;

use crate::scenario_h::{metrics, steps, until_epoch_above};
use crate::scenario_h_more::{until_both_started, until_live};
use crate::support::anvil::{Anvil, Fixture};
use crate::support::metrics::series;
use crate::support::pg::TestDb;
use crate::support::service::{
    self, Options, Process, database_url, get, scratch, wait_for_role, wait_for_synced,
    wait_for_synced_of,
};

/// The chains of the second deployments, beside anvil's own 31,337: the one the release drops, the one it adds.
const DROPPED: u64 = 31_338;
const ADDED: u64 = 31_339;

/// Waits until the process at `base` passes its health check as a follower (API.md 2.2), at most 30 s.
async fn until_healthy_follower(base: &str) {
    let mut answer = (0, Value::Null);
    for _ in 0..600 {
        answer = get(&format!("{base}/v1/live")).await;
        if answer.0 == 200 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(answer, (200, json!({ "ok": true, "role": "follower" })));
}

/// The status, code and details a process answers a chain's snapshot with (API.md 1.5).
async fn refusal(base: &str, chain: u64) -> (u16, Value, Value) {
    let (status, body) = get(&format!("{base}/v1/{chain}/snapshot")).await;
    let error = &body["error"];
    (status, error["code"].clone(), error["details"].clone())
}

/// `writer`, stopped, hands over to `successor`, prepared: it exits 0, the successor ready within its wait.
async fn hand_over(writer: &mut Process, successor: &Process, db: &TestDb) {
    let epoch: i64 = sqlx::query_scalar("SELECT epoch FROM instance_writer")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    writer.signal_term();
    let status = writer.exited(Duration::from_secs(60)).await;
    assert!(
        status.expect("the writer stops").success(),
        "{}",
        writer.log()
    );
    let ended = ["unclaimed", "not_ready"].map(|step| steps(writer, step).len());
    assert_eq!(ended, [0, 0], "claimed and ready: {}", writer.log());
    assert_eq!(steps(successor, "ready").len(), 1, "{}", successor.log());
    until_epoch_above(db, epoch).await;
    wait_for_role(&successor.base, "writer").await;
}

/// A follower one of whose chains, `lacked`, its writer does not serve, answering `404 not_found` for it: healthy all
/// the same, it answers `503 syncing` for it, and `404 not_found` for `other`, the writer's chain it does not configure.
async fn follows_without(follower: &Process, writer: &Process, (lacked, other): (u64, u64)) {
    until_healthy_follower(&follower.base).await;
    let syncing = (503, json!("syncing"), json!({ "phase": "starting" }));
    let unknown = (404, json!("not_found"), Value::Null);
    assert_eq!(refusal(&writer.base, lacked).await, unknown);
    assert_eq!(refusal(&follower.base, lacked).await, syncing);
    assert_eq!(refusal(&follower.base, other).await, unknown);
}

/// The new writer started the deployment both releases serve in the live mode, and `second`'s by a catch-up round, as
/// any start not prepared (SYNC.md 9, `olobook_takeovers_total`); the epochs of the three chains' deployments are
/// `epochs`, the dropped one's then the added one's last.
async fn took_over(writer: &Process, second: u64, db: &TestDb, epochs: [i64; 3]) {
    until_both_started(writer).await;
    let paths = series(
        &metrics(writer).await,
        "olobook_takeovers_total",
        &["chain", "path"],
    );
    let expected = [
        ("31337/live".to_owned(), 1),
        (format!("{second}/catch_up"), 1),
    ];
    assert_eq!(paths, expected.into());
    let rows: Vec<i64> = sqlx::query_scalar(
        "SELECT c.epoch FROM deployments d JOIN chain_cursor c ON c.dep = d.dep ORDER BY d.chain_id",
    )
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert_eq!(rows, epochs);
}

/// Spec: ACCEPTANCE 7 (H11: a release that adds a chain and drops another, then its rollback: each new follower is
/// healthy though its writer does not serve one of its chains, answers `503 syncing` for that one and `404 not_found`
/// for the one it does not configure, and takes over prepared; the chain the release adds is first-started, the one
/// it drops left as it was, then started by SYNC 7.3 in the rollback), SYNC 7.5 (a deployment the writer answers with
/// `404 not_found` counts as loaded), 7.7 ("Chains added or dropped"), 7.8 (the claim; the successor's step 4), 7.1,
/// 7.2 step 3; API 1.5, 2.2
#[tokio::test]
async fn h11_a_release_adds_a_chain_and_drops_another_then_rolls_back() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let Some(dropped) = Anvil::start_on(&fixture, Some(DROPPED)).await else {
        return;
    };
    let Some(added) = Anvil::start_on(&fixture, Some(ADDED)).await else {
        return;
    };
    let Some(db) = TestDb::new().await else {
        return;
    };
    let dir = scratch("scenario-H11");
    let url = database_url(&db);
    let config = |chain: u64, node: &Anvil| {
        let options = Options {
            ws: Some(anvil.ws_url()),
            metrics: true,
            handover_wait_ms: Some(30_000),
            second: Some((chain, node.url.clone())),
            ..Options::default()
        };
        service::config(&fixture, (&anvil.url, &url), &options)
    };
    let (start, dropped_start, added_start) =
        (anvil.head().await, dropped.head().await, added.head().await);
    let mut p1 = Process::start(&config(DROPPED, &dropped), &[], &dir.join("p1.log")).await;
    wait_for_synced(&p1.base, start).await;
    wait_for_synced_of(&p1.base, 1, dropped_start).await;
    until_live(&db, 2).await;

    // the release: P2 adds one chain and drops another
    let mut p2 = Process::start(&config(ADDED, &added), &[], &dir.join("p2.log")).await;
    follows_without(&p2, &p1, (ADDED, DROPPED)).await;
    hand_over(&mut p1, &p2, &db).await;
    wait_for_synced_of(&p2.base, 1, added_start).await;
    until_live(&db, 3).await;
    // a first start's epoch, and the dropped chain's as P1 left it
    took_over(&p2, ADDED, &db, [2, 1, 1]).await;
    added.mine(1).await;
    wait_for_synced_of(&p2.base, 1, added_start + 1).await;

    // the rollback: P3 is P1's release, its second chain one P2 does not serve
    dropped.mine(1).await;
    let mut p3 = Process::start(&config(DROPPED, &dropped), &[], &dir.join("p3.log")).await;
    follows_without(&p3, &p2, (DROPPED, ADDED)).await;
    hand_over(&mut p2, &p3, &db).await;
    wait_for_synced_of(&p3.base, 1, dropped_start + 1).await;
    took_over(&p3, DROPPED, &db, [3, 2, 1]).await;
    assert!(p3.terminate().await.success());
}
