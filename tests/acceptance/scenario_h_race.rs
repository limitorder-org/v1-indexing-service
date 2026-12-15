//! Scenario H's run H10 (ACCEPTANCE.md 7): a successor whose fetches lose every block to the writer. Anvil mines a
//! block every second; `P1`'s per-block fetches are answered 2.5 s late, so that its cursor stays at least two blocks
//! below the head `P2` knows. `P2` fetches a block only once `P1` has published the one below it, 1 s before `P1`
//! publishes it, so that with its own fetches answered more than 1 s late (2.6 s) every input it fetches lands after
//! `P1` published its block: `P2`'s inputs never reach its known head. It is prepared once its fetch answers (SYNC.md
//! 7.8, the successor's step 2), is ready, and takes over in the live mode: as on BSC, whose blocks are 0.45 s apart,
//! with the writer's head-to-API about as long.

use std::time::Duration;

use crate::scenario_h::{metrics, step_times, steps, until_epoch_above, until_step};
use crate::scenario_h_more::until_live;
use crate::support::anvil::{Anvil, Fixture};
use crate::support::metrics::series;
use crate::support::pg::TestDb;
use crate::support::rpc_proxy::RpcProxy;
use crate::support::service::{
    self, Options, Process, database_url, scratch, seconds_between, wait_for_role, wait_for_synced,
};

/// How late `P1`'s per-block fetches are answered: past two of the chain's blocks.
const WRITER_LATE: Duration = Duration::from_millis(2_500);
/// How late `P2`'s are: more than the 1 s between `P1`'s publish of a block and of the next.
const SUCCESSOR_LATE: Duration = Duration::from_millis(2_600);

/// `P1`'s cursor, from the database.
async fn cursor(db: &TestDb) -> u64 {
    let block: i64 = sqlx::query_scalar("SELECT block_number FROM chain_cursor")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    u64::try_from(block).unwrap()
}

/// Waits until `P1` writes blocks mined every second, its cursor at least two below the chain's head, at most 60 s.
async fn until_racing(anvil: &Anvil, db: &TestDb, start: u64) {
    for _ in 0..600 {
        let (head, cursor) = (anvil.head().await, cursor(db).await);
        if cursor > start + 2 && head >= cursor + 2 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("P1 never wrote two blocks behind the head");
}

/// Spec: ACCEPTANCE 7 (H10: blocks every second, `P1`'s fetches answered 2.5 s late and `P2`'s 2.6 s late; `P2` is
/// prepared once its fetch answers, its inputs short of its known head, ready within `P1`'s wait, logging no
/// `left_out`; `P1` logs `ready`, never `not_ready`; `P2` takes over in the live mode, `olobook_takeovers_total`
/// `live` 1 and none `catch_up`, then serves a block mined after), SYNC 7.8 (the successor's step 2: prepared while its
/// stream is up, its per-block fetch answered and its known head within `live.max_lag_blocks` of the held cursor;
/// steps 3 and 4), 9 (`left_out`, `olobook_takeovers_total`)
#[tokio::test]
async fn h10_a_successor_whose_fetches_lose_every_block_to_the_writer_takes_over_in_the_live_mode()
{
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let Some(db) = TestDb::new().await else {
        return;
    };
    let dir = scratch("scenario-H10");
    let (rpc1, rpc2) = (
        RpcProxy::start(&anvil.url).await,
        RpcProxy::start(&anvil.url).await,
    );
    let options = Options {
        ws: Some(anvil.ws_url()),
        metrics: true,
        handover_wait_ms: Some(10_000),
        ..Options::default()
    };
    let url = database_url(&db);
    let p1_config = service::config(&fixture, (&rpc1.url, &url), &options);
    let mut p1 = Process::start(&p1_config, &[], &dir.join("p1.log")).await;
    let start = anvil.head().await;
    wait_for_synced(&p1.base, start).await;
    until_live(&db, 1).await;
    let p1_epoch: i64 = sqlx::query_scalar("SELECT epoch FROM instance_writer")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    let p2_config = service::config(&fixture, (&rpc2.url, &url), &options);
    let p2 = Process::start(&p2_config, &[], &dir.join("p2.log")).await;
    wait_for_role(&p2.base, "follower").await;
    wait_for_synced(&p2.base, start).await;

    rpc1.delay_fetches(WRITER_LATE);
    rpc2.delay_fetches(SUCCESSOR_LATE);
    anvil.interval_mining(1).await;
    until_racing(&anvil, &db, start).await;
    p1.signal_term();
    let status = p1.exited(Duration::from_secs(60)).await.expect("P1 stops");
    assert!(status.success(), "{status}");
    assert_eq!(
        (steps(&p1, "ready").len(), steps(&p1, "not_ready").len()),
        (1, 0),
        "P2 ready within P1's wait"
    );
    let waited = seconds_between(
        step_times(&p1, "announced")[0],
        step_times(&p1, "stopping")[0],
    );
    assert!(waited < 9.0, "P1 waited {waited} s of its 10 s");
    let prepared = until_step(&p2, "prepared").await;
    let (block, known, inputs) = (
        prepared[0]["block"].as_u64().unwrap(),
        prepared[0]["known"].as_u64().unwrap(),
        prepared[0]["inputs"].as_u64().unwrap(),
    );
    assert_eq!(prepared[0]["answered"], true, "{prepared:?}");
    assert!(
        known > block + inputs,
        "prepared with its inputs short of its known head: {prepared:?}"
    );
    let ready = until_step(&p2, "ready").await;
    assert!(
        ready[0]["carried"]
            .as_str()
            .unwrap_or_default()
            .contains("\"31337\""),
        "ready with the deployment: {ready:?}"
    );
    until_epoch_above(&db, p1_epoch).await;
    wait_for_role(&p2.base, "writer").await;
    assert_eq!(until_step(&p2, "started").await[0]["path"], "live");
    // logged right after the ready, long before the start
    assert!(steps(&p2, "left_out").is_empty(), "none left out");
    let paths = series(&metrics(&p2).await, "olobook_takeovers_total", &["path"]);
    assert_eq!(paths, [("live".to_owned(), 1)].into(), "none catch_up");
    // P2 writes: the race over, a block mined after it is served
    anvil.interval_mining(0).await;
    rpc2.delay_fetches(Duration::ZERO);
    anvil.mine(1).await;
    wait_for_synced(&p2.base, anvil.head().await).await;
}
