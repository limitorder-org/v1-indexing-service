//! Scenario H's runs H4 and H6 to H9 (ACCEPTANCE.md 7), on `scenario_h.rs`'s setup but H6's. H4: scenario B's reorg
//! while the successor prepares, which then takes over in the live mode with a block of the new branch it fetched. H6:
//! a second deployment, the acceptance chain's contracts on another anvil node, that `P2` cannot prepare: it is left
//! out of the readiness, the first takes over prepared, the second by 7.3, and `P1` does not wait out its wait. H7: the
//! successor stopped while it prepares abandons the preparation, and a second signal stops the writer at once. H8: the
//! writer killed while the successor prepares: the successor, queued, takes over by 7.3. H9: as H8, with the writer's
//! address no longer answering the successor's follower, whose stop does not wait on its connection.

use serde_json::Value;
use std::time::Duration;

use crate::scenario_h::{
    Run, Variant, applied, at_a7, claimed, end_as_the_reference, metrics, row, send, step_times,
    steps, takeover_path, until_epoch_above, until_step, until_taken_over,
};
use crate::support::anvil::{Anvil, Fixture};
use crate::support::client::Seen;
use crate::support::metrics::{live_blocks, series};
use crate::support::pg::TestDb;
use crate::support::rpc_proxy::RpcProxy;
use crate::support::service::{
    self, Options, Process, Stepwise, database_url, scratch, seconds_between, wait_for_role,
    wait_for_synced, wait_for_synced_of,
};
use crate::support::tcp_hold::TcpHold;

/// The second deployment's chain: anvil's own id, 31,337, + 1.
const SECOND: u64 = 31_338;

/// Waits until `deployments` deployments are `live` (SCHEMA.md 2.2, `chain_cursor.status` 1).
pub(crate) async fn until_live(db: &TestDb, deployments: i64) {
    for _ in 0..1_200 {
        let live: i64 = sqlx::query_scalar("SELECT count(*) FROM chain_cursor WHERE status = 1")
            .fetch_one(&db.pool)
            .await
            .unwrap();
        if live == deployments {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("{deployments} deployments never were live");
}

/// `P2` was ready with the first deployment alone (its `ready` step's `carried`), 2 s after its claim of the handover
/// of `epoch` on the database's clock: the second left out (SYNC.md 7.8, the successor's step 3).
async fn ready_with_the_first_alone(p2: &Process, db: &TestDb, epoch: i64) {
    let ready = until_step(p2, "ready").await;
    let carried = ready[0]["carried"].as_str().unwrap_or_default().to_owned();
    assert!(
        carried.contains("\"31337\"") && !carried.contains("31338"),
        "ready with the first deployment alone: {ready:?}"
    );
    // 2 s after the claim on the database's clock, the second left out; 10 s leaves room for a loaded runner
    let after: f64 = sqlx::query_scalar(
        "SELECT extract(epoch FROM ready_at - claimed_at)::float8 FROM handovers WHERE epoch = $1",
    )
    .bind(epoch)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(
        (2.0..10.0).contains(&after),
        "ready {after} s after the claim"
    );
}

/// Waits until `P2` has started both deployments, at most 60 s.
pub(crate) async fn until_both_started(p2: &Process) {
    let mut started = 0;
    for _ in 0..1_200 {
        started = steps(p2, "started").len();
        if started == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(started, 2, "both deployments started within 60 s");
}

/// Spec: ACCEPTANCE 7 (H6: `P2` cannot prepare the second deployment, its providers held until it holds the lock; it
/// is ready with the first alone 2 s after its claim on the database's clock, logging the second `left_out` with its
/// head never read, `P1` stops well within its 30 s wait, logging `ready`; `P2` starts the first in the live mode and
/// the second by SYNC 7.3, which then serves a block mined on its chain), SYNC 7.8 (the successor's step 3: ready once every deployment that can be prepared is
/// prepared; step 4: the deployments it was ready with take over prepared, any other by 7.3; what it covers: a
/// deployment not prepared starts by 7.3, the others still take over prepared), 9 (`left_out`)
#[tokio::test]
async fn h6_a_deployment_that_cannot_be_prepared_leaves_the_other_prepared() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let Some(second) = Anvil::start_on(&fixture, Some(SECOND)).await else {
        return;
    };
    let Some(db) = TestDb::new().await else {
        return;
    };
    let dir = scratch("scenario-H6");
    // P2 reaches the second chain through a proxy held until it holds the lock
    let rpc2 = RpcProxy::start(&second.url).await;
    rpc2.hold_all(true);
    let options = |second_rpc: &str| Options {
        ws: Some(anvil.ws_url()),
        metrics: true,
        handover_wait_ms: Some(30_000),
        second: Some((SECOND, second_rpc.to_owned())),
        ..Options::default()
    };
    let url = database_url(&db);
    let p1_config = service::config(&fixture, (&anvil.url, &url), &options(&second.url));
    let mut p1 = Process::start(&p1_config, &[], &dir.join("p1.log")).await;
    let (start, second_start) = (anvil.head().await, second.head().await);
    wait_for_synced(&p1.base, start).await;
    wait_for_synced_of(&p1.base, 1, second_start).await;
    until_live(&db, 2).await;
    let p1_epoch: i64 = sqlx::query_scalar("SELECT epoch FROM instance_writer")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    let p2_config = service::config(&fixture, (&anvil.url, &url), &options(&rpc2.url));
    let mut p2 = Process::start(&p2_config, &[], &dir.join("p2.log")).await;
    wait_for_role(&p2.base, "follower").await;
    wait_for_synced(&p2.base, start).await;
    wait_for_synced_of(&p2.base, 1, second_start).await;

    p1.signal_term();
    let status = p1.exited(Duration::from_secs(60)).await.expect("P1 stops");
    assert!(status.success(), "{status}");
    assert_eq!(
        (steps(&p1, "ready").len(), steps(&p1, "not_ready").len()),
        (1, 0)
    );
    let waited = seconds_between(
        step_times(&p1, "announced")[0],
        step_times(&p1, "stopping")[0],
    );
    assert!(waited < 15.0, "P1 waited {waited} s of its 30 s");
    ready_with_the_first_alone(&p2, &db, p1_epoch).await;
    let left_out = until_step(&p2, "left_out").await;
    assert_eq!(
        (
            left_out.len(),
            &left_out[0]["chain"],
            &left_out[0]["head_read"]
        ),
        (1, &Value::from(SECOND), &Value::from(false)),
        "the second left out, its head never read: {left_out:?}"
    );
    until_epoch_above(&db, p1_epoch).await;
    rpc2.hold_all(false);
    wait_for_role(&p2.base, "writer").await;
    until_both_started(&p2).await;
    let paths = series(
        &metrics(&p2).await,
        "olobook_takeovers_total",
        &["chain", "path"],
    );
    assert_eq!(
        paths,
        [
            ("31337/live".to_owned(), 1),
            (format!("{SECOND}/catch_up"), 1)
        ]
        .into(),
        "the prepared deployment in the live mode, the other by 7.3"
    );
    // the second goes on by its catch-up rounds: a block mined on its chain is served
    second.mine(1).await;
    wait_for_synced_of(&p2.base, 1, second_start + 1).await;
    assert!(p2.terminate().await.success());
}

/// Spec: ACCEPTANCE 7 (H7: `P2`, stopped by `SIGTERM` while it prepares, abandons the preparation and exits 0; `P1`,
/// claimed and never ready, stops at a second `SIGTERM` within 5 s of it, logging neither `ready` nor `not_ready`, and
/// exits 0), SYNC 7.8 (the successor's step 5: at its own shutdown it abandons the preparation, closing what it
/// opened), 7.6 (a second signal: the writer stops at once), 9
#[tokio::test]
async fn h7_a_successor_stopped_while_it_prepares_and_a_second_signal() {
    let Some((mut run, ())) = claimed(Variant::H7, at_a7).await else {
        return;
    };
    until_step(&run.p2, "claimed").await;
    let status = run.p2.terminate().await;
    assert!(status.success(), "P2 exits 0: {status}");
    let abandoned: Vec<Option<String>> = (steps(&run.p2, "abandoned").iter())
        .map(|fields| fields["why"].as_str().map(str::to_owned))
        .collect();
    assert_eq!(abandoned, vec![Some("shutdown".to_owned())]);
    run.p1.signal_term();
    // at once: well within the 5 s a loaded runner may take, far from the wait's 30 s
    let status = run
        .p1
        .exited(Duration::from_secs(5))
        .await
        .expect("P1 stops at its second signal");
    assert!(status.success(), "P1 exits 0: {status}");
    assert_eq!(
        (
            steps(&run.p1, "ready").len(),
            steps(&run.p1, "not_ready").len()
        ),
        (0, 0),
        "the wait did not end"
    );
    let waited = seconds_between(
        step_times(&run.p1, "announced")[0],
        step_times(&run.p1, "stopping")[0],
    );
    assert!(waited < 20.0, "P1 waited {waited} s of its 30 s");
}

/// Spec: ACCEPTANCE 7 (H8: `P1` killed by `SIGKILL` during its wait, while `P2` prepares, having logged `announced`
/// and never `stopping`; `P2`, queued, is granted the lock and starts by SYNC 7.3, `path="catch_up"`, keeping its state
/// at A7; the row claimed, not ready; `K` resumes at `P2` with no reload; at the end the reference's state and tables),
/// SYNC 7.8 (what it covers: a writer killed during the preparation releases the lock with its connection; the
/// successor, queued, is granted it and goes on by step 4), 7.2, 7.3
#[tokio::test]
async fn h8_a_writer_killed_while_the_successor_prepares() {
    let Some((mut run, a7)) = claimed(Variant::H8, async |run: &Run| {
        at_a7(run).await;
        run.anvil.head().await
    })
    .await
    else {
        return;
    };
    until_step(&run.p2, "claimed").await;
    run.p1.kill();
    // killed during its wait: announced, never stopping
    assert_eq!(
        (
            steps(&run.p1, "announced").len(),
            steps(&run.p1, "stopping").len()
        ),
        (1, 0),
        "P1 was killed during its wait"
    );
    until_taken_over(&run).await;
    assert_eq!(
        until_step(&run.p2, "granted").await[0]["handover"],
        run.p1_epoch,
        "granted as the successor of P1's handover"
    );
    if let Some(rpc2) = &run.rpc2 {
        rpc2.hold_all(false);
    }
    wait_for_role(&run.p2.base, "writer").await;
    wait_for_synced(&run.p2.base, a7).await;
    assert_eq!(
        takeover_path(&run).await,
        [("catch_up".to_owned(), 1)].into()
    );
    assert_eq!(until_step(&run.p2, "loaded").await[0]["kept"], true);
    assert_eq!(
        row(&run)
            .await
            .map(|(successor, ready, _)| (successor.is_some(), ready)),
        Some((true, false))
    );
    let p2_base = run.p2.base.clone();
    send(&run, &[&p2_base], 7..12).await;
    let head = run.anvil.head().await;
    run.k.until_at(head).await;
    let (_, closes, loads) = applied(&run.k);
    assert_eq!(
        (closes, loads),
        (vec![1012], 1),
        "one close at the announcement, no reload"
    );
    end_as_the_reference(run, "H8").await;
}

/// H4 before its `SIGTERM`: scenario A to its step before scenario B and the final lag's blocks.
async fn before_the_reorg(run: &Run) {
    let p1_base = run.p1.base.clone();
    let after = run.fixture.params["scenarioB"]["after"]
        .as_str()
        .unwrap()
        .to_owned();
    let labels = run.fixture.params["scenarioA"].as_array().unwrap();
    let upto = labels.iter().position(|l| l == after.as_str()).unwrap() + 1;
    send(run, &[&p1_base, &run.p2.base], 0..upto).await;
    let chain = Stepwise::new(&run.anvil, &[&p1_base]);
    chain
        .mine(run.fixture.params["anvil"]["finalLag"].as_u64().unwrap())
        .await;
    chain.caught_up().await;
}

/// H4 to the reorg, once `P2` claimed (`before_the_reorg`, `claimed`): `X` mined, which `P1` publishes, and replaced by
/// `X'`, which `P1` rolls back and applies, `K` seeing both. `X`'s number.
async fn reorg_while_preparing(run: &Run) -> u64 {
    run.anvil.automine(false).await;
    for label in ["BX.place", "BX.take"] {
        run.anvil.submit(run.fixture.step(label)).await;
    }
    run.anvil.mine(1).await;
    run.anvil.automine(true).await;
    let x = run.anvil.head().await;
    run.k.until_at(x).await;
    run.anvil.reorg(1, &[run.fixture.step("BX2.place")]).await;
    run.k
        .until("the rollback and X'", |seen| {
            let after: Vec<&Seen> = seen
                .iter()
                .skip_while(|s| !matches!(s, Seen::Rollback { .. }))
                .collect();
            matches!(after.as_slice(), [Seen::Rollback { to }, Seen::Block { number, .. }, ..]
                if *to == x - 1 && *number == x)
        })
        .await;
    x
}

/// `P2` started in the live mode with one input, `X' + 1`, its first published block, committed with the chain's hash
/// of `X' + 1` and `X'`'s as its parent, taken from the input it prepared.
async fn took_over_on_the_new_branch(run: &Run, (x, next): (u64, u64)) {
    assert_eq!(takeover_path(run).await, [("live".to_owned(), 1)].into());
    assert_eq!(
        until_step(&run.p2, "started").await[0]["inputs"],
        1,
        "X' + 1, prepared"
    );
    wait_for_synced(&run.p2.base, next).await;
    assert_eq!(
        until_step(&run.p2, "published").await[0]["block"],
        next,
        "P2's first published block is X' + 1"
    );
    let committed: (Vec<u8>, Vec<u8>) =
        sqlx::query_as("SELECT block_hash, parent_hash FROM tail_blocks WHERE block_number = $1")
            .bind(i64::try_from(next).unwrap())
            .fetch_one(&run.db.pool)
            .await
            .unwrap();
    let hash = |block: &Value| block["hash"].as_str().unwrap().to_owned();
    let (x_prime, next_block) = (run.anvil.block(x).await, run.anvil.block(next).await);
    assert_eq!(
        (
            alloy_primitives::hex::encode_prefixed(&committed.0),
            alloy_primitives::hex::encode_prefixed(&committed.1)
        ),
        (hash(&next_block), hash(&x_prime)),
        "X' + 1 of the new branch, resting on X'"
    );
    assert_eq!(
        live_blocks(&metrics(&run.p2).await).get("prepared"),
        Some(&1),
        "X' + 1 from the input P2 prepared"
    );
}

/// Spec: ACCEPTANCE 7 (H4: scenario B's reorg while `P2` prepares: `P2` follows the rollback, prepares on `X'`,
/// fetching `X' + 1`, which `P1`, held, never reads, is ready and takes over in the live mode, its first published
/// block `X' + 1` from that input, resting on `X'`; `K`, at `P2` since the announcement, gets `rollback { toBlock: X −
/// 1 }` then `X'` and every later block once, with no reload; at the end the reference's state and tables), SYNC 7.8
/// (the successor's step 2: the writer's rollback followed, the inputs fetched on the chain the held state makes; step
/// 4: they are the taken inputs; what it covers: a reorg during the preparation), 4.3, 10.5
#[tokio::test]
async fn h4_a_reorg_during_the_preparation() {
    let Some((run, ())) = claimed(Variant::H4, before_the_reorg).await else {
        return;
    };
    let x = reorg_while_preparing(&run).await;
    // P1 reads no new block from now on: X' + 1 lands in the handover's window, read by P2 alone, on X'
    run.rpc1.hold_all(true);
    run.anvil.mine(1).await;
    let next = run.anvil.head().await;
    assert_eq!(next, x + 1);
    run.rpc2.as_ref().unwrap().hold_all(false);
    let mut run = run;
    let status = run
        .p1
        .exited(Duration::from_secs(60))
        .await
        .expect("P1 stops");
    assert!(status.success(), "{status}");
    wait_for_role(&run.p2.base, "writer").await;
    took_over_on_the_new_branch(&run, (x, next)).await;
    let p2_base = run.p2.base.clone();
    Stepwise::new(&run.anvil, &[&p2_base]).mine(2).await;
    let head = run.anvil.head().await;
    wait_for_synced(&run.p2.base, head).await;
    run.k.until_at(head).await;
    let (blocks, closes, loads) = applied(&run.k);
    let after: Vec<u64> = blocks.iter().copied().filter(|b| *b > x).collect();
    assert_eq!(
        after,
        (x + 1..=head).collect::<Vec<_>>(),
        "each block after X' once, in order"
    );
    assert_eq!(
        (closes, loads),
        (vec![1012], 1),
        "one close at the announcement, no reload"
    );
    end_as_the_reference(run, "H4").await;
}

/// Returns once the proxy has accepted a connection after the call: `P2`'s follower then waits on it, up to its 5 s.
async fn stalled_again(hold: &TcpHold) {
    let before = hold.stalled();
    for _ in 0..4_000 {
        if hold.stalled() > before {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("P2's follower never connected again");
}

/// Spec: ACCEPTANCE 7 (H9: `P2` claims with its providers held; `P1`'s address then cuts `P2`'s stream and accepts its
/// new connections without answering, `P1` publishes A8, which `P2` never receives, and is killed while `P2`'s follower
/// waits on such a connection; `P2`, queued, takes over: `caught_up` false, its following stopped within 1 s, not after
/// the connection's 5 s, then loaded by SYNC 7.3; `path="catch_up"`; at the end the reference's state and tables), SYNC
/// 7.5 (a connection to the writer made within 5 s), 7.8 (the successor's step 4: the following stopped at once
/// whatever the follower awaits; what it covers: a writer killed during the preparation), 7.3, 9 (`caught_up`'s
/// `stopped_ms`)
#[tokio::test]
async fn h9_a_successor_whose_writer_stops_answering_takes_over_without_waiting_on_it() {
    let Some((run, ())) = claimed(Variant::H9, at_a7).await else {
        return;
    };
    let p1_base = run.p1.base.clone();
    until_step(&run.p2, "claimed").await;
    let hold = run.hold.as_ref().unwrap();
    hold.silence();
    send(&run, &[&p1_base], 7..8).await;
    let a8 = run.anvil.head().await;
    // P2's follower retries its stream 1 s after the cut, and waits up to 5 s on each connection
    stalled_again(hold).await;
    let mut run = run;
    run.p1.kill();
    until_taken_over(&run).await;
    let caught_up = until_step(&run.p2, "caught_up").await;
    assert_eq!(caught_up[0]["caught_up"], false, "P2 never received A8");
    // the follower opened its connection just before the kill: at the stop, after the 1 s wait, about 4 s of its 5 s
    // are left, which a stop that waits on it takes; one that does not takes milliseconds, a loaded runner's too
    let stopped = caught_up[0]["stopped_ms"].as_u64().unwrap();
    assert!(
        stopped < 1_000,
        "the following stopped in {stopped} ms: its stop waited on the connection"
    );
    assert_eq!(until_step(&run.p2, "loaded").await[0]["kept"], false);
    if let Some(rpc2) = &run.rpc2 {
        rpc2.hold_all(false);
    }
    wait_for_role(&run.p2.base, "writer").await;
    wait_for_synced(&run.p2.base, a8).await;
    assert_eq!(
        takeover_path(&run).await,
        [("catch_up".to_owned(), 1)].into()
    );
    let p2_base = run.p2.base.clone();
    send(&run, &[&p2_base], 8..12).await;
    end_as_the_reference(run, "H9").await;
}
