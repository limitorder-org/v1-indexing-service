//! `drop-history-month` (SYNC.md 7.4; SCHEMA.md 5) on scenario A's database, with an older month added: a take of
//! November 2026 in its own partitions, scenario A's rows in January 2027. The command run as the writer's executor
//! runs it, fenced by its epoch and the deployment's.

use olobook_indexer::commands::executor::{Executor, Run};
use olobook_indexer::commands::{Done, Stop, drop_month};
use olobook_indexer::config::Config;
use olobook_indexer::pipeline::control::{Controls, Handle};
use olobook_indexer::store::commands::CommandRow;
use olobook_indexer::store::partitions::{self, Month};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::api::{acceptance_chain, get, serving, tls};
use crate::round_trip::scenario_a;
use crate::support::pg::TestDb;

const EPOCH: i64 = 7;

fn config() -> Config {
    let mut config = olobook_indexer::config::parse(
        "[service]\ninstance = \"drops\"\n[database]\nurl = \"postgres://localhost/unused\"\n",
        &BTreeMap::<String, String>::new(),
    )
    .unwrap();
    config.chains.push(acceptance_chain());
    config
}

/// The command's row, running under the executor's epoch.
async fn claimed(db: &TestDb, month: &str) -> CommandRow {
    let id: i64 = sqlx::query_scalar(
        "INSERT INTO commands (instance, idempotency_key, command, params, status, requested_by, epoch, attempts)
         VALUES ('drops', $1, 'drop-history-month', $2, 1, 'test', $3, 1) RETURNING id",
    )
    .bind(month)
    .bind(json!({ "month": month }))
    .bind(EPOCH)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    CommandRow {
        id,
        instance: "drops".to_owned(),
        idempotency_key: month.to_owned(),
        command: "drop-history-month".to_owned(),
        chain_id: None,
        book: None,
        params: json!({ "month": month }),
        status: 1,
        progress: None,
        result: None,
        requested_by: "test".to_owned(),
        epoch: Some(EPOCH),
        attempts: 1,
        released: false,
    }
}

async fn attached(db: &TestDb, partition: &str) -> bool {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_class WHERE relname = $1)")
        .bind(partition)
        .fetch_one(&db.pool)
        .await
        .unwrap()
}

/// Spec: SYNC 7.4 (`drop-history-month`: refused unless the oldest month with attached partitions
/// (`not_oldest_month`) and its cut 31 days before every cursor (`cut_too_recent`); anchors: per market the latest take
/// before the cut kept as a seed, `history_from_time` the cut, `history_from_block` the smallest block left; each
/// table's partition detached and dropped; the new coverage in the result), SCHEMA 5, 3.10
#[tokio::test]
async fn the_oldest_month_drops_with_its_coverage_moved_first() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let (deployment, _, _) = scenario_a(&db).await;
    let november = Month {
        year: 2026,
        month: 11,
    };
    let executor = older_month(&db, &deployment).await;
    let refused = |outcome: Result<Done, Stop>| match outcome {
        Err(Stop::Failure(failure)) => failure.code,
        other => panic!("{other:?}"),
    };
    let january = Run {
        executor: &executor,
        row: claimed(&db, "2027-01").await,
        progress: None,
    };
    assert_eq!(refused(drop_month::run(&january).await), "not_oldest_month");

    let (old_block, old_time): (i64, i64) = sqlx::query_as(
        "SELECT history_from_block, extract(epoch FROM history_from_time)::bigint FROM deployments",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let run = Run {
        executor: &executor,
        row: claimed(&db, "2026-11").await,
        progress: None,
    };
    let Done::Succeeded(result) = drop_month::run(&run).await.unwrap() else {
        panic!("not succeeded")
    };
    for table in partitions::PARTITIONED {
        assert!(
            !attached(&db, &format!("{table}_y2026m11")).await,
            "{table}'s partition is dropped"
        );
    }
    let seed: (i64, i64) = sqlx::query_as(
        "SELECT market_id, block_number FROM take_window_seeds WHERE block_time < '2026-12-01'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        seed,
        (3, 1),
        "the market's latest take before the cut is a seed"
    );
    check_coverage(&db, (old_block, old_time), november, &result).await;
    let later = Run {
        executor: &executor,
        row: claimed(&db, "2027-01b").await,
        progress: None,
    };
    let mut later = later;
    later.row.params = json!({ "month": "2027-01" });
    assert_eq!(
        refused(drop_month::run(&later).await),
        "cut_too_recent",
        "January's cut is after the cursor"
    );
}

/// Spec: API 6.4 (`lifetime.paid` a number after a dropped month, as before it: the order records stay; null only for
/// an imported deployment), ALGORITHMS 6 (lifetime, paid), SCHEMA 2.1 (`imported_block` null for a deployment replayed
/// from the book's start), SYNC 7.4 (the drop moves the coverage, so the history is no longer complete)
#[tokio::test]
async fn a_dropped_month_leaves_the_rebates_paid_ever() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let (deployment, state, _) = scenario_a(&db).await;
    let executor = older_month(&db, &deployment).await;
    let run = Run {
        executor: &executor,
        row: claimed(&db, "2026-11").await,
        progress: None,
    };
    let Done::Succeeded(_) = drop_month::run(&run).await.unwrap() else {
        panic!("not succeeded")
    };
    tls();
    let (base, _, cancel) = serving(&db, (&deployment, state), None, 0).await;
    let (a, d) = crate::orders::expected();
    for owner in ["O", "W1"] {
        let address = d["actors"][owner].as_str().unwrap().to_lowercase();
        let url = format!("{base}/v1/31337/accounts/{address}/rebates?market=3");
        let (status, rebates) = get(&url).await;
        assert_eq!(status, 200, "{rebates}");
        assert_eq!(
            rebates["meta"]["historyComplete"], false,
            "{owner}: the drop moved the coverage"
        );
        let want = &a["api"]["lifetime"][owner];
        assert!(want["paid"].is_string(), "{owner}");
        assert_eq!(
            &rebates["lifetime"], want,
            "{owner}'s lifetime after the drop"
        );
    }
    cancel.cancel();
}

/// November 2026's partitions with a take of market 3 in them, the writer's row at `EPOCH`, and the executor with the
/// deployment reachable at its epoch.
async fn older_month(
    db: &TestDb,
    deployment: &olobook_indexer::pipeline::batch::Deployment,
) -> Executor {
    let november = Month {
        year: 2026,
        month: 11,
    };
    partitions::ensure(&db.pool, &BTreeSet::from([november]))
        .await
        .unwrap();
    // a take of 2026-11-15 in market 3, its latest before the cut
    sqlx::query(
        "INSERT INTO takes (dep, block_number, log_index, block_time, tx_hash, market_id, version, taker, owner, is_buy,
                            base, quote, fee, fill_count, first_tick, last_tick)
         SELECT $1, 1, 0, '2026-11-15 00:00:00+00', decode(repeat('aa', 32), 'hex'), 3, 1, decode(repeat('bb', 20), 'hex'),
                decode(repeat('bb', 20), 'hex'), true, 5, 6, 1, 0, 100, 100",
    )
    .bind(deployment.dep)
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query("INSERT INTO instance_writer (instance, endpoint, since, epoch, heartbeat_at) VALUES ('drops', 'x', now(), $1, now())")
        .bind(EPOCH)
        .execute(&db.pool)
        .await
        .unwrap();
    let controls = Arc::new(Controls::default());
    let (sender, _keep) = tokio::sync::mpsc::channel(1);
    controls.set(
        "31337",
        Handle {
            sender,
            dep: deployment.dep,
            epoch: deployment.epoch,
            generation: deployment.generation,
            exporting: None,
            verifying: Arc::default(),
        },
    );
    Executor {
        pool: db.pool.clone(),
        config: Arc::new(config()),
        instance: "drops".to_owned(),
        epoch: EPOCH,
        controls,
        liveness: Arc::default(),
        clock: Arc::new(olobook_indexer::clock::SystemClock),
        months: Arc::default(),
        idle: Arc::default(),
    }
}

/// The coverage after the drop (SYNC 7.4 step 3): the later of its value and the cut, the higher of its value and the
/// smallest block left; the result names it.
async fn check_coverage(
    db: &TestDb,
    (old_block, old_time): (i64, i64),
    november: Month,
    result: &Value,
) {
    let (from_block, from_time): (i64, i64) = sqlx::query_as(
        "SELECT history_from_block, extract(epoch FROM history_from_time)::bigint FROM deployments",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let smallest: i64 = sqlx::query_scalar(
        "SELECT min(b) FROM (SELECT min(block_number) AS b FROM takes UNION ALL SELECT min(block_number) FROM fills
           UNION ALL SELECT min(block_number) FROM order_events UNION ALL SELECT min(block_number) FROM batch_updates) AS x",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    // SYNC 7.4: the later of its value and the cut; the higher of its value and the smallest block left
    assert_eq!(
        from_time,
        old_time.max(november.next().start_unix().unwrap())
    );
    assert_eq!(from_block, old_block.max(smallest));
    assert_eq!(result["coverage"][0]["historyFromBlock"], json!(from_block));
    assert_eq!(result["month"], Value::from("2026-11"));
}

/// Spec: SCHEMA 5 ("The month cache": `drop-history-month` removes the month it drops from the writer's cache, so that
/// a replay into that month, as `resync-chain --from-start` makes, creates its partitions again), SYNC 7.4
#[tokio::test]
async fn a_dropped_month_is_forgotten_and_a_replay_creates_it_again() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let (deployment, _, _) = scenario_a(&db).await;
    let executor = older_month(&db, &deployment).await;
    let november = BTreeSet::from([Month {
        year: 2026,
        month: 11,
    }]);
    let held = olobook_indexer::store::Held::new(&db.pool);
    // the writer had ensured November's partitions
    partitions::ensure_cached(&held, &executor.months, &november)
        .await
        .unwrap();
    let run = Run {
        executor: &executor,
        row: claimed(&db, "2026-11").await,
        progress: None,
    };
    drop_month::run(&run).await.unwrap();
    assert!(!attached(&db, "takes_y2026m11").await);
    partitions::ensure_cached(&held, &executor.months, &november)
        .await
        .unwrap();
    for table in partitions::PARTITIONED {
        assert!(
            attached(&db, &format!("{table}_y2026m11")).await,
            "{table}'s partition is created again"
        );
    }
}
