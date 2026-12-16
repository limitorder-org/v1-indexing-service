//! Scenario A (ACCEPTANCE.md 2): the writer replays the factory and order lifecycles in full, and its tables and
//! take windows are the expected file's (`expected/A.json`, computed from the specification by `compute.py`); then
//! the invariances, each against a reference run: every batch size (`batch_sizes`), a kill at every applied block
//! boundary followed by a restart (`kills`), and a follower compared with the writer at every block by its full hash.

mod batch_sizes;
mod kills;

use alloy_primitives::B256;
use serde_json::Value;
use std::collections::BTreeMap;

use crate::flip_pending::assert_flip_pending;
use crate::reads::config;
use crate::support::anvil::{Anvil, Fixture, expected as expected_dir};
use crate::support::dump::{self, HISTORY_TABLES, Rows, STATE_TABLES};
use crate::support::expected;
use crate::support::pg::TestDb;
use crate::support::service::{
    self, Options, Process, Stepwise, database_url, scratch, wait_for_cursor, wait_for_finalized,
    wait_for_synced,
};

/// A process's own reads (ACCEPTANCE.md 1, "What 'equal' means"): its balance reads, which neither the hashes nor the
/// snapshot hold, and the block it read each token's metadata at (SYNC.md 5.3).
pub(crate) const READS: [&str; 3] = [
    "book_accounts.balance",
    "book_accounts.read_block",
    "tokens.metadata_block",
];

pub(crate) fn read_expected(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(expected_dir().join(name)).unwrap()).unwrap()
}

/// Scenario A's transactions, one a block, then `finalLag` empty blocks: A20 is final. The head.
pub(crate) async fn replay_a(fixture: &Fixture, chain: &Stepwise<'_>) -> u64 {
    replay_a_checking(fixture, chain, "", &[]).await
}

/// `replay_a`, with each of `checkpoints` (A.json's `flipPending`) checked on the process at `base` once it serves
/// that checkpoint's step.
async fn replay_a_checking(
    fixture: &Fixture,
    chain: &Stepwise<'_>,
    base: &str,
    checkpoints: &[Value],
) -> u64 {
    for label in fixture.params["scenarioA"].as_array().unwrap() {
        let label = label.as_str().unwrap();
        chain.send(fixture.step(label)).await;
        for checkpoint in checkpoints.iter().filter(|c| c["after"] == label) {
            chain.caught_up().await;
            assert_flip_pending(base, fixture, checkpoint).await;
        }
    }
    chain
        .mine(fixture.params["anvil"]["finalLag"].as_u64().unwrap())
        .await;
    chain.anvil.head().await
}

/// Every table of SCHEMA.md 3 and 4.
pub(crate) fn all_tables() -> Vec<&'static str> {
    [&STATE_TABLES[..], &HISTORY_TABLES[..]].concat()
}

/// What a run is compared by: its state's full hash and snapshot encoding (each token's metadata block 0), and its
/// tables but `READS`.
#[derive(Debug, PartialEq)]
pub(crate) struct Outcome {
    pub(crate) block: u64,
    pub(crate) full: B256,
    pub(crate) encoding: Vec<u8>,
    pub(crate) tables: BTreeMap<String, Rows>,
}

/// The outcome the database `db` holds.
pub(crate) async fn outcome(db: &TestDb, fixture: &Fixture) -> Outcome {
    let state = dump::loaded(&db.pool, config(fixture)).await;
    let (full, encoding) = dump::encoded(&db.pool, &state).await;
    let dep = dump::only_dep(&db.pool).await;
    Outcome {
        block: state.book().cursor().block,
        full,
        encoding: dump::without_metadata_blocks(&state, encoding),
        tables: dump::tables(&db.pool, dep, &all_tables(), &READS).await,
    }
}

/// Asserts a run's outcome is the reference's (ACCEPTANCE.md 1, "What 'equal' means").
pub(crate) fn assert_equal(ours: &Outcome, reference: &Outcome, what: &str) {
    assert_eq!(ours.block, reference.block, "{what}: the cursor");
    assert_eq!(ours.full, reference.full, "{what}: the full hash");
    if ours.encoding != reference.encoding {
        let at = ours
            .encoding
            .iter()
            .zip(&reference.encoding)
            .position(|(a, b)| a != b);
        let dir = scratch("encodings");
        std::fs::write(dir.join("ours.bin"), &ours.encoding).unwrap();
        std::fs::write(dir.join("reference.bin"), &reference.encoding).unwrap();
        panic!(
            "{what}: the snapshot encoding differs at byte {at:?} ({} bytes against {}; both in {})",
            ours.encoding.len(),
            reference.encoding.len(),
            dir.display()
        );
    }
    dump::assert_tables_equal(&ours.tables, &reference.tables, what);
}

/// A writer process on `db` run to `head` and stopped (SIGTERM): the reference run of ACCEPTANCE.md 1.
pub(crate) async fn reference(fixture: &Fixture, anvil: &Anvil, head: u64) -> (TestDb, Outcome) {
    let db = TestDb::new().await.unwrap();
    let config = service::config(
        fixture,
        (&anvil.url, &database_url(&db)),
        &Options::default(),
    );
    let dir = scratch(&format!("reference-{}", db.name));
    let mut writer = Process::start(&config, &[], &dir.join("writer.log")).await;
    wait_for_cursor(&db, head).await;
    wait_for_synced(&writer.base, head).await;
    assert!(writer.terminate().await.success(), "the reference stops");
    let outcome = outcome(&db, fixture).await;
    (db, outcome)
}

/// The count of `olobook_reconcile_total` for `account` and `outcome`.
fn reconciled(metrics: &str, (account, outcome): (&str, &str)) -> u64 {
    metrics
        .lines()
        .filter(|l| l.starts_with("olobook_reconcile_total{"))
        .filter(|l| {
            l.contains(&format!("account=\"{account}\""))
                && l.contains(&format!("outcome=\"{outcome}\""))
        })
        .map(|l| l.rsplit(' ').next().unwrap().parse::<u64>().unwrap())
        .sum()
}

/// SYNC.md 5.4 on a run live from the prologue's end: each account's count of every outcome is the expected file's
/// (`reconciliation`, compute.py): ok at every touch of a checked pair after its first, skipped_unread at its first,
/// nothing else.
pub(crate) fn assert_reconciled(metrics: &str, expected: &Value) {
    for account in ["clone", "router"] {
        for outcome in [
            "ok",
            "skipped_unread",
            "mismatch",
            "skipped_unknown",
            "skipped_unexpected",
        ] {
            assert_eq!(
                reconciled(metrics, (account, outcome)),
                expected[account][outcome].as_u64().unwrap(),
                "{account} {outcome}: {metrics}"
            );
        }
    }
}

/// Spec: ACCEPTANCE 2 (the prologue, position p, batch index 0, order_events, router, broker, pair P, versions, TAKE
/// ops, kept orders, crossing, saved vs taking, A20's split: every row of every table and each take window as A.json
/// computes them; no anomaly row; flip-pending: A.json's checkpoints on the live writer, see `assert_flip_pending`,
/// the owner's Orders' `pair` and its pairs read (API 6.7) with them; reconciliation: see `assert_reconciled`), 1 (every column a file leaves out is
/// one of its listed exclusions; the run equals the reference run); ALGORITHMS 7.2, 7.3, 11.4, 11.5; API 3.1, 6.1, 6.2,
/// 6.7; EVENTS 5.6
/// ("Pairs and legs"); SYNC 5.4; SCHEMA 3, 4; STATE 4.1, 9.2; CONFIG 4 (verify_every_blocks 0 is off)
#[tokio::test]
async fn scenario_a_ends_with_the_expected_rows() {
    scenario_a(false).await;
}

/// What a run of scenario A leaves for scenario L (ACCEPTANCE.md 6): its database, the head, the prologue's last
/// block, the writer's metrics at the end, and what a stream subscriber from the prologue on saw.
pub(crate) struct RunA {
    pub(crate) db: TestDb,
    pub(crate) anvil: Anvil,
    pub(crate) head: u64,
    pub(crate) prologue: u64,
    pub(crate) metrics: String,
    pub(crate) seen: Vec<crate::support::client::Seen>,
}

/// Scenario A on a writer process, its provider's WebSocket anvil's own with `ws` (ACCEPTANCE.md 6, L1), checked
/// against A.json and the reference run; none when anvil or PostgreSQL is missing.
pub(crate) async fn scenario_a(ws: bool) -> Option<RunA> {
    let fixture = Fixture::load();
    let anvil = Anvil::start(&fixture).await?;
    let db = TestDb::new().await?;
    let dir = scratch("scenario-a");
    let options = Options {
        metrics: true,
        ws: ws.then(|| anvil.ws_url()),
        ..Options::default()
    };
    let process = service::config(&fixture, (&anvil.url, &database_url(&db)), &options);
    let mut writer = Process::start(&process, &[], &dir.join("writer.log")).await;
    // live from the prologue on: every step's block is a batch with balance reads (SYNC.md 5.1, 5.4)
    let prologue = anvil.head().await;
    wait_for_synced(&writer.base, prologue).await;
    let client = crate::support::client::Client::start(&writer.base, config(&fixture));
    client.until_at(prologue).await;
    let a = read_expected("A.json");
    let checkpoints = a["flipPending"]["checkpoints"].as_array().unwrap();
    let chain = Stepwise::new(&anvil, &[&writer.base]);
    let head = replay_a_checking(&fixture, &chain, &writer.base, checkpoints).await;
    wait_for_cursor(&db, head).await;
    wait_for_synced(&writer.base, head).await;
    wait_for_finalized(&writer.base, anvil.finalized().await).await;
    client.until_at(head).await;
    if ws {
        // ACCEPTANCE.md 6, L1: every block after the prologue, the live mode's; counted a moment after its publish
        service::until_live_blocks(process.metrics.as_deref(), head - prologue).await;
    }
    let metrics = reqwest::get(process.metrics.as_deref().unwrap())
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(writer.terminate().await.success());
    assert_reconciled(&metrics, &a["reconciliation"]);
    // verify_every_blocks = 0: the verification is off (CONFIG.md 4)
    assert!(
        service::logged(
            &writer.log(),
            "verification: the state agrees with the chain"
        )
        .is_empty(),
        "no verification pass"
    );
    let names = expected::names(&fixture.deployment);
    let dep = dump::only_dep(&db.pool).await;
    let tables = dump::tables(&db.pool, dep, &all_tables(), &[]).await;
    expected::assert_tables(&a, &tables, &names, "scenario A");
    // what A.json leaves out: a replay from the start has no seeds or carries, A sets no pair default, and a clean run
    // has no mismatch
    for empty in [
        "pair_defaults",
        "take_window_seeds",
        "mismatch_carry",
        "account_mismatches",
    ] {
        assert!(tables[empty].is_empty(), "{empty}: {:?}", tables[empty]);
    }
    let state = dump::loaded(&db.pool, config(&fixture)).await;
    expected::assert_windows(&a, &state, "scenario A");
    // the prologue registered every token, and the writer's first round had the prologue's last block for its head:
    // each token's metadata was read there (SYNC.md 5.3)
    let start = i64::try_from(fixture.prologue_last_block()).unwrap();
    for (token, _, metadata) in dump::metadata_blocks(&db.pool).await {
        assert_eq!(metadata, start, "token {token}'s metadata block");
    }
    // and the run equals the reference run (ACCEPTANCE.md 1, "The reference")
    let (_reference_db, reference) = reference(&fixture, &anvil, head).await;
    assert_equal(
        &outcome(&db, &fixture).await,
        &reference,
        "scenario A against the reference",
    );
    Some(RunA {
        db,
        anvil,
        head,
        prologue,
        metrics,
        seen: client.seen(),
    })
}

/// The full hash of the snapshot the process at `base` serves.
pub(crate) async fn served_full_hash(base: &str) -> String {
    let response = reqwest::get(format!("{base}/v1/31337/snapshot"))
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), 200, "{base} serves a snapshot");
    response.headers()["x-olobook-full-hash"]
        .to_str()
        .unwrap()
        .to_owned()
}

/// Spec: ACCEPTANCE 2 (Invariances: a follower that follows the writer, compared at every block by its full hash), 1;
/// SYNC 7.5; API 4.1, 4.3
#[tokio::test]
async fn a_follower_matches_the_writer_at_every_block() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let Some(db) = TestDb::new().await else {
        return;
    };
    let dir = scratch("follower-every-block");
    let url = database_url(&db);
    let writer_config = service::config(&fixture, (&anvil.url, &url), &Options::default());
    let writer = Process::start(&writer_config, &[], &dir.join("writer.log")).await;
    let start = anvil.head().await;
    wait_for_synced(&writer.base, start).await;
    let follower_config = service::config(&fixture, (&anvil.url, &url), &Options::default());
    let follower = Process::start(&follower_config, &[], &dir.join("follower.log")).await;
    wait_for_synced(&follower.base, start).await;
    let lag = fixture.params["anvil"]["finalLag"].as_u64().unwrap();
    let labels = fixture.params["scenarioA"].as_array().unwrap();
    let mut compared = 0;
    for step in labels.iter().map(Some).chain((0..lag).map(|_| None)) {
        match step {
            Some(label) => {
                anvil.send(fixture.step(label.as_str().unwrap())).await;
            }
            None => anvil.mine(1).await,
        }
        let block = anvil.head().await;
        wait_for_synced(&writer.base, block).await;
        wait_for_synced(&follower.base, block).await;
        assert_eq!(
            served_full_hash(&follower.base).await,
            served_full_hash(&writer.base).await,
            "block {block}"
        );
        compared += 1;
    }
    assert_eq!(compared, labels.len() + usize::try_from(lag).unwrap());
}
