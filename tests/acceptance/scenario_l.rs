//! Scenario L (ACCEPTANCE.md 6): L1, scenarios A to D again, D's five variants included, with every step's block taken
//! by the live mode, the provider's WebSocket anvil's own (no WebSocket proxy); L2, L1's run of scenario A against the
//! reference run, which replays the chain already mined by catch-up rounds alone, block by block.

use alloy_primitives::B256;
use olobook_indexer::fetch::sizer::RangeSizer;
use olobook_indexer::pipeline::batch::Context;
use olobook_indexer::pipeline::first_start::from_start;
use olobook_indexer::pipeline::round::Pipeline;
use olobook_indexer::store::cursor::CursorStatus;
use serde_json::Value;
use std::collections::BTreeMap;
use tokio_util::sync::CancellationToken;

use crate::pipeline::{start_blocks, until_idle, writer_of};
use crate::reads::{config, http, pool};
use crate::scenario_a::scenario_a;
use crate::support::anvil::Fixture;
use crate::support::client::Seen;
use crate::support::pg::TestDb;

/// The value of the series `series` (name and labels as rendered), if it exists.
fn value_of(rendered: &str, series: &str) -> Option<f64> {
    rendered
        .lines()
        .find_map(|line| line.strip_prefix(series)?.trim().parse().ok())
}

/// The reference run of ACCEPTANCE.md 1, in this process, by catch-up rounds over the chain at `url` already mined:
/// the full hash of each block it published.
async fn reference_blocks(fixture: &Fixture, url: &str) -> BTreeMap<u64, B256> {
    let db = TestDb::new().await.unwrap();
    let rpc = pool(vec![http(url)], 1);
    let starts = start_blocks(&fixture.deployment["startBlocks"]);
    let started = from_start(&db.pool, &rpc, config(fixture), &starts)
        .await
        .unwrap();
    let (deployment, publisher) = writer_of(&started, &starts);
    let mut stream = publisher.subscribe();
    let mut pipeline = Pipeline {
        context: Context {
            pool: &db.pool,
            rpc: &rpc,
            deployment: &deployment,
            publisher: &publisher,
            cancel: CancellationToken::new(),
            held: Box::leak(Box::new(olobook_indexer::store::Held::new(&db.pool))),
            months: Box::leak(Box::default()),
            pending: Box::leak(Box::default()),
        },
        sizer: RangeSizer::new(5_000, 100_000),
        status: CursorStatus::Backfill,
        reconcile_in_backfill: false,
        unavailable: false,
        concurrency: 1,
    };
    until_idle(&mut pipeline, started.state).await;
    let mut blocks = BTreeMap::new();
    while let Ok(message) = stream.try_recv() {
        let message: Value = serde_json::from_str(&message).unwrap();
        if message["type"] == "block" {
            let full: B256 = message["fullHash"].as_str().unwrap().parse().unwrap();
            blocks.insert(message["number"].as_u64().unwrap(), full);
        }
    }
    blocks
}

/// Spec: ACCEPTANCE 6 (L1: scenario A again, with every step's block taken by the live mode: its expected
/// results unchanged, every block after the prologue counted as fetched on its own, `fetched`; L2: at every block
/// both applied the reference's full hash, the reference skipping final blocks with no log; at the end, equal state
/// and tables, which scenario A checks), SYNC 10.1, 10.3, 10.4, 9
#[tokio::test]
async fn l1_and_l2_scenario_a_in_the_live_mode() {
    let Some(run) = scenario_a(true).await else {
        return;
    };
    let fixture = Fixture::load();
    let live = value_of(
        &run.metrics,
        "olobook_live_blocks_total{chain=\"31337\",reason=\"fetched\"}",
    );
    assert_eq!(
        live,
        Some(f64::from(u32::try_from(run.head - run.prologue).unwrap()))
    );
    let ours: BTreeMap<u64, B256> = run
        .seen
        .iter()
        .filter_map(|seen| match seen {
            Seen::Block { number, full, .. } => Some((*number, *full)),
            Seen::Loaded { .. }
            | Seen::Rollback { .. }
            | Seen::Mismatch { .. }
            | Seen::Closed(_) => None,
        })
        .collect();
    let reference = reference_blocks(&fixture, &run.anvil.url).await;
    let both: Vec<u64> = reference
        .keys()
        .filter(|number| ours.contains_key(number))
        .copied()
        .collect();
    assert!(both.len() > 10, "{both:?}");
    for number in both {
        assert_eq!(
            ours[&number], reference[&number],
            "the full hash at block {number}"
        );
    }
    drop(run.db);
}

/// Spec: ACCEPTANCE 6 (L1: scenario B again in the live mode: its expected results unchanged; the rollback comes from
/// the rollback handler, a stream subscriber getting `rollback { toBlock: X − 1 }` then `X'`), SYNC 10.5
#[tokio::test]
async fn l1_scenario_b_in_the_live_mode() {
    crate::scenario_b::scenario_b(crate::scenario_b::Variant::B, true).await;
}

/// Spec: ACCEPTANCE 6 (L1: scenario B's B2 again in the live mode: killed between the rollback handler's rollback and
/// `X'`, then restarted: as B), ACCEPTANCE 3; SYNC 4.3, 6.2, 10.5
#[tokio::test]
async fn l1_scenario_b2_in_the_live_mode() {
    crate::scenario_b::scenario_b(crate::scenario_b::Variant::B2, true).await;
}

/// Spec: ACCEPTANCE 6 (L1: scenario B's B3 again in the live mode: stopped after `X`, started once `X'` is final: the
/// cursor's hash check finds `X` replaced), ACCEPTANCE 3; SYNC 4.2, 4.3
#[tokio::test]
async fn l1_scenario_b3_in_the_live_mode() {
    crate::scenario_b::scenario_b(crate::scenario_b::Variant::B3, true).await;
}

/// Spec: ACCEPTANCE 6 (L1: scenario C again in the live mode: a daily export's import and the full replay, its
/// expected results unchanged), SYNC 8, 10.6, 9 (`olobook_live_blocks_total`: every block after the prologue, the live
/// mode's)
#[tokio::test]
async fn l1_scenario_c_in_the_live_mode() {
    crate::scenario_c::scenario_c(true).await;
}

/// Spec: ACCEPTANCE 6 (L1: scenario D again in the live mode: a writer killed between a live commit and its publish,
/// its expected results unchanged; D2 to D5 below), ACCEPTANCE 5 step 2 (P1 stopped in a batch that ends at N > M and
/// holds D1's block: in the live mode M + 1 alone or with M + 2, SYNC 10.6), SYNC 6.2, 6.3, 10.6, 9
/// (`olobook_live_blocks_total`: every block after P1's start, its live mode's)
#[tokio::test]
async fn l1_scenario_d_in_the_live_mode() {
    crate::scenario_d::scenario_d(crate::scenario_d::Variant::D, true).await;
}

/// Spec: ACCEPTANCE 6 (L1: scenario D's D2 again in the live mode: a live commit's COMMIT cut off in flight and landed,
/// its outcome unknown to P1: as D), ACCEPTANCE 5 step 2 (the batch ends at N > M and holds D1's block: in the live
/// mode M + 1 alone or with M + 2, SYNC 10.6); SYNC 6.2, 7.2, 10.6, 9 (`olobook_live_blocks_total`: every block after
/// P1's start, its live mode's)
#[tokio::test]
async fn l1_scenario_d2_in_the_live_mode() {
    crate::scenario_d::scenario_d(crate::scenario_d::Variant::D2, true).await;
}

/// Spec: ACCEPTANCE 6 (L1: scenario D's D3 again in the live mode: a live commit's COMMIT cut off and not landed: P2
/// keeps its state, window and streams and fetches M + 1 .. N itself), ACCEPTANCE 5; SYNC 6.2, 7.3, 10.6, 9
/// (`olobook_live_blocks_total`: every block after P1's start, its live mode's)
#[tokio::test]
async fn l1_scenario_d3_in_the_live_mode() {
    crate::scenario_d::scenario_d(crate::scenario_d::Variant::D3, true).await;
}

/// Spec: ACCEPTANCE 6 (L1: scenario D's D4 again in the live mode: a tail rollback, the rollback handler's, committed
/// and not published: P2 loads at the rollback's target), ACCEPTANCE 5; SYNC 4.3, 7.3, 10.5, 9
/// (`olobook_live_blocks_total`: every block after P1's start, its live mode's)
#[tokio::test]
async fn l1_scenario_d4_in_the_live_mode() {
    crate::scenario_d::scenario_d(crate::scenario_d::Variant::D4, true).await;
}

/// Spec: ACCEPTANCE 6 (L1: scenario D's D5 again in the live mode: a command claimed by P1 and left unfinished is
/// claimed again and finished by P2, the new writer), ACCEPTANCE 5; SYNC 7.4, 10.6, 9 (`olobook_live_blocks_total`:
/// every block after P1's start, its live mode's); STATE 8.2
#[tokio::test]
async fn l1_scenario_d5_in_the_live_mode() {
    crate::scenario_d::scenario_d(crate::scenario_d::Variant::D5, true).await;
}
