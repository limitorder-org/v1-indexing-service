//! Scenario B (ACCEPTANCE.md 3): a reused position, a reorg, a restart. A writer process applies block `X` in the tail;
//! `anvil_reorg` replaces it with `X'`. B: the writer rolls back, applies `X'` (a subscriber sees `rollback`, then
//! `X'`) and is killed (SIGKILL). B2: it is killed between the rollback's commit and `X'`'s (the fault
//! `after_commit_before_publish`, armed once `X` is published). B3: it stops after `X`, and starts again only once
//! `X'` is final. Each restarted run equals the reference run (a fresh replay of the chain, which never saw `X`) and
//! the expected file `B.json`.

use serde_json::Value;
use std::time::Duration;

use crate::pipeline::chain_up_to_x;
use crate::reads::config;
use crate::scenario_a::{all_tables, assert_equal, outcome, read_expected, reference};
use crate::support::anvil::{Anvil, Fixture};
use crate::support::client::{Client, Seen};
use crate::support::dump;
use crate::support::expected;
use crate::support::pg::TestDb;
use crate::support::service::{
    self, Options, Process, Stepwise, aborted, database_url, get, scratch, wait_for_cursor,
    wait_for_finalized, wait_for_synced,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Variant {
    B,
    B2,
    B3,
}

/// The generation the process at `base` serves.
pub(crate) async fn generation(base: &str) -> i64 {
    let response = reqwest::get(format!("{base}/v1/31337/snapshot"))
        .await
        .unwrap();
    response.headers()["x-olobook-generation"]
        .to_str()
        .unwrap()
        .parse()
        .unwrap()
}

/// `/events` after a block the process's chain does not have answers `410 reload_snapshot` (API.md 4.2).
pub(crate) async fn assert_reload(base: &str, (block, hash, generation): (u64, &str, i64)) {
    let (status, body) = get(&format!(
        "{base}/v1/31337/events?after={block}&hash={hash}&generation={generation}"
    ))
    .await;
    assert_eq!(
        (status, body.pointer("/error/code").and_then(Value::as_str)),
        (410, Some("reload_snapshot")),
        "/events after {block} {hash}: {body}"
    );
}

/// What the first process does from the reorg on, by variant; its fault environment set at its start.
async fn reorg_and_stop(
    variant: Variant,
    (fixture, anvil): (&Fixture, &Anvil),
    (writer, armed, client): (&mut Process, &std::path::Path, &Client),
    (x, orphan, generation): (u64, &str, i64),
) {
    let replacement = fixture.step("BX2.place");
    match variant {
        Variant::B => {
            anvil.reorg(1, &[replacement]).await;
            // the rollback, then X' (API.md 4.3), while the process runs: block X again, its book hash not X's (the
            // state the run ends with is the reference's, which pipeline.rs checks against the chain at X')
            let orphan_book = (client.seen().iter().rev())
                .find_map(|s| match s {
                    Seen::Block { number, book, .. } if *number == x => Some(*book),
                    _ => None,
                })
                .expect("X's message before the reorg");
            client
                .until("the rollback and X'", |seen| {
                    let after: Vec<&Seen> = seen
                        .iter()
                        .skip_while(|s| !matches!(s, Seen::Rollback { .. }))
                        .collect();
                    matches!(after.as_slice(), [Seen::Rollback { to }, Seen::Block { number, book, .. }, ..]
                        if *to == x - 1 && *number == x && *book != orphan_book)
                })
                .await;
            assert_reload(&writer.base, (x, orphan, generation)).await;
            writer.kill();
        }
        Variant::B2 => {
            std::fs::write(armed, b"").unwrap();
            anvil.reorg(1, &[replacement]).await;
            let status = writer
                .exited(Duration::from_secs(60))
                .await
                .expect("killed at the rollback's commit");
            assert!(aborted(status), "{status}");
        }
        Variant::B3 => {
            assert!(writer.terminate().await.success());
            anvil.reorg(1, &[replacement]).await;
            // X' final and X below the chain's Fz: the restart's first round finds X replaced by the cursor hash check
            // of SYNC.md 4.2, whatever X is relative to Fz
            anvil
                .mine(fixture.params["anvil"]["finalLag"].as_u64().unwrap() + 1)
                .await;
            let finalized = anvil.finalized().await;
            assert!(finalized > x, "X ({x}) below the chain's Fz ({finalized})");
        }
    }
}

/// Scenario B's `variant`, its provider's WebSocket anvil's own with `ws` (ACCEPTANCE.md 6, L1).
pub(crate) async fn scenario_b(variant: Variant, ws: bool) {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let Some(db) = TestDb::new().await else {
        return;
    };
    let dir = scratch(&format!("scenario-{variant:?}"));
    let url = database_url(&db);
    let armed = dir.join("armed");
    let armed_text = armed.display().to_string();
    let fault: &[(&str, &str)] = match variant {
        Variant::B2 => &[
            ("OLOBOOK_FAULT", "after_commit_before_publish"),
            ("OLOBOOK_FAULT_ARMED", &armed_text),
        ],
        Variant::B | Variant::B3 => &[],
    };
    let options = Options {
        ws: ws.then(|| anvil.ws_url()),
        ..Options::default()
    };
    let first = service::config(&fixture, (&anvil.url, &url), &options);
    let mut writer = Process::start(&first, fault, &dir.join("first.log")).await;
    wait_for_synced(&writer.base, anvil.head().await).await;
    // a subscriber from before X: X is in its journal, so it can apply the rollback
    let client = Client::start(&writer.base, config(&fixture));
    client.until_at(anvil.head().await).await;
    let x = chain_up_to_x(&fixture, &Stepwise::new(&anvil, &[&writer.base])).await;
    wait_for_cursor(&db, x).await;
    wait_for_synced(&writer.base, x).await;
    let orphan = anvil.block(x).await["hash"].as_str().unwrap().to_owned();
    let generation = generation(&writer.base).await;
    client.until_at(x).await;
    reorg_and_stop(
        variant,
        (&fixture, &anvil),
        (&mut writer, &armed, &client),
        (x, &orphan, generation),
    )
    .await;
    if ws && variant == Variant::B {
        // ACCEPTANCE.md 6, L1: in the live mode the rollback comes from the rollback handler (SYNC.md 10.5)
        assert_eq!(
            service::logged(&writer.log(), "rolled back by the rollback handler").len(),
            1
        );
    }
    if variant == Variant::B2 {
        let at: i64 = sqlx::query_scalar("SELECT block_number FROM chain_cursor")
            .fetch_one(&db.pool)
            .await
            .unwrap();
        assert_eq!(at, i64::try_from(x - 1).unwrap(), "the rollback committed");
    }

    let second = service::config(&fixture, (&anvil.url, &url), &options);
    let mut restarted = Process::start(&second, &[], &dir.join("second.log")).await;
    let head = anvil.head().await;
    wait_for_cursor(&db, head).await;
    wait_for_synced(&restarted.base, head).await;
    wait_for_finalized(&restarted.base, anvil.finalized().await).await;
    // the same deployment: X is gone from the chain it serves, not from another generation (API.md 4.2)
    assert_eq!(
        self::generation(&restarted.base).await,
        generation,
        "the generation kept"
    );
    assert_reload(&restarted.base, (x, &orphan, generation)).await;
    assert!(restarted.terminate().await.success());
    check_against_reference_and_file(&fixture, &anvil, &db, head).await;
}

/// The run equals the reference run, and its rows and take windows are B.json's (ACCEPTANCE.md 3, Expected).
async fn check_against_reference_and_file(
    fixture: &Fixture,
    anvil: &Anvil,
    db: &TestDb,
    head: u64,
) {
    let ours = outcome(db, fixture).await;
    let (_reference_db, theirs) = reference(fixture, anvil, head).await;
    assert_equal(&ours, &theirs, "scenario B against its reference");
    let b = read_expected("B.json");
    let dep = dump::only_dep(&db.pool).await;
    let tables = dump::tables(&db.pool, dep, &all_tables(), &[]).await;
    let names = expected::names(&fixture.deployment);
    expected::assert_tables(&b, &tables, &names, "scenario B");
    let state = dump::loaded(&db.pool, config(fixture)).await;
    expected::assert_windows(&b, &state, "scenario B");
}

/// Spec: ACCEPTANCE 3 (B: the rollback, then X', to a subscriber; killed after X''s commit and restarted; records,
/// history, take window and state the reference's and B.json's; /events after X answers 410 before and after the
/// restart); SYNC 4.2, 4.3; API 4.2, 4.3; SCHEMA 6
#[tokio::test]
async fn scenario_b_rolls_back_x_and_restarts_after_x_prime() {
    scenario_b(Variant::B, false).await;
}

/// Spec: ACCEPTANCE 3 (B2: killed between the rollback's commit and X''s, then restarted: as B); SYNC 4.3, 6.2
#[tokio::test]
async fn scenario_b2_is_killed_between_the_rollback_and_x_prime() {
    scenario_b(Variant::B2, false).await;
}

/// Spec: ACCEPTANCE 3 (B3: stopped after X, started once X' is final: the cursor's hash check finds X replaced
/// though X > Fz no longer holds); SYNC 4.2, 4.3
#[tokio::test]
async fn scenario_b3_finds_x_replaced_below_the_finalized_block() {
    scenario_b(Variant::B3, false).await;
}
