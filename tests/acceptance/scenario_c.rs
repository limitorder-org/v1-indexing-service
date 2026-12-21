//! Scenario C (ACCEPTANCE.md 4): writer `P_A` replays scenario A's chain and its daily export runs at a final block
//! `S` after A20, once the chain's block time passes `snapshots.export.at` (the local store and key of the
//! `fault-injection` build). Writer `P_B`, on an empty database, imports that snapshot, is killed by `after_import`
//! right after the import's transaction and started again. Both run on to the same block `H > S`, live; they hold the
//! same state and state tables, and differ only where STATE.md 8.6 says.

use alloy_primitives::U256;
use serde_json::{Value, json};
use std::path::Path;
use std::time::Duration;

use crate::reads::config;
use crate::scenario_a::{read_expected, replay_a};
use crate::support::anvil::{Anvil, Fixture, quantity};
use crate::support::dump::{self, HISTORY_TABLES, Rows, STATE_TABLES};
use crate::support::expected;
use crate::support::pg::TestDb;
use crate::support::service::{
    self, Options, Process, Stepwise, aborted, database_url, events_after, get, logged, scratch,
    serve_files, store_and_key, wait_for_cursor, wait_for_finalized, wait_for_synced, wait_logged,
};

/// The daily export's time (CONFIG.md `snapshots.export.at`): after the time of day of scenario A's blocks, so the
/// export that names `S` is the one after the chain's time passes it.
const AT: &str = "09:00Z";
const AT_SECS: u64 = 9 * 3_600;
const DAY: u64 = 86_400;

/// The tables P_A and P_B hold alike at H (ACCEPTANCE.md 4: every state table but the seeds and carries, and
/// `wallet_hourly`).
fn equal_tables() -> Vec<&'static str> {
    STATE_TABLES
        .iter()
        .copied()
        .filter(|t| !["take_window_seeds", "mismatch_carry"].contains(t))
        .chain(["wallet_hourly"])
        .collect()
}

/// The stack's manifest in the local store, once it names a block at or after `time`. A block is mined every second
/// meanwhile: a commit that finds the day due while an export still runs leaves it to the next commit (STATE.md 8.2).
async fn manifest_after(anvil: &Anvil, store: &Path, (book, time): (&str, u64)) -> Value {
    let path = store.join(format!("31337/{book}/stacks/s1/latest.json"));
    for poll in 1..=1_200 {
        if let Ok(text) = std::fs::read_to_string(&path) {
            let manifest: Value = serde_json::from_str(&text).unwrap();
            if manifest["blockTime"].as_u64().unwrap() >= time {
                return manifest;
            }
        }
        if poll % 20 == 0 {
            anvil.mine(1).await;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("no manifest of a block at or after {time}");
}

/// Moves the chain's time past the next export time and mines until a block after it is final: the time of the
/// export (ACCEPTANCE.md 4, step 1).
async fn pass_export_time(fixture: &Fixture, anvil: &Anvil) -> u64 {
    let head = anvil.block(anvil.head().await).await;
    let now = u64::from_str_radix(
        head["timestamp"].as_str().unwrap().trim_start_matches("0x"),
        16,
    )
    .unwrap();
    let mut at = now / DAY * DAY + AT_SECS;
    if at <= now {
        at += DAY;
    }
    let _: Value = anvil
        .call("evm_setNextBlockTimestamp", json!([at + 1]))
        .await;
    anvil
        .mine(fixture.params["anvil"]["finalLag"].as_u64().unwrap() + 1)
        .await;
    at
}

/// P_A: the replay from the start, with the daily export; the manifest it wrote at S, and its metrics' URL.
async fn writer_a(
    fixture: &Fixture,
    anvil: &Anvil,
    (db, dir, ws): (&TestDb, &Path, bool),
) -> (Process, Value, String, u64) {
    let options = Options {
        ws: ws.then(|| anvil.ws_url()),
        export: Some((dir.to_owned(), AT.to_owned())),
        metrics: true,
        ..Options::default()
    };
    let config = service::config(fixture, (&anvil.url, &database_url(db)), &options);
    let writer = Process::start(&config, &[], &dir.join("a.log")).await;
    // the prologue, which catch-up rounds take; every block after it, the live mode
    let prologue = anvil.head().await;
    let head = replay_a(fixture, &Stepwise::new(anvil, &[&writer.base])).await;
    wait_for_cursor(db, head).await;
    let at = pass_export_time(fixture, anvil).await;
    let book = fixture.deployment["book"].as_str().unwrap();
    let manifest = manifest_after(anvil, &dir.join("store"), (book, at)).await;
    let last_step = crate::scenario_a::read_expected("A.json")["blocks"]["A20"]["block"]
        .as_u64()
        .unwrap();
    assert!(
        manifest["block"].as_u64().unwrap() > last_step,
        "S is after A20"
    );
    let metrics = writer.metrics.clone().unwrap();
    (writer, manifest, metrics, prologue)
}

/// P_B's database right after the import (its process killed there): the state is P_A's export at S, its full hash
/// the manifest's and its encoding the exported object's (ACCEPTANCE.md 4, "After the restart, before syncing on").
async fn check_imported(fixture: &Fixture, db: &TestDb, (store, manifest): (&Path, &Value)) {
    let object = std::fs::read(store.join(manifest["object"].as_str().unwrap())).unwrap();
    let exported = zstd::stream::decode_all(&object[..]).unwrap();
    let (full, encoding) = dump::state_of(&db.pool, config(fixture)).await;
    assert_eq!(
        format!("{full:#x}"),
        manifest["stateHash"].as_str().unwrap(),
        "the imported state's full hash is the manifest's"
    );
    assert!(
        encoding == exported,
        "the imported state's encoding is the exported object's"
    );
}

/// P_B: imports P_A's manifest, killed by `after_import`, then started again; it logs the full hash it loaded.
async fn writer_b(
    fixture: &Fixture,
    anvil: &Anvil,
    (db, dir, pem, ws): (&TestDb, &Path, &str, bool),
    manifest: &Value,
) -> Process {
    let files = serve_files(dir.join("store")).await;
    let book = fixture.deployment["book"].as_str().unwrap();
    let options = Options {
        import: Some((
            format!("{files}/31337/{book}/stacks/s1/latest.json"),
            pem.to_owned(),
        )),
        ws: ws.then(|| anvil.ws_url()),
        ..Options::default()
    };
    let url = database_url(db);
    let config = service::config(fixture, (&anvil.url, &url), &options);
    let mut first = Process::start(
        &config,
        &[("OLOBOOK_FAULT", "after_import")],
        &dir.join("b1.log"),
    )
    .await;
    let status = first
        .exited(Duration::from_secs(120))
        .await
        .expect("killed after the import");
    assert!(aborted(status), "{status}");
    // SYNC.md 9: the import's log line has its chain and its block
    let imported: Vec<(Value, Value)> = logged(&first.log(), "deployment imported")
        .iter()
        .map(|line| {
            (
                line["fields"]["chain"].clone(),
                line["fields"]["block"].clone(),
            )
        })
        .collect();
    assert_eq!(imported, [(json!(31_337), manifest["block"].clone())]);
    check_imported(fixture, db, (&dir.join("store"), manifest)).await;
    let config = service::config(fixture, (&anvil.url, &url), &options);
    let mut second = Process::start(&config, &[], &dir.join("b2.log")).await;
    let loaded = wait_logged(&mut second, "state loaded").await;
    let full = loaded
        .pointer("/fields/full_hash")
        .and_then(Value::as_str)
        .expect("the load's log line");
    assert_eq!(
        format!("{:#066x}", U256::from_str_radix(full, 10).unwrap()),
        manifest["stateHash"].as_str().unwrap(),
        "the full hash P_B loaded at its restart"
    );
    second
}

/// Each take of `state`'s windows, and each window's `before`, as `take_window_seeds` rows.
fn seeds_of(state: &olobook_core::state::DeploymentState) -> Rows {
    let mut rows: Rows = Vec::new();
    for (market, window) in state.book().windows() {
        for take in window.takes.iter().chain(window.before.as_ref()) {
            let row = json!({
                "market_id": market.0,
                "block_number": take.ordinal.block,
                "log_index": take.ordinal.log_index,
                "block_time": take.time,
                "version": take.version.0,
                "is_buy": take.is_buy,
                "base": take.base.to_string(),
                "quote": take.quote.to_string(),
                "fee": take.fee.to_string(),
                "first_tick": take.first_tick.0,
                "last_tick": take.last_tick.0,
            });
            rows.push(row.as_object().unwrap().clone());
        }
    }
    rows.sort_by_cached_key(|row| serde_json::to_string(row).unwrap());
    rows
}

/// Drops the rows of the records a later incarnation of their position or index replaced at or before `s`: a
/// snapshot holds the latest record of each only, and closed orders' rows are history (STATE.md 8.6; ACCEPTANCE.md 4).
fn replaced_by_s(rows: &mut Rows, group: &[&str], s: u64) {
    let key = |row: &serde_json::Map<String, Value>| -> Vec<Value> {
        group.iter().map(|c| row[*c].clone()).collect()
    };
    let latest: std::collections::BTreeMap<String, u64> = rows
        .iter()
        .filter(|row| row["created_block"].as_u64().unwrap() <= s)
        .fold(std::collections::BTreeMap::new(), |mut latest, row| {
            let incarnation = row["incarnation"].as_u64().unwrap();
            let entry = latest
                .entry(serde_json::to_string(&key(row)).unwrap())
                .or_insert(0);
            *entry = (*entry).max(incarnation);
            latest
        });
    rows.retain(|row| {
        let at_s = latest.get(&serde_json::to_string(&key(row)).unwrap());
        at_s.is_none_or(|latest| row["incarnation"].as_u64().unwrap() >= *latest)
    });
}

/// The tables at H (ACCEPTANCE.md 4, "At H, equal" and "different by design").
async fn check_tables(
    (fixture, anvil): (&Fixture, &Anvil),
    (a, b): (&TestDb, &TestDb),
    manifest: &Value,
) {
    let s = manifest["block"].as_u64().unwrap();
    let (dep_a, dep_b) = (dump::only_dep(&a.pool).await, dump::only_dep(&b.pool).await);
    let except = ["book_accounts.read_block"];
    let ours = dump::tables(&b.pool, dep_b, &equal_tables(), &except).await;
    let mut theirs = dump::tables(&a.pool, dep_a, &equal_tables(), &except).await;
    for (table, group) in [
        ("pool_orders", &["market_id", "version", "pos"][..]),
        (
            "batch_orders",
            &["market_id", "version", "maker", "slot", "idx"][..],
        ),
    ] {
        replaced_by_s(theirs.get_mut(table).unwrap(), group, s);
    }
    dump::assert_tables_equal(&ours, &theirs, "P_B's state tables against P_A's");
    let history: Vec<&str> = HISTORY_TABLES
        .iter()
        .copied()
        .filter(|t| *t != "wallet_hourly")
        .collect();
    let ours = dump::tables(&b.pool, dep_b, &history, &[]).await;
    let mut theirs = dump::tables(&a.pool, dep_a, &history, &[]).await;
    for rows in theirs.values_mut() {
        rows.retain(|row| row["block_number"].as_u64().unwrap() > s);
    }
    dump::assert_tables_equal(&ours, &theirs, "P_B's history: P_A's above S");
    // C2's take and its fill: C1's Placed writes no history row (EVENTS.md 4.6), a Take its take and fills (4.11)
    for table in ["takes", "fills"] {
        assert!(
            !ours[table].is_empty(),
            "C1 and C2 give {table} rows after S"
        );
    }
    let carries = ["take_window_seeds", "mismatch_carry"];
    let at_a = dump::tables(&a.pool, dep_a, &carries, &[]).await;
    assert!(
        at_a.values().all(Vec::is_empty),
        "P_A replayed from the start: {at_a:?}"
    );
    let at_b = dump::tables(&b.pool, dep_b, &carries, &[]).await;
    // P_A's windows at S, as the reference run holds them there (not as the object P_B imported says)
    let at_s = crate::pipeline::reference_state_at(fixture, anvil, s).await;
    assert_eq!(
        at_b["take_window_seeds"],
        seeds_of(&at_s),
        "the seeds: P_A's windows at S"
    );
    let c = read_expected("C.json");
    let names = expected::names(&fixture.deployment);
    expected::assert_table(
        "mismatch_carry",
        &c["mismatchCarry"],
        &at_b["mismatch_carry"],
        &names,
        "P_B",
    );
}

/// `deployments.history_from_block`, `_time` and `imported_block` (SCHEMA.md 2.1; ACCEPTANCE.md 4).
async fn history_from(db: &TestDb) -> (i64, i64, Option<i64>) {
    sqlx::query_as(
        "SELECT history_from_block, extract(epoch FROM history_from_time)::bigint, imported_block FROM deployments",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap()
}

/// `value` without any `cursor` field, at every depth (a take's embedded fills carry their own).
fn without_cursors(value: &mut Value) {
    match value {
        Value::Object(object) => {
            object.remove("cursor");
            object.values_mut().for_each(without_cursors);
        }
        Value::Array(items) => items.iter_mut().for_each(without_cursors),
        _ => {}
    }
}

/// The items of a list of one page, its key `items`, without their cursors, nested ones included (a cursor carries its
/// deployment's generation, API.md 1.6, and the two deployments have their own).
async fn all_items(url: &str, items: &str) -> Vec<Value> {
    let (status, body) = get(url).await;
    assert_eq!(status, 200, "{url}: {body}");
    assert!(body["next"].is_null(), "{url}: one page");
    let mut items = body[items].as_array().unwrap().clone();
    items.iter_mut().for_each(without_cursors);
    items
}

/// P_B's events window begins at its first published block, S + 1 (STATE.md 4.2: a start begins it empty): `/events`
/// resumes from S with every block to H, and a block before S is not in it.
async fn check_window(anvil: &Anvil, base: &str, (s, h): (u64, u64)) {
    let generation = crate::scenario_b::generation(base).await;
    let hash = |block: u64| async move {
        anvil.block(block).await["hash"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let (status, blocks) = events_after(base, (s, &hash(s).await, generation)).await;
    assert_eq!(status, 200, "/events after S");
    assert_eq!(
        blocks,
        (s + 1..=h).collect::<Vec<u64>>(),
        "the window from S + 1"
    );
    crate::scenario_b::assert_reload(base, (s - 1, &hash(s - 1).await, generation)).await;
}

/// The API at H (ACCEPTANCE.md 4, "API at H").
async fn check_api(fixture: &Fixture, (a, b): (&str, &str), (s, s_time): (u64, u64)) {
    let (_, takes) = get(&format!("{b}/v1/31337/takes")).await;
    assert_eq!(
        takes["meta"]["historyFrom"],
        json!({ "block": s + 1, "time": s_time })
    );
    assert_eq!(takes["meta"]["historyComplete"], false);
    let w1 = fixture.deployment["actors"]["W1"].as_str().unwrap();
    for (path, items) in [
        ("takes", "takes"),
        ("fills", "fills"),
        ("batch-updates", "calls"),
        (&format!("accounts/{w1}/history")[..], "rows"),
    ] {
        let ours = all_items(&format!("{b}/v1/31337/{path}"), items).await;
        let theirs: Vec<Value> = all_items(&format!("{a}/v1/31337/{path}"), items)
            .await
            .into_iter()
            .filter(|item| item["block"].as_u64().unwrap() > s)
            .collect();
        assert_eq!(ours, theirs, "{path}: P_A's rows after S");
        if items != "calls" {
            assert!(!ours.is_empty(), "{path}: C1 and C2 give rows after S");
        }
    }
    let clone = fixture.deployment["clone"].as_str().unwrap();
    let (_, ours) = get(&format!("{b}/v1/31337/hostings/{clone}")).await;
    let (_, theirs) = get(&format!("{a}/v1/31337/hostings/{clone}")).await;
    let (ours, theirs) = (&ours["hosting"], &theirs["hosting"]);
    for field in ["flips", "roundTrips", "deposited", "withdrawn"] {
        assert_eq!(ours[field], theirs[field], "hosting {field}");
    }
    let c = read_expected("C.json");
    assert_eq!(ours["flips"], c["hosting"]["flips"]);
    assert_eq!(ours["roundTrips"], c["hosting"]["roundTrips"]);
    // H is less than a day after S: P_B's 24-hour numbers are uncovered (ALGORITHMS.md 1.5), P_A's are not
    let (_, ours) = get(&format!("{b}/v1/31337/accounts/{w1}/rebates?market=3")).await;
    let (_, theirs) = get(&format!("{a}/v1/31337/accounts/{w1}/rebates?market=3")).await;
    assert_eq!(
        (
            &ours["covered24h"],
            &ours["uncoveredReason"],
            &ours["rebate24h"]
        ),
        (&json!(false), &json!("history_incomplete"), &Value::Null),
        "P_B: {ours}"
    );
    assert_eq!(
        (&theirs["covered24h"], &theirs["uncoveredReason"]),
        (&json!(true), &Value::Null),
        "P_A: {theirs}"
    );
    // a sum over every order record is unknown for an imported deployment; what is owed now is state (ALGORITHMS.md 6)
    assert!(ours["lifetime"]["paid"].is_null(), "P_B: {ours}");
    assert!(theirs["lifetime"]["paid"].is_string(), "P_A: {theirs}");
    assert_eq!(
        ours["lifetime"]["unclaimed"],
        theirs["lifetime"]["unclaimed"]
    );
    assert!(ours["lifetime"]["unclaimed"].is_string());
}

/// Spec: ACCEPTANCE 4 (after the restart: P_B's full hash the manifest's, its state P_A's export at S, read from its
/// log and database; at H: the state and every state table equal, book_accounts but read_block; history, seeds,
/// carries, history_from and imported_block as the table says; the API's historyFrom, lists, Hosting numbers, 24-hour
/// numbers and rebates lifetime); STATE 8.2, 8.3, 8.6; SCHEMA 2.1, 3.10; ALGORITHMS 1.5, 6; API 6.4; SYNC 9
/// (the import's log line has its `chain` and its `block`)
#[tokio::test]
async fn scenario_c_imports_a_daily_export_and_matches_the_full_replay() {
    scenario_c(false).await;
}

/// Scenario C, its providers' WebSocket anvil's own with `ws` (ACCEPTANCE.md 6, L1).
pub(crate) async fn scenario_c(ws: bool) {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let (Some(db_a), Some(db_b)) = (TestDb::new().await, TestDb::new().await) else {
        return;
    };
    let dir = scratch("scenario-c");
    let pem = store_and_key(&dir, 7);
    let (mut a, manifest, metrics, prologue) = writer_a(&fixture, &anvil, (&db_a, &dir, ws)).await;
    let mut b = writer_b(&fixture, &anvil, (&db_b, &dir, &pem, ws), &manifest).await;
    // S's time is the chain's, and the manifest says it
    let s = manifest["block"].as_u64().unwrap();
    let s_time = quantity(anvil.block(s).await["timestamp"].as_str().unwrap());
    assert_eq!(
        manifest["blockTime"].as_u64(),
        Some(s_time),
        "the manifest's blockTime is S's"
    );
    // on to H: a periphery log after S, then C1 and C2 (an ask, and a take of all of it through the router), then until
    // they are final
    let chain = Stepwise::new(&anvil, &[&a.base, &b.base]);
    chain.send(fixture.step("D1")).await;
    for label in fixture.params["scenarioC"].as_array().unwrap() {
        chain.send(fixture.step(label.as_str().unwrap())).await;
    }
    chain
        .mine(fixture.params["anvil"]["finalLag"].as_u64().unwrap())
        .await;
    let h = anvil.head().await;
    for (db, process) in [(&db_a, &a), (&db_b, &b)] {
        wait_for_cursor(db, h).await;
        wait_for_synced(&process.base, h).await;
        wait_for_finalized(&process.base, anvil.finalized().await).await;
    }
    check_api(&fixture, (&a.base, &b.base), (s, s_time)).await;
    check_window(&anvil, &b.base, (s, h)).await;
    dump::assert_metadata_blocks_within(&db_a.pool, h, "P_A").await;
    dump::assert_metadata_blocks_within(&db_b.pool, h, "P_B").await;
    let reconciled = reqwest::get(&metrics).await.unwrap().text().await.unwrap();
    crate::scenario_a::assert_reconciled(&reconciled, &read_expected("C.json")["reconciliation"]);
    if ws {
        // ACCEPTANCE.md 6, L1: each step's block taken by the live mode
        assert_eq!(
            service::until_live_blocks(Some(&metrics), h - prologue).await,
            f64::from(u32::try_from(h - prologue).unwrap()),
            "P_A's live mode took every block after the prologue"
        );
    }
    assert!(a.terminate().await.success() && b.terminate().await.success());
    let (ours, theirs) = (
        dump::state_of(&db_b.pool, config(&fixture)).await,
        dump::state_of(&db_a.pool, config(&fixture)).await,
    );
    assert_eq!(ours.0, theirs.0, "the full hash at H");
    assert!(ours.1 == theirs.1, "the snapshot encoding at H");
    check_tables((&fixture, &anvil), (&db_a, &db_b), &manifest).await;
    let start = fixture.deployment["startBlocks"]["book"].as_i64().unwrap();
    let c = read_expected("C.json");
    assert_eq!(
        history_from(&db_a).await,
        (
            start,
            c["deployments"]["P_A"]["historyFromTime"].as_i64().unwrap(),
            None
        )
    );
    assert_eq!(
        history_from(&db_b).await,
        (
            i64::try_from(s + 1).unwrap(),
            i64::try_from(s_time).unwrap(),
            Some(i64::try_from(s).unwrap())
        )
    );
}
