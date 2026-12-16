//! Scenario D (ACCEPTANCE.md 5): writer `P1`, follower `P2` and a thick client `K` on `P2`'s stream, `P1`'s last
//! published block `M`. The next batch ends at `N > M` with a block of periphery logs only (D1's DelegateAdded), and
//! `P1` stops between its commit and its publish: D, killed after its `COMMIT` returned; D2, its `COMMIT` cut off in
//! flight and landed (a proxy, `support/proxy.rs`); D3, cut off and not landed; D4, killed after a tail rollback's
//! commit; D5, killed by `export_after_upload` while it runs an `export-snapshot` command. `P2` takes the lock and
//! goes on; its results equal the reference run's. What each variant's takeover keeps, closes and answers, D5's
//! command's outcome and the block of periphery logs only are `expected/D.json`'s (compute.py).

use alloy_primitives::{B256, U256};
use olobook_core::state::DeploymentState;
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use crate::pipeline::reference_state_at;
use crate::reads::config;
use crate::scenario_a::{assert_equal, outcome, read_expected, reference, replay_a};
use crate::scenario_b::generation;
use crate::support::anvil::{Anvil, Fixture};
use crate::support::client::{Client, Seen};
use crate::support::pg::TestDb;
use crate::support::proxy::{Cut, Proxy, upstream};
use crate::support::service::{
    self, Options, Process, Stepwise, aborted, database_url, events_after, get, logged, scratch,
    store_and_key, wait_for_cursor, wait_for_finalized, wait_for_role, wait_for_synced,
    wait_logged,
};
use crate::support::{dump, expected};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Variant {
    D,
    D2,
    D3,
    D4,
    D5,
}

/// D.json's expectations of `variant`'s takeover (ACCEPTANCE.md 5, SYNC.md 7.3): the group of `takeover` that names it.
fn expected_takeover(variant: Variant) -> Value {
    let name = format!("{variant:?}");
    read_expected("D.json")["takeover"]
        .as_object()
        .unwrap()
        .iter()
        .find(|(key, _)| key.split(", ").any(|k| k == name))
        .map(|(_, expected)| expected.clone())
        .unwrap_or_else(|| panic!("D.json has no takeover of {name}"))
}

/// A boolean of `expected`, which must give it.
fn flag(expected: &Value, key: &str) -> bool {
    expected[key]
        .as_bool()
        .unwrap_or_else(|| panic!("D.json gives no {key}: {expected}"))
}

/// A scenario's processes and what it knows of them once `P2` follows `P1` at `M`.
struct Run {
    fixture: Fixture,
    anvil: Anvil,
    db: TestDb,
    dir: PathBuf,
    proxy: Option<Proxy>,
    p1_config: service::Config,
    p1: Process,
    p2: Process,
    k: Client,
    m: u64,
    m_hash: String,
    /// The head when P1 started: catch-up rounds take it, the live mode every block after it.
    start: u64,
    generation: i64,
    /// P1's epoch (SYNC.md 7.2).
    p1_epoch: i64,
}

/// P1's options: in D2 and D3 it reads the finalized block once, at the start of its live mode, so that the commit the
/// proxy cuts is the next batch's, never one that moves fc alone (SYNC.md 3.4).
fn p1_options(variant: Variant, options: &Options) -> Options {
    match variant {
        Variant::D2 | Variant::D3 => Options {
            finalized_poll_ms: Some(600_000),
            ..options.clone()
        },
        Variant::D | Variant::D4 | Variant::D5 => options.clone(),
    }
}

/// The fault P1 is armed with, by variant: D2 and D3 cut its commit by the proxy instead.
fn p1_fault(variant: Variant) -> Option<&'static str> {
    match variant {
        Variant::D | Variant::D4 => Some("after_commit_before_publish"),
        Variant::D5 => Some("export_after_upload"),
        Variant::D2 | Variant::D3 => None,
    }
}

/// P1 live at the end of scenario A, P2 following it, K on P2's stream.
async fn setup(variant: Variant, ws: bool) -> Option<Run> {
    let fixture = Fixture::load();
    let anvil = Anvil::start(&fixture).await?;
    let db = TestDb::new().await?;
    let dir = scratch(&format!("scenario-{variant:?}"));
    let proxy = match variant {
        Variant::D2 | Variant::D3 => Some(Proxy::start(upstream()).await),
        Variant::D | Variant::D4 | Variant::D5 => None,
    };
    let url = database_url(&db);
    let p1_url = proxy
        .as_ref()
        .map_or_else(|| url.clone(), |p| p.url(&db.name));
    let export = (variant == Variant::D5).then(|| {
        store_and_key(&dir, 9);
        (dir.clone(), "00:00Z".to_owned())
    });
    let options = Options {
        export,
        ws: ws.then(|| anvil.ws_url()),
        metrics: ws,
        ..Options::default()
    };
    let p1_config = service::config(
        &fixture,
        (&anvil.url, &p1_url),
        &p1_options(variant, &options),
    );
    let armed = dir.join("armed").display().to_string();
    let env: Vec<(&str, &str)> = p1_fault(variant)
        .map(|f| {
            vec![
                ("OLOBOOK_FAULT", f),
                ("OLOBOOK_FAULT_ARMED", armed.as_str()),
            ]
        })
        .unwrap_or_default();
    let mut p1 = Process::start(&p1_config, &env, &dir.join("p1.log")).await;
    let start = anvil.head().await;
    wait_for_synced(&p1.base, start).await;
    // P2 and K from the prologue on: K applies every block of scenario A as P1 published it
    let p2_config = service::config(&fixture, (&anvil.url, &url), &options);
    let p2 = Process::start(&p2_config, &[], &dir.join("p2.log")).await;
    wait_for_role(&p2.base, "follower").await;
    wait_for_synced(&p2.base, start).await;
    let k = Client::start(&p2.base, config(&fixture));
    k.until_at(start).await;
    let m = replay_a(&fixture, &Stepwise::new(&anvil, &[&p1.base])).await;
    wait_for_synced(&p1.base, m).await;
    if variant == Variant::D5 {
        wait_logged(&mut p1, "daily export done").await;
    }
    wait_for_synced(&p2.base, m).await;
    k.until_at(m).await;
    let m_hash = anvil.block(m).await["hash"].as_str().unwrap().to_owned();
    let generation = generation(&p1.base).await;
    let p1_epoch: i64 = sqlx::query_scalar("SELECT epoch FROM instance_writer")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    Some(Run {
        fixture,
        anvil,
        db,
        dir,
        proxy,
        p1_config,
        p1,
        p2,
        k,
        m,
        m_hash,
        start,
        generation,
        p1_epoch,
    })
}

/// The next batch: D1's block and one more, mined while P1 is stopped, so that its next round finds both at once and
/// makes them one batch (`anvil_mine` of two blocks is not one change to a process that reads the head between them).
/// P1's live mode, which a round at the head hands over to with or without a WebSocket (the head poll, SYNC.md 10.3),
/// commits each block once it is ready, so its next commit may hold D1's block alone (10.6).
async fn next_batch(run: &Run) {
    run.anvil.automine(false).await;
    run.anvil.submit(run.fixture.step("D1")).await;
    run.p1.pause();
    let _: Value = run.anvil.call("anvil_mine", json!([2])).await;
    run.p1.resume();
}

/// The operator's `export-snapshot` for the chain, waiting longer than the takeover (SYNC.md 7.4).
fn export_command(run: &Run) -> Child {
    Command::new(env!("CARGO_BIN_EXE_olobook-indexer"))
        .args([
            "export-snapshot",
            "--chain",
            "31337",
            "--wait",
            "180",
            "--idempotency-key",
            "d5-export",
        ])
        .env("OLOBOOK_CONFIG", &run.p1_config.text)
        .env_remove("OLOBOOK_FAULT")
        .env_remove("OLOBOOK_VERSION")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap()
}

/// What P1 does until it stops, by variant; the cursor P2 then finds, and the CLI of D5. ACCEPTANCE.md 5 step 2 asks
/// only that the batch P1 is stopped in ends at `N > M` and holds D1's block, M + 1: a catch-up round makes M + 1 and
/// M + 2 one batch, but a live commit waits for no block (SYNC.md 10.6), and P1 is in the live mode, so the commit of D
/// and D2 may hold M + 1 alone. There `N` is the cursor that commit left, read while P2, paused, cannot have taken
/// over and committed on.
async fn stop_p1(run: &mut Run, variant: Variant) -> (u64, Option<Child>) {
    let read_n = matches!(variant, Variant::D | Variant::D2);
    if read_n {
        run.p2.pause();
    }
    let mut cli = None;
    let cursor = match variant {
        Variant::D => {
            std::fs::write(run.dir.join("armed"), b"").unwrap();
            next_batch(run).await;
            run.m + 2
        }
        Variant::D2 | Variant::D3 => {
            let cut = if variant == Variant::D2 {
                Cut::Land
            } else {
                Cut::Drop
            };
            run.proxy.as_ref().unwrap().arm(cut);
            next_batch(run).await;
            if variant == Variant::D2 {
                run.m + 2
            } else {
                run.m
            }
        }
        Variant::D4 => {
            std::fs::write(run.dir.join("armed"), b"").unwrap();
            run.anvil.reorg(1, &[run.fixture.step("D1")]).await;
            run.m - 1
        }
        Variant::D5 => {
            run.anvil.automine(false).await;
            std::fs::write(run.dir.join("armed"), b"").unwrap();
            cli = Some(export_command(run));
            run.m
        }
    };
    let status = run
        .p1
        .exited(Duration::from_secs(120))
        .await
        .expect("P1 stopped");
    match variant {
        // the proxy cut every connection of P1: its lock went with them (SYNC.md 7.2: exit code 3)
        Variant::D2 | Variant::D3 => {
            assert!(run.proxy.as_ref().unwrap().cut(), "the commit was cut off");
            assert_eq!(status.code(), Some(3), "deposed");
        }
        Variant::D | Variant::D4 | Variant::D5 => assert!(aborted(status), "{status}"),
    }
    if read_n {
        let left: i64 = sqlx::query_scalar("SELECT block_number FROM chain_cursor")
            .fetch_one(&run.db.pool)
            .await
            .unwrap();
        run.p2.resume();
        let left = u64::try_from(left).unwrap();
        assert!(
            left == run.m + 1 || left == cursor,
            "P1's commit ends at M + 1 or M + 2: {left}"
        );
        return (left, cli);
    }
    (cursor, cli)
}

/// A state's full hash as a word.
fn full_of(state: &DeploymentState) -> B256 {
    B256::from(state.hashes().full.to_be_bytes::<32>())
}

fn decimal_hash(text: &str) -> String {
    format!("{:#066x}", U256::from_str_radix(text, 10).unwrap())
}

/// The takeover's load (SYNC.md 7.3), as D.json says: a P2 that keeps its book state logs it kept at the cursor and
/// loads no state; one that loads everything from the database loads its state at the cursor, its full hash the
/// reference's.
async fn check_load(run: &mut Run, expected: &Value, cursor: u64) {
    if flag(expected, "keepsBookState") {
        let kept = wait_logged(&mut run.p2, "start: the book state held at the cursor kept").await;
        assert_eq!(
            kept.pointer("/fields/block").and_then(Value::as_u64),
            Some(cursor),
            "kept at the cursor"
        );
        assert!(
            logged(&run.p2.log(), "state loaded").is_empty(),
            "nothing loaded"
        );
        return;
    }
    assert!(flag(expected, "loadsEverythingFromDatabase"));
    let loaded = wait_logged(&mut run.p2, "state loaded").await;
    assert_eq!(
        loaded.pointer("/fields/block").and_then(Value::as_u64),
        Some(cursor)
    );
    let ours = decimal_hash(
        loaded
            .pointer("/fields/full_hash")
            .and_then(Value::as_str)
            .unwrap(),
    );
    // the reference at the cursor: N, or D4's rollback target, which the chain's head has passed
    let theirs = full_of(&reference_state_at(&run.fixture, &run.anvil, cursor).await);
    assert_eq!(
        ours,
        format!("{theirs:#x}"),
        "the loaded state is the reference's at the cursor"
    );
}

/// What K and `/events` see of the takeover (ACCEPTANCE.md 5, "Expected"), as D.json says: an emptied window closes
/// K with its close code, never publishes M + 1 .. N when it says so, and answers `/events` after M as it gives; a
/// window that goes on answers it.
async fn check_streams(run: &Run, expected: &Value, cursor: u64) {
    let base = &run.p2.base;
    // a group that does not empty the window does not say so: it keeps its window and streams
    if expected["emptiesEventsWindow"].as_bool() == Some(true) {
        let code = u16::try_from(expected["closeCode"].as_u64().unwrap()).unwrap();
        run.k
            .until("the close and a reload at the cursor", |seen| {
                let after = seen.iter().skip_while(|s| **s != Seen::Closed(code));
                after
                    .into_iter()
                    .any(|s| matches!(s, Seen::Loaded { block, .. } if *block >= cursor))
            })
            .await;
        let published: Vec<u64> = run
            .k
            .seen()
            .iter()
            .filter_map(|s| match s {
                Seen::Block { number, .. } if *number > run.m && *number <= cursor => Some(*number),
                _ => None,
            })
            .collect();
        assert_eq!(
            !published.is_empty(),
            flag(expected, "publishesMPlus1ToN"),
            "M + 1 .. N published: {published:?}"
        );
        let (status, body) = get(&format!(
            "{base}/v1/31337/events?after={}&hash={}&generation={}",
            run.m, run.m_hash, run.generation
        ))
        .await;
        let after_m = &expected["eventsAfterM"];
        assert_eq!(
            (status, body.pointer("/error/code").and_then(Value::as_str)),
            (
                u16::try_from(after_m["status"].as_u64().unwrap()).unwrap(),
                after_m["error"].as_str()
            ),
            "/events after M: {body}"
        );
        let cursor_hash = run.anvil.block(cursor).await["hash"]
            .as_str()
            .unwrap()
            .to_owned();
        let (status, body) = get(&format!(
            "{base}/v1/31337/events?after={cursor}&hash={cursor_hash}&generation={}",
            run.generation
        ))
        .await;
        assert_eq!(status, 200, "/events after the cursor: {body}");
    } else {
        assert!(flag(expected, "keepsWindowAndStreams"));
        let (status, body) = get(&format!(
            "{base}/v1/31337/events?after={}&hash={}&generation={}",
            run.m, run.m_hash, run.generation
        ))
        .await;
        assert_eq!(status, 200, "the window goes on: {body}");
    }
}

/// `/events` once P2 has published on (ACCEPTANCE.md 5): after the cursor, every block after it to the head; in D3 and
/// D5, whose window goes on, after M too (API.md 4.2).
async fn check_events_after(run: &Run, expected: &Value, cursor: u64, head: u64) {
    let cursor_hash = run.anvil.block(cursor).await["hash"]
        .as_str()
        .unwrap()
        .to_owned();
    let (status, blocks) = events_after(&run.p2.base, (cursor, &cursor_hash, run.generation)).await;
    assert_eq!(
        (status, blocks),
        (200, (cursor + 1..=head).collect::<Vec<u64>>()),
        "/events after the cursor"
    );
    if expected["keepsWindowAndStreams"].as_bool() == Some(true) {
        let (status, blocks) =
            events_after(&run.p2.base, (run.m, &run.m_hash, run.generation)).await;
        assert_eq!(
            (status, blocks),
            (200, (run.m + 1..=head).collect::<Vec<u64>>()),
            "/events after M: the window goes on"
        );
    }
}

/// D.json's block of periphery logs only (ACCEPTANCE.md 5): D1's block, the next batch's first or D4's replaced tail
/// block, holds D1's transaction alone; its logs are the emitters and events the file names (each event known by its
/// topic in the frozen logs.json), and the delegate it seats is the file's in P2's database.
async fn check_periphery_only_block(run: &Run, variant: Variant) {
    let expected = &read_expected("D.json")["peripheryOnlyBlock"];
    let label = expected["transaction"].as_str().unwrap();
    let block = if variant == Variant::D4 {
        run.m
    } else {
        run.m + 1
    };
    let mined = run.anvil.block(block).await;
    let transactions = mined["transactions"].as_array().unwrap();
    assert_eq!(transactions.len(), 1, "{label}'s block holds it alone");
    let receipt = run.anvil.receipt(transactions[0].as_str().unwrap()).await;
    let frozen = run.fixture.logs["a"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["label"] == label)
        .unwrap();
    let topic = |event: &Value| {
        frozen["logs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|log| log["event"] == *event)
            .map(|log| log["topics"][0].clone())
            .unwrap_or_else(|| panic!("no {event} among {label}'s logs"))
    };
    let names = expected::names(&run.fixture.deployment);
    let logs = receipt["logs"].as_array().unwrap();
    let wanted = expected["logs"].as_array().unwrap();
    assert_eq!(logs.len(), wanted.len(), "{label}'s logs: {logs:?}");
    for (log, want) in logs.iter().zip(wanted) {
        let address = log["address"].as_str().unwrap().to_lowercase();
        assert_eq!(
            names.get(&address).map(String::as_str),
            want["emitter"].as_str()
        );
        assert_eq!(log["topics"][0], topic(&want["event"]), "{want}");
    }
    let dep = dump::only_dep(&run.db.pool).await;
    let delegates = dump::tables(&run.db.pool, dep, &["broker_delegates"], &[]).await;
    let who = expected["delegate"]["who"].as_str().unwrap();
    let seated: dump::Rows = delegates["broker_delegates"]
        .iter()
        .filter(|row| {
            row["who"]
                .as_str()
                .and_then(|a| names.get(&a.to_lowercase()))
                .map(String::as_str)
                == Some(who)
        })
        .cloned()
        .collect();
    expected::assert_table(
        "broker_delegates",
        &expected["delegate"],
        &seated,
        &names,
        "P2",
    );
}

/// After the takeover: blocks mined on, P2 commits and publishes them, and K's hashes are P2's at each.
async fn mine_on(run: &Run, expected: &Value) -> u64 {
    run.anvil.automine(true).await;
    run.anvil.mine(3).await;
    let head = run.anvil.head().await;
    wait_for_cursor(&run.db, head).await;
    wait_for_synced(&run.p2.base, head).await;
    wait_for_finalized(&run.p2.base, run.anvil.finalized().await).await;
    run.k.until_at(head).await;
    let seen = run.k.seen();
    assert!(
        !seen.iter().any(|s| matches!(s, Seen::Mismatch { .. })),
        "K's hashes are P2's: {seen:?}"
    );
    if expected["keepsWindowAndStreams"].as_bool() == Some(true) {
        assert!(
            !seen.iter().any(|s| matches!(s, Seen::Closed(_))),
            "K sees no close: {seen:?}"
        );
    }
    head
}

/// Each committed batch once, under the epoch that committed it: the cursor's epoch is P2's, and the tables are the
/// reference's; P1 restarted follows P2 (ACCEPTANCE.md 5, "In every variant").
async fn check_every_variant(run: &mut Run, head: u64) {
    let (cursor_epoch, writer_epoch): (i64, i64) = sqlx::query_as(
        "SELECT (SELECT epoch FROM chain_cursor), (SELECT epoch FROM instance_writer)",
    )
    .fetch_one(&run.db.pool)
    .await
    .unwrap();
    assert_eq!(
        (cursor_epoch, writer_epoch),
        (run.p1_epoch + 1, run.p1_epoch + 1),
        "P2 raised P1's epoch by one (SYNC.md 7.2), and its epoch committed the last batch"
    );
    let restarted_config = service::config(
        &run.fixture,
        (&run.anvil.url, &database_url(&run.db)),
        &Options::default(),
    );
    if let Some(proxy) = &run.proxy {
        proxy.heal();
    }
    let p1 = Process::start(&restarted_config, &[], &run.dir.join("p1-restarted.log")).await;
    wait_for_role(&p1.base, "follower").await;
    wait_for_synced(&p1.base, head).await;
    let ours = outcome(&run.db, &run.fixture).await;
    let (_reference_db, theirs) = reference(&run.fixture, &run.anvil, head).await;
    assert_equal(&ours, &theirs, "P2's database against the reference");
}

/// D5's command (ACCEPTANCE.md 5, D5): claimed by P1 (attempts 1, P1's epoch), then by P2 after its takeover (attempts
/// 2, P2's epoch) and finished; its manifest, written once by the command, names an object at or above the one P1
/// uploaded at its target, whose state is the reference's at its block; P1's object is that one or untagged.
async fn check_command(run: &Run, mut cli: Child, (daily, expected): (&Value, &Value)) {
    let mut status = None;
    for _ in 0..3_600 {
        if let Some(exit) = cli.try_wait().unwrap() {
            status = Some(exit);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    if status.is_none() {
        // never left running past the test: its connections would keep the test database from its drop
        drop(cli.kill());
        drop(cli.wait());
    }
    let expected = &expected["command"];
    assert_eq!(
        status.and_then(|s| s.code()).map(i64::from),
        expected["cliExit"].as_i64(),
        "the CLI's exit code"
    );
    let (state, attempts, epoch, writer): (i16, i32, Option<i64>, i64) = sqlx::query_as(
        "SELECT status, attempts, epoch, (SELECT epoch FROM instance_writer) FROM commands
          WHERE idempotency_key = 'd5-export'",
    )
    .fetch_one(&run.db.pool)
    .await
    .unwrap();
    // commands.status by name (SCHEMA.md 2): 0 queued, 1 running, 2 succeeded, 3 failed, 4 cancelled
    let names = ["queued", "running", "succeeded", "failed", "cancelled"];
    assert_eq!(
        names.get(usize::try_from(state).unwrap()).copied(),
        expected["status"].as_str(),
        "the command's status"
    );
    assert_eq!(
        i64::from(attempts),
        expected["attempts"].as_i64().unwrap(),
        "attempts"
    );
    // D.json's epoch is "P2's instance_writer epoch": the epoch of the writer that finished it
    assert_eq!(epoch, Some(writer), "{}", expected["epoch"]);
    assert_eq!(claimed(&run.p1), [(1, run.p1_epoch)], "P1 claimed it first");
    assert_eq!(claimed(&run.p2), [(2, writer)], "then P2");
    let manifest = stack_manifest(run);
    let block = manifest["block"].as_u64().unwrap();
    assert!(
        block >= daily["block"].as_u64().unwrap(),
        "never moved back"
    );
    let named = manifest["object"].as_str().unwrap();
    let object = std::fs::read(run.dir.join("store").join(named)).unwrap();
    let raw = zstd::stream::decode_all(&object[..]).unwrap();
    let (decoded, _) =
        olobook_core::state::DeploymentState::import_snapshot(config(&run.fixture), &raw).unwrap();
    let full = B256::from(decoded.hashes().full.to_be_bytes::<32>());
    assert_eq!(
        full,
        full_of(&reference_state_at(&run.fixture, &run.anvil, block).await),
        "the object's state is the reference's at its block"
    );
    check_objects(run, (named, block), daily);
    check_writes(run, block, daily);
}

/// The local store's writes (`writes.log`, ACCEPTANCE.md 1), in order, each with its process: the stack's manifest
/// written twice, by P1's daily export and then by P2 for the command, and between them P1's object, which is there,
/// at P1's target block at or below the manifest's.
fn check_writes(run: &Run, block: u64, daily: &Value) {
    let book = run.fixture.deployment["book"].as_str().unwrap();
    let manifest_key = format!("31337/{book}/stacks/s1/latest.json");
    let writes: Vec<(String, u32)> = std::fs::read_to_string(run.dir.join("store/writes.log"))
        .unwrap()
        .lines()
        .map(|line| {
            let (key, pid) = line.rsplit_once(' ').unwrap();
            (key.to_owned(), pid.parse().unwrap())
        })
        .collect();
    let at: Vec<usize> = (0..writes.len())
        .filter(|i| writes[*i].0 == manifest_key)
        .collect();
    assert_eq!(
        at.len(),
        2,
        "the stack's manifest written by the daily export and once by the command: {writes:?}"
    );
    assert_eq!(
        (writes[at[0]].1, writes[at[1]].1),
        (run.p1.pid(), run.p2.pid()),
        "the daily export's manifest by P1, the command's by P2: {writes:?}"
    );
    let daily_object = daily["object"].as_str().unwrap();
    assert!(
        writes[..at[0]].iter().any(|(w, _)| w == daily_object),
        "the daily export's object first"
    );
    let (p1, _) = writes[at[0] + 1..at[1]]
        .iter()
        .find(|(w, pid)| w.ends_with(".snap.zst") && *pid == run.p1.pid())
        .unwrap_or_else(|| panic!("P1's object written before the command's manifest: {writes:?}"));
    assert!(
        run.dir.join("store").join(p1).exists(),
        "P1's object {p1} is there"
    );
    let name = Path::new(p1).file_name().unwrap().to_str().unwrap();
    let target: u64 = name.split('-').next().unwrap().parse().unwrap();
    assert!(
        target <= block,
        "the manifest's block {block} is at or above P1's target {target}"
    );
}

/// The commands a process claimed, as it logged them: each claim's attempts and epoch.
fn claimed(process: &Process) -> Vec<(u64, i64)> {
    logged(&process.log(), "command claimed")
        .iter()
        .map(|line| {
            (
                line.pointer("/fields/attempts")
                    .and_then(Value::as_u64)
                    .unwrap(),
                line.pointer("/fields/epoch")
                    .and_then(Value::as_i64)
                    .unwrap(),
            )
        })
        .collect()
}

/// The stack's objects but the daily export's: each at or below the manifest's block (P1's target among them), and each
/// but the named one untagged.
fn check_objects(run: &Run, (named, block): (&str, u64), daily: &Value) {
    let snapshots = run
        .dir
        .join("store")
        .join(Path::new(named).parent().unwrap());
    for entry in std::fs::read_dir(&snapshots).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_str().unwrap().to_owned();
        let key = format!("{}/{name}", Path::new(named).parent().unwrap().display());
        if !name.ends_with(".snap.zst") || key == daily["object"].as_str().unwrap() {
            continue;
        }
        // an object's name starts with its block (STATE.md 8.2): P1's target is at or below the command's
        let at: u64 = name.split('-').next().unwrap().parse().unwrap();
        assert!(
            at <= block,
            "{name}: the manifest's block {block} is at or above P1's target"
        );
        if key == named {
            continue;
        }
        assert!(
            !path.with_file_name(format!("{name}.tags")).exists(),
            "P1's object {name} is untagged"
        );
    }
}

fn stack_manifest(run: &Run) -> Value {
    let book = run.fixture.deployment["book"].as_str().unwrap();
    let path = run
        .dir
        .join(format!("store/31337/{book}/stacks/s1/latest.json"));
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

/// Scenario D's `variant`, its providers' WebSocket anvil's own with `ws` (ACCEPTANCE.md 6, L1).
pub(crate) async fn scenario_d(variant: Variant, ws: bool) {
    let Some(mut run) = setup(variant, ws).await else {
        return;
    };
    if ws {
        // ACCEPTANCE.md 6, L1: scenario A's steps, P1's blocks, taken by its live mode
        assert_eq!(
            service::until_live_blocks(run.p1.metrics.as_deref(), run.m - run.start).await,
            f64::from(u32::try_from(run.m - run.start).unwrap()),
            "P1's live mode took every block after its start"
        );
    }
    let expected = expected_takeover(variant);
    let daily = (variant == Variant::D5).then(|| stack_manifest(&run));
    let (cursor, cli) = stop_p1(&mut run, variant).await;
    wait_for_role(&run.p2.base, "writer").await;
    check_load(&mut run, &expected, cursor).await;
    check_streams(&run, &expected, cursor).await;
    let head = mine_on(&run, &expected).await;
    check_events_after(&run, &expected, cursor, head).await;
    if let (Some(cli), Some(daily)) = (cli, daily) {
        check_command(&run, cli, (&daily, &expected)).await;
    }
    if variant != Variant::D5 {
        check_periphery_only_block(&run, variant).await;
    }
    check_every_variant(&mut run, head).await;
    if variant == Variant::D5 {
        let attempts: i32 =
            sqlx::query_scalar("SELECT attempts FROM commands WHERE idempotency_key = 'd5-export'")
                .fetch_one(&run.db.pool)
                .await
                .unwrap();
        assert_eq!(attempts, 2, "P1, restarted, claims no command");
    }
}

/// Spec: ACCEPTANCE 5 (D: killed after COMMIT returned; P2 raises the epoch, loads the database's state, the
/// reference's at N, empties its window, closes its streams with 4410, never publishes M + 1 .. N, and `/events` after
/// the cursor gives every block after it; K reloads and then matches P2; P1 restarted follows; step 2: N, M + 1 or
/// M + 2, as P1's live commit held D1's block alone or not, SYNC 10.6); SYNC 6.2, 6.3, 7.2, 7.3; API 4.2
#[tokio::test]
async fn scenario_d_writer_killed_between_commit_and_publish() {
    scenario_d(Variant::D, false).await;
}

/// Spec: ACCEPTANCE 5 (D2: the COMMIT cut off in flight and landed, its outcome unknown to P1: as D; step 2: N, M + 1
/// or M + 2, SYNC 10.6); SYNC 6.2, 7.2
#[tokio::test]
async fn scenario_d2_commit_cut_off_and_landed() {
    scenario_d(Variant::D2, false).await;
}

/// Spec: ACCEPTANCE 5 (D3: the COMMIT cut off and not landed: P2 keeps its state, window and streams, fetches
/// M + 1 .. N itself; K sees no close); SYNC 6.2, 7.3
#[tokio::test]
async fn scenario_d3_commit_cut_off_and_not_landed() {
    scenario_d(Variant::D3, false).await;
}

/// Spec: ACCEPTANCE 5 (D4: a tail rollback committed and not published: P2 loads at the rollback's target); SYNC 4.3,
/// 7.3
#[tokio::test]
async fn scenario_d4_rollback_committed_and_not_published() {
    scenario_d(Variant::D4, false).await;
}

/// Spec: ACCEPTANCE 5 (D5: a command claimed by P1, attempts 1 under its epoch, left unfinished when
/// export_after_upload kills it; P2 keeps its state, claims it again, attempts 2 under its epoch, and finishes it; the
/// manifest, written once by the command, names an object at or above P1's target with the reference's state; P1's
/// object named or untagged; the CLI exits 0; P1 restarted claims no command); SYNC 7.4; STATE 8.2
#[tokio::test]
async fn scenario_d5_command_left_unfinished_is_finished_by_the_new_writer() {
    scenario_d(Variant::D5, false).await;
}
