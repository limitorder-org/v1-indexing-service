//! A follower and its takeover (SYNC.md 7.2, 7.3, 7.5) on the acceptance chain: two processes of one instance; the
//! second follows the first's snapshot and stream and holds the same state; when the first stops, the second takes the
//! lock, keeps its state (its events window going on) and commits the chain's next blocks itself.

use olobook_indexer::process;
use olobook_indexer::writer::Exit;
use serde_json::Value;
use std::sync::Arc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::support::anvil::{Anvil, Fixture};
use crate::support::pg::TestDb;
use crate::support::service::{Stepwise, wait_for_cursor, wait_for_synced};
use crate::writer_role::acceptance_config;

type Running = (
    String,
    CancellationToken,
    JoinHandle<Result<Exit, olobook_indexer::store::StoreError>>,
);

/// A process of the instance on a loopback port: its API's base URL.
async fn start_process(db: &TestDb, fixture: &Fixture, anvil: &Anvil) -> Running {
    let config = Arc::new(acceptance_config(fixture, &anvil.url));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let cancel = CancellationToken::new();
    let options = (*db.pool.connect_options()).clone();
    let handle = tokio::spawn(process::run(
        config,
        olobook_indexer::version::DEV.to_owned(),
        (db.pool.clone(), options),
        (base.clone(), listener),
        cancel.clone(),
    ));
    (base, cancel, handle)
}

async fn get(url: &str) -> (u16, Value) {
    match reqwest::get(url).await {
        Ok(response) => {
            let status = response.status().as_u16();
            (
                status,
                serde_json::from_slice(&response.bytes().await.unwrap()).unwrap_or(Value::Null),
            )
        }
        Err(_) => (0, Value::Null),
    }
}

/// The full hash of the snapshot the process at `base` serves.
async fn full_hash(base: &str) -> String {
    let response = reqwest::get(format!("{base}/v1/31337/snapshot"))
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), 200);
    response.headers()["x-olobook-full-hash"]
        .to_str()
        .unwrap()
        .to_owned()
}

/// Scenario A's transactions `labels`, one a block, step by step for `chain`'s live processes.
async fn send(fixture: &Fixture, chain: &Stepwise<'_>, labels: std::ops::Range<usize>) {
    for label in &fixture.params["scenarioA"].as_array().unwrap()[labels] {
        chain.send(fixture.step(label.as_str().unwrap())).await;
    }
}

/// Spec: SYNC 7.5 (a follower loads the writer's snapshot, follows its stream and holds the same state, its hash
/// checked), 7.2 (it takes the lock when the writer goes, raising the epoch), 7.3 (its book state at exactly the
/// cursor is kept and its events window goes on); API 2.1 (`role`), 4.1, 4.2
#[tokio::test]
async fn a_follower_holds_the_writers_state_and_takes_over() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let Some(db) = TestDb::new().await else {
        return;
    };
    drop(rustls::crypto::ring::default_provider().install_default());
    send(&fixture, &Stepwise::alone(&anvil), 0..7).await;
    let (first, stop_first, first_exit) = start_process(&db, &fixture, &anvil).await;
    wait_for_cursor(&db, anvil.head().await).await;
    wait_for_synced(&first, anvil.head().await).await;
    let (second, stop_second, second_exit) = start_process(&db, &fixture, &anvil).await;
    wait_for_synced(&second, anvil.head().await).await;
    assert_eq!(
        full_hash(&second).await,
        full_hash(&first).await,
        "the follower holds the writer's state"
    );
    // a block of the follower's window before the next ones: kept through a takeover, gone with a reset
    let early = reqwest::get(format!("{second}/v1/31337/snapshot"))
        .await
        .unwrap();
    let early_block = early.headers()["x-olobook-block"]
        .to_str()
        .unwrap()
        .to_owned();
    let early_hash = early.headers()["x-olobook-block-hash"]
        .to_str()
        .unwrap()
        .to_owned();

    send(&fixture, &Stepwise::new(&anvil, &[&first]), 7..10).await;
    let head = anvil.head().await;
    wait_for_cursor(&db, head).await;
    wait_for_synced(&second, head).await;
    assert_eq!(
        full_hash(&second).await,
        full_hash(&first).await,
        "followed through the stream"
    );
    let (_, info) = get(&format!("{second}/v1/info")).await;
    assert_eq!(info["service"]["role"], "follower");

    stop_first.cancel();
    assert_eq!(first_exit.await.unwrap().unwrap(), Exit::Shutdown);
    send(&fixture, &Stepwise::new(&anvil, &[&second]), 10..12).await;
    let head = anvil.head().await;
    wait_for_cursor(&db, head).await;
    wait_for_synced(&second, head).await;
    let (_, info) = get(&format!("{second}/v1/info")).await;
    assert_eq!(info["service"]["role"], "writer");
    let epoch: i64 = sqlx::query_scalar("SELECT epoch FROM chain_cursor")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(epoch, 2, "the new writer raised the epoch");
    let generation_of: i64 = sqlx::query_scalar("SELECT generation FROM deployments")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    let resume = format!(
        "{second}/v1/31337/events?after={early_block}&hash={early_hash}&generation={generation_of}"
    );
    let (status, page) = get(&resume).await;
    assert_eq!(
        status, 200,
        "the window went on through the takeover: {page}"
    );
    assert!(
        !page["blocks"].as_array().unwrap().is_empty(),
        "the new writer's blocks follow"
    );
    stop_second.cancel();
    assert_eq!(second_exit.await.unwrap().unwrap(), Exit::Shutdown);
}

/// Spec: SYNC 7.2 (when the writer goes, the followers read the new `instance_writer.endpoint`), 7.5 step 4 (a dropped
/// stream resumes from its last applied block, with no reload, at the endpoint the writer's row names then; its events
/// window goes on)
#[tokio::test]
async fn a_follower_that_does_not_take_over_follows_the_new_writer() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let Some(db) = TestDb::new().await else {
        return;
    };
    drop(rustls::crypto::ring::default_provider().install_default());
    send(&fixture, &Stepwise::alone(&anvil), 0..7).await;
    let (first, stop_first, first_exit) = start_process(&db, &fixture, &anvil).await;
    wait_for_cursor(&db, anvil.head().await).await;
    wait_for_synced(&first, anvil.head().await).await;
    let (second, stop_second, second_exit) = start_process(&db, &fixture, &anvil).await;
    let (third, stop_third, third_exit) = start_process(&db, &fixture, &anvil).await;
    wait_for_synced(&second, anvil.head().await).await;
    wait_for_synced(&third, anvil.head().await).await;
    // a block both followers' windows hold: a follower that resumes keeps it, one that reloads loses it
    let early = reqwest::get(format!("{second}/v1/31337/snapshot"))
        .await
        .unwrap();
    let (early_block, early_hash) = (
        early.headers()["x-olobook-block"]
            .to_str()
            .unwrap()
            .to_owned(),
        early.headers()["x-olobook-block-hash"]
            .to_str()
            .unwrap()
            .to_owned(),
    );

    stop_first.cancel();
    assert_eq!(first_exit.await.unwrap().unwrap(), Exit::Shutdown);
    // one of the two takes over; the other resumes at its endpoint once the row names it
    let mut writer = None;
    for _ in 0..1_200 {
        let endpoint: Option<String> = sqlx::query_scalar("SELECT endpoint FROM instance_writer")
            .fetch_optional(&db.pool)
            .await
            .unwrap();
        if let Some(endpoint) = endpoint.filter(|endpoint| *endpoint != first) {
            writer = Some(endpoint);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let writer = writer.expect("a follower took over within 60 s");
    let follower = if writer == second { &third } else { &second };
    send(&fixture, &Stepwise::new(&anvil, &[&writer]), 7..10).await;
    let head = anvil.head().await;
    wait_for_cursor(&db, head).await;
    wait_for_synced(follower, head).await;
    assert_eq!(
        full_hash(follower).await,
        full_hash(&writer).await,
        "the follower follows the new writer"
    );
    let (_, info) = get(&format!("{follower}/v1/info")).await;
    assert_eq!(info["service"]["role"], "follower");
    let generation: i64 = sqlx::query_scalar("SELECT generation FROM deployments")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    let (status, page) = get(&format!(
        "{follower}/v1/31337/events?after={early_block}&hash={early_hash}&generation={generation}"
    ))
    .await;
    assert_eq!(status, 200, "the follower resumed, with no reload: {page}");
    stop_second.cancel();
    stop_third.cancel();
    assert_eq!(second_exit.await.unwrap().unwrap(), Exit::Shutdown);
    assert_eq!(third_exit.await.unwrap().unwrap(), Exit::Shutdown);
}
