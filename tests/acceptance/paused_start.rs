//! A writer that starts a deployment paused with `rpc_unavailable` (SYNC.md 3.6, 6.4 step 3, 7.3) and its follower
//! (7.5): both say `paused` in their heartbeats until a round that agrees lifts the pause, then both say `live`.

use futures_util::StreamExt;
use olobook_indexer::process;
use olobook_indexer::writer::Exit;
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;

use crate::support::anvil::{Anvil, Fixture};
use crate::support::pg::TestDb;
use crate::support::rpc_proxy::RpcProxy;
use crate::support::service::{wait_for_cursor, wait_for_role, wait_for_synced};
use crate::writer_role::acceptance_config;

pub(crate) type Running = (
    String,
    CancellationToken,
    JoinHandle<Result<Exit, olobook_indexer::store::StoreError>>,
);

/// A process of the instance whose provider is `rpc`, on a loopback port: its API's base URL.
pub(crate) async fn start_process(db: &TestDb, fixture: &Fixture, rpc: &str) -> Running {
    let config = Arc::new(acceptance_config(fixture, rpc));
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

/// The status of the next heartbeat (API.md 4.3) the stream of the process at `base` sends, within 20 s.
async fn heartbeat(base: &str) -> String {
    let url = format!("{}/v1/31337/stream", base.replacen("http", "ws", 1));
    let mut tries = 0;
    let mut socket = loop {
        // a process answers `503` for a deployment until it holds it (API.md 1.5)
        match tokio_tungstenite::connect_async(&url).await {
            Ok((socket, _)) => break socket,
            Err(_) if tries < 100 => {
                tries += 1;
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(error) => panic!("{url}: {error}"),
        }
    };
    let beat = tokio::time::timeout(Duration::from_secs(20), async {
        while let Some(Ok(frame)) = socket.next().await {
            let Message::Text(text) = frame else {
                continue;
            };
            let message: serde_json::Value = serde_json::from_str(&text).unwrap();
            if message["type"] == "heartbeat" {
                return message["status"].as_str().unwrap().to_owned();
            }
        }
        panic!("the stream of {base} ended");
    });
    beat.await.expect("a heartbeat within 20 s")
}

/// Waits until the next heartbeat of the process at `base` says `status`, at most 90 s.
async fn until_heartbeat(base: &str, status: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
    while heartbeat(base).await != status {
        assert!(
            tokio::time::Instant::now() < deadline,
            "{base}'s heartbeats never said {status}"
        );
    }
}

/// Spec: SYNC 6.4 step 3 (the stream sends heartbeats with status `paused`: a writer that starts a deployment paused
/// with `rpc_unavailable` serves it paused until a round lifts the pause, 3.6, 7.3), 7.5 (a follower takes the writer's
/// status from its heartbeats and loads the deployment with the status the writer last wrote), API 4.3
#[tokio::test]
async fn a_writer_started_under_rpc_unavailable_and_its_follower_say_paused_until_it_lifts() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let Some(db) = TestDb::new().await else {
        return;
    };
    drop(rustls::crypto::ring::default_provider().install_default());
    for label in &fixture.params["scenarioA"].as_array().unwrap()[0..7] {
        anvil.send(fixture.step(label.as_str().unwrap())).await;
    }
    let proxy = RpcProxy::start(&anvil.url).await;
    let (_, stop, first) = start_process(&db, &fixture, &proxy.url).await;
    let head = anvil.head().await;
    wait_for_cursor(&db, head).await;
    stop.cancel();
    assert_eq!(first.await.unwrap().unwrap(), Exit::Shutdown);
    // the providers did not answer before the stop: the pause the next writer starts with (SYNC 3.6)
    sqlx::query("UPDATE chain_cursor SET status = 2, paused_reason = 'rpc_unavailable'")
        .execute(&db.pool)
        .await
        .unwrap();
    proxy.hold_all(true);
    let (writer, stop_writer, writer_exit) = start_process(&db, &fixture, &proxy.url).await;
    wait_for_role(&writer, "writer").await;
    let (follower, stop_follower, follower_exit) = start_process(&db, &fixture, &proxy.url).await;
    wait_for_synced(&follower, head).await;
    assert_eq!(heartbeat(&writer).await, "paused", "the writer's");
    assert_eq!(heartbeat(&follower).await, "paused", "the follower's");
    // the providers answer again: the first round that agrees lifts the pause
    proxy.hold_all(false);
    until_heartbeat(&writer, "live").await;
    until_heartbeat(&follower, "live").await;
    stop_follower.cancel();
    follower_exit.await.unwrap().unwrap();
    stop_writer.cancel();
    writer_exit.await.unwrap().unwrap();
}
