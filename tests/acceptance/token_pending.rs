//! A writer whose provider does not answer the calls of a token's metadata, and its follower (SYNC.md 5.3, 7.5): the
//! deployment runs to the head without them, and both have the metadata once the provider answers.

use olobook_core::state::types::Token;
use olobook_indexer::writer::Exit;
use std::time::Duration;

use crate::paused_start::start_process;
use crate::reads::config;
use crate::support::anvil::{Anvil, Fixture};
use crate::support::client::snapshot;
use crate::support::dump;
use crate::support::pg::TestDb;
use crate::support::rpc_proxy::RpcProxy;
use crate::support::service::{wait_for_cursor, wait_for_role, wait_for_synced};

/// The tokens of the snapshot the process at `base` serves, by id.
async fn tokens(base: &str, fixture: &Fixture) -> Vec<Token> {
    let (served, _, _, _) = snapshot(base, config(fixture)).await.unwrap();
    (served.state().book().tokens())
        .map(|(_, token)| token.clone())
        .collect()
}

/// Spec: SYNC 5.3 (a batch waits 1 s for its tokens' metadata, then commits; the tokens are read beside the pipeline
/// and set by a later batch), 7.5 step 3 (a follower takes both from the messages, with no RPC); SCHEMA 3.3
/// (`metadata_block` 0 until then); API 4.1 (the snapshot of each holds them)
#[tokio::test]
async fn tokens_that_do_not_answer_hold_nothing_and_are_read_later() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let Some(db) = TestDb::new().await else {
        return;
    };
    drop(rustls::crypto::ring::default_provider().install_default());
    let proxy = RpcProxy::start(&anvil.url).await;
    proxy.hold_tokens(true);
    let (writer, stop_writer, writer_exit) = start_process(&db, &fixture, &proxy.url).await;
    wait_for_cursor(&db, anvil.head().await).await;
    wait_for_role(&writer, "writer").await;
    let (follower, stop_follower, follower_exit) = start_process(&db, &fixture, &proxy.url).await;
    anvil.send(fixture.step("A1")).await;
    let head = anvil.head().await;
    wait_for_synced(&follower, head).await;
    let pending = tokens(&follower, &fixture).await;
    assert!(!pending.is_empty());
    for token in &pending {
        let known = (&token.symbol, &token.name, token.decimals);
        assert_eq!((known, token.metadata_block), ((&None, &None, None), 0));
    }

    proxy.hold_tokens(false);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        anvil.mine(1).await;
        wait_for_cursor(&db, anvil.head().await).await;
        let read = dump::metadata_blocks(&db.pool).await;
        if read.iter().all(|(_, _, block)| *block > 0) {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "still {read:?}");
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    let head = anvil.head().await;
    wait_for_synced(&follower, head).await;
    wait_for_synced(&writer, head).await;
    let read = tokens(&follower, &fixture).await;
    assert_eq!(read, tokens(&writer, &fixture).await);
    assert_eq!(read.len(), pending.len());
    for token in &read {
        assert!(token.symbol.is_some() && token.name.is_some() && token.decimals.is_some());
        assert!((1..=head).contains(&token.metadata_block), "{token:?}");
    }
    stop_follower.cancel();
    follower_exit.await.unwrap().unwrap();
    stop_writer.cancel();
    assert_eq!(writer_exit.await.unwrap().unwrap(), Exit::Shutdown);
}
