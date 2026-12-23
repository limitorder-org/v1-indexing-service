//! Tests of a follower's reading of the writer's stream (SYNC.md 7.5 step 4; API.md 4.3): the size of a message it
//! takes, and what follows a read that fails, against a writer of raw connections.

use futures_util::SinkExt;
use tokio::io::AsyncWriteExt;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;

use super::super::tests::{empty_block, follower_of, publisher};
use super::*;

const MIB: usize = 1024 * 1024;

/// What the writer does with one connection, its handshake done.
enum Does {
    /// Closes it with this code.
    Close(u16),
    /// Drops it, with no close.
    Drop,
    /// Announces a message of this many bytes, then drops it.
    Announce(usize),
    /// Sends this message, then closes with 1012.
    Send(String),
}

/// A writer that does each of `each` with one connection, in order; its endpoint.
async fn writer(each: Vec<Does>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        for does in each {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            let close = |code: u16| CloseFrame {
                code: code.into(),
                reason: "".into(),
            };
            match does {
                Does::Close(code) => socket.close(Some(close(code))).await.unwrap(),
                Does::Drop => {}
                Does::Announce(bytes) => {
                    // a final text frame's header, its length in 8 bytes (RFC 6455, 5.2)
                    let mut header = vec![0x81, 127];
                    header.extend_from_slice(&u64::try_from(bytes).unwrap().to_be_bytes());
                    socket.get_mut().write_all(&header).await.unwrap();
                }
                Does::Send(text) => {
                    socket.send(Message::Text(text.into())).await.unwrap();
                    socket.close(Some(close(1012))).await.unwrap();
                }
            }
        }
    });
    endpoint
}

/// One session with the writer at `endpoint`, `broken` kept by the caller as the follower keeps it.
async fn once(endpoint: &str, publisher: &Publisher, broken: &mut Option<(u64, B256)>) -> Session {
    let (follower, _following) = follower_of(endpoint);
    let (at, cancel) = ((endpoint, "31337"), CancellationToken::new());
    let mut paused = None;
    let followed = (publisher, &mut paused);
    let ended = session(&follower, at, followed, broken, &cancel, &|| {});
    tokio::time::timeout(Duration::from_secs(60), ended)
        .await
        .expect("the session ends")
}

const LATER: Session = Session::Resume { at_once: false };

/// Spec: API 4.3 (a client takes a frame, and a message, of up to 128 MiB), SYNC 7.5 step 4 (so does a follower: one of
/// more than a library's usual 64 MiB is applied; one over the limit, its size in its frame's header, reloads from the
/// writer's snapshot at once)
#[tokio::test]
async fn a_message_of_up_to_128_mib_is_taken_and_a_larger_one_reloads_at_once() {
    let padding = "0".repeat(65 * MIB);
    let long = format!(
        r#"{{"type":"heartbeat","chainHead":11,"syncedBlock":9,"status":"live","padding":"{padding}"}}"#
    );
    let endpoint = writer(vec![
        Does::Send(long),
        Does::Announce(128 * MIB),
        Does::Announce(128 * MIB + 1),
    ])
    .await;
    let publisher = publisher();
    let broken = &mut None;
    let taken = once(&endpoint, &publisher, broken).await;
    assert_eq!(taken, Session::Resume { at_once: true });
    assert_eq!(publisher.view().chain_head, 11, "the message is applied");
    assert_eq!(
        once(&endpoint, &publisher, broken).await,
        LATER,
        "128 MiB: not refused for its size, the connection dropped"
    );
    assert_eq!(
        once(&endpoint, &publisher, &mut None).await,
        Session::Reload,
        "a byte more: the first is enough"
    );
}

/// Spec: SYNC 7.5 step 4 (an open stream whose read fails resumes from its last applied block, 1 s after; a second
/// such failure with the same last applied block reloads; a close with 1009 is one; a connection that is refused and
/// any other close are neither), API 4.3
#[tokio::test]
async fn a_second_failed_read_at_one_block_reloads() {
    let endpoint = writer(vec![
        Does::Drop,
        Does::Close(1013),
        Does::Close(1009),
        Does::Drop,
        Does::Close(1009),
    ])
    .await;
    // a port no one listens on
    let refusing = {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        format!("http://{}", listener.local_addr().unwrap())
    };
    let publisher = publisher();
    let broken = &mut None;
    assert_eq!(once(&refusing, &publisher, broken).await, LATER, "refused");
    assert_eq!(once(&endpoint, &publisher, broken).await, LATER, "failed");
    assert_eq!(once(&refusing, &publisher, broken).await, LATER, "refused");
    assert_eq!(once(&endpoint, &publisher, broken).await, LATER, "closed");
    assert_eq!(
        once(&endpoint, &publisher, broken).await,
        Session::Reload,
        "a second failure at block 9, a close with 1009"
    );
    let broken = &mut None;
    assert_eq!(once(&endpoint, &publisher, broken).await, LATER, "failed");
    apply((&publisher, &mut None), empty_block(&publisher, 10)).unwrap();
    assert_eq!(
        once(&endpoint, &publisher, broken).await,
        LATER,
        "the first at block 10"
    );
}
