//! Tests of the follower (SYNC.md 7.5, 7.8): the resume after a close, a stop at once whatever the follower awaits,
//! the frames already received applied before a stop, and a stopped follower that does not wait for the writer.

use super::stream::{apply, closed_with, connected, frames};
use super::*;
use crate::view::wire::{self, Incoming};
use tokio_tungstenite::tungstenite::Message;

/// A publisher of a book with no log at block 9, its writer's head 9.
pub(super) fn publisher() -> Arc<Publisher> {
    let config = olobook_core::state::DeploymentConfig {
        chain_id: 31_337,
        book: alloy_primitives::Address::repeat_byte(0xb0),
    };
    let cursor = olobook_core::state::types::Cursor {
        block: 9,
        hash: B256::repeat_byte(9),
        time: 1_009,
        finalized_block: 9,
        finalized_hash: B256::repeat_byte(9),
    };
    let view = PublishedView {
        generation: 5,
        block: 9,
        hash: cursor.hash,
        time: cursor.time,
        finalized_block: 9,
        status: CursorStatus::Live,
        chain_head: 9,
    };
    let state = DeploymentState::new(
        config,
        olobook_core::state::Sources::default(),
        alloy_primitives::Address::ZERO,
        cursor,
    );
    Arc::new(Publisher::new(view, state, 3_600))
}

/// Spec: SYNC 7.5 step 4 (a follower stopped to take over first applies what its stream already holds), 7.6 (the
/// writer's last blocks reach a follower that takes over)
#[tokio::test]
async fn a_stop_applies_the_frames_already_received_first() {
    use futures_util::SinkExt;
    let (near, far) = tokio::io::duplex(1 << 20);
    let (client, server) = tokio::join!(
        tokio_tungstenite::client_async("ws://localhost/v1/31337/stream", near),
        tokio_tungstenite::accept_async(far),
    );
    let (mut socket, mut server) = (client.unwrap().0, server.unwrap());
    for head in 10..=200_u64 {
        let text =
            format!(r#"{{"type":"heartbeat","chainHead":{head},"syncedBlock":9,"status":"live"}}"#);
        server.send(Message::Text(text.into())).await.unwrap();
    }
    let (publisher, stop) = (publisher(), CancellationToken::new());
    // stopped before a frame is read: they were received all the same
    stop.cancel();
    let applied = Arc::clone(&publisher);
    tokio::spawn(async move {
        let work = async {
            let ended = frames(&mut socket, (&applied, &mut None), &stop, &|| {}).await;
            assert_eq!(ended, Ok(Session::Cancelled));
        };
        until_stopped(&stop, work).await;
    })
    .await
    .unwrap();
    assert_eq!(publisher.view().chain_head, 200, "every frame received");
    drop(server);
}

/// Spec: SYNC 7.5 step 3 (each heartbeat's `chainHead` and `status` are the writer's: the follower's view takes them,
/// so that its readers and its own heartbeats see the writer's pause and its lift, at the same block too; one with a
/// `status` it does not know keeps the view's, API 1.8), 6.4 step 3, API 4.3 (a heartbeat has its `status`)
#[test]
fn a_heartbeat_carries_the_writers_status() {
    let publisher = publisher();
    let mut paused = None;
    let mut beat = |text: &str| {
        let incoming = wire::parse(text).unwrap().unwrap();
        apply((&publisher, &mut paused), incoming).unwrap();
    };
    let seen = || (publisher.view().chain_head, publisher.view().status);
    beat(r#"{"type":"heartbeat","chainHead":10,"syncedBlock":9,"status":"paused"}"#);
    assert_eq!(seen(), (10, CursorStatus::Paused), "the writer's pause");
    assert!(wire::parse(r#"{"type":"heartbeat","chainHead":11,"syncedBlock":9}"#).is_err());
    beat(r#"{"type":"heartbeat","chainHead":11,"syncedBlock":9,"status":"halted"}"#);
    assert_eq!(
        seen(),
        (11, CursorStatus::Paused),
        "an unknown status: kept"
    );
    beat(r#"{"type":"heartbeat","chainHead":11,"syncedBlock":9,"status":"live"}"#);
    assert_eq!(seen(), (11, CursorStatus::Live), "lifted at the same block");
}

/// An empty block `number` after the publisher's served state, its message with the hashes the core gives the state
/// after it, as the writer's publish carries them.
pub(super) fn empty_block(publisher: &Publisher, number: u64) -> Incoming {
    let hash = B256::repeat_byte(u8::try_from(number).unwrap());
    let mut state = publisher.with_served(|served| served.state().clone());
    let parent = state.book().cursor().hash;
    let senders = BTreeMap::new();
    let input = olobook_core::state::BlockInput {
        number,
        hash,
        time: 1_000 + number,
        sources: None,
        logs: &[],
        senders: &senders,
    };
    let hashes = state.apply_block(&input).unwrap().hashes;
    Incoming::Block(Box::new(crate::view::BlockMessage {
        kind: "block",
        number,
        hash,
        time: 1_000 + number,
        parent_hash: Some(parent),
        finalized: false,
        logs: Vec::new(),
        senders,
        tokens: Vec::new(),
        sources: None,
        book_hash: B256::from(hashes.book.to_be_bytes::<32>()),
        full_hash: B256::from(hashes.full.to_be_bytes::<32>()),
    }))
}

/// Spec: SYNC 7.5 step 3 (a paused writer publishes no block above the block its pause stands at, the cursor's when
/// the follower loaded the deployment paused, step 2, or the synced block of the heartbeat that said paused: a block
/// above it makes the follower's view `live`, as on a chain whose blocks keep coming no heartbeat comes; one at or
/// below it, published before the pause and replayed by the resume after a cold start, keeps it paused), 6.4
#[test]
fn only_a_block_above_the_pause_lifts_it() {
    // loaded paused while the cursor was at block 11, its snapshot at 9: the resume replays 10 and 11
    let state = publisher().with_served(|served| served.state().clone());
    let (view, mut paused) = loaded_at(&state, 5, (CursorStatus::Paused, 11));
    let publisher = Publisher::new(view, state, 3_600);
    let mut seen = |incoming: Incoming| {
        apply((&publisher, &mut paused), incoming).unwrap();
        let view = publisher.view();
        (view.block, view.status)
    };
    assert_eq!(
        seen(empty_block(&publisher, 10)),
        (10, CursorStatus::Paused)
    );
    assert_eq!(
        seen(empty_block(&publisher, 11)),
        (11, CursorStatus::Paused)
    );
    assert_eq!(
        seen(empty_block(&publisher, 12)),
        (12, CursorStatus::Live),
        "lifted"
    );
    // paused again, the writer at 13 while the follower is at 12
    let beat = r#"{"type":"heartbeat","chainHead":13,"syncedBlock":13,"status":"paused"}"#;
    assert_eq!(
        seen(wire::parse(beat).unwrap().unwrap()),
        (12, CursorStatus::Paused)
    );
    assert_eq!(
        seen(empty_block(&publisher, 13)),
        (13, CursorStatus::Paused)
    );
    assert_eq!(
        seen(empty_block(&publisher, 14)),
        (14, CursorStatus::Live),
        "lifted again"
    );
}

/// Spec: SYNC 7.5 (a follower stopped, as its process takes over or stops, does not wait for the writer's answer;
/// every request to the writer is bounded)
#[tokio::test]
async fn a_stopped_follower_does_not_wait_for_the_writers_info() {
    // the kernel completes the connection; nothing ever answers on it
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (follower, _) = follower_of(&format!("http://{}", silent.local_addr().unwrap()));
    let cancel = CancellationToken::new();
    let running = tokio::spawn(run(follower, cancel.clone()));
    // its `/v1/info` request sent, never answered
    let asked = tokio::time::timeout(Duration::from_secs(5), silent.accept()).await;
    assert!(asked.is_ok(), "the writer's info was never asked for");
    cancel.cancel();
    let ended = tokio::time::timeout(Duration::from_secs(2), running).await;
    assert_eq!(
        ended.map(|joined| joined.unwrap()),
        Ok(Ok(())),
        "the stop waited for the writer's answer"
    );
}

/// A follower of no deployment, on a database it never reaches, whose writer's row names `endpoint`; what it shares.
pub(super) fn follower_of(endpoint: &str) -> (Follower, Arc<Following>) {
    drop(rustls::crypto::ring::default_provider().install_default());
    let none = "postgres://localhost:1/none";
    let text = format!("[database]\nurl = \"{none}\"\n");
    let config = crate::config::parse(&text, &BTreeMap::<String, String>::new()).unwrap();
    let following = Arc::new(Following::default());
    following.rows.send_replace(Some(WriterRow {
        endpoint: endpoint.to_owned(),
        epoch: 1,
        handover: None,
    }));
    let follower = Follower {
        pool: sqlx::postgres::PgPoolOptions::new()
            .connect_lazy(none)
            .unwrap(),
        config: Arc::new(config),
        shared: Shared {
            registry: Arc::default(),
            liveness: Arc::default(),
            clock: Arc::new(crate::clock::SystemClock),
            role: Arc::new(std::sync::RwLock::new(crate::api::state::Role::Follower)),
            controls: Arc::default(),
            streams: Arc::default(),
        },
        client: client().unwrap(),
        following: Arc::clone(&following),
    };
    (follower, following)
}

/// A writer's API that answers every request with its `/v1/info` of this build's reducer version and rebuild epoch.
async fn answering() -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let body = format!(
        r#"{{"service":{{"reducerVersion":{},"rebuildEpoch":{}}}}}"#,
        olobook_core::REDUCER_VERSION,
        crate::store::migrate::rebuild_epoch().unwrap()
    );
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut request = vec![0_u8; 4_096];
            drop(stream.read(&mut request).await);
            let answer = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            drop(stream.write_all(answer.as_bytes()).await);
        }
    });
    base
}

/// Spec: SYNC 7.5 (a request to the writer that fails is tried again at the endpoint the writer's row names then: a
/// writer that died before the next one registered is not asked for ever)
#[tokio::test]
async fn the_writers_info_is_asked_again_where_its_row_names_then() {
    // a writer that died: each connection closed unanswered
    let dead = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (follower, following) = follower_of(&format!("http://{}", dead.local_addr().unwrap()));
    let cancel = CancellationToken::new();
    let running = tokio::spawn(run(follower, cancel.clone()));
    let asked = tokio::time::timeout(Duration::from_secs(5), dead.accept()).await;
    drop(asked.unwrap().unwrap());
    // the next writer registers
    following.rows.send_replace(Some(WriterRow {
        endpoint: answering().await,
        epoch: 2,
        handover: None,
    }));
    let ended = tokio::time::timeout(Duration::from_secs(5), running).await;
    cancel.cancel();
    assert_eq!(
        ended.map(|joined| joined.unwrap()),
        Ok(Ok(())),
        "the follower asked the writer that died again"
    );
    assert!(following.loaded(), "it followed the new writer");
}

/// Spec: SYNC 7.8 (the successor's step 4: once the state it follows is at the cursor or 1 s has passed, it stops
/// following the deployment, whatever the follower awaits, and loads it by 7.3 with nothing applied after)
#[tokio::test]
async fn a_stop_ends_the_following_at_once_whatever_it_awaits() {
    let following = Following::default();
    let dropped = follow_forever(&following, "31337");
    let stopped = tokio::time::timeout(Duration::from_secs(5), following.stop("31337")).await;
    assert!(stopped.is_ok(), "the stop waited on the follower's await");
    assert!(
        dropped.load(Ordering::Acquire),
        "the following ended before the stop returned"
    );
}

/// Spec: SYNC 7.5 step 4 (a dropped stream resumes from its last applied block, at once after a close with 1012,
/// 1 s after any other drop; a `4410 reload_snapshot` reloads)
#[test]
fn a_close_with_1012_resumes_at_once() {
    assert_eq!(closed_with(1012), Session::Resume { at_once: true });
    assert_eq!(closed_with(4410), Session::Reload);
    assert_eq!(closed_with(1013), Session::Resume { at_once: false });
    assert_eq!(resume_after(true), None);
    assert_eq!(resume_after(false), Some(Duration::from_secs(1)));
}

/// The acceptance deployment's chain, its providers never reached.
fn chain() -> ChainConfig {
    let text = "[database]\nurl = \"postgres://localhost:1/none\"\n[[chains]]\nchain_id = 31337\nname = \"a\"\n\
                rpc_http = [\"http://127.0.0.1:1\"]\n[chains.book]\naddress = \"0x1111111111111111111111111111111111111111\"\n\
                start_block = 1\n";
    crate::config::parse(text, &BTreeMap::<String, String>::new())
        .unwrap()
        .chains
        .remove(0)
}

/// Spec: SYNC 7.5 (each connection to the writer, a stream's WebSocket with its handshake, is made within 5 s; one that
/// is not fails as a dropped stream does, and is tried again), CONTRIBUTING R24
#[tokio::test(start_paused = true)]
async fn a_stream_to_a_writer_that_never_answers_gives_up_after_5_s() {
    // the kernel completes the connection; nothing ever answers the handshake
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", silent.local_addr().unwrap());
    let (follower, _) = follower_of(&endpoint);
    let publisher = publisher();
    let started = tokio::time::Instant::now();
    let session = (endpoint.as_str(), "31337");
    let ended = connected(
        &follower,
        session,
        (&publisher, &mut None),
        &CancellationToken::new(),
        &|| {},
    )
    .await;
    assert_eq!(
        (ended, started.elapsed()),
        (
            Ok(Session::Resume { at_once: false }),
            Duration::from_secs(5)
        )
    );
}

/// Spec: SYNC 7.5 (each part of an HTTP answer from the writer, a snapshot's body included, comes within 30 s; one that
/// does not fails as a failed load does), CONTRIBUTING R24
#[tokio::test]
async fn an_answer_whose_body_stops_coming_gives_up_after_30_s() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    drop(rustls::crypto::ring::default_provider().install_default());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "http://{}/v1/31337/snapshot",
        listener.local_addr().unwrap()
    );
    // the headers, then silence, the connection kept open
    let answering = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = vec![0_u8; 4_096];
        drop(stream.read(&mut request).await);
        let head = "HTTP/1.1 200 OK\r\ncontent-length: 1000\r\n\r\nzstd";
        stream.write_all(head.as_bytes()).await.unwrap();
        std::future::pending::<()>().await;
    });
    let response = client().unwrap().get(url).send().await.unwrap();
    // the clock paused once the connection is made and the headers are in: no real wait is advanced past
    tokio::time::pause();
    let started = tokio::time::Instant::now();
    let body = response.bytes().await;
    let waited = started.elapsed();
    assert!(body.is_err_and(|error| error.is_timeout()));
    assert!(
        // the paused clock moves timers by the millisecond
        (Duration::from_secs(29)..=Duration::from_secs(31)).contains(&waited),
        "{waited:?}"
    );
    answering.abort();
}

/// Spec: SYNC 7.5 (a deployment's following, once stopped, ends at once, whatever it waits on: here the writer's
/// answer for its snapshot), 7.8 (the successor's step 4: it stops following the deployment, then loads it by 7.3)
#[tokio::test]
async fn a_following_stopped_while_it_loads_a_snapshot_ends_at_once() {
    // the kernel completes the connection; nothing ever answers the request
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (follower, following) = follower_of(&format!("http://{}", silent.local_addr().unwrap()));
    let loaded: Arc<dyn Fn() + Send + Sync> = Arc::new(|| {});
    let path = (chain(), "31337".to_owned());
    let task = tokio::spawn(follow_chain(
        follower,
        path,
        CancellationToken::new(),
        loaded,
    ));
    let asked = tokio::time::timeout(Duration::from_secs(5), silent.accept()).await;
    assert!(asked.is_ok(), "the snapshot was never asked for");
    let stopped = tokio::time::timeout(Duration::from_secs(2), following.stop("31337")).await;
    assert!(stopped.is_ok(), "the stop waited on the writer's answer");
    let ended = tokio::time::timeout(Duration::from_secs(1), task).await;
    assert!(ended.is_ok(), "the following's task went on");
}

/// A writer's API that answers every request with `status` and `body`; how many it was asked.
async fn refusing_with(
    status: &'static str,
    body: String,
) -> (String, Arc<std::sync::atomic::AtomicUsize>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let asked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&asked);
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            counted.fetch_add(1, Ordering::SeqCst);
            let mut request = vec![0_u8; 4_096];
            drop(stream.read(&mut request).await);
            let answer = format!(
                "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\
                 \r\n{body}",
                body.len()
            );
            drop(stream.write_all(answer.as_bytes()).await);
        }
    });
    (base, asked)
}

/// The API's error body of `code` (API.md 1.5).
fn error_body(code: &str) -> String {
    format!(r#"{{"meta":null,"error":{{"code":"{code}","message":"refused","details":null}}}}"#)
}

/// Spec: SYNC 7.5 (a deployment the writer answers with `503 syncing`, or with the API's own `404 not_found`, is asked
/// again every 10 s and counts as loaded; a snapshot answered any other way, a `503 busy`, a `404` without that code,
/// is a failed load, tried again 1 s later), API 1.5 (the answers told apart by their status and code)
#[tokio::test]
async fn a_snapshot_the_writer_lacks_is_asked_again_later_and_any_other_refusal_soon() {
    const MISSING: &str = "404 Not Found";
    const UNAVAILABLE: &str = "503 Service Unavailable";
    let cases = [
        (UNAVAILABLE, error_body("syncing"), false, 1),
        (MISSING, error_body("not_found"), false, 1),
        (UNAVAILABLE, error_body("busy"), true, 0),
        (UNAVAILABLE, error_body("not_found"), true, 0),
        (MISSING, error_body("syncing"), true, 0),
        (MISSING, r#"{"message":"no route"}"#.to_owned(), true, 0),
        (MISSING, "<html>404 Not Found</html>".to_owned(), true, 0),
    ];
    let asked = cases.map(|(status, body, asked_again, loaded)| async move {
        let (endpoint, asked) = refusing_with(status, body.clone()).await;
        let (follower, _) = follower_of(&endpoint);
        let loads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = Arc::clone(&loads);
        let on_loaded: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            counted.fetch_add(1, Ordering::SeqCst);
        });
        let path = (chain(), "31337".to_owned());
        let task = tokio::spawn(follow_chain(
            follower,
            path,
            CancellationToken::new(),
            on_loaded,
        ));
        // 3 s: past a failed load's 1 s, well before the 10 s of a deployment the writer lacks
        let again = tokio::time::timeout(Duration::from_secs(3), async {
            while asked.load(Ordering::SeqCst) < 2 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .is_ok();
        task.abort();
        assert_eq!(
            (again, loads.load(Ordering::SeqCst)),
            (asked_again, loaded),
            "{status} {body}: asked again within 3 s, counted as loaded"
        );
    });
    futures_util::future::join_all(asked).await;
}

/// A following of the deployment at `path` that never ends and never looks at its stop, as one awaiting a connect or a
/// snapshot's body that never comes: whether it was dropped.
pub(crate) fn follow_forever(following: &Following, path: &str) -> Arc<AtomicBool> {
    /// Sets its flag when dropped.
    struct Dropped(Arc<AtomicBool>);
    impl Drop for Dropped {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }
    let (stop, ended) = following.register(path, &CancellationToken::new());
    let dropped = Arc::new(AtomicBool::new(false));
    let guard = Dropped(Arc::clone(&dropped));
    tokio::spawn(async move {
        let work = async move {
            let _guard = guard;
            std::future::pending::<()>().await;
        };
        until_stopped(&stop, work).await;
        ended.send_replace(true);
    });
    dropped
}
