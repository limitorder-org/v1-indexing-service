//! The stream's close against a backlog (API.md 4.3; SYNC.md 7.3, 7.5): connections with many messages still queued
//! when their close is signalled. The test and the server share one thread, so the messages are queued and the close
//! signalled with no await between them: every connection starts on its backlog only after the signal, whatever the
//! timing. And a reload that overtakes a connection's handshake, made by a layer around the API between the handler's
//! answer and its sending: every time after the handler took its deployment, before the connection starts.

use futures_util::{SinkExt, StreamExt};
use olobook_indexer::api::server::{router, serve};
use olobook_indexer::api::state::{ApiState, Served};
use olobook_indexer::view::{FinalizedMessage, Publisher};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;

use crate::api::{server, tls};
use crate::support::pg::TestDb;

type Socket =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// The server's limit of open streams (`max_stream_connections` in api.rs's server).
const CLIENTS: usize = 10;
/// Messages queued for each connection at once, far fewer than the 1,000 that close a stream with 1013.
const QUEUED: usize = 200;

/// A connection's next frame within 5 s: a text, or a close's code and reason.
async fn next(socket: &mut Socket) -> Option<Result<String, (u16, String)>> {
    match tokio::time::timeout(Duration::from_secs(5), socket.next()).await {
        Ok(Some(Ok(Message::Text(text)))) => Some(Ok(text.to_string())),
        Ok(Some(Ok(Message::Close(Some(frame))))) => {
            Some(Err((u16::from(frame.code), frame.reason.to_string())))
        }
        _ => None,
    }
}

/// `n` connections to the stream at `url`, each past its `hello`.
async fn connected(url: &str, n: usize) -> Vec<Socket> {
    let mut sockets = Vec::new();
    for _ in 0..n {
        let (mut socket, _) = tokio_tungstenite::connect_async(url).await.unwrap();
        let hello = next(&mut socket).await.unwrap().unwrap();
        assert!(hello.contains("\"hello\""), "{hello}");
        sockets.push(socket);
    }
    sockets
}

/// Queues `QUEUED` `finalized` messages, the served state's own finalized block again, under the view as it is.
fn queue(publisher: &Publisher) {
    let view = (*publisher.view()).clone();
    let hash = publisher.with_served(|served| served.state().book().cursor().finalized_hash);
    for _ in 0..QUEUED {
        let message = FinalizedMessage {
            kind: "finalized",
            block: view.finalized_block,
            hash,
        };
        publisher.publish(&[], Some(message), view.clone()).unwrap();
    }
}

/// Each connection's next frame.
async fn first_frames(sockets: &mut [Socket]) -> Vec<Option<Result<String, (u16, String)>>> {
    let mut frames = Vec::new();
    for socket in sockets {
        frames.push(next(socket).await);
    }
    frames
}

fn reloads(n: usize) -> Vec<Option<Result<String, (u16, String)>>> {
    vec![Some(Err((4410, "reload_snapshot".to_owned()))); n]
}

/// Spec: API 4.3 (a reload's close, SYNC 7.3 and 7.5, goes before the messages still queued, on every connection; a
/// stream of the view's generation, resumed or begun with `hello`, gets every message published)
#[tokio::test]
async fn a_reload_closes_every_stream_before_its_backlog() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let (base, api, cancel) = server(&db, None).await;
    let publisher = Arc::clone(&api.registry.get("31337").unwrap().publisher);
    let url = format!("{}/v1/31337/stream", base.replace("http", "ws"));

    // the close signal goes before the backlog, on every connection, three times over
    let mut closes = Vec::new();
    for _ in 0..3 {
        let mut sockets = connected(&url, CLIENTS).await;
        queue(&publisher);
        publisher.reload_streams();
        closes.extend(first_frames(&mut sockets).await);
    }
    assert_eq!(closes, reloads(3 * CLIENTS), "the close signal first");

    check_resume(&publisher, &url).await;
    cancel.cancel();
}

/// A stream resumed under the view's generation and one begun with `hello` get every message queued, in order.
async fn check_resume(publisher: &Publisher, url: &str) {
    let view = publisher.view();
    let resume = format!(
        "{url}?after={}&hash={:#x}&generation={}",
        view.block, view.hash, view.generation
    );
    let (mut resumed, _) = tokio_tungstenite::connect_async(resume).await.unwrap();
    let mut begun = connected(url, 1).await;
    // a pong comes back once the connection's loop runs, after its subscription (API.md 4.3)
    resumed
        .send(Message::Ping(b"subscribed?".to_vec().into()))
        .await
        .unwrap();
    let pong = tokio::time::timeout(Duration::from_secs(5), resumed.next()).await;
    assert!(matches!(pong, Ok(Some(Ok(Message::Pong(_))))), "{pong:?}");
    queue(publisher);
    let finalized = format!(
        "{{\"type\":\"finalized\",\"block\":{},\"hash\":\"{:#x}\"}}",
        view.finalized_block,
        publisher.with_served(|served| served.state().book().cursor().finalized_hash)
    );
    let mut got = [Vec::new(), Vec::new()];
    for _ in 0..QUEUED {
        got[0].push(next(&mut resumed).await);
        got[1].push(next(&mut begun[0]).await);
    }
    let every = vec![Some(Ok(finalized)); QUEUED];
    assert_eq!(
        got,
        [every.clone(), every],
        "the messages of the view's generation"
    );
}

/// A frame `n` connections each get as their next.
fn all(
    n: usize,
    frame: Result<String, (u16, String)>,
) -> Vec<Option<Result<String, (u16, String)>>> {
    vec![Some(frame); n]
}

/// Spec: SYNC 7.6 (a stopping writer closes every stream with 1012 once it has sent every message published before;
/// new streams are refused from then on), API 4.3 (1012; a stopping writer refuses a new stream with `503 busy`)
#[tokio::test]
async fn a_stopping_writer_sends_what_it_published_before_its_close() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let (base, api, cancel) = server(&db, None).await;
    let publisher = Arc::clone(&api.registry.get("31337").unwrap().publisher);
    let url = format!("{}/v1/31337/stream", base.replace("http", "ws"));
    let finalized = format!(
        "{{\"type\":\"finalized\",\"block\":{},\"hash\":\"{:#x}\"}}",
        publisher.view().finalized_block,
        publisher.with_served(|served| served.state().book().cursor().finalized_hash)
    );

    // the backlog queued and the close asked with no await between: every connection meets both
    let mut sockets = connected(&url, CLIENTS).await;
    queue(&publisher);
    api.streams.close_all(true);
    for _ in 0..QUEUED {
        assert_eq!(
            first_frames(&mut sockets).await,
            all(CLIENTS, Ok(finalized.clone())),
            "every message published before the close"
        );
    }
    assert_eq!(
        first_frames(&mut sockets).await,
        all(CLIENTS, Err((1012, "service restart".to_owned()))),
        "then the close"
    );
    assert!(
        api.streams.closed(Duration::from_secs(5)).await,
        "every stream left"
    );
    match tokio_tungstenite::connect_async(&url).await {
        Err(tokio_tungstenite::tungstenite::Error::Http(response)) => {
            let body: serde_json::Value =
                serde_json::from_slice(response.body().as_deref().unwrap_or_default()).unwrap();
            assert_eq!(
                (response.status().as_u16(), body["error"]["code"].as_str()),
                (503, Some("busy")),
                "a new stream is refused: {body}"
            );
        }
        other => panic!("a new stream is refused, not {other:?}"),
    }
    cancel.cancel();
}

/// Spec: SYNC 7.6 (the close round sends every message published before it), API 4.3 (flow control: a connection more
/// than 1,000 messages behind closes with 1013, in the close round too)
#[tokio::test]
async fn a_close_round_behind_by_more_than_the_buffer_closes_with_1013() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let (base, api, cancel) = server(&db, None).await;
    let publisher = Arc::clone(&api.registry.get("31337").unwrap().publisher);
    let url = format!("{}/v1/31337/stream", base.replace("http", "ws"));
    let mut sockets = connected(&url, CLIENTS).await;
    // more than the buffer queued and the round asked with no await between: every connection lagged
    for _ in 0..6 {
        queue(&publisher);
    }
    api.streams.close_all(true);
    assert_eq!(
        first_frames(&mut sockets).await,
        all(CLIENTS, Err((1013, "too far behind".to_owned()))),
    );
    cancel.cancel();
}

/// What overtakes a connection's handshake.
#[derive(Clone, Copy, Debug)]
enum Overtaking {
    /// A takeover that does not keep the follower's state (SYNC.md 7.3), or a follower's reload (7.5 step 4): another
    /// publisher in place of the one the handler took.
    Takeover,
    /// A resync's stop (SYNC.md 7.4 step 2): the streams close, the publisher stays.
    Stop,
}

/// Does `overtaking` to the deployment `api` serves.
fn overtake(api: &ApiState, overtaking: Overtaking) {
    let served = api.registry.get("31337").unwrap();
    match overtaking {
        Overtaking::Takeover => {
            let view = (*served.publisher.view()).clone();
            let state = served
                .publisher
                .with_served(|served| served.state().clone());
            let held = Some(Arc::clone(&served.publisher));
            let publisher = Publisher::at_start(held, (view, &state), false, 3_600);
            api.registry.insert(Served {
                target: served.target,
                path: served.path.clone(),
                chain: served.chain.clone(),
                publisher,
                providers: None,
                snapshot: Mutex::new(None),
            });
        }
        Overtaking::Stop => served.publisher.reload_streams(),
    }
}

/// Another server of `api`, which does the overtaking `pending` holds once a handler answered, before its answer is
/// sent; its base URL.
async fn overtaken(
    api: &Arc<ApiState>,
    pending: &Arc<Mutex<Option<Overtaking>>>,
    cancel: &CancellationToken,
) -> String {
    let (state, pending) = (Arc::clone(api), Arc::clone(pending));
    let layer = axum::middleware::from_fn(
        move |request: axum::extract::Request, next: axum::middleware::Next| {
            let (state, pending) = (Arc::clone(&state), Arc::clone(&pending));
            async move {
                // the handler took its deployment and answered; its connection starts once the answer is sent
                let response = next.run(request).await;
                if let Some(overtaking) = pending.lock().unwrap().take() {
                    overtake(&state, overtaking);
                }
                response
            }
        },
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(serve(
        listener,
        router(Arc::clone(api)).layer(layer),
        cancel.clone(),
    ));
    base
}

/// Spec: API 4.3 (a new publisher, and a resync's stop, close the streams open before them with 4410, SYNC 7.3, 7.4
/// step 2 and 7.5: a stream whose handshake one overtakes closes with 4410 before anything is sent)
#[tokio::test]
async fn a_reload_during_the_handshake_closes_the_stream() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let (_, api, cancel) = server(&db, None).await;
    let pending = Arc::new(Mutex::new(None));
    let base = overtaken(&api, &pending, &cancel).await;
    let url = format!("{}/v1/31337/stream", base.replace("http", "ws"));
    let mut frames = Vec::new();
    for overtaking in [Overtaking::Takeover, Overtaking::Stop] {
        *pending.lock().unwrap() = Some(overtaking);
        let (mut socket, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
        frames.push(next(&mut socket).await);
    }
    assert_eq!(frames, reloads(2), "closed before anything is sent");
    cancel.cancel();
}
