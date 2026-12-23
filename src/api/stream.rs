//! The event stream (API.md 4.2, 4.3). `GET /events` resumes a client from its last applied block out of the events
//! window, within the response's view: a window whose block at the view's height is not the view's is read again from
//! the published view (1.3). The WebSocket `/stream` sends, in order, a resume as `/events` would (or a
//! `hello` frame without one) and then every published message, each block once; a heartbeat after 10 s without a
//! message; it closes with 1013 when the client falls 1,000 messages behind, 4410 `reload_snapshot` for a resume the
//! service cannot continue, and 1012 when a writer stops (SYNC.md 7.6), once it has sent every message published
//! before: a stopping writer refuses new streams with `503 busy`. A reload's close goes before any message still
//! queued (SYNC.md 7.3, 7.5); a reload from the moment a connection takes its deployment, during its handshake
//! included, closes it.

use alloy_primitives::B256;
use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::broadcast::error::RecvError;

use super::error::ApiError;
use super::list::{PAGE_MAX, fitting_sizes};
use super::meta::{Needs, at_one_view, consistent};
use super::params::Params;
use super::server::json_response;
use super::state::{ApiState, Refused, Served, paths};
use crate::view::{Resume, Resumed};

/// API.md 4.2: the events' parameters.
pub const EVENTS_PARAMS: &[&str] = &["after", "hash", "generation", "limit"];
/// API.md 4.3: the stream's parameters.
pub const STREAM_PARAMS: &[&str] = &["after", "hash", "generation"];

/// API.md 4.3: a heartbeat after 10 s without another message.
const HEARTBEAT: Duration = Duration::from_secs(10);

/// API.md 4.2: `limit` 1 to 1,000, 100 by default.
const DEFAULT_LIMIT: u64 = 100;
const MAX_LIMIT: u64 = 1_000;

/// The deployment at `path`; `503 syncing` for one the process configures and does not hold yet, with the progress its
/// `/v1/info` reports (API.md 1.5, 2.1; SYNC.md 7.5: a follower's whose writer has no snapshot of it), and `404
/// not_found` for one it does not configure.
pub fn served(state: &ApiState, path: &str) -> Result<Arc<Served>, ApiError> {
    state.registry.get(path).ok_or_else(|| {
        if paths(&state.chains).iter().any(|named| named == path) {
            ApiError::syncing(Some(json!({ "phase": "starting" })))
        } else {
            ApiError::not_found(format!("no chain {path}"))
        }
    })
}

/// A client's last applied block (API.md 4.2): `after`, `hash`, `generation`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct From {
    after: u64,
    hash: B256,
    generation: i64,
}

fn from(params: &Params, required: bool) -> Result<Option<From>, ApiError> {
    let after = params.number("after", 0, u64::MAX)?;
    let hash = params.hash("hash")?;
    let generation = params.number("generation", 0, i64::MAX.unsigned_abs())?;
    match (after, hash, generation) {
        (Some(after), Some(hash), Some(generation)) => Ok(Some(From {
            after,
            hash,
            // below i64::MAX by the range above
            generation: i64::try_from(generation).unwrap_or(i64::MAX),
        })),
        (None, None, None) if !required => Ok(None),
        _ => Err(ApiError::bad_request(
            "after",
            "after, hash and generation go together",
        )),
    }
}

/// API.md 4.2, 7: a page that would exceed 16 MiB of JSON keeps the blocks that fit, at least one, and gives `next`.
fn cut(mut page: Resume) -> Resume {
    let fits = fitting_sizes(page.blocks.iter().map(|block| block.json.len()), PAGE_MAX);
    if fits < page.blocks.len() {
        page.blocks.truncate(fits);
        page.next = page.blocks.last().map(|block| block.number);
    }
    page
}

/// `GET /v1/{chain}/events` (API.md 4.2).
pub async fn events(
    State(state): State<Arc<ApiState>>,
    Path(chain): Path<String>,
    Query(pairs): Query<Vec<(String, String)>>,
) -> Result<Response, ApiError> {
    let served = served(&state, &chain)?;
    let params = Params::new(pairs, EVENTS_PARAMS)?;
    let from =
        from(&params, true)?.ok_or_else(|| ApiError::bad_request("after", "after is required"))?;
    let limit = params
        .number("limit", 1, MAX_LIMIT)?
        .unwrap_or(DEFAULT_LIMIT);
    let limit = usize::try_from(limit).unwrap_or(usize::MAX);
    let min_block = params.min_block()?;
    let (state, served) = (&*state, &*served);
    let (meta, resume) = at_one_view(|attempts| async move {
        let view = || served.publisher.view();
        let (meta, tx) = consistent(
            &state.pool,
            served.target,
            view,
            Needs::Live,
            min_block,
            &attempts,
        )
        .await?;
        drop(tx);
        if from.generation != meta.generation {
            return Err(ApiError::reload_snapshot().with_meta(meta));
        }
        // the page is of the view the meta names: a window that moved since starts the read again (API.md 1.3)
        let upto = Some((meta.synced_block, meta.synced_hash));
        match served.publisher.resume(from.after, from.hash, upto, limit) {
            Resumed::Page(resume) => Ok((meta, resume)),
            Resumed::Reload => Err(ApiError::reload_snapshot().with_meta(meta)),
            Resumed::Moved => Err(ApiError::moved()),
        }
    })
    .await?;
    let resume = cut(resume);
    let meta = serde_json::to_string(&meta).map_err(|e| ApiError::internal(e.to_string()))?;
    let next = resume
        .next
        .map_or_else(|| "null".to_owned(), |n| n.to_string());
    let blocks: Vec<&str> = resume.blocks.iter().map(|b| &*b.json).collect();
    let body = format!(
        r#"{{"meta":{meta},"blocks":[{}],"next":{next}}}"#,
        blocks.join(",")
    );
    let mut response = (StatusCode::OK, body).into_response();
    response.headers_mut().insert(
        axum::http::header::CONTENT_TYPE,
        axum::http::HeaderValue::from_static("application/json; charset=utf-8"),
    );
    Ok(response)
}

/// `WS /v1/{chain}/stream` (API.md 4.3).
pub async fn stream(
    upgrade: WebSocketUpgrade,
    State(state): State<Arc<ApiState>>,
    Path(chain): Path<String>,
    Query(pairs): Query<Vec<(String, String)>>,
) -> Result<Response, ApiError> {
    let served = served(&state, &chain)?;
    // subscribed as the deployment is taken: a reload from now on, during the handshake included, closes this
    // connection (API.md 4.3; SYNC.md 7.3, 7.5)
    let reloads = served.publisher.reloads();
    let params = Params::new(pairs, STREAM_PARAMS)?;
    let from = from(&params, false)?;
    // subscribed before the admission: a close round asked from now on closes this connection too
    let closes = state.streams.closes();
    // API.md 4.3: a stopping writer refuses new streams; API.md 7: at most `max_stream_connections` per process. The
    // admission counts the stream until its guard drops, its upgrade failed included, so a stop waits only for streams
    // that run (SYNC.md 7.6)
    let admitted = match state.streams.enter(state.max_streams) {
        Ok(admitted) => admitted,
        Err(refused) => {
            let stopping = refused == Refused::Stopping;
            return Ok(json_response(
                StatusCode::SERVICE_UNAVAILABLE,
                &ApiError::stream_refused(stopping).body(),
            ));
        }
    };
    let label = crate::metrics::chain(served.target.chain_id);
    // one more than before, far below u64::MAX
    crate::metrics::stream_subscribers(
        &label,
        u64::try_from(admitted.before)
            .unwrap_or(u64::MAX)
            .saturating_add(1),
    );
    Ok(upgrade.on_upgrade(move |socket| async move {
        run(socket, (&state, closes, reloads), &served, from).await;
        drop(admitted);
        let open = state.streams.open();
        crate::metrics::stream_subscribers(&label, u64::try_from(open).unwrap_or(u64::MAX));
    }))
}

/// What a published message says about the blocks it carries.
#[derive(Deserialize)]
struct Kind {
    #[serde(rename = "type")]
    kind: String,
    number: Option<u64>,
    #[serde(rename = "toBlock")]
    to_block: Option<u64>,
}

fn close(code: u16, reason: &'static str) -> Message {
    Message::Close(Some(CloseFrame {
        code,
        reason: reason.into(),
    }))
}

/// The connection's start: a `hello` frame without a resume, else the resume's blocks (API.md 4.3); the last block
/// sent, none when the connection closed (a resume it cannot continue, of another generation among them, closes with
/// 4410).
async fn start(socket: &mut WebSocket, served: &Served, from: Option<From>) -> Option<u64> {
    let view = served.publisher.view();
    let Some(from) = from else {
        let hello = json!({ "type": "hello", "generation": view.generation }).to_string();
        socket.send(Message::Text(hello.into())).await.ok()?;
        return Some(view.block);
    };
    let resume = if from.generation == view.generation {
        served
            .publisher
            .resume(from.after, from.hash, None, usize::MAX)
    } else {
        Resumed::Reload
    };
    let Resumed::Page(resume) = resume else {
        let _closed = socket.send(close(4410, "reload_snapshot")).await;
        return None;
    };
    let mut last = from.after;
    for block in resume.blocks {
        last = block.number;
        let text = Message::Text((*block.json).into());
        socket.send(text).await.ok()?;
    }
    Some(last)
}

/// What sending one published message left the connection to do.
enum Sent {
    /// Go on.
    Open,
    /// The connection is closed (by this side, or the client went).
    Closed,
}

/// Sends one published message (`text`), each block once: a block sent with the resume already is skipped.
async fn send(socket: &mut WebSocket, last: &mut u64, text: &str) -> Sent {
    let kind = serde_json::from_str::<Kind>(text).ok();
    match kind
        .as_ref()
        .map(|k| (k.kind.as_str(), k.number, k.to_block))
    {
        // a block sent with the resume already
        Some(("block", Some(number), _)) if number <= *last => return Sent::Open,
        Some(("block", Some(number), _)) => *last = number,
        Some(("rollback", _, Some(to))) => *last = to,
        _ => {}
    }
    match socket.send(Message::Text(text.into())).await {
        Ok(()) => Sent::Open,
        Err(_) => Sent::Closed,
    }
}

/// A close round of a stopping writer (SYNC.md 7.6): every message published before it is sent, then the close 1012,
/// so that a follower holds every published block before the lock is free.
async fn close_after_published(
    socket: &mut WebSocket,
    last: &mut u64,
    published: &mut tokio::sync::broadcast::Receiver<Arc<str>>,
) {
    loop {
        match published.try_recv() {
            Ok(text) => {
                if let Sent::Closed = send(socket, &mut *last, &text).await {
                    return;
                }
            }
            Err(tokio::sync::broadcast::error::TryRecvError::Lagged(_)) => {
                let _closed = socket.send(close(1013, "too far behind")).await;
                return;
            }
            Err(
                tokio::sync::broadcast::error::TryRecvError::Empty
                | tokio::sync::broadcast::error::TryRecvError::Closed,
            ) => break,
        }
    }
    let _closed = socket.send(close(1012, "service restart")).await;
}

/// One connection: the resume (or `hello`), then the published messages, each block once. A reload since the
/// deployment was taken closes it before anything is sent. A reload's close and the process's end are taken before a
/// message still queued; a stopping writer's close round (SYNC.md 7.6) after every message published before it.
async fn run(
    mut socket: WebSocket,
    (state, mut closes, mut reloads): (
        &ApiState,
        tokio::sync::watch::Receiver<super::state::Closes>,
        tokio::sync::watch::Receiver<bool>,
    ),
    served: &Served,
    from: Option<From>,
) {
    // subscribed before the window is read: no message falls between the two
    let mut published = served.publisher.subscribe();
    // a reload during the handshake: nothing of the publisher it closed is sent (the connection holds the publisher,
    // the watch's sender: no error comes)
    if reloads.has_changed().unwrap_or(true) {
        let _overtaken = socket.send(close(4410, "reload_snapshot")).await;
        return;
    }
    let Some(mut last) = start(&mut socket, served, from).await else {
        return;
    };
    loop {
        tokio::select! {
            biased;
            _ = reloads.changed() => {
                let _reloaded = socket.send(close(4410, "reload_snapshot")).await;
                return;
            }
            () = state.cancel.cancelled() => {
                let _closed = socket.send(close(1012, "service restart")).await;
                return;
            }
            Ok(()) = closes.changed() => {
                close_after_published(&mut socket, &mut last, &mut published).await;
                return;
            }
            message = published.recv() => match message {
                Ok(text) => {
                    if let Sent::Closed = send(&mut socket, &mut last, &text).await {
                        return;
                    }
                }
                Err(RecvError::Lagged(_)) => {
                    let _closed = socket.send(close(1013, "too far behind")).await;
                    return;
                }
                Err(RecvError::Closed) => {
                    let _closed = socket.send(close(1012, "service restart")).await;
                    return;
                }
            },
            () = tokio::time::sleep(HEARTBEAT) => {
                let view = served.publisher.view();
                let heartbeat = json!({
                    "type": "heartbeat",
                    "chainHead": view.chain_head,
                    "syncedBlock": view.block,
                    "status": super::meta::status_name(view.status),
                })
                .to_string();
                if socket.send(Message::Text(heartbeat.into())).await.is_err() {
                    return;
                }
            }
            incoming = socket.recv() => {
                if !matches!(incoming, Some(Ok(_))) {
                    return;
                }
            }
        }
    }
}
