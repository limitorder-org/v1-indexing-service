//! One session of a follower's stream from the writer (SYNC.md 7.5 steps 3 and 4; API.md 4.3): connected from the last
//! applied block, its frames applied through the follower's publisher as the writer applied them, and how it ends: a
//! resume, at once or a second later, a snapshot loaded again, or the follower's stop.

use alloy_primitives::B256;
use futures_util::StreamExt;
use std::time::Duration;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::error::{CapacityError, Error};
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_util::sync::CancellationToken;

use super::{CONNECT_WITHIN, Follower, Following, RETRY};
use crate::store::cursor::CursorStatus;
use crate::view::wire::{self, Incoming};
use crate::view::{FinalizedMessage, PublishedView, Publisher, RollbackMessage};

/// API.md 4.3: the largest frame, and message, a client of the stream takes.
const MESSAGE_MAX: usize = 128 * 1024 * 1024;

/// API.md 4.3: the close of a party between the two that takes no message of that size: a failed read, since the same
/// message comes again on every resume.
const TOO_BIG: u16 = 1009;

/// How a session ends on the writer's close with `code` (SYNC.md 7.5 step 4): 4410 reloads; 1012, a writer's stop or
/// announcement, resumes at once; any other resumes after [`RETRY`].
pub(super) fn closed_with(code: u16) -> Session {
    match code {
        4410 => Session::Reload,
        1012 => Session::Resume { at_once: true },
        _ => Session::Resume { at_once: false },
    }
}

/// The wait before a resume (SYNC.md 7.5 step 4): none after a close with 1012, [`RETRY`] after any other drop.
pub(super) fn resume_after(at_once: bool) -> Option<Duration> {
    (!at_once).then_some(RETRY)
}

/// How a stream session ended.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Session {
    /// Load the snapshot again (a hash mismatch, `4410 reload_snapshot`, or a stream that cannot be read, [`unread`]).
    Reload,
    /// The stream dropped: resume from the last applied block, at once after a close with 1012 (the writer stops, and
    /// sent every message it published before the close, SYNC.md 7.5 step 4, 7.6), else after [`RETRY`].
    Resume {
        /// The writer closed it with 1012.
        at_once: bool,
    },
    /// The follower is stopping.
    Cancelled,
}

/// The deployment's publisher, and the block up to which the writer's pause stands ([`apply`]).
pub(super) type Followed<'a> = (&'a Publisher, &'a mut Option<u64>);

/// Why an open stream could not be read further.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Unread {
    /// A message of this many bytes, more than [`MESSAGE_MAX`].
    TooLong(usize),
    /// Any other error, a connection dropped without a close or closed with [`TOO_BIG`] among them.
    Failed(String),
}

impl From<Error> for Unread {
    fn from(error: Error) -> Self {
        if let Error::Capacity(CapacityError::MessageTooLong { size, .. }) = error {
            Unread::TooLong(size)
        } else {
            Unread::Failed(error.to_string())
        }
    }
}

/// How a session ends whose open stream could not be read after the last applied block `at` (SYNC.md 7.5 step 4). A
/// message over the limit comes again on every resume, so the writer's snapshot, which holds its block, is loaded at
/// once. Any other failure resumes, but the second with the same last applied block (`broken`, the last failure's)
/// loads the snapshot too.
fn unread(
    path: &str,
    at: (u64, B256),
    broken: &mut Option<(u64, B256)>,
    unread: &Unread,
) -> Session {
    let again = broken.replace(at) == Some(at);
    let block = at.0;
    match unread {
        Unread::TooLong(size) => {
            tracing::warn!(
                path,
                block,
                size,
                "follower: the message after the block is over 128 MiB; the snapshot is loaded again"
            );
            Session::Reload
        }
        Unread::Failed(error) if again => {
            tracing::warn!(
                path,
                block,
                error,
                "follower: the stream could not be read after the block again; the snapshot is loaded again"
            );
            Session::Reload
        }
        Unread::Failed(error) => {
            tracing::warn!(
                path,
                block,
                error,
                "follower: the stream could not be read after the block; it resumes"
            );
            Session::Resume { at_once: false }
        }
    }
}

/// One stream session from the last applied block; `generation` the snapshot's; `broken` the last applied block at
/// the last failed read of an open stream since the snapshot ([`unread`]).
pub(super) async fn session(
    follower: &Follower,
    (endpoint, path): (&str, &str),
    followed: Followed<'_>,
    broken: &mut Option<(u64, B256)>,
    cancel: &CancellationToken,
    report: &(dyn Fn() + Sync),
) -> Session {
    let publisher = followed.0;
    let ended = match connected(follower, (endpoint, path), followed, cancel, report).await {
        Ok(ended) => ended,
        Err(error) => {
            let view = publisher.view();
            unread(path, (view.block, view.hash), broken, &error)
        }
    };
    if let Session::Resume { at_once: true } = ended {
        // SYNC.md 7.5 step 1: a close with 1012 is a writer's stop or announcement, its row read at once
        follower.following.read_now.notify_one();
    }
    ended
}

/// [`session`]'s stream, marked up while it is connected.
pub(super) async fn connected(
    follower: &Follower,
    (endpoint, path): (&str, &str),
    followed: Followed<'_>,
    cancel: &CancellationToken,
    report: &(dyn Fn() + Sync),
) -> Result<Session, Unread> {
    let view = followed.0.view();
    let url = format!(
        "{}/v1/{path}/stream?after={}&hash={:#x}&generation={}",
        endpoint.replacen("http", "ws", 1),
        view.block,
        view.hash,
        view.generation
    );
    let later = Ok(Session::Resume { at_once: false });
    let mut request =
        match tokio_tungstenite::tungstenite::client::IntoClientRequest::into_client_request(url) {
            Ok(request) => request,
            Err(_) => return later,
        };
    if let Some(key) = follower
        .config
        .service
        .api_key
        .as_deref()
        .and_then(|k| k.parse().ok())
    {
        request.headers_mut().insert("x-api-key", key);
    }
    let limits = WebSocketConfig::default()
        .max_message_size(Some(MESSAGE_MAX))
        .max_frame_size(Some(MESSAGE_MAX));
    let connect = tokio_tungstenite::connect_async_with_config(request, Some(limits), false);
    let mut socket = match tokio::time::timeout(CONNECT_WITHIN, connect).await {
        Ok(Ok((socket, _))) => socket,
        Ok(Err(error)) => {
            tracing::debug!(path, %error, "follower: the stream could not connect");
            return later;
        }
        Err(_) => {
            tracing::debug!(path, "follower: the stream did not connect within 5 s");
            return later;
        }
    };
    follower.following.set_up(path, true);
    let _up = Up(&follower.following, path);
    frames(&mut socket, followed, cancel, report).await
}

/// A deployment's stream marked up, no longer once dropped: as its session ends, or as a stop drops the following in
/// the middle of it, from another thread or as the scheduler's budget runs out (SYNC.md 7.8, the successor's step 2).
struct Up<'a>(&'a Following, &'a str);

impl Drop for Up<'_> {
    fn drop(&mut self) {
        self.0.set_up(self.1, false);
    }
}

/// The stream's frames applied until it ends or `cancel` fires: every frame it has already received is applied first,
/// so that a takeover holds the writer's last blocks (SYNC.md 7.5 step 4, 7.6).
pub(super) async fn frames<S>(
    socket: &mut tokio_tungstenite::WebSocketStream<S>,
    (publisher, paused): Followed<'_>,
    cancel: &CancellationToken,
    report: &(dyn Fn() + Sync),
) -> Result<Session, Unread>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    loop {
        let frame = tokio::select! {
            biased;
            frame = socket.next() => frame,
            () = cancel.cancelled() => return Ok(Session::Cancelled),
        };
        let text = match frame {
            Some(Ok(Message::Text(text))) => text,
            Some(Ok(Message::Close(Some(close)))) if u16::from(close.code) == TOO_BIG => {
                return Err(Unread::Failed(format!("closed with {TOO_BIG}")));
            }
            Some(Ok(Message::Close(Some(close)))) => return Ok(closed_with(u16::from(close.code))),
            Some(Ok(Message::Close(None))) | None => {
                return Ok(Session::Resume { at_once: false });
            }
            Some(Ok(_)) => continue,
            Some(Err(error)) => return Err(error.into()),
        };
        report();
        match wire::parse(&text) {
            Ok(Some(incoming)) => {
                if apply((publisher, &mut *paused), incoming).is_err() {
                    return Ok(Session::Reload);
                }
            }
            Ok(None) => {}
            Err(_) => return Ok(Session::Reload),
        }
    }
}

/// SYNC.md 7.5 step 3: one message applied as the writer applied it, through the follower's publisher. `paused` is the
/// block up to which the writer's pause stands: the cursor's when the follower loaded the deployment paused, the synced
/// block of the writer's heartbeats that say paused. A paused writer publishes no block above it, so a block above it
/// lifts the pause, and one at or below it, published before the pause and replayed by a resume, does not.
pub(super) fn apply((publisher, paused): Followed<'_>, incoming: Incoming) -> Result<(), String> {
    let view = (*publisher.view()).clone();
    match incoming {
        Incoming::Block(block) => {
            let status = if paused.is_some_and(|through| block.number <= through) {
                view.status
            } else {
                *paused = None;
                CursorStatus::Live
            };
            let next = PublishedView {
                block: block.number,
                hash: block.hash,
                time: block.time,
                status,
                chain_head: view.chain_head.max(block.number),
                ..view
            };
            publisher
                .publish(&[*block], None, next)
                .map_err(|e| e.to_string())
        }
        Incoming::Rollback { to_block, to_hash } => {
            let message = RollbackMessage {
                kind: "rollback",
                to_block,
                to_hash,
            };
            let next = PublishedView {
                block: to_block,
                hash: to_hash,
                ..view
            };
            publisher
                .rollback(&message, next)
                .map_err(|e| e.to_string())?;
            let time = publisher.with_served(|s| s.state().book().cursor().time);
            publisher.update_view(|v| v.time = time);
            Ok(())
        }
        Incoming::Finalized { block, hash } => {
            let message = FinalizedMessage {
                kind: "finalized",
                block,
                hash,
            };
            let next = PublishedView {
                finalized_block: block,
                ..view
            };
            publisher
                .publish(&[], Some(message), next)
                .map_err(|e| e.to_string())
        }
        Incoming::Heartbeat {
            chain_head,
            synced_block,
            status,
        } => {
            if let Some(status) = status {
                let through = paused.map_or(synced_block, |through| through.max(synced_block));
                *paused = (status == CursorStatus::Paused).then_some(through);
            }
            publisher.update_view(|v| {
                v.chain_head = v.chain_head.max(chain_head);
                // the writer's status, its pause and its lift; one this service does not know keeps the view's
                if let Some(status) = status {
                    v.status = status;
                }
            });
            Ok(())
        }
        Incoming::Hello { .. } => Ok(()),
    }
}

#[cfg(test)]
#[path = "stream_tests.rs"]
mod tests;
