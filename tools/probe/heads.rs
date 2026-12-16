//! A provider's `newHeads`, probed (VERIFICATION.md 7; SYNC.md 10.3): on a connection of its own, watched until three
//! heads came, or the chain's wait ended. The evidence says how many came, of which blocks, and how far apart. Then
//! each head's number is read over the provider's HTTP side a moment later: a head whose hash is not the block's (a
//! preconfirmation the chain did not keep, such as a Flashblocks one) needs judgement.

use alloy_primitives::B256;
use olobook_indexer::rpc::ws::NewHead;
use olobook_indexer::rpc::{BlockTag, HttpTransport, Provider};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::time::Instant;

use super::http::shown;
use super::mask::Mask;
use super::report::{Finding, Verdict};
use super::socket::Socket;

/// The heads the watch waits for.
const HEADS: usize = 3;

/// The heads are read over HTTP this long after the watch, so that each is a block the provider has sealed.
const CANONICAL_PAUSE: Duration = Duration::from_secs(3);

/// What the watch saw.
#[derive(Default)]
struct Seen {
    heads: Vec<(NewHead, Instant)>,
    /// Notifications that are not a header.
    odd: u32,
    /// Why the connection ended before the watch did.
    lost: Option<String>,
}

/// `newHeads`, watched for `wait` at most: a pass with two heads or more; and the heads that came, by number and hash.
pub(crate) async fn heads(
    provider: usize,
    url: &str,
    wait: Duration,
) -> (Finding, Vec<(u64, B256)>) {
    let finding =
        |verdict, evidence: String| Finding::new(Some(provider), "heads", verdict, evidence);
    let mut socket = match Socket::open(url).await {
        Ok(socket) => socket,
        Err(why) => return (finding(Verdict::Fail, why), Vec::new()),
    };
    let start = Instant::now();
    let id = match socket.ask("eth_subscribe", json!(["newHeads"])).await {
        Ok(Ok(Value::String(id))) => id,
        Ok(Ok(other)) => {
            socket.close().await;
            let evidence = format!("eth_subscribe newHeads answered {other}");
            return (finding(Verdict::Fail, evidence), Vec::new());
        }
        Ok(Err(error)) => {
            socket.close().await;
            let evidence = format!("eth_subscribe newHeads refused: {error}");
            return (finding(Verdict::Fail, evidence), Vec::new());
        }
        Err(why) => {
            socket.close().await;
            return (finding(Verdict::Fail, why), Vec::new());
        }
    };
    let seen = watch(&mut socket, &id, start + wait).await;
    let dropped = socket.dropped();
    socket.close().await;
    let evidence = evidence(&seen, start.elapsed(), dropped);
    let heard = seen
        .heads
        .iter()
        .map(|(head, _)| (head.number, head.hash))
        .collect();
    let finding = if seen.heads.len() >= 2 {
        finding(Verdict::Pass, evidence)
    } else {
        finding(
            Verdict::Fail,
            format!(
                "{evidence}, within {} s: newHeads are not sent",
                wait.as_secs()
            ),
        )
    };
    (finding, heard)
}

/// What a head's number reads as over HTTP.
enum Read {
    /// The block the head named.
    Same,
    /// Another block, of this hash.
    Other(B256),
    /// No header: why, masked.
    Unread(String),
}

/// SYNC.md 10.3: each head `heard` over the WebSocket, its number read over HTTP `CANONICAL_PAUSE` later, must be the
/// block the chain kept: a pass when every one is; none when no head came, which `heads` reports. A head the chain did
/// not keep is no wrong data, since no block's data comes from a WebSocket, but the head trigger's known head then runs
/// ahead of the chain and the per-block fetch reads those blocks again (SYNC.md 10.4): a person judges it.
pub(crate) async fn canonical(
    provider: &Provider<HttpTransport>,
    heard: &[(u64, B256)],
    mask: &Mask,
) -> Option<Finding> {
    if heard.is_empty() {
        return None;
    }
    tokio::time::sleep(CANONICAL_PAUSE).await;
    let mut reads = Vec::with_capacity(heard.len());
    for (number, hash) in heard {
        reads.push(match provider.header(BlockTag::Number(*number)).await {
            Ok(Some(header)) if header.hash == *hash => Read::Same,
            Ok(Some(header)) => Read::Other(header.hash),
            Ok(None) => Read::Unread("null".to_owned()),
            Err(error) => Read::Unread(shown(&error, mask)),
        });
    }
    let pause = CANONICAL_PAUSE.as_secs();
    let all = heard.len();
    let other = heard
        .iter()
        .zip(&reads)
        .find_map(|((number, hash), read)| match read {
            Read::Other(kept) => Some((*number, *hash, *kept)),
            Read::Same | Read::Unread(_) => None,
        });
    let unread = reads.iter().find_map(|read| match read {
        Read::Unread(why) => Some(why.clone()),
        Read::Same | Read::Other(_) => None,
    });
    let count = |wanted: fn(&Read) -> bool| reads.iter().filter(|read| wanted(read)).count();
    let (others, unreads) = (
        count(|read| matches!(read, Read::Other(_))),
        count(|read| matches!(read, Read::Unread(_))),
    );
    let finding = |verdict, evidence: String| {
        Finding::new(Some(provider.index()), "canonical heads", verdict, evidence)
    };
    if others == 0 && unreads == 0 {
        return Some(finding(
            Verdict::Pass,
            format!(
                "{all} heads notified, each the block its number reads as over HTTP {pause} s later"
            ),
        ));
    }
    let mut evidence = String::new();
    if let Some((number, notified, kept)) = other {
        evidence.push_str(&format!(
            "{others} of {all} heads notified are not the block their number reads as over HTTP {pause} s later, \
             the first #{number}: notified {notified}, read {kept}"
        ));
    }
    if let Some(why) = unread {
        if !evidence.is_empty() {
            evidence.push_str("; ");
        }
        evidence.push_str(&format!(
            "{unreads} of {all} heads notified were not read over HTTP ({why})"
        ));
    }
    evidence.push_str(
        ": the head trigger hears blocks the chain may not keep, such as Flashblocks preconfirmations, so its known \
         head runs ahead and the per-block fetch reads such blocks again (SYNC.md 10.3, 10.4)",
    );
    Some(finding(Verdict::Judge, evidence))
}

/// The notifications of subscription `id` until `HEADS` heads came, or `deadline`.
async fn watch(socket: &mut Socket, id: &str, deadline: Instant) -> Seen {
    let mut seen = Seen::default();
    while seen.heads.len() < HEADS {
        let notified = match socket.notification(deadline).await {
            Ok(Some(notified)) => notified,
            Ok(None) => break,
            Err(why) => {
                seen.lost = Some(why);
                break;
            }
        };
        if notified.subscription != id {
            continue;
        }
        match NewHead::parse(&notified.result) {
            Some(head) => seen.heads.push((head, notified.at)),
            None => seen.odd = seen.odd.saturating_add(1), // a count of notifications
        }
    }
    seen
}

/// What the report says of `seen`: the count, the heads' numbers and the time between the first and the last, a lost
/// connection, notifications that do not parse or were dropped.
fn evidence(seen: &Seen, took: Duration, dropped: u64) -> String {
    let span = match (seen.heads.first(), seen.heads.last()) {
        (Some((first, from)), Some((last, to))) => format!(
            " (#{} to #{}, {:.1} s apart)",
            first.number,
            last.number,
            to.saturating_duration_since(*from).as_secs_f64()
        ),
        _ => String::new(),
    };
    let mut evidence = format!(
        "{} heads{span} in {:.1} s",
        seen.heads.len(),
        took.as_secs_f64()
    );
    if let Some(why) = &seen.lost {
        evidence.push_str(&format!("; then {why}"));
    }
    if seen.odd > 0 || dropped > 0 {
        evidence.push_str(&format!(
            "; {} notifications that do not parse, {dropped} dropped",
            seen.odd
        ));
    }
    evidence
}
