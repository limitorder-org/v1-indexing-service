//! The providers' pushed headers, watched side by side for a few minutes (VERIFICATION.md 7), since a block's header is
//! taken from them (SYNC.md 10.4): whether each gives the hash it states and has the fields its block has over HTTP;
//! how long after the first provider's each comes; and, for a sample of the blocks, whether a provider has a block's
//! logs once it pushed the block, asked as the per-block fetch asks them. A provider that answers no logs for a block
//! that has some fails: the service would take the block for an empty one.
//!
//! The logs asked for are those of the contract with the most logs in a recent block, so that nearly every block has
//! some; the truth is the same provider's own answer a moment later.

use alloy_primitives::{Address, B256};
use futures_util::StreamExt;
use futures_util::future::{BoxFuture, join_all};
use futures_util::stream::FuturesUnordered;
use olobook_indexer::rpc::calls::{header_call, logs_call};
use olobook_indexer::rpc::seal::Seal;
use olobook_indexer::rpc::ws::NewHead;
use olobook_indexer::rpc::{BlockTag, HttpTransport, LogBlocks, LogFilter, Provider, RpcError};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::Instant;

use super::checks::Endpoint;
use super::mask::Mask;
use super::report::{Finding, Verdict};
use super::socket::Socket;
use super::unknown_hash::{Logs, read};

/// One block in this long is asked about over HTTP.
const SAMPLE: Duration = Duration::from_secs(2);
/// A sampled block is read again this long after its push, when every backend of a provider has it.
const LATER: Duration = Duration::from_secs(3);
/// The contract asked for is the busiest of the block this far below a provider's head.
const RECENT: u64 = 5;
/// The most pushes that wait to be read.
const PUSHES: usize = 10_000;
/// What a block has over HTTP beside its header, which no push gives.
const BODY: [&str; 5] = [
    "transactions",
    "uncles",
    "withdrawals",
    "size",
    "totalDifficulty",
];

/// A provider's push.
struct Push {
    provider: usize,
    at: Instant,
    head: NewHead,
    fields: Value,
}

/// What became of the logs asked for early.
enum Early {
    /// The provider answered that it lacks the block.
    Lacks,
    /// It answered what it answers later.
    Right,
    /// It answered none, and later some.
    Emptied,
    /// Neither tells: another error, or a block it no longer has later.
    Unclear(String),
}

/// What a question about a sampled block found.
enum Found {
    /// The logs alone, asked as the provider's own push came; then the block's fields over HTTP against the push's:
    /// those that differ and those the push lacks, none when the block was not read.
    AtItsPush {
        logs: Early,
        fields: Option<(BTreeSet<String>, BTreeSet<String>)>,
    },
    /// The header and the logs in one batch, asked as the first push of any provider came; whether the header came.
    AtTheFirst { logs: Early, header: bool },
}

/// What the watch saw of one provider.
#[derive(Default)]
struct Seen {
    pushes: u64,
    lacking: u64,
    broken: u64,
    /// After the first provider's push of the same block, ms.
    delays: Vec<u128>,
    read: u64,
    differing: BTreeSet<String>,
    missing: BTreeSet<String>,
    at_its_push: Answers,
    at_the_first: Answers,
    /// The logs answered beside a header the provider lacked.
    without_header: u64,
}

/// The early answers counted.
#[derive(Default)]
struct Answers {
    right: u64,
    lacking: u64,
    emptied: u64,
    unclear: BTreeSet<String>,
}

impl Answers {
    fn count(&mut self, answer: Early) {
        // counts of answers, far below u64::MAX
        match answer {
            Early::Right => self.right = self.right.saturating_add(1),
            Early::Lacks => self.lacking = self.lacking.saturating_add(1),
            Early::Emptied => self.emptied = self.emptied.saturating_add(1),
            Early::Unclear(why) => {
                self.unclear.insert(why);
            }
        }
    }

    fn verdict(&self) -> Verdict {
        if self.emptied > 0 {
            Verdict::Fail
        } else if self.unclear.is_empty() {
            Verdict::Pass
        } else {
            Verdict::Judge
        }
    }

    fn said(&self) -> String {
        let mut said = format!(
            "{} answered them, {} that it lacks the block, {} none though it has some",
            self.right, self.lacking, self.emptied
        );
        if let Some(why) = self.unclear.first() {
            said.push_str(&format!("; unclear: {why}"));
        }
        said
    }
}

/// Every provider's pushes, watched for `length`; two or three findings a provider, none for one that pushed nothing,
/// which its heads check reports.
pub(crate) async fn watch(
    providers: &[Provider<HttpTransport>],
    endpoints: &[Endpoint],
    length: Duration,
    mask: &Mask,
) -> Vec<Finding> {
    let busiest = busiest(providers).await;
    let (sender, receiver) = mpsc::channel(PUSHES);
    let until = Instant::now() + length;
    let listening = endpoints
        .iter()
        .enumerate()
        .filter_map(|(index, endpoint)| {
            let url = endpoint.ws.as_deref()?;
            Some(listen(index, url, until, sender.clone()))
        });
    let listening: Vec<_> = listening.collect();
    drop(sender);
    let ((), seen) = tokio::join!(
        async {
            join_all(listening).await;
        },
        collect(providers, receiver, busiest, mask)
    );
    seen.into_iter()
        .enumerate()
        .flat_map(|(index, seen)| findings(index, &seen))
        .collect()
}

/// Provider `index`'s `newHeads` sent on until `until`; a connection that fails is opened again.
async fn listen(index: usize, url: &str, until: Instant, pushes: mpsc::Sender<Push>) {
    while Instant::now() < until {
        let Ok(mut socket) = Socket::open(url).await else {
            tokio::time::sleep(Duration::from_secs(1)).await;
            continue;
        };
        if matches!(
            socket.ask("eth_subscribe", json!(["newHeads"])).await,
            Ok(Ok(_))
        ) {
            while let Ok(Some(notified)) = socket.notification(until).await {
                let Some(head) = NewHead::parse(&notified.result) else {
                    continue;
                };
                let push = Push {
                    provider: index,
                    at: notified.at,
                    head,
                    fields: notified.result,
                };
                if pushes.send(push).await.is_err() {
                    return;
                }
            }
        }
        socket.close().await;
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// The contract with the most logs in a recent block, by the first provider that answers.
async fn busiest(providers: &[Provider<HttpTransport>]) -> Option<Address> {
    let any = LogFilter {
        addresses: Vec::new(),
        topics: Vec::new(),
    };
    for provider in providers {
        let Ok(head) = provider.block_number().await else {
            continue;
        };
        let recent = BlockTag::Number(head.saturating_sub(RECENT));
        let Ok(Some(header)) = provider.header(recent).await else {
            continue;
        };
        let Ok(logs) = provider.logs(LogBlocks::Hash(header.hash), &any).await else {
            continue;
        };
        let mut counts: BTreeMap<Address, u64> = BTreeMap::new();
        for log in &logs {
            let count = counts.entry(log.address).or_default();
            *count = count.saturating_add(1); // a count of a block's logs
        }
        let most = counts.into_iter().max_by_key(|(_, count)| *count);
        if let Some((address, _)) = most {
            return Some(address);
        }
    }
    None
}

/// The pushes counted as they come, and a sample of their blocks asked about, until every connection ended and every
/// question has its answer.
async fn collect(
    providers: &[Provider<HttpTransport>],
    mut pushes: mpsc::Receiver<Push>,
    busiest: Option<Address>,
    mask: &Mask,
) -> Vec<Seen> {
    let mut seen: Vec<Seen> = providers.iter().map(|_| Seen::default()).collect();
    let mut asked: FuturesUnordered<BoxFuture<'_, (usize, Found)>> = FuturesUnordered::new();
    // when each block's first push came, and whether the block is sampled
    let mut first: BTreeMap<B256, (Instant, bool)> = BTreeMap::new();
    let mut sampled: Option<Instant> = None;
    let mut open = true;
    while open || !asked.is_empty() {
        tokio::select! {
            push = pushes.recv(), if open => {
                let Some(push) = push else { open = false; continue };
                let (number, hash) = (push.head.number, push.head.hash);
                let known = first.get(&hash).copied();
                let (at, sample) = known.unwrap_or_else(|| {
                    let due = sampled.is_none_or(|last| push.at.saturating_duration_since(last) >= SAMPLE);
                    (push.at, due)
                });
                if known.is_none() {
                    first.insert(hash, (at, sample));
                }
                if sample && let Some(address) = busiest {
                    if known.is_none() {
                        sampled = Some(push.at);
                        for provider in providers {
                            asked.push(Box::pin(at_the_first(provider, (number, hash), address, mask)));
                        }
                    }
                    if let Some(provider) = providers.get(push.provider) {
                        asked.push(Box::pin(at_its_push(provider, (number, hash), address, (push.fields, mask))));
                    }
                }
                if let Some(seen) = seen.get_mut(push.provider) {
                    pushed(seen, push.head.seal, push.at.saturating_duration_since(at));
                }
            }
            Some((provider, found)) = asked.next(), if !asked.is_empty() => {
                if let Some(seen) = seen.get_mut(provider) {
                    note(seen, found);
                }
            }
        }
    }
    seen
}

/// A push counted: what its fields say of its hash, and how long after the first one it came.
fn pushed(seen: &mut Seen, seal: Seal, after: Duration) {
    // counts of pushes, far below u64::MAX
    seen.pushes = seen.pushes.saturating_add(1);
    match seal {
        Seal::Proven => {}
        Seal::Lacking => seen.lacking = seen.lacking.saturating_add(1),
        Seal::Broken => seen.broken = seen.broken.saturating_add(1),
    }
    seen.delays.push(after.as_millis());
}

/// A sampled block's answers counted.
fn note(seen: &mut Seen, found: Found) {
    match found {
        Found::AtItsPush { logs, fields } => {
            seen.at_its_push.count(logs);
            if let Some((differing, missing)) = fields {
                seen.read = seen.read.saturating_add(1); // a count of blocks
                seen.differing.extend(differing);
                seen.missing.extend(missing);
            }
        }
        Found::AtTheFirst { logs, header } => {
            if !header && matches!(logs, Early::Right | Early::Emptied) {
                seen.without_header = seen.without_header.saturating_add(1); // a count of blocks
            }
            seen.at_the_first.count(logs);
        }
    }
}

/// The logs alone, asked as the provider's own push came; then, `LATER`, the block by its number.
async fn at_its_push(
    provider: &Provider<HttpTransport>,
    (number, hash): (u64, B256),
    address: Address,
    (pushed, mask): (Value, &Mask),
) -> (usize, Found) {
    let early = read(logs(provider, hash, address).await, mask);
    tokio::time::sleep(LATER).await;
    let logs = settled(provider, hash, address, (early, mask)).await;
    let (method, params) = header_call(BlockTag::Number(number));
    let block = provider.call::<Value>(method, params).await.ok();
    // another block at the number by now, or none, says nothing of the push
    let block = block.filter(|block| block.get("hash") == pushed.get("hash"));
    let fields = block.map(|block| compared(&pushed, &block));
    (provider.index(), Found::AtItsPush { logs, fields })
}

/// The header by number and the logs by hash in one batch, asked as the first push of any provider came.
async fn at_the_first(
    provider: &Provider<HttpTransport>,
    (number, hash): (u64, B256),
    address: Address,
    mask: &Mask,
) -> (usize, Found) {
    let filter = LogFilter {
        addresses: vec![address],
        topics: Vec::new(),
    };
    let calls = [
        header_call(BlockTag::Number(number)),
        logs_call(LogBlocks::Hash(hash), &filter),
    ];
    let (header, early) = match provider.batch(&calls).await {
        Ok(answers) => {
            let mut answers = answers.into_iter();
            let header = matches!(answers.next(), Some(Ok(Value::Object(_))));
            let logs = answers
                .next()
                .unwrap_or_else(|| Err(RpcError::Decode("no answer".to_owned())));
            (header, read(logs, mask))
        }
        Err(error) => (false, read(Err(error), mask)),
    };
    tokio::time::sleep(LATER).await;
    let logs = settled(provider, hash, address, (early, mask)).await;
    (provider.index(), Found::AtTheFirst { logs, header })
}

async fn logs(
    provider: &Provider<HttpTransport>,
    hash: B256,
    address: Address,
) -> Result<Value, RpcError> {
    let filter = LogFilter {
        addresses: vec![address],
        topics: Vec::new(),
    };
    let (method, params) = logs_call(LogBlocks::Hash(hash), &filter);
    provider.call::<Value>(method, params).await
}

/// `early` against the same question asked again now.
async fn settled(
    provider: &Provider<HttpTransport>,
    hash: B256,
    address: Address,
    (early, mask): (Logs, &Mask),
) -> Early {
    let early = match early {
        Logs::Lacks => return Early::Lacks,
        Logs::Unclear(why) => return Early::Unclear(why),
        Logs::Listed(logs) => logs,
    };
    match read(logs(provider, hash, address).await, mask) {
        Logs::Listed(later) if later.len() == early.len() => Early::Right,
        Logs::Listed(later) if early.is_empty() && !later.is_empty() => Early::Emptied,
        Logs::Listed(later) => {
            Early::Unclear(format!("{} logs, later {}", early.len(), later.len()))
        }
        Logs::Lacks => Early::Unclear("a block it lacks later".to_owned()),
        Logs::Unclear(why) => Early::Unclear(why),
    }
}

/// The fields of `block`'s header that `pushed` gives otherwise, and those it lacks.
fn compared(pushed: &Value, block: &Value) -> (BTreeSet<String>, BTreeSet<String>) {
    let (mut differing, mut missing) = (BTreeSet::new(), BTreeSet::new());
    let fields = block.as_object().into_iter().flatten();
    for (name, value) in fields.filter(|(name, _)| !BODY.contains(&name.as_str())) {
        match pushed.get(name).filter(|value| !value.is_null()) {
            None if !value.is_null() => missing.insert(name.clone()),
            Some(own) if own != value => differing.insert(name.clone()),
            None | Some(_) => continue,
        };
    }
    (differing, missing)
}

/// What the report says of one provider's pushes.
fn findings(provider: usize, seen: &Seen) -> Vec<Finding> {
    if seen.pushes == 0 {
        return Vec::new();
    }
    let mut delays = seen.delays.clone();
    delays.sort_unstable();
    // an index below the length
    let share = |tenths: usize| {
        let at = delays
            .len()
            .saturating_mul(tenths)
            .checked_div(10)
            .unwrap_or_default();
        delays
            .get(at.min(delays.len().saturating_sub(1)))
            .copied()
            .unwrap_or_default()
    };
    let named = |names: &BTreeSet<String>| {
        if names.is_empty() {
            "none".to_owned()
        } else {
            names.iter().cloned().collect::<Vec<_>>().join(", ")
        }
    };
    let whole = seen
        .pushes
        .saturating_sub(seen.lacking.saturating_add(seen.broken)); // both are counted among the pushes
    let verdict = if seen.broken > 0 || !seen.differing.is_empty() {
        Verdict::Fail
    } else if seen.lacking > 0 {
        Verdict::Judge
    } else {
        Verdict::Pass
    };
    let evidence = format!(
        "{whole} of {} give their hash, {} lack a field of it, {} give another; {} read over HTTP: fields that differ: \
         {}, not pushed: {}",
        seen.pushes,
        seen.lacking,
        seen.broken,
        seen.read,
        named(&seen.differing),
        named(&seen.missing)
    );
    let timing = format!(
        "after the first provider's push of a block: half within {} ms, nine tenths within {}, all within {}",
        share(5),
        share(9),
        share(10)
    );
    let first = format!(
        "{}; {} times the logs without the header",
        seen.at_the_first.said(),
        seen.without_header
    );
    vec![
        Finding::new(Some(provider), "pushed headers", verdict, evidence),
        Finding::new(Some(provider), "push delay", Verdict::Pass, timing),
        Finding::new(
            Some(provider),
            "logs at a push",
            seen.at_its_push.verdict(),
            seen.at_its_push.said(),
        ),
        Finding::new(
            Some(provider),
            "logs too early",
            seen.at_the_first.verdict(),
            first,
        ),
    ]
}
