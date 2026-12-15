//! A provider's HTTP side, probed (VERIFICATION.md 7): its chain id (SYNC.md 3.2); its answer for a block it does not
//! have (SYNC.md 2.5, "Not found"; 10.4, "Hedged asks": `null`, or an error read as not found, sends a hedged ask to
//! a provider that has named the block at once, where any other answer waits for `live.fetch_hedge_ms`), an error
//! that is neither (a rate limit, an overload, a gateway's status) asked again after a pause and, still such, left to
//! a person; a JSON-RPC batch (SYNC.md 2.5), which passes only when every call has its result. Every request goes
//! through the service's own `Provider` and request shapes.

use olobook_indexer::rpc::calls::header_call;
use olobook_indexer::rpc::classify::is_not_found;
use olobook_indexer::rpc::{
    BlockTag, Header, HttpTransport, Provider, RpcError, RpcTransport, TransportError,
};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::time::Duration;

use super::mask::Mask;
use super::report::{Finding, Verdict};

/// A block it does not have is asked this many times: a provider behind a load balancer may answer from several
/// backends.
const UNKNOWN_BLOCKS: u64 = 5;
/// The blocks it does not have are this far above its head: past any chain's height, and with nine hex digits, so that
/// errors that quote the number asked count as one (`short`).
const AHEAD: u64 = 1 << 32;
/// The known block is this far below the provider's own head, so that every backend has it.
const KNOWN_DEPTH: u64 = 5;
/// An answer that is neither `null` nor not found is asked again after this pause, once.
pub(crate) const UNCLEAR_PAUSE: Duration = Duration::from_secs(3);
/// An error is listed in the evidence cut at this many characters.
const ERROR_SHOWN: usize = 80;

/// SYNC.md 3.2: its `eth_chainId` over HTTP.
pub(crate) async fn chain_id(provider: &Provider<HttpTransport>, chain_id: u64) -> Finding {
    let index = Some(provider.index());
    let (verdict, evidence) = match provider.chain_id().await {
        Ok(id) if id == chain_id => (Verdict::Pass, format!("eth_chainId {id}")),
        Ok(id) => (
            Verdict::Fail,
            format!(
                "eth_chainId {id}, not {chain_id}: the service quarantines it until restart \
                 (SYNC.md 3.2)"
            ),
        ),
        Err(error) => (Verdict::Fail, format!("eth_chainId: {error}")),
    };
    Finding::new(index, "chain id", verdict, evidence)
}

/// `error` as the evidence and the fingerprints show it: masked first (mask.rs), so that a key it quotes is replaced
/// whole before any cut, then shortened.
pub(crate) fn shown(error: &RpcError, mask: &Mask) -> String {
    short(&mask.text(&error.to_string()))
}

/// `error`, already masked (`shown`: a cut through a key would leave its first part unmatched), with each `0x` run of
/// 8 hex digits or more written `0x..`, so that the errors quoting the blocks asked count as one, and cut at
/// `ERROR_SHOWN` characters, so that more distinct errors fit in the report's 240.
fn short(error: &str) -> String {
    let mut out = String::with_capacity(error.len());
    let mut chars = error.chars().peekable();
    while let Some(c) = chars.next() {
        out.push(c);
        if c == '0' && chars.next_if_eq(&'x').is_some() {
            out.push('x');
            let mut hex = String::new();
            while let Some(digit) = chars.next_if(char::is_ascii_hexdigit) {
                hex.push(digit);
            }
            out.push_str(if hex.len() >= 8 { ".." } else { &hex });
        }
    }
    if out.chars().count() > ERROR_SHOWN {
        out = out.chars().take(ERROR_SHOWN).collect();
        out.push_str("..");
    }
    out
}

/// What a provider answered for a block it does not have.
enum Unknown {
    /// `null`, or an error SYNC.md 2.5 reads as not found: it lacks the block.
    Lacks,
    /// A header: the block it should not have.
    Header,
    /// Another error, which says nothing of the block.
    Unclear(RpcError),
}

/// `eth_getBlockByNumber`'s answer for a block the provider does not have, as the per-block fetch reads it (SYNC.md
/// 10.4 step 1, 2.5).
fn unknown(answer: Result<Option<Header>, RpcError>) -> Unknown {
    match answer {
        Ok(None) => Unknown::Lacks,
        Ok(Some(_)) => Unknown::Header,
        Err(error) if is_not_found("eth_getBlockByNumber", &error) => Unknown::Lacks,
        Err(error) => Unknown::Unclear(error),
    }
}

/// SYNC.md 2.5, 10.4: the headers of `UNKNOWN_BLOCKS` blocks `AHEAD` above the provider's head must each say it lacks
/// them; those whose error says nothing of the block are asked again after `UNCLEAR_PAUSE`. And the block
/// `KNOWN_DEPTH` below its head must answer its header, so that an error means the block, not the request. Also the
/// fingerprint of the first unknown block's answer.
pub(crate) async fn unknown_block(
    provider: &Provider<HttpTransport>,
    mask: &Mask,
) -> (Finding, Option<String>) {
    let index = Some(provider.index());
    let finding =
        |verdict, evidence: String| Finding::new(index, "unknown block", verdict, evidence);
    let head = match provider.block_number().await {
        Ok(head) => head,
        Err(error) => {
            let evidence = format!("eth_blockNumber: ({})", shown(&error, mask));
            return (finding(Verdict::Judge, evidence), None);
        }
    };
    let (answers, print) = asked(provider, head, mask).await;
    let (mut lacking, mut headers) = (0_u64, 0_u64);
    let mut unclear = BTreeSet::new();
    for answer in &answers {
        match answer {
            Unknown::Lacks => lacking = lacking.saturating_add(1), // at most UNKNOWN_BLOCKS
            Unknown::Header => headers = headers.saturating_add(1), // at most UNKNOWN_BLOCKS
            Unknown::Unclear(error) => {
                unclear.insert(shown(error, mask));
            }
        }
    }
    let known = known(provider, head).await;
    let verdict = match (&known, lacking) {
        (Ok(_), UNKNOWN_BLOCKS) => Verdict::Pass,
        // an unclear answer, or an error for a block it has, says nothing of the block: a person reads it
        (Ok(_) | Err(_), _) => Verdict::Judge,
    };
    // the counts and the known block first, the errors last: the report cuts a long evidence at its end
    let mut evidence =
        format!("{lacking} of {UNKNOWN_BLOCKS} blocks above its head answered that it lacks them");
    if headers > 0 {
        evidence.push_str(&format!("; {headers} answered a header"));
    }
    if !unclear.is_empty() {
        let others = UNKNOWN_BLOCKS.saturating_sub(lacking.saturating_add(headers));
        evidence.push_str(&format!(
            "; {others}, asked again {} s later, an error that says nothing of the block",
            UNCLEAR_PAUSE.as_secs()
        ));
    }
    let failed = match known {
        Ok(number) => {
            evidence.push_str(&format!("; block {number} answered its header"));
            None
        }
        Err(error) => {
            evidence
                .push_str("; a block it has failed too, so the errors may not be about the block");
            Some(shown(&error, mask))
        }
    };
    if !unclear.is_empty() {
        evidence.push_str(&format!("; nothing of the block:{}", listed(&unclear)));
    }
    if let Some(error) = failed {
        evidence.push_str(&format!("; the known block: ({error})"));
    }
    (finding(verdict, evidence), print)
}

/// The headers of `UNKNOWN_BLOCKS` blocks `AHEAD` above `head`, those whose error says nothing of the block asked again
/// once, after one `UNCLEAR_PAUSE` for them all; and the fingerprint of the first block's first answer, masked.
async fn asked(
    provider: &Provider<HttpTransport>,
    head: u64,
    mask: &Mask,
) -> (Vec<Unknown>, Option<String>) {
    // a block number far below u64::MAX
    let numbers: Vec<u64> = (0..UNKNOWN_BLOCKS)
        .map(|offset| head.saturating_add(AHEAD).saturating_add(offset))
        .collect();
    let mut answers = Vec::with_capacity(numbers.len());
    let mut print = None;
    for number in &numbers {
        let answer = provider.header(BlockTag::Number(*number)).await;
        if print.is_none() {
            print = Some(match &answer {
                Ok(None) => "null".to_owned(),
                Ok(Some(header)) => format!("a header, #{}", header.number),
                Err(error) => format!("error {}", shown(error, mask)),
            });
        }
        answers.push(unknown(answer));
    }
    if answers
        .iter()
        .any(|answer| matches!(answer, Unknown::Unclear(_)))
    {
        tokio::time::sleep(UNCLEAR_PAUSE).await;
        for (number, answer) in numbers.iter().zip(&mut answers) {
            if matches!(answer, Unknown::Unclear(_)) {
                *answer = unknown(provider.header(BlockTag::Number(*number)).await);
            }
        }
    }
    (answers, print)
}

/// ` (a; b)`: every distinct error, or nothing.
fn listed(errors: &BTreeSet<String>) -> String {
    if errors.is_empty() {
        String::new()
    } else {
        let all: Vec<&str> = errors.iter().map(String::as_str).collect();
        format!(" ({})", all.join("; "))
    }
}

/// The header of the block `KNOWN_DEPTH` below `head`, the provider's: its number.
async fn known(provider: &Provider<HttpTransport>, head: u64) -> Result<u64, RpcError> {
    let number = head.saturating_sub(KNOWN_DEPTH);
    let header = provider
        .header(BlockTag::Number(number))
        .await?
        .ok_or_else(|| RpcError::Decode(format!("no block {number}")))?;
    Ok(header.number.to::<u64>())
}

/// SYNC.md 2.5, Batches: a batch of two calls must be answered with an array that holds each call's result. A refusal
/// (an HTTP 4xx other than 429, or an answer that is not an array) sends the provider's calls as single requests for 10
/// minutes to an hour, each its own round trip; an array with errors is no refusal, so the service keeps batching.
pub(crate) async fn batches(provider: usize, transport: &HttpTransport) -> Finding {
    let calls = [header_call(BlockTag::Latest), ("eth_chainId", json!([]))];
    let body: Vec<Value> = (1_u64..)
        .zip(&calls)
        .map(|(id, (method, params))| {
            json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params })
        })
        .collect();
    let single =
        "the service sends its calls as single requests for 10 minutes or more (SYNC.md 2.5)";
    let (verdict, evidence) = match transport
        .post(Value::Array(body).to_string().into_bytes())
        .await
    {
        Ok(bytes) => match serde_json::from_slice::<Value>(&bytes) {
            Ok(Value::Array(answers)) => answered(&answers, calls.len()),
            Ok(other) => (
                Verdict::Judge,
                format!("a batch answered {other}, not an array: {single}"),
            ),
            Err(error) => (
                Verdict::Judge,
                format!("a batch answered no JSON ({error}): {single}"),
            ),
        },
        Err(TransportError::Status { status, body })
            if (400..500).contains(&status) && status != 429 =>
        {
            (
                Verdict::Judge,
                format!("a batch refused: HTTP {status}: {body}: {single}"),
            )
        }
        Err(error) => (
            Verdict::Judge,
            format!(
                "a batch got no answer ({error}): the service retries such a batch after the backoff, \
                 so the probe cannot tell (SYNC.md 2.5)"
            ),
        ),
    };
    Finding::new(Some(provider), "batches", verdict, evidence)
}

/// An array answering calls 1 to `calls`: a pass when each id has its result; else what lacks, with every distinct
/// error.
fn answered(answers: &[Value], calls: usize) -> (Verdict, String) {
    let (mut results, mut lacking, mut errors) = (0_usize, 0_usize, BTreeSet::new());
    for id in (1_u64..).take(calls) {
        let answer = answers
            .iter()
            .find(|answer| answer.get("id").and_then(Value::as_u64) == Some(id));
        match answer.and_then(|answer| answer.get("error").filter(|error| !error.is_null())) {
            Some(error) => {
                let code = error
                    .get("code")
                    .and_then(Value::as_i64)
                    .unwrap_or_default();
                let message = error
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                errors.insert(format!("{code} {message}"));
            }
            None if answer.is_some_and(|answer| answer.get("result").is_some()) => {
                results = results.saturating_add(1); // at most calls
            }
            None => lacking = lacking.saturating_add(1), // at most calls
        }
    }
    if results == calls {
        return (
            Verdict::Pass,
            format!("a batch of {calls} calls answered as an array, each call with its result"),
        );
    }
    let errors = if errors.is_empty() {
        String::new()
    } else {
        format!(", errors{}", listed(&errors))
    };
    (
        Verdict::Judge,
        format!(
            "a batch answered an array, {results} of {calls} calls with a result, {lacking} without an \
             answer{errors}: an array is no refusal, so the service keeps batching and retries these calls, and \
             its batched reads of this provider fail (SYNC.md 2.5)"
        ),
    )
}
