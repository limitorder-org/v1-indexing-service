//! A provider's finality tags and state, probed (VERIFICATION.md 7): whether it answers the `safe` and `finalized`
//! tags, and how far behind its head each is, in blocks and seconds (SYNC.md 3.4: a `finality` tag reads them, and a
//! provider that does not support the tag is read as its latest block less a depth); and whether it serves the state
//! of the block `state_depth` below its head (by chain, `Deployment::state_depth`) to an `eth_call` pinned by that
//! block's hash, as the verification's reads are (STATE.md 9.2; SYNC.md 3.3, "Pinning"); whether it takes an
//! `eth_call` that names the gas a token's metadata call names, and with how much gas such a call starts; whether its
//! errors for calls that revert or halt read as failures in execution; and how long a call that burns all of that gas
//! takes (SYNC.md 5.3).
//! Every request is a read: `eth_getBlockByNumber`, `eth_blockNumber`, and `eth_call` of the book's `owner()`, a getter
//! the verification reads, and of code an `eth_call`'s state override places at an address for that call alone.

use alloy_primitives::{Address, B256, Bytes, U256, keccak256};
use olobook_indexer::pipeline::metadata::{ANSWER_MAX, GAS, execution_failed};
use olobook_indexer::rpc::{BlockTag, Header, HttpTransport, Provider, RpcError};
use serde_json::json;
use std::time::Instant;

use super::http::shown;
use super::mask::Mask;
use super::report::{Finding, Verdict};

/// The block of the control read of the state check, this far below the provider's head: a node keeps its state.
pub(crate) const RECENT: u64 = 5;

/// SYNC.md 3.4: the `safe` and `finalized` blocks, read before the latest one so that neither is above it, each with
/// how many blocks and seconds it is behind the latest. A pass when both answer a header at or below the head; else a
/// person reads the evidence: with a `finality` depth the service reads no tag, and a provider that lacks the tag a
/// `finality` tag names is read as its latest block less the depth (64 for a tag).
pub(crate) async fn finality_tags(provider: &Provider<HttpTransport>, mask: &Mask) -> Finding {
    let index = Some(provider.index());
    let safe = provider.header(BlockTag::Safe).await;
    let finalized = provider.header(BlockTag::Finalized).await;
    let finding =
        |verdict, evidence: String| Finding::new(index, "finality tags", verdict, evidence);
    let head = match provider.header(BlockTag::Latest).await {
        Ok(Some(head)) => head,
        Ok(None) => return finding(Verdict::Judge, "latest: null".to_owned()),
        Err(error) => {
            return finding(Verdict::Judge, format!("latest: ({})", shown(&error, mask)));
        }
    };
    let (safe_behind, safe) = behind("safe", &safe, &head, mask);
    let (finalized_behind, finalized) = behind("finalized", &finalized, &head, mask);
    let evidence = format!("head #{}; {safe}; {finalized}", head.number);
    if safe_behind && finalized_behind {
        finding(Verdict::Pass, evidence)
    } else {
        finding(
            Verdict::Judge,
            format!(
                "{evidence}: a provider without the tag `finality` names is read as its latest block less the \
                 depth, 64 for a tag; a `finality` depth reads no tag (SYNC.md 3.4)"
            ),
        )
    }
}

/// Whether tag `name`'s answer is a header at or below `head`, and the evidence: its number, and how many blocks and
/// seconds it is behind `head`; or what it answered instead.
fn behind(
    name: &str,
    answer: &Result<Option<Header>, RpcError>,
    head: &Header,
    mask: &Mask,
) -> (bool, String) {
    match answer {
        Ok(Some(tag)) if tag.number <= head.number => {
            let blocks = head
                .number
                .to::<u64>()
                .saturating_sub(tag.number.to::<u64>());
            let seconds = head
                .timestamp
                .to::<u64>()
                .saturating_sub(tag.timestamp.to::<u64>());
            (
                true,
                format!(
                    "{name} #{}, {blocks} blocks and {seconds} s behind it",
                    tag.number
                ),
            )
        }
        Ok(Some(tag)) => (false, format!("{name} #{}, above the head", tag.number)),
        Ok(None) => (false, format!("{name}: null")),
        Err(error) => (false, format!("{name}: ({})", shown(error, mask))),
    }
}

/// The book's `owner()`: its selector, the whole of its calldata.
fn owner() -> Bytes {
    Bytes::from(keccak256(b"owner()").get(..4).unwrap_or_default().to_vec())
}

/// STATE.md 9.2: an `eth_call` of the book's `owner()` pinned by the hash of the block `depth` below the provider's
/// head, where the verification reads the state at the confirmed block; and the same at the block `RECENT` below its
/// head, so that an error means the state, not the call. A pass when the deep one answers; a FAIL when only the recent
/// one does; else a person reads the errors.
pub(crate) async fn state_depth(
    provider: &Provider<HttpTransport>,
    book: Address,
    depth: u64,
    mask: &Mask,
) -> Finding {
    let index = Some(provider.index());
    let finding = |verdict, evidence: String| Finding::new(index, "state depth", verdict, evidence);
    let head = match provider.block_number().await {
        Ok(head) => head,
        Err(error) => {
            return finding(
                Verdict::Judge,
                format!("eth_blockNumber: ({})", shown(&error, mask)),
            );
        }
    };
    let (deep, recent) = (head.saturating_sub(depth), head.saturating_sub(RECENT));
    let asked = format!("an eth_call at block {deep}, {depth} below its head {head},");
    match (
        read_at(provider, book, deep, mask).await,
        read_at(provider, book, recent, mask).await,
    ) {
        (Ok(()), _) => finding(Verdict::Pass, format!("{asked} answered")),
        (Err(error), Ok(())) => finding(
            Verdict::Fail,
            format!(
                "{asked} failed ({error}), one at block {recent} answered: it does not serve the state \
                 {depth} blocks back, where the verification reads it (STATE.md 9.2)"
            ),
        ),
        (Err(error), Err(also)) => finding(
            Verdict::Judge,
            format!(
                "{asked} failed ({error}), one at block {recent} too ({also}): the errors may not be about \
                 the state"
            ),
        ),
    }
}

/// The book's `owner()` at block `number`, pinned by its hash (SYNC.md 3.3, "Pinning"); what failed, masked.
async fn read_at(
    provider: &Provider<HttpTransport>,
    book: Address,
    number: u64,
    mask: &Mask,
) -> Result<(), String> {
    let hash = match provider.header(BlockTag::Number(number)).await {
        Ok(Some(header)) => header.hash,
        Ok(None) => return Err("its header: null".to_owned()),
        Err(error) => return Err(format!("its header: {}", shown(&error, mask))),
    };
    provider
        .call_at(book, &owner(), hash)
        .await
        .map(drop)
        .map_err(|error| shown(&error, mask))
}

/// Code that answers the gas its call starts with: `GAS PUSH1 0 MSTORE PUSH1 32 PUSH1 0 RETURN`.
const GAS_LEFT: &str = "0x5a60005260206000f3";

/// Where an `eth_call`'s state override places `GAS_LEFT` for that call alone: an address no chain has code at.
const SCRATCH: Address = Address::repeat_byte(0x5a);

/// The least gas a call naming [`GAS`] may start with for a pass: far more than any ordinary `name()` or `symbol()`
/// needs.
const ENOUGH: u64 = 29_000_000;

/// SYNC.md 5.3: at the block `RECENT` below the provider's head, pinned by its hash, an `eth_call` of the book's
/// `owner()` naming [`GAS`], as a token's metadata call names it; then a call of `GAS_LEFT`, placed by a state
/// override, naming the same, which answers the gas the call starts with. A pass when the first answers and the second
/// starts with at least [`ENOUGH`]; a FAIL when the first fails and the same call naming no gas answers: the provider
/// refuses the gas, so a token's metadata call gets no answer from it and the token stays pending; else a person reads
/// the evidence: a provider that caps the gas, or takes a fee for the call's data out of it (an L1 fee), runs a
/// metadata call with less than the others, and one without state overrides says nothing of it.
pub(crate) async fn metadata_gas(
    provider: &Provider<HttpTransport>,
    book: Address,
    mask: &Mask,
) -> Finding {
    let index = Some(provider.index());
    let finding =
        |verdict, evidence: String| Finding::new(index, "metadata gas", verdict, evidence);
    let (number, hash) = match recent(provider, mask).await {
        Ok(pinned) => pinned,
        Err(evidence) => return finding(Verdict::Judge, evidence),
    };
    let asked = format!("an eth_call at block {number} naming {GAS} gas");
    let called = provider
        .call_at_with_gas(book, &owner(), hash, GAS, ANSWER_MAX)
        .await;
    if let Err(error) = called {
        let error = shown(&error, mask);
        return match read_at(provider, book, number, mask).await {
            Ok(()) => {
                let refused = format!(
                    "{asked} failed ({error}), the same naming no gas answered: it refuses the gas, so a \
                     token's metadata call gets no answer from it (SYNC.md 5.3)"
                );
                finding(Verdict::Fail, refused)
            }
            Err(also) => finding(
                Verdict::Judge,
                format!(
                    "{asked} failed ({error}), the same naming no gas too ({also}): the errors may not be about the gas"
                ),
            ),
        };
    }
    match gas_left(provider, hash).await {
        Ok(left) if left >= U256::from(ENOUGH) => finding(
            Verdict::Pass,
            format!("{asked} answered; one so naming its gas starts with {left} gas"),
        ),
        Ok(left) => finding(
            Verdict::Judge,
            format!(
                "{asked} answered; one so naming its gas starts with {left} gas, below {ENOUGH}: the provider caps \
                 the gas or takes a fee for the call's data out of it, so a token's metadata call runs with less gas \
                 on it than on a provider that does not (SYNC.md 5.3)"
            ),
        ),
        Err(what) => finding(
            Verdict::Judge,
            format!(
                "{asked} answered; a call of code placed by a state override {}: how much gas such a call starts \
                 with is not known",
                what.unwrap_or_else(|error| format!("failed ({})", shown(&error, mask)))
            ),
        ),
    }
}

/// The block `RECENT` below the provider's head and its hash; what failed, masked.
async fn recent(provider: &Provider<HttpTransport>, mask: &Mask) -> Result<(u64, B256), String> {
    let head = provider
        .block_number()
        .await
        .map_err(|error| format!("eth_blockNumber: ({})", shown(&error, mask)))?;
    let number = head.saturating_sub(RECENT);
    match provider.header(BlockTag::Number(number)).await {
        Ok(Some(header)) => Ok((number, header.hash)),
        Ok(None) => Err(format!("block {number}'s header: null")),
        Err(error) => Err(format!(
            "block {number}'s header: ({})",
            shown(&error, mask)
        )),
    }
}

/// The gas an `eth_call` naming [`GAS`] starts with at the block `hash` names: `GAS_LEFT`'s answer, placed at
/// `SCRATCH` by the call's state override. What it answered instead, or its error.
async fn gas_left(
    provider: &Provider<HttpTransport>,
    hash: B256,
) -> Result<U256, Result<String, RpcError>> {
    let word = placed(provider, hash, GAS_LEFT).await.map_err(Err)?;
    if word.len() != 32 {
        return Err(Ok(format!("answered {} bytes, not a word", word.len())));
    }
    Ok(U256::from_be_slice(&word))
}

/// An `eth_call` naming [`GAS`] at the block `hash` names of `code`, which the call's state override places at `SCRATCH`.
async fn placed(
    provider: &Provider<HttpTransport>,
    hash: B256,
    code: &str,
) -> Result<Bytes, RpcError> {
    let call = json!({ "to": SCRATCH, "data": "0x", "gas": format!("{GAS:#x}") });
    let block = json!({ "blockHash": hash, "requireCanonical": true });
    let placed = json!({ format!("{SCRATCH:#x}"): { "code": code } });
    provider
        .call("eth_call", json!([call, block, placed]))
        .await
}

/// SYNC.md 5.3's failures in execution the probe asks for, by the code a state override places: what it does, and the
/// code (`PUSH1 0 PUSH1 0 REVERT`; `PUSH1 1 PUSH1 0 MSTORE PUSH1 32 PUSH1 0 REVERT`; `INVALID`).
const FAILURES: [(&str, &str); 3] = [
    ("a revert with no data", "0x60006000fd"),
    ("a revert with data", "0x600160005260206000fd"),
    ("an invalid opcode", "0xfe"),
];

/// SYNC.md 5.3: at the block `RECENT` below the provider's head, each of [`FAILURES`] called as a metadata call is (its
/// gas named), its code placed at `SCRATCH` by the call's state override. A pass when each is answered with an error
/// `execution_failed` reads as a failure in execution; a FAIL when one is answered with another error, which the
/// service would take for no answer: a token whose call fails so would be no answer from this provider, and with too
/// few others the token would stay pending through all its tries; else (a call answered as a success, or no state
/// override, which `GAS_LEFT` shows first) a person reads the evidence.
pub(crate) async fn execution_failures(provider: &Provider<HttpTransport>, mask: &Mask) -> Finding {
    let index = Some(provider.index());
    let finding =
        |verdict, evidence: String| Finding::new(index, "execution failures", verdict, evidence);
    let (number, hash) = match recent(provider, mask).await {
        Ok(pinned) => pinned,
        Err(evidence) => return finding(Verdict::Judge, evidence),
    };
    if let Err(what) = gas_left(provider, hash).await {
        let what = what.unwrap_or_else(|error| format!("failed ({})", shown(&error, mask)));
        return finding(
            Verdict::Judge,
            format!(
                "at block {number}, a call of code placed by a state override {what}: the failures are not asked"
            ),
        );
    }
    let (mut read, mut unread, mut succeeded) = (Vec::new(), Vec::new(), Vec::new());
    for (what, code) in FAILURES {
        match placed(provider, hash, code).await {
            Err(error) if execution_failed(&error) => {
                read.push(format!("{what} ({})", shown(&error, mask)));
            }
            Err(error) => unread.push(format!("{what} ({})", shown(&error, mask))),
            Ok(_) => succeeded.push(what),
        }
    }
    let at = format!("at block {number}");
    if !unread.is_empty() {
        let unread = format!(
            "{at}, answered with an error that does not read as a failure in execution: {}; a token's call that \
             fails so would be no answer from this provider (SYNC.md 5.3)",
            unread.join("; ")
        );
        return finding(Verdict::Fail, unread);
    }
    if !succeeded.is_empty() {
        return finding(
            Verdict::Judge,
            format!("{at}, answered as a success: {}", succeeded.join("; ")),
        );
    }
    finding(
        Verdict::Pass,
        format!(
            "{at}, each read as a failure in execution: {}",
            read.join("; ")
        ),
    )
}

/// Code that burns all the gas its call has: `JUMPDEST PUSH1 32 PUSH1 0 KECCAK256 PUSH1 0 MSTORE PUSH1 0 JUMP`, for
/// ever.
const BURN: &str = "0x5b6020600020600052600056";

/// SYNC.md 5.3: at the block `RECENT` below the provider's head, a call of [`BURN`] as a metadata call is (its gas
/// named), its code placed at `SCRATCH` by the call's state override, timed beside a call of `GAS_LEFT`, which burns
/// nothing. A pass when it ends as a failure in execution, out of gas: the provider ran all of it within its own time
/// limit, and the evidence says how long it took; else (another error, which shows the provider's own limit and when it
/// stopped the call; no answer in time; a call answered as a success; or no state override) a person reads the
/// evidence.
pub(crate) async fn metadata_time(provider: &Provider<HttpTransport>, mask: &Mask) -> Finding {
    let index = Some(provider.index());
    let finding =
        |verdict, evidence: String| Finding::new(index, "metadata time", verdict, evidence);
    let (number, hash) = match recent(provider, mask).await {
        Ok(pinned) => pinned,
        Err(evidence) => return finding(Verdict::Judge, evidence),
    };
    let start = Instant::now();
    if let Err(what) = gas_left(provider, hash).await {
        let what = what.unwrap_or_else(|error| format!("failed ({})", shown(&error, mask)));
        return finding(
            Verdict::Judge,
            format!(
                "at block {number}, a call of code placed by a state override {what}: the time is not taken"
            ),
        );
    }
    let idle = start.elapsed().as_secs_f64();
    let start = Instant::now();
    let answer = placed(provider, hash, BURN).await;
    let took = start.elapsed().as_secs_f64();
    let asked = format!("at block {number}, a call that burns {GAS} gas");
    let beside = format!("one that burns nothing took {idle:.2} s");
    match answer {
        Err(error) if execution_failed(&error) => finding(
            Verdict::Pass,
            format!(
                "{asked} ran to its end in {took:.2} s ({}); {beside}",
                shown(&error, mask)
            ),
        ),
        Err(error) => finding(
            Verdict::Judge,
            format!(
                "{asked} was not run to its end: after {took:.2} s, {}; {beside}: a token whose call takes that long \
                 has no answer from this provider (SYNC.md 5.3)",
                shown(&error, mask)
            ),
        ),
        Ok(_) => finding(
            Verdict::Judge,
            format!("{asked} was answered as a success after {took:.2} s; {beside}"),
        ),
    }
}
