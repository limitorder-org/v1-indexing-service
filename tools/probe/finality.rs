//! A provider's finality tags and state, probed (VERIFICATION.md 7): whether it answers the `safe` and `finalized`
//! tags, and how far behind its head each is, in blocks and seconds (SYNC.md 3.4: a `finality` tag reads them, and a
//! provider that does not support the tag is read as its latest block less a depth); and whether it serves the state
//! of the block `state_depth` below its head (by chain, `Deployment::state_depth`) to an `eth_call` pinned by that
//! block's hash, as the verification's reads are (STATE.md 9.2; SYNC.md 3.3, "Pinning"). Every request is a read:
//! `eth_getBlockByNumber`, `eth_blockNumber`, and `eth_call` of the book's `owner()`, a getter the verification reads.

use alloy_primitives::{Address, Bytes, keccak256};
use olobook_indexer::rpc::{BlockTag, Header, HttpTransport, Provider, RpcError};

use super::http::shown;
use super::mask::Mask;
use super::report::{Finding, Verdict};

/// The block of the control read of the state check, this far below the provider's head: a node keeps its state.
const RECENT: u64 = 5;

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
