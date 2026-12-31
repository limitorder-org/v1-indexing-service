//! Whether a provider's `eth_getCode` can be gone by (VERIFICATION.md 7): the start of a deployment whose configuration
//! names a router or a factory new to it asks which addresses have code, at one block pinned by its hash, and lists the
//! ones without (SYNC.md 7.9). An empty answer for a contract, or for a block the provider lacks, would list an address
//! whose past was never read.

use alloy_primitives::{Address, B256, Bytes};
use olobook_indexer::rpc::calls::code_call;
use olobook_indexer::rpc::{BlockTag, HttpTransport, Provider, RpcError};

use super::finality::RECENT;
use super::http::shown;
use super::mask::Mask;
use super::report::{Finding, Verdict};

/// An address without code, and the hash of no block.
const NO_CODE: Address = Address::repeat_byte(0x5a);
const NO_BLOCK: B256 = B256::repeat_byte(0x5a);

/// `eth_getCode` at the block `RECENT` below the provider's head, by its hash: of the book, which has code, and of
/// [`NO_CODE`]; and of the book at [`NO_BLOCK`], which must fail. A pass when each answers so, else a FAIL; when the
/// block itself is not read, a person reads the error.
pub(crate) async fn code_by_hash(
    provider: &Provider<HttpTransport>,
    book: Address,
    mask: &Mask,
) -> Finding {
    let finding = |verdict, evidence: String| {
        Finding::new(Some(provider.index()), "code by hash", verdict, evidence)
    };
    let recent = async {
        let head = provider.block_number().await?;
        provider
            .header(BlockTag::Number(head.saturating_sub(RECENT)))
            .await
    };
    let block = match recent.await {
        Ok(Some(block)) => block,
        Ok(None) => return finding(Verdict::Judge, "a recent block: null".to_owned()),
        Err(error) => {
            let evidence = format!("a recent block: ({})", shown(&error, mask));
            return finding(Verdict::Judge, evidence);
        }
    };
    let code = async |address, hash| {
        let (method, params) = code_call(address, hash);
        provider.call::<Bytes>(method, params).await
    };
    let said = |answer: &Result<Bytes, RpcError>| match answer {
        Ok(code) => format!("{} bytes", code.len()),
        Err(error) => format!("({})", shown(error, mask)),
    };
    let contract = code(book, block.hash).await;
    let none = code(NO_CODE, block.hash).await;
    let lacking = code(book, NO_BLOCK).await;
    let right = matches!(&contract, Ok(code) if !code.is_empty())
        && matches!(&none, Ok(code) if code.is_empty())
        && lacking.is_err();
    let evidence = format!(
        "at block {}, by its hash: the book's code {}, an address without code {}; at a hash of no block: {}",
        block.number,
        said(&contract),
        said(&none),
        said(&lacking)
    );
    finding(if right { Verdict::Pass } else { Verdict::Fail }, evidence)
}
