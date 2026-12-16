//! Token metadata (SYNC.md 5.3; SCHEMA.md 3.3): for each token a batch registers, `symbol()`, `name()` and
//! `decimals()` by `eth_call` at the round's head. A call that reverts or returns bytes that do not decode stores null
//! (OLO_INDEXING 1.3: a string, or a `bytes32` read up to its first zero byte; decimals as a uint8); a transport
//! failure fails the batch.

use alloy_primitives::{Address, B256, Bytes};
use olobook_core::state::TokenMetadata;

use crate::rpc::agree::{AgreeError, Disputed, Pool, Read};
use crate::rpc::classify::Attempt;
use crate::rpc::{Provider, RpcError, RpcTransport};

/// `symbol()`.
const SYMBOL: [u8; 4] = [0x95, 0xd8, 0x9b, 0x41];
/// `name()`.
const NAME: [u8; 4] = [0x06, 0xfd, 0xde, 0x03];
/// `decimals()`.
const DECIMALS: [u8; 4] = [0x31, 0x3c, 0xe5, 0x67];

/// Metadata has no block to dispute: an outvoted answer is logged by its digest (SYNC.md 3.3 step 5).
impl Disputed for TokenMetadata {}

/// Reads one token's metadata at the block `head` names, read at block number `head_number`.
pub async fn read<T: RpcTransport>(
    provider: &Provider<T>,
    token: Address,
    head: B256,
    head_number: u64,
) -> Result<TokenMetadata, RpcError> {
    let symbol = answer(
        provider
            .call_at(token, &Bytes::from(SYMBOL.to_vec()), head)
            .await,
    )?;
    let name = answer(
        provider
            .call_at(token, &Bytes::from(NAME.to_vec()), head)
            .await,
    )?;
    let decimals = answer(
        provider
            .call_at(token, &Bytes::from(DECIMALS.to_vec()), head)
            .await,
    )?;
    Ok(TokenMetadata {
        symbol: symbol.as_ref().and_then(|bytes| decode_text(bytes)),
        name: name.as_ref().and_then(|bytes| decode_text(bytes)),
        decimals: decimals.as_ref().and_then(|bytes| decode_u8(bytes)),
        block: head_number,
    })
}

/// The token's metadata, agreed across the providers (SYNC.md 3.3, 5.3): each provider's reads as `read`, compared as
/// `symbol | name | decimals`, each absent or present with its bytes.
pub async fn agreed<T: RpcTransport>(
    pool: &Pool<T>,
    token: Address,
    head: B256,
    head_number: u64,
) -> Result<TokenMetadata, AgreeError> {
    let what = format!("the metadata of token {token}");
    let agreed = pool
        // pinned by a block's hash: a provider that lacks the block fails rather than answers otherwise
        .agree(Read::finalized(&what), |provider| {
            Box::pin(async move {
                let metadata = read(provider, token, head, head_number)
                    .await
                    .map_err(|error| Attempt::Failed { attempts: 1, error })?;
                let mut bytes = Vec::new();
                for text in [&metadata.symbol, &metadata.name] {
                    match text {
                        Some(text) => {
                            bytes.push(1);
                            bytes.extend_from_slice(
                                &u32::try_from(text.len()).unwrap_or(u32::MAX).to_be_bytes(),
                            );
                            bytes.extend_from_slice(text.as_bytes());
                        }
                        None => bytes.push(0),
                    }
                }
                match metadata.decimals {
                    Some(decimals) => bytes.extend_from_slice(&[1, decimals]),
                    None => bytes.push(0),
                }
                Ok((metadata, bytes))
            })
        })
        .await?;
    Ok(agreed.value)
}

/// The call's bytes; none when the token answered with an error (a revert), which stores null. A failure to get any
/// JSON-RPC answer fails the batch (SYNC.md 5.3).
fn answer(result: Result<Bytes, RpcError>) -> Result<Option<Bytes>, RpcError> {
    match result {
        Ok(bytes) => Ok(Some(bytes)),
        Err(RpcError::Rpc { .. }) => Ok(None),
        Err(other @ (RpcError::Transport(_) | RpcError::Decode(_))) => Err(other),
    }
}

/// An ABI `string`, or a `bytes32` up to its first zero byte (OLO_INDEXING 1.3).
pub fn decode_text(bytes: &[u8]) -> Option<String> {
    if bytes.len() == 32 {
        let end = bytes.iter().position(|b| *b == 0).unwrap_or(32);
        return String::from_utf8(bytes.get(..end)?.to_vec()).ok();
    }
    let offset = usize::try_from(word_value(bytes.get(..32)?)?).ok()?;
    let length_word = bytes.get(offset..offset.checked_add(32)?)?;
    let length = usize::try_from(word_value(length_word)?).ok()?;
    let start = offset.checked_add(32)?;
    let text = bytes.get(start..start.checked_add(length)?)?;
    String::from_utf8(text.to_vec()).ok()
}

/// A `uint8`: one word whose value is below 256.
pub fn decode_u8(bytes: &[u8]) -> Option<u8> {
    if bytes.len() != 32 {
        return None;
    }
    u8::try_from(word_value(bytes)?).ok()
}

/// A word's value when it fits a `u64`.
fn word_value(word: &[u8]) -> Option<u64> {
    let (high, low) = word.split_at_checked(24)?;
    if high.iter().any(|b| *b != 0) {
        return None;
    }
    Some(u64::from_be_bytes(low.try_into().ok()?))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn word(value: u64) -> Vec<u8> {
        let mut w = vec![0_u8; 24];
        w.extend_from_slice(&value.to_be_bytes());
        w
    }

    /// Spec: SCHEMA 3.3, OLO_INDEXING 1.3 (a string, or a bytes32 read up to its first zero byte; decimals a uint8)
    #[test]
    fn metadata_decodes_as_the_book_reads_it() {
        let mut string = word(32);
        string.extend(word(4));
        string.extend(b"WBNB");
        string.extend([0_u8; 28]);
        assert_eq!(decode_text(&string).as_deref(), Some("WBNB"));
        let mut bytes32 = b"MKR".to_vec();
        bytes32.resize(32, 0);
        assert_eq!(decode_text(&bytes32).as_deref(), Some("MKR"));
        assert_eq!(decode_text(&[1, 2, 3]), None);
        assert_eq!(decode_u8(&word(18)), Some(18));
        assert_eq!(decode_u8(&word(256)), None);
    }
}
