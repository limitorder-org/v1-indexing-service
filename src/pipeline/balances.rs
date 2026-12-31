//! The balance reads before a commit (SYNC.md 5.1 steps 2 and 3): which pairs a batch reads, and their agreed book
//! balances at the batch's last block, with hedged asks in the live mode (10.4, "Hedged asks"). Writing them into the
//! state is the core's (`set_balances`, step 4).

use alloy_primitives::{Address, B256, Bytes, U256};
use olobook_core::protocol::ids::TokenId;
use olobook_core::state::{BalanceRead, DeploymentState};
use std::collections::BTreeSet;

use crate::live::block_fetch::Hedge;
use crate::live::heads::HeadsView;
use crate::rpc::RpcError;
use crate::rpc::RpcTransport;
use crate::rpc::agree::{AgreeError, Answer, Hedging, Lacking, Pool, Read};
use crate::rpc::classify::{Attempt, is_not_found, with_retries};
use crate::rpc::multicall::{self, MULTICALL3};
use crate::rpc::provider::Provider;

/// A wallet's account in one token.
pub type Pair = (Address, TokenId);

/// At most this many pairs with an old or missing read join a batch's reads (SYNC.md 5.1 step 2).
pub const STALE_PER_BATCH: usize = 5_000;

/// Calls per `eth_call` of `aggregate3` (SYNC.md 5.1 step 3).
pub const CALLS_PER_REQUEST: usize = 500;

/// The reads' method.
const CALL: &str = "eth_call";

/// `balanceOf(uint256,address)`.
const BALANCE_OF: [u8; 4] = [0x36, 0x56, 0xee, 0xc2];

/// The pairs a batch reads (SYNC.md 5.1 step 2): the ones it touched, then up to [`STALE_PER_BATCH`] others whose read
/// is missing or older than their last touch, the oldest touch first.
pub fn pairs_to_read(state: &DeploymentState, touched: &BTreeSet<Pair>) -> Vec<Pair> {
    let mut stale: Vec<(u64, Pair)> = state
        .accounts()
        .filter(|(key, account)| {
            !touched.contains(key)
                && account
                    .read_block
                    .is_none_or(|read| read < account.touched_block)
        })
        .map(|(key, account)| (account.touched_block, *key))
        .collect();
    stale.sort_unstable();
    touched
        .iter()
        .copied()
        .chain(
            stale
                .into_iter()
                .take(STALE_PER_BATCH)
                .map(|(_, pair)| pair),
        )
        .collect()
}

/// `balanceOf(tokenId, owner)`'s calldata.
fn balance_of(pair: &Pair) -> Bytes {
    let mut data = BALANCE_OF.to_vec();
    data.extend_from_slice(&U256::from(pair.1.0).to_be_bytes::<32>());
    data.extend_from_slice(&[0_u8; 12]);
    data.extend_from_slice(pair.0.as_slice());
    Bytes::from(data)
}

/// One provider's answer to `calls` at the block `block_hash` names, with its retries (SYNC.md 2.5): each call's
/// result, none for one that failed. In a hedged read, `lacking` is told of an answer that the provider lacks the block
/// (10.4).
async fn ask<T: RpcTransport>(
    provider: &Provider<T>,
    calls: &[(Address, Bytes)],
    block_hash: B256,
    lacking: Option<&Lacking>,
) -> Answer<Vec<Option<Bytes>>> {
    let failed = |what: &str| Attempt::Failed {
        attempts: 1,
        error: RpcError::Decode(what.to_owned()),
    };
    let data =
        multicall::encode(calls).ok_or_else(|| failed("aggregate3 calldata does not fit"))?;
    let answer = with_retries(CALL, || async {
        let answer = provider.call_at(MULTICALL3, &data, block_hash).await;
        if let (Err(error), Some(lacking)) = (&answer, lacking)
            && is_not_found(CALL, error)
        {
            lacking.noted();
        }
        answer
    })
    .await?;
    let results = multicall::decode(&answer)
        .filter(|results| results.len() == calls.len())
        .ok_or_else(|| failed("not an aggregate3 result"))?;
    Ok((results, answer.to_vec()))
}

/// The book balances of `pairs` at block `number`, pinned by its hash (SYNC.md 5.1 step 3): `aggregate3` of the book's
/// `balanceOf`, [`CALLS_PER_REQUEST`] calls per `eth_call`, each agreed, with hedged asks when `hedge` is given, in the
/// live mode (10.4). A pair whose call failed is left out: it stays unread. A transport failure, or an answer that is
/// not `aggregate3`'s, fails the read.
pub async fn read<T: RpcTransport>(
    pool: &Pool<T>,
    book: Address,
    pairs: &[Pair],
    (number, block_hash): (u64, B256),
    hedge: Option<&Hedge>,
) -> Result<Vec<BalanceRead>, AgreeError> {
    let mut reads = Vec::with_capacity(pairs.len());
    for chunk in pairs.chunks(CALLS_PER_REQUEST) {
        let calls: Vec<(Address, Bytes)> =
            chunk.iter().map(|pair| (book, balance_of(pair))).collect();
        let what = format!("the book balances of {} pairs at {block_hash}", chunk.len());
        // pinned by the block's hash: a provider that lacks the block fails rather than answers otherwise
        let read = Read::finalized(&what);
        let agreed = match hedge {
            Some(hedge) => {
                let hedging = Hedging {
                    view: hedge.view.clone(),
                    named: |view: &HeadsView, index: usize| view.has_named(index, number),
                    delay: hedge.delay,
                    counted: hedge.counted,
                };
                pool.agree_hedged(
                    read,
                    |provider, lacking| {
                        let calls = calls.clone();
                        Box::pin(
                            async move { ask(provider, &calls, block_hash, Some(&lacking)).await },
                        )
                    },
                    hedging,
                )
                .await?
            }
            None => {
                pool.agree(read, |provider| {
                    let calls = calls.clone();
                    Box::pin(async move { ask(provider, &calls, block_hash, None).await })
                })
                .await?
            }
        };
        for (pair, result) in chunk.iter().zip(agreed.value) {
            // a balance is one word; anything else is a failed call
            if let Some(bytes) = result.filter(|bytes| bytes.len() == 32) {
                reads.push(BalanceRead {
                    owner: pair.0,
                    token_id: pair.1,
                    balance: U256::from_be_slice(&bytes),
                });
            }
        }
    }
    Ok(reads)
}

#[cfg(test)]
#[path = "balances_hedge_tests.rs"]
mod hedge_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_primitives::{address, keccak256};

    /// Spec: SYNC 5.1 (the book's `balanceOf(uint256 tokenId, address owner)`)
    #[test]
    fn the_call_is_balance_of_token_id_and_owner() {
        let hash = keccak256(b"balanceOf(uint256,address)");
        assert_eq!(hash.get(..4), Some(&BALANCE_OF[..]));
        let owner = address!("0x00000000000000000000000000000000000000bb");
        let data = balance_of(&(owner, TokenId(5)));
        assert_eq!(data.len(), 68);
        assert_eq!(data[35], 5);
        assert_eq!(&data[48..], owner.as_slice());
    }
}
