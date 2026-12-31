//! The verification against the chain (STATE.md 9.2): a state at a pinned block `B` compared with the book's own
//! answers at `B`, read by `eth_call` pinned by `B`'s hash (EIP-1898, `requireCanonical`) through Multicall3's
//! `aggregate3`, each agreed (SYNC.md 3). The reads and the answers the state expects are olobook-core's
//! (`state::chain_reads`, STATE.md 9.2's list): the settings, `pairDefaultsOf` of each pair with defaults and of
//! `(address(0), address(1))`, every registered token's fee pot, every market's `configOf`, every live position's
//! `orderWord` and every live slot's `batchOf` under its version's C. This module sends them, compares the bytes and
//! lists the differences. A read the state gives no answer for (no settings, no C of its version, or no word) is a
//! difference, unread.

use alloy_primitives::{Address, B256, Bytes};
use olobook_core::state::{ChainRead, ChainReads, DeploymentState, chain_reads};
use serde_json::{Value, json};

use crate::rpc::agree::{AgreeError, Pool, Read as RpcRead};
use crate::rpc::classify::{Attempt, with_retries};
use crate::rpc::multicall::{self, MULTICALL3};
use crate::rpc::{RpcError, RpcTransport};

/// Calls per `eth_call` of `aggregate3`.
const CALLS_PER_REQUEST: usize = 300;

/// A difference between the state and the chain (SYNC.md 6.4 `verify_mismatch`'s list).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Difference {
    /// What was read.
    pub what: String,
    /// The state's answer, hex; none when the state gives none (no settings, no C of the order's version, or no
    /// word).
    pub ours: Option<String>,
    /// The chain's, hex; none when the call failed, or was not made for want of the state's answer.
    pub chain: Option<String>,
}

impl Difference {
    /// As a JSON object.
    pub fn json(&self) -> Value {
        json!({ "what": self.what, "ours": self.ours, "chain": self.chain })
    }
}

fn hex(bytes: &[u8]) -> String {
    let digits: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    format!("0x{digits}")
}

/// The difference of a read the state gives no answer for: STATE.md 9.2 compares every one of its reads, so one the
/// state cannot answer for never agrees, and it is not made.
fn unanswered(what: String) -> Difference {
    let (ours, chain) = (None, None);
    Difference { what, ours, chain }
}

/// Every read of the pass with the answers the state expects (STATE.md 9.2, olobook-core's list), and the differences
/// of those the state gives no answer for.
fn reads(state: &DeploymentState) -> (Vec<ChainRead>, Vec<Difference>) {
    let ChainReads {
        reads,
        unanswered: none,
    } = chain_reads(state);
    (reads, none.into_iter().map(unanswered).collect())
}

/// Compares `state` with the book at `block_hash` (STATE.md 9.2); the differences, none when it agrees. A transport
/// failure or a disagreement of the providers is an error (no verdict).
pub async fn compare<T: RpcTransport>(
    pool: &Pool<T>,
    book: Address,
    state: &DeploymentState,
    block_hash: B256,
) -> Result<Vec<Difference>, AgreeError> {
    let (reads, mut differences) = reads(state);
    for chunk in reads.chunks(CALLS_PER_REQUEST) {
        let calls: Vec<(Address, Bytes)> = chunk
            .iter()
            .map(|r| (book, Bytes::copy_from_slice(&r.calldata)))
            .collect();
        let what = format!("the verification's {} reads at {block_hash}", chunk.len());
        let agreed = pool
            // pinned by the block's hash: a provider that lacks the block fails rather than answers otherwise
            .agree(RpcRead::finalized(&what), |provider| {
                let calls = calls.clone();
                Box::pin(async move {
                    let data = multicall::encode(&calls).ok_or_else(|| Attempt::Failed {
                        attempts: 1,
                        error: RpcError::Decode("aggregate3 calldata does not fit".to_owned()),
                    })?;
                    let answer = with_retries("eth_call", || {
                        provider.call_at(MULTICALL3, &data, block_hash)
                    })
                    .await?;
                    let results = multicall::decode(&answer)
                        .filter(|results| results.len() == calls.len())
                        .ok_or_else(|| Attempt::Failed {
                            attempts: 1,
                            error: RpcError::Decode("not an aggregate3 result".to_owned()),
                        })?;
                    Ok((results, answer.to_vec()))
                })
            })
            .await?;
        for (read, answer) in chunk.iter().zip(agreed.value) {
            let answer: Option<&[u8]> = answer.as_ref().map(|b| b.as_ref());
            if answer != Some(read.expected.as_slice()) {
                differences.push(Difference {
                    what: read.what.clone(),
                    ours: Some(hex(&read.expected)),
                    chain: answer.map(hex),
                });
            }
        }
    }
    Ok(differences)
}

/// What `verify` read and found (SYNC.md 7.4): the snapshot's block, and the differences.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Verdict {
    /// The snapshot's block.
    pub block: u64,
    /// Its hash.
    pub hash: B256,
    /// The differences; none when the state agrees.
    pub differences: Vec<Difference>,
}

/// Why `verify` could not decide.
#[derive(Debug, thiserror::Error)]
pub enum VerifyError {
    /// The service's snapshot could not be read or decoded.
    #[error("snapshot: {0}")]
    Snapshot(String),
    /// The chain's reads failed or did not agree.
    #[error(transparent)]
    Agree(#[from] AgreeError),
}

/// `verify --chain <chain> [--api <url>]` (SYNC.md 7.4; STATE.md 9.2): the service's snapshot over its API, which
/// names its `(block, hash)`, compared with the chain at that block. It writes nothing and takes no lock.
pub async fn from_api<T: RpcTransport>(
    pool: &Pool<T>,
    chain: &crate::config::ChainConfig,
    (url, api_key): (&str, Option<&str>),
) -> Result<Verdict, VerifyError> {
    let snapshot = |e: &dyn std::fmt::Display| VerifyError::Snapshot(e.to_string());
    let mut request = reqwest::Client::new()
        .get(url)
        .timeout(std::time::Duration::from_secs(300));
    if let Some(key) = api_key {
        request = request.header("x-api-key", key);
    }
    let response = request.send().await.map_err(|e| snapshot(&e))?;
    if !response.status().is_success() {
        return Err(VerifyError::Snapshot(format!("HTTP {}", response.status())));
    }
    let bytes = response.bytes().await.map_err(|e| snapshot(&e))?;
    let raw = zstd::decode_all(bytes.as_ref()).map_err(|e| snapshot(&e))?;
    let (state, _) =
        DeploymentState::import_snapshot(chain.core_config(), &raw).map_err(|e| snapshot(&e))?;
    let cursor = *state.book().cursor();
    let differences = compare(pool, chain.book.address.0, &state, cursor.hash).await?;
    Ok(Verdict {
        block: cursor.block,
        hash: cursor.hash,
        differences,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Spec: STATE 9.2 (every read is compared: one the state gives no answer for, no settings, no C of its version or
    /// no word, is a difference, never left out of the pass); SYNC 6.4 (`verify_mismatch`'s list: what was read, the
    /// state's answer and the chain's, none where there is none)
    #[test]
    fn a_read_the_state_cannot_answer_for_is_a_difference_unread() {
        for what in ["owner", "configOf(3)", "orderWord(3:1,7)"] {
            assert_eq!(
                unanswered(what.to_owned()).json(),
                json!({ "what": what, "ours": null, "chain": null })
            );
        }
    }

    /// A state loaded from rows (STATE.md 7) that hold market 3 at version 1 without that version's row: the state has
    /// no C for the market's `configOf`.
    fn a_market_without_its_version() -> DeploymentState {
        use alloy_primitives::U256;
        use olobook_core::protocol::ids::{MarketId, TokenId, VersionNo};
        use olobook_core::state::DeploymentConfig;
        use olobook_core::state::tables::StateRows;
        use olobook_core::state::tables::rows::MarketRow;
        use olobook_core::state::types::{BookSettings, Cursor};
        let settings = BookSettings {
            owner: Address::repeat_byte(1),
            pending_owner: None,
            fee_recipient: Address::repeat_byte(2),
            listing_fee: U256::ZERO,
            global_fee_floor_ppm: 50,
            global_maker_bps: 7_500,
            native_fees: U256::ZERO,
        };
        let market = MarketRow {
            market_id: MarketId(3),
            key: U256::from(7),
            base_id: TokenId(1),
            quote_id: TokenId(2),
            spacing: 1,
            min_quote: U256::ZERO,
            proprietary: false,
            proprietary_lister: None,
            proprietary_policy: None,
            current_version: VersionNo(1),
            listing_fee_paid: U256::ZERO,
            listed_block: 9,
            listed_log_index: 0,
            listed_tx: B256::ZERO,
            listed_time: 1_009,
        };
        let rows = StateRows {
            settings: Some(settings),
            markets: vec![market],
            ..StateRows::default()
        };
        let cursor = Cursor {
            block: 9,
            hash: B256::repeat_byte(9),
            time: 1_009,
            finalized_block: 9,
            finalized_hash: B256::repeat_byte(9),
        };
        let config = DeploymentConfig {
            chain_id: 31_337,
            book: Address::repeat_byte(0xb0),
        };
        DeploymentState::from_rows(config, cursor, &rows, std::collections::BTreeMap::new())
            .unwrap()
    }

    /// Spec: STATE 9.2 (a market the state gives no answer for, no C of its version, is a difference, and is not read,
    /// since every one is compared); SYNC 6.4 (`verify_mismatch`'s list: what was read, none for the state's answer
    /// and the chain's)
    #[test]
    fn a_market_without_its_version_is_a_difference_unread() {
        let (reads, differences) = reads(&a_market_without_its_version());
        assert_eq!(
            differences,
            vec![Difference {
                what: "configOf(3)".to_owned(),
                ours: None,
                chain: None,
            }]
        );
        assert!(
            reads.iter().all(|read| !read.what.starts_with("configOf(")),
            "no configOf is read for the market"
        );
    }
}
