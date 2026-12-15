//! The chain reads before a batch commits (SYNC.md 6.1 steps 1 to 3): the balance reads of 5.1 and the
//! reconciliation of 5.4, in `live` or with `reconcile_in_backfill`; the token metadata of 5.3. Each read is agreed and
//! pinned by a block's hash: the balances by the batch's last block, the metadata by the round's head; what it reads is
//! written into the state as changes of the block the section names, which leaves every hash as it was (STATE.md
//! 9.1).

use alloy_primitives::Address;
use olobook_core::state::types::Account;
use olobook_core::state::{DeploymentState, Flows};
use std::collections::{BTreeMap, BTreeSet};

use super::balances::{self, Pair};
use super::batch::BatchError;
use super::metadata;
use super::reconcile::{self, Outcome, Window};
use crate::apply::AppliedBlock;
use crate::rpc::RpcTransport;
use crate::rpc::agree::Pool;
use crate::store::rows::history::MismatchRow;
use crate::view::MessageToken;

/// What the reconciliation of a batch needs from before it: the checked accounts' rows (`A0`).
#[derive(Clone, Debug, Default)]
pub struct Before {
    accounts: BTreeMap<Pair, Account>,
}

impl Before {
    /// The checked accounts' rows as `state` holds them before the batch.
    pub fn of(state: &DeploymentState) -> Self {
        Before {
            accounts: reconcile::accounts_of(state, &reconcile::checked_accounts(state)),
        }
    }
}

/// SYNC.md 5.1 steps 2 to 4 and 5.4: reads the batch's pairs at its last block, writes the balances into the state
/// and reconciles the checked pairs. Returns the mismatch rows the commit writes.
pub async fn balances_and_reconcile<T: RpcTransport>(
    rpc: &Pool<T>,
    book: Address,
    state: &mut DeploymentState,
    applied: &[AppliedBlock],
    before: &Before,
) -> Result<Vec<MismatchRow>, BatchError> {
    let (Some(first), Some(last)) = (applied.first(), applied.last()) else {
        return Ok(Vec::new());
    };
    let touched: BTreeSet<Pair> = applied
        .iter()
        .flat_map(|block| block.output.touched.iter().copied())
        .collect();
    let pairs = balances::pairs_to_read(state, &touched);
    let label = crate::metrics::chain(state.config().chain_id);
    let pending = state
        .accounts()
        .filter(|(_, a)| a.read_block.is_none_or(|read| read < a.touched_block))
        .count();
    crate::metrics::balance_reads_pending(&label, u64::try_from(pending).unwrap_or(u64::MAX));
    let reads = balances::read(rpc, book, &pairs, last.hash).await?;
    state
        .set_balances(&reads)
        .map_err(|error| BatchError::Journal(error.to_string()))?;
    let mut flows = Flows::new();
    for block in applied {
        for (pair, flow) in &block.output.flows {
            flows
                .entry(*pair)
                .or_default()
                .add(flow)
                .map_err(|error| BatchError::Journal(error.to_string()))?;
        }
    }
    let window = Window {
        from: first.number,
        to: last.number,
        time: last.time,
    };
    let checked = reconcile::checked_accounts(state);
    let reconciled =
        reconcile::reconcile(&checked, &before.accounts, &touched, &flows, &reads, window);
    let router = state.config().router;
    for (pair, outcome) in &reconciled.outcomes {
        let account = if Some(pair.0) == router {
            crate::metrics::labels::account::ROUTER
        } else {
            crate::metrics::labels::account::CLONE
        };
        crate::metrics::reconcile(&label, account, outcome.label());
        match outcome {
            Outcome::Mismatch => {
                tracing::warn!(account = %pair.0, token_id = pair.1.0, block = last.number, "reconciliation mismatch");
            }
            Outcome::SkippedUnexpected => {
                tracing::warn!(account = %pair.0, token_id = pair.1.0, block = last.number, "unexpected call");
            }
            Outcome::Ok | Outcome::SkippedUnread | Outcome::SkippedUnknown => {}
        }
    }
    for (pair, (residual, negative)) in &reconciled.residuals {
        tracing::info!(account = %pair.0, token_id = pair.1.0, %residual, negative, "unknown flows' residual");
    }
    Ok(reconciled.mismatches)
}

/// Where a batch reads its tokens' metadata (SYNC.md 5.3).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MetadataAt {
    /// At the round's agreed head, this block number (catch-up mode).
    Head(u64),
    /// At each registering block, pinned by its hash (the live mode).
    Block,
}

/// SYNC.md 5.3: each registered token's metadata, read where `at` says (at the round's agreed head, its hash agreed
/// when a block of the batch registers a token; in the live mode at the registering block's hash, once it is applied),
/// set in the block that registered it. Returns each block's registered tokens for its message.
pub async fn token_metadata<T: RpcTransport>(
    rpc: &Pool<T>,
    state: &mut DeploymentState,
    applied: &[AppliedBlock],
    at: MetadataAt,
) -> Result<BTreeMap<u64, Vec<MessageToken>>, BatchError> {
    let mut tokens: BTreeMap<u64, Vec<MessageToken>> = BTreeMap::new();
    if applied
        .iter()
        .all(|block| block.output.registered.is_empty())
    {
        return Ok(tokens);
    }
    let head = match at {
        MetadataAt::Head(head) => {
            Some((head, rpc.agree_hash(head).await.map_err(BatchError::Read)?))
        }
        MetadataAt::Block => None,
    };
    for block in applied {
        let (number, hash) = head.unwrap_or((block.number, block.hash));
        for (token_id, address) in &block.output.registered {
            let metadata = metadata::agreed(rpc, *address, hash, number).await?;
            tokens.entry(block.number).or_default().push(MessageToken {
                token_id: token_id.0,
                address: *address,
                symbol: metadata.symbol.clone(),
                name: metadata.name.clone(),
                decimals: metadata.decimals,
                metadata_block: metadata.block,
            });
            state
                .set_token_metadata(*token_id, metadata)
                .map_err(|error| BatchError::Journal(error.to_string()))?;
        }
    }
    Ok(tokens)
}
