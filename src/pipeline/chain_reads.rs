//! The chain reads before a batch commits (SYNC.md 6.1 steps 1 to 3): the balance reads of 5.1 and the
//! reconciliation of 5.4, in `live` or with `reconcile_in_backfill`; the token metadata of 5.3, within its bound. Each
//! read is agreed and pinned by a block's hash: the balances by the batch's last block, with hedged asks in the live
//! mode (10.4), the metadata by the round's head; what it reads is written into the state as changes of the block the
//! section names, which leaves every hash as it was (STATE.md 9.1).

use alloy_primitives::{Address, B256};
use olobook_core::protocol::ids::TokenId;
use olobook_core::state::types::Account;
use olobook_core::state::{DeploymentState, Flows, TokenMetadata};
use std::collections::{BTreeMap, BTreeSet};
use tokio::time::{Instant, timeout_at};

use super::balances::{self, Pair};
use super::batch::BatchError;
use super::metadata::{self, Fields};
use super::pending::Key;
use super::reconcile::{self, Outcome, Window};
use crate::apply::AppliedBlock;
use crate::live::block_fetch::Hedge;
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

/// SYNC.md 5.1 steps 2 to 4 and 5.4: reads the batch's pairs at its last block, with hedged asks when `hedge` is given
/// (10.4), writes the balances into the state and reconciles the checked pairs. Returns the mismatch rows the commit
/// writes.
pub async fn balances_and_reconcile<T: RpcTransport>(
    rpc: &Pool<T>,
    book: Address,
    state: &mut DeploymentState,
    applied: &[AppliedBlock],
    (before, hedge): (&Before, Option<&Hedge>),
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
    let reads = balances::read(rpc, book, &pairs, (last.number, last.hash), hedge).await?;
    state
        .set_balances(&reads)
        .map_err(|error| BatchError::Journal(error.to_string()))?;
    let mut flows = Flows::new();
    for block in applied {
        for (pair, flow) in &block.output.flows {
            // a sum past 256 bits is held and leaves the pair `skipped_unknown` (SYNC.md 5.4)
            flows.entry(*pair).or_default().add(flow);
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
    for (pair, outcome) in &reconciled.outcomes {
        let account = if state.book().sources().is_router(pair.0) {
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

/// Each block's tokens for its message (API.md 4.3 `tokens`).
pub type BlockTokens = BTreeMap<u64, Vec<MessageToken>>;

/// SYNC.md 5.3: the metadata of each token `applied` registers, read where `at` says (at the round's agreed head, its
/// hash agreed when a block of the batch registers a token; in the live mode at the registering block's hash, once it
/// is applied) within [`metadata::BOUND`], set in the block that registered it: a token with a field open by then is
/// pending. The `settled` tokens, pending ones read since, are set in the batch's last block; one that the state no
/// longer holds as it was read for, after a rollback, is dropped. Every block changed is one of the batch, neither
/// committed nor published yet: a change of any other would reach neither the database nor a follower. Returns each
/// block's tokens for its message. No read of it fails the batch.
pub async fn token_metadata<T: RpcTransport>(
    rpc: &Pool<T>,
    state: &mut DeploymentState,
    applied: &[AppliedBlock],
    (at, settled): (MetadataAt, Vec<(Key, TokenMetadata)>),
) -> Result<BlockTokens, BatchError> {
    let mut tokens = BlockTokens::new();
    let registered: Vec<(&AppliedBlock, TokenId, Address)> = applied
        .iter()
        .flat_map(|block| {
            let registered = block.output.registered.iter();
            registered.map(move |(token_id, address)| (block, *token_id, *address))
        })
        .collect();
    let read = registered_metadata(rpc, &registered, at).await;
    for ((block, token_id, address), metadata) in registered.into_iter().zip(read) {
        set(
            state,
            &mut tokens,
            block.number,
            (token_id, address, metadata),
        )?;
    }
    if let Some(last) = applied.last() {
        for (key, metadata) in settled {
            if key.is_pending_in(state) {
                let token = (key.id, key.address, metadata);
                set(state, &mut tokens, last.number, token)?;
            }
        }
    }
    Ok(tokens)
}

/// The metadata of the tokens `registered`, in their order, within [`metadata::BOUND`]; all pending when the head they
/// are read at is not agreed by then.
async fn registered_metadata<T: RpcTransport>(
    rpc: &Pool<T>,
    registered: &[(&AppliedBlock, TokenId, Address)],
    at: MetadataAt,
) -> Vec<TokenMetadata> {
    if registered.is_empty() {
        return Vec::new();
    }
    let started = Instant::now();
    let until = started.checked_add(metadata::BOUND).unwrap_or(started);
    let head = match at {
        MetadataAt::Head(head) => match timeout_at(until, rpc.agree_hash(head)).await {
            Ok(Ok(hash)) => Some((head, hash)),
            Ok(Err(_)) | Err(_) => {
                return vec![Fields::OPEN.metadata(0); registered.len()];
            }
        },
        MetadataAt::Block => None,
    };
    let asked: Vec<(Address, u64, B256)> = (registered.iter())
        .map(|(block, _, address)| {
            let (number, hash) = head.unwrap_or((block.number, block.hash));
            (*address, number, hash)
        })
        .collect();
    metadata::batch(rpc, &asked, until).await
}

/// Sets a token's metadata as a change of block `block`, whose message then has the token.
fn set(
    state: &mut DeploymentState,
    tokens: &mut BlockTokens,
    block: u64,
    (token_id, address, metadata): (TokenId, Address, TokenMetadata),
) -> Result<(), BatchError> {
    if metadata.block == 0 {
        tracing::info!(token = %address, token_id = token_id.0, block, "token metadata not read in time: pending");
    }
    let token = MessageToken::new(token_id, address, &metadata);
    tokens.entry(block).or_default().push(token);
    state
        .set_token_metadata(block, token_id, metadata)
        .map_err(|error| BatchError::Journal(error.to_string()))
}
