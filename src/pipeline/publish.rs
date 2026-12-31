//! Publishing a committed batch (SYNC.md 6.3): once it is known committed, its final blocks are finalized in memory,
//! then its applied blocks are published in order (API.md 4.3), then a `finalized` message when the finalized block
//! moved, then the new view.

use alloy_primitives::B256;
use olobook_core::state::DeploymentState;

use super::batch::{BatchError, Committed};
use super::chain_reads::BlockTokens;
use crate::apply::AppliedBlock;
use crate::store::cursor::NewCursor;
use crate::view::{
    BlockMessage, FinalizedMessage, MessageLog, MessageSources, PublishedView, Publisher,
};

/// Publishes the batch committed at `cursor`; `finalized_before` the finalized block before it, `head` the round's head.
pub fn publish(
    publisher: &Publisher,
    state: &mut DeploymentState,
    applied: &[AppliedBlock],
    tokens: &BlockTokens,
    (cursor, finalized_before, head): (&NewCursor, u64, u64),
) -> Result<Committed, BatchError> {
    if applied.is_empty() {
        return Ok(Committed {
            messages: Vec::new(),
            phases: super::batch::Phases::default(),
        });
    }
    let moved = cursor.finalized_block > finalized_before;
    if moved {
        state
            .finalize(cursor.finalized_block, cursor.finalized_hash)
            .map_err(|error| BatchError::Publish(error.to_string()))?;
    }
    let messages = messages(applied, tokens, cursor.finalized_block);
    let view = PublishedView {
        // the view's: a commit or a rollback keeps the deployment's generation (SYNC.md 6.3)
        generation: publisher.view().generation,
        block: cursor.block,
        hash: cursor.hash,
        time: cursor.time,
        finalized_block: cursor.finalized_block,
        status: cursor.status,
        chain_head: head.max(cursor.block),
    };
    let finalized = moved.then_some(FinalizedMessage {
        kind: "finalized",
        block: cursor.finalized_block,
        hash: cursor.finalized_hash,
    });
    publisher
        .publish(&messages, finalized, view)
        .map_err(|error| BatchError::Publish(error.to_string()))?;
    // the served state applied the messages as a follower does: it MUST reach the working state's hashes (SYNC.md 6.3)
    let (served, working) = (publisher.served_hashes(), state.hashes());
    if served != working {
        return Err(BatchError::Publish(format!(
            "the served state's hashes {served:?} differ from the working state's {working:?} at block {}",
            cursor.block
        )));
    }
    Ok(Committed {
        messages,
        phases: super::batch::Phases::default(),
    })
}

/// The batch's block messages (API.md 4.3), each final when at or below `finalized`.
fn messages(applied: &[AppliedBlock], tokens: &BlockTokens, finalized: u64) -> Vec<BlockMessage> {
    applied
        .iter()
        .map(|block| BlockMessage {
            kind: "block",
            number: block.number,
            hash: block.hash,
            time: block.time,
            parent_hash: block.parent_hash,
            finalized: block.number <= finalized,
            logs: block.logs.iter().map(MessageLog::from).collect(),
            senders: block.senders.clone(),
            sources: block.sources.as_ref().map(MessageSources::from),
            tokens: tokens.get(&block.number).cloned().unwrap_or_default(),
            book_hash: B256::from(block.output.hashes.book.to_be_bytes::<32>()),
            full_hash: B256::from(block.output.hashes.full.to_be_bytes::<32>()),
        })
        .collect()
}
