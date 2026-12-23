//! Rolling the tail back (SYNC.md 4.3) and a reorg deeper than finality (4.4). The fork point is the newest tail row
//! whose hash the chain still has at its number, else the cursor's finalized block when the chain still has its hash;
//! otherwise a block applied as final was replaced. When that newest row is the cursor block, with the hash the state
//! holds, the chain undid the reorg before the walk: nothing rolls back. The rollback commits first (the undo records
//! of every tail block above the fork point, from the journal), then the in-memory state and the events window follow,
//! then the `rollback` message.

use alloy_primitives::B256;
use olobook_core::state::DeploymentState;
use olobook_core::state::types::Cursor;
use olobook_core::state::undo::UndoRecord;

use super::batch::{BatchError, Context};
use crate::rpc::RpcTransport;
use crate::store::cursor::{CursorStatus, Expected, NewCursor};
use crate::store::rollback::{self, RollbackInput};
use crate::store::write::CommitOutcome;
use crate::view::{PublishedView, RollbackMessage};

/// Where a reorg leaves the state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Fork {
    /// The chain has the cursor block again, as the state holds it: a reorg undone before its fork point was looked
    /// for; nothing to roll back (4.3 step 1).
    Healed,
    /// Roll back to this block; the tail blocks above it, newest first.
    At {
        /// The fork point.
        to: u64,
        /// The tail blocks above it.
        undone: Vec<u64>,
    },
    /// A block applied as final was replaced (4.4).
    Deep,
}

/// SYNC.md 4.3 step 1: the rounds in a row that found a reorg the chain undid after which a warning says that the
/// providers keep switching between two branches.
pub const HEALED_WARN_AFTER: u32 = 10;

/// Warns when `in_a_row` rounds in a row found a reorg the chain undid, from the [`HEALED_WARN_AFTER`]th on; whether it
/// warned.
pub(super) fn warn_switching(dep: i16, in_a_row: u32) -> bool {
    let warns = in_a_row >= HEALED_WARN_AFTER;
    if warns {
        tracing::warn!(
            dep,
            in_a_row,
            "reorgs undone before their fork point was found, round after round: the providers keep switching"
        );
    }
    warns
}

/// Finds the fork point of the reorg that replaced the cursor block (SYNC.md 4.3 step 1).
pub async fn fork_point<T: RpcTransport>(
    context: &Context<'_, T>,
    cursor: &Cursor,
) -> Result<Fork, BatchError> {
    if cursor.block <= cursor.finalized_block {
        return Ok(Fork::Deep);
    }
    let mut conn = context.held.take().await?;
    let rows =
        rollback::tail_hashes(&mut conn, context.deployment.dep, cursor.finalized_block).await?;
    context.held.give_back(conn);
    let mut undone = Vec::new();
    for (number, hash) in rows {
        if context.rpc.agree_hash(number).await? == hash {
            if undone.is_empty() && (number, hash) == (cursor.block, cursor.hash) {
                return Ok(Fork::Healed);
            }
            return Ok(Fork::At { to: number, undone });
        }
        undone.push(number);
    }
    if context.rpc.agree_hash(cursor.finalized_block).await? == cursor.finalized_hash {
        Ok(Fork::At {
            to: cursor.finalized_block,
            undone,
        })
    } else {
        Ok(Fork::Deep)
    }
}

/// Rolls the tail back to `to` (SYNC.md 4.3 steps 2 to 4), `undone` the tail blocks above it; the state follows only
/// once the database has.
pub async fn roll_back<T: RpcTransport>(
    context: &Context<'_, T>,
    state: &mut DeploymentState,
    (to, undone): (u64, &[u64]),
    status: CursorStatus,
) -> Result<(), BatchError> {
    let cursor = *state.book().cursor();
    let undo = undone
        .iter()
        .map(|block| {
            // none in the journal, or one that breaks an invariant: a defect, which stops the rollback
            state
                .undo_record(*block)
                .map(|record| (*block, record))
                .map_err(|error| BatchError::Journal(error.to_string()))
        })
        .collect::<Result<Vec<(u64, UndoRecord)>, BatchError>>()?;
    // the cursor of the lowest undone block's record: the fork point's block, hash and time
    let (block, hash, time) = undo
        .iter()
        .min_by_key(|(block, _)| *block)
        .map(|(_, record)| record.cursor)
        .ok_or_else(|| BatchError::Journal(format!("nothing above block {to} to roll back")))?;
    if block != to {
        return Err(BatchError::Journal(format!(
            "the record below the tail rests on block {block}, not {to}"
        )));
    }
    let target = NewCursor {
        block,
        hash,
        time,
        finalized_block: cursor.finalized_block,
        finalized_hash: cursor.finalized_hash,
        status,
        live_since_block: None,
    };
    let input = RollbackInput {
        expected: Expected {
            dep: context.deployment.dep,
            epoch: context.deployment.epoch,
            block: cursor.block,
            hash: cursor.hash,
        },
        cursor: target,
        undo: &undo,
        earliest: earliest(&cursor, &undo),
    };
    match rollback::rollback(context.held, &input).await? {
        CommitOutcome::Committed => {}
        CommitOutcome::NotCommitted => return Err(BatchError::NotCommitted),
    }
    crate::fault!("after_commit_before_publish");
    state
        .rollback_to(to)
        .map_err(|error| BatchError::Publish(error.to_string()))?;
    publish(context, &target, hash)?;
    // SYNC.md 5.3: a token whose metadata the blocks undone set is pending again
    context.follow_pending(state, (block, Some(hash)));
    // a rollback undoes the blocks above its target
    crate::metrics::reorg(
        &crate::metrics::chain(context.deployment.config.chain_id),
        cursor.block.saturating_sub(to),
    );
    Ok(())
}

/// The earliest time of the blocks rolled back (SCHEMA.md 6, "The time bound"), from the journal the rollback reads
/// anyway: a block's time is the cursor of the record of the block after it, the cursor's own the state's. Never the
/// target's time, which a block with an earlier time than its parent's would pass (nothing checks block times on the
/// HTTP path); a block whose time the journal does not hold leaves no bound.
pub(crate) fn earliest(cursor: &Cursor, undo: &[(u64, UndoRecord)]) -> u64 {
    let mut times: std::collections::BTreeMap<u64, u64> = undo
        .iter()
        .map(|(_, record)| (record.cursor.0, record.cursor.2))
        .collect();
    times.insert(cursor.block, cursor.time);
    undo.iter()
        .map(|(block, _)| times.get(block).copied())
        .collect::<Option<Vec<u64>>>()
        .and_then(|times| times.into_iter().min())
        .unwrap_or(0)
}

fn publish<T>(context: &Context<'_, T>, target: &NewCursor, hash: B256) -> Result<(), BatchError> {
    let message = RollbackMessage {
        kind: "rollback",
        to_block: target.block,
        to_hash: hash,
    };
    let view = PublishedView {
        // the view's: a commit or a rollback keeps the deployment's generation (SYNC.md 6.3)
        generation: context.publisher.view().generation,
        block: target.block,
        hash,
        time: target.time,
        finalized_block: target.finalized_block,
        status: target.status,
        chain_head: context.publisher.view().chain_head,
    };
    context
        .publisher
        .rollback(&message, view)
        .map_err(|error| BatchError::Publish(error.to_string()))?;
    // SYNC.md 9: `olobook_cursor_block` and its kin after every publish, a rollback's too
    let head = context.publisher.view().chain_head.max(target.block);
    let rolled = (target.block, target.finalized_block, head);
    crate::metrics::cursor(
        &crate::metrics::chain(context.deployment.config.chain_id),
        rolled,
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Spec: SYNC 4.3 step 1 (a warning once 10 rounds in a row found a reorg the chain undid)
    #[test]
    fn rounds_that_keep_finding_a_reorg_undone_warn_from_the_tenth() {
        let warned: Vec<bool> = (1..=11).map(|n| warn_switching(1, n)).collect();
        assert_eq!(warned, [[false; 9].as_slice(), &[true, true]].concat());
    }
}
