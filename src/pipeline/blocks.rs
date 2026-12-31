//! Live commits (SYNC.md 10.6): the block inputs ready when the task comes to them, applied, read, committed and
//! published as one batch: no commit waits to gather blocks. Sections 5 and 6 hold for such a batch as for a round's:
//! the balance reads, here with hedged asks (10.4), and the reconciliation at its last block (5.1, 5.4), the token
//! metadata of each block that registers one, read at that block's hash once it is applied (5.3), each block's hashes,
//! one transaction (6.2), publishing once known committed (6.3), and `fc` from the `Fz` agreed before its last block's
//! header was taken (4.1).
//! Each block counts in `olobook_live_blocks_total` by its reason, and each commit's parts in
//! `olobook_phase_seconds` (SYNC.md 9). Between two blocks, `fc` moves in a commit of its own (3.4, 4.1).

use alloy_primitives::B256;
use std::collections::BTreeMap;

use super::batch::{self, BatchError, Committed, Context, Mode, Plan};
use super::instructions::BlockInput;
use crate::live::block_fetch::Hedge;
use crate::rpc::RpcTransport;
use crate::store::cursor::{CursorStatus, Expected, NewCursor};
use crate::store::write::{CommitInput, CommitOutcome};
use crate::view::{FinalizedMessage, PublishedView};
use olobook_core::state::DeploymentState;
use olobook_core::state::rows::HistoryRows;

/// Applies, commits and publishes `inputs`, consecutive from the cursor + 1 (SYNC.md 10.6); `known` the known head,
/// `accepted` when each input was taken, `hedge` the balance reads' hedged asks (10.4). The state comes back with them
/// committed, or as it was, with the batch's plan.
pub async fn commit<T: RpcTransport>(
    context: &Context<'_, T>,
    state: DeploymentState,
    inputs: &[BlockInput],
    (known, accepted, hedge): (u64, &BTreeMap<u64, std::time::Instant>, &Hedge),
) -> (DeploymentState, Plan, Result<Committed, BatchError>) {
    let Some(last) = inputs.last() else {
        let plan = Plan::final_to(state.book().cursor().block);
        return (
            state,
            plan,
            Err(BatchError::Journal(
                "a live commit with no block".to_owned(),
            )),
        );
    };
    let plan = Plan {
        to: last.number,
        finalized: last.finalized,
        at_head: false,
        head: known.max(last.number),
    };
    let mode = Mode {
        status: CursorStatus::Live,
        read_balances: true,
        live: true,
    };
    let label = crate::metrics::chain(context.deployment.config.chain_id);
    // the first notice of its last block, and when its input was taken: the batch's fetch phase (SYNC.md 9)
    let fetched = crate::metrics::first_seen(&label, last.number)
        .zip(accepted.get(&last.number))
        .map(|(first, at)| at.saturating_duration_since(first));
    let blocks = inputs.iter().map(BlockInput::fetched).collect();
    let (state, result) =
        batch::run_blocks(context, state, blocks, plan, (mode, Some(hedge))).await;
    if let Ok(committed) = &result {
        for input in inputs {
            crate::metrics::live_block(&label, input.reason.label());
        }
        if let Some(fetched) = fetched {
            crate::metrics::phase(
                &label,
                crate::metrics::labels::phase::FETCH,
                fetched.as_secs_f64(),
            );
        }
        let phases = &committed.phases;
        for (phase, took) in [
            (crate::metrics::labels::phase::APPLY, phases.apply),
            (crate::metrics::labels::phase::READS, phases.reads),
            (crate::metrics::labels::phase::COMMIT, phases.commit),
            (crate::metrics::labels::phase::PUBLISH, phases.publish),
        ] {
            crate::metrics::phase(&label, phase, took.as_secs_f64());
        }
    }
    (state, plan, result)
}

/// Moves `fc` to `finalized`, a block at or below the cursor on the deployment's chain (SYNC.md 3.4, 4.1), in a commit
/// of its own: no block, so only the cursor's compare-and-set and the `tail_blocks` delete (SCHEMA.md 6 step 6). Once it
/// is known committed, the journal drops the blocks at or below it and the `finalized` message goes out (6.3).
pub async fn confirm<T: RpcTransport>(
    context: &Context<'_, T>,
    state: &mut DeploymentState,
    (number, hash): (u64, B256),
) -> Result<(), BatchError> {
    let cursor = *state.book().cursor();
    let moved = NewCursor {
        block: cursor.block,
        hash: cursor.hash,
        time: cursor.time,
        finalized_block: number,
        finalized_hash: hash,
        status: CursorStatus::Live,
        live_since_block: None,
    };
    let input = CommitInput {
        expected: Expected {
            dep: context.deployment.dep,
            epoch: context.deployment.epoch,
            block: cursor.block,
            hash: cursor.hash,
        },
        cursor: moved,
        history: &HistoryRows::default(),
        mismatches: &[],
        state: &[],
        tail: &[],
        delete_tail: true,
    };
    match crate::store::write::commit(context.held, &input).await? {
        CommitOutcome::Committed => {}
        CommitOutcome::NotCommitted => return Err(BatchError::NotCommitted),
    }
    state
        .finalize(number, hash)
        .map_err(|error| BatchError::Publish(error.to_string()))?;
    let view = PublishedView {
        // the view's: a commit or a rollback keeps the deployment's generation (SYNC.md 6.3)
        generation: context.publisher.view().generation,
        block: cursor.block,
        hash: cursor.hash,
        time: cursor.time,
        finalized_block: number,
        status: CursorStatus::Live,
        chain_head: context.publisher.view().chain_head,
    };
    let finalized = FinalizedMessage {
        kind: "finalized",
        block: number,
        hash,
    };
    context
        .publisher
        .publish(&[], Some(finalized), view)
        .map_err(|error| BatchError::Publish(error.to_string()))?;
    // SYNC.md 9: `olobook_finalized_block` and its kin after every publish
    let head = context.publisher.view().chain_head.max(cursor.block);
    let gauges = (cursor.block, number, head);
    crate::metrics::cursor(
        &crate::metrics::chain(context.deployment.config.chain_id),
        gauges,
    );
    Ok(())
}
