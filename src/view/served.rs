//! The served state (SYNC.md 6.3, "Two states"; 7.5 step 3): the state the API and the stream read. It advances only
//! by published messages, applied as a follower applies them: each `block` message's logs and senders through the
//! core, its tokens' metadata set as a change of it, its hashes checked against the message's; `finalized` drops the
//! journal at or below it, `rollback` undoes the blocks above it. So it never holds a block the database does not, and
//! a writer's served state and a follower's are the same function of the same messages.

use alloy_primitives::B256;
use olobook_core::protocol::events::RawLog;
use olobook_core::protocol::ids::TokenId;
use olobook_core::state::{ApplyError, BlockInput, DeploymentState, Sources};

use super::message::BlockMessage;

/// Why a message could not be applied.
#[derive(Debug, thiserror::Error)]
pub enum ServedError {
    /// The core refused the block.
    #[error(transparent)]
    Apply(#[from] ApplyError),
    /// The state after the block is not the one the message names: the follower reloads (SYNC.md 7.5 step 4); for the
    /// writer, a defect.
    #[error("block {}: hashes ({}, {}) after it, the message's ({}, {})", .0.block, .0.ours.0, .0.ours.1, .0.theirs.0, .0.theirs.1)]
    HashMismatch(Box<Mismatch>),
    /// The journal refused a token's metadata, a finalization or a rollback.
    #[error("journal: {0}")]
    Journal(String),
}

/// The hashes of a block that differ from its message's.
#[derive(Debug)]
pub struct Mismatch {
    /// The block.
    pub block: u64,
    /// The book and full hash here.
    pub ours: (B256, B256),
    /// The message's.
    pub theirs: (B256, B256),
}

/// The served state.
#[derive(Debug, Clone)]
pub struct Served {
    state: DeploymentState,
}

impl Served {
    /// The served state starting at `state`: the loaded or snapshot state, at a block every client can resume from.
    pub fn new(state: DeploymentState) -> Self {
        Served { state }
    }

    /// Whether the state is at exactly the view's `block` and `hash` (API.md 1.3).
    pub fn is_at(&self, (block, hash): (u64, B256)) -> bool {
        let cursor = self.state.book().cursor();
        (cursor.block, cursor.hash) == (block, hash)
    }

    /// The state the API reads.
    pub fn state(&self) -> &DeploymentState {
        &self.state
    }

    /// Applies a `block` message (API.md 4.3): the sources it sets, its logs and senders, then its tokens' metadata, each
    /// a change of this block, which registered the token or came after (SYNC.md 5.3); its hashes MUST be the state's
    /// after it. On an error the state is as it was.
    pub fn apply(&mut self, message: &BlockMessage) -> Result<(), ServedError> {
        let before = self.state.book().cursor().block;
        let logs: Vec<RawLog> = message
            .logs
            .iter()
            .map(|log| RawLog {
                address: log.address,
                topics: log.topics.clone(),
                data: log.data.clone(),
                log_index: log.log_index,
                tx_hash: log.tx_hash,
                tx_index: log.tx_index,
            })
            .collect();
        let sources = message.sources.as_ref().map(Sources::from);
        let input = BlockInput {
            number: message.number,
            hash: message.hash,
            time: message.time,
            sources: sources.as_ref(),
            logs: &logs,
            senders: &message.senders,
        };
        let output = self.state.apply_block(&input)?;
        let ours = (
            B256::from(output.hashes.book.to_be_bytes::<32>()),
            B256::from(output.hashes.full.to_be_bytes::<32>()),
        );
        let theirs = (message.book_hash, message.full_hash);
        let tokens = message.tokens.iter().try_for_each(|token| {
            self.state
                .set_token_metadata(message.number, TokenId(token.token_id), token.metadata())
                .map_err(|error| ServedError::Journal(error.to_string()))
        });
        let checked = tokens.and_then(|()| {
            if ours == theirs {
                Ok(())
            } else {
                Err(ServedError::HashMismatch(Box::new(Mismatch {
                    block: message.number,
                    ours,
                    theirs,
                })))
            }
        });
        if let Err(error) = checked {
            self.state
                .rollback_to(before)
                .map_err(|undo| ServedError::Journal(undo.to_string()))?;
            return Err(error);
        }
        Ok(())
    }

    /// A `finalized` message: the journal at or below `block` is dropped.
    pub fn finalize(&mut self, block: u64, hash: B256) -> Result<(), ServedError> {
        self.state
            .finalize(block, hash)
            .map_err(|error| ServedError::Journal(error.to_string()))
    }

    /// A `rollback` message: every block above `to` is undone with the journal.
    pub fn rollback(&mut self, to: u64) -> Result<(), ServedError> {
        self.state
            .rollback_to(to)
            .map_err(|error| ServedError::Journal(error.to_string()))
    }
}
