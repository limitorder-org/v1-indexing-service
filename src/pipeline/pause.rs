//! Why a deployment pauses (SYNC.md 6.4): the reasons as `chain_cursor.paused_reason` stores them, and the pause a
//! block the core refused leads to (EVENTS.md 1.5): a book log that does not decode is `decode_error`; one that breaks
//! a consistency check, or takes an amount the book holds too past 256 bits, `inconsistent_log`, both data of the
//! chain; a state the reducer cannot hold or that breaks an invariant, `reducer_defect`, a defect of this code. Each
//! pauses at the log's position when there is one. A block input the core refuses as malformed is this service's defect
//! in what it gave the core: the batch fails instead. A commit that refuses the batch's data, `commit_refused`, would
//! refuse it again (SYNC.md 6.2): it pauses at no position. A block too big for its providers, `block_too_big`, pauses
//! at the block (3.6).

use olobook_core::state::ApplyError;

use crate::store::StoreError;
use crate::store::cursor::PauseRow;

/// A pause's reason (SYNC.md 3.6, 4.4, 6.4; STATE.md 9.2; SCHEMA.md 2.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PauseReason {
    /// A book log that does not decode (EVENTS.md 1.5).
    DecodeError,
    /// A book log that breaks a consistency check, or whose amounts leave 256 bits (EVENTS.md 1.1, 1.5).
    InconsistentLog,
    /// A state the reducer cannot hold or that breaks an invariant (STATE.md 2): a defect of the reducer or of the
    /// state loaded, never of the log.
    ReducerDefect,
    /// A disagreement on unfinalized blocks that lasted `max_disagreement_secs` (SYNC.md 3.6).
    RpcDisagreement,
    /// A disagreement on a finalized block (SYNC.md 3.6).
    RpcDisagreementFinalized,
    /// Too few healthy providers answered (SYNC.md 3.6); lifted by the first round that agrees.
    RpcUnavailable,
    /// A block applied as final was replaced (SYNC.md 4.4).
    DeepReorg,
    /// A verification pass found a difference (STATE.md 9.2).
    VerifyMismatch,
    /// The config's sources differ from the deployment's (SCHEMA.md 2.1, SYNC.md 7.3).
    ConfigChanged,
    /// The commit refused the batch's data (SYNC.md 6.2).
    CommitRefused,
    /// A block too big for so many providers that too few are left (SYNC.md 2.3, 3.6).
    BlockTooBig,
}

impl PauseReason {
    /// `paused_reason`.
    pub fn as_str(self) -> &'static str {
        match self {
            PauseReason::DecodeError => "decode_error",
            PauseReason::InconsistentLog => "inconsistent_log",
            PauseReason::ReducerDefect => "reducer_defect",
            PauseReason::RpcDisagreement => "rpc_disagreement",
            PauseReason::RpcDisagreementFinalized => "rpc_disagreement_finalized",
            PauseReason::RpcUnavailable => "rpc_unavailable",
            PauseReason::DeepReorg => "deep_reorg",
            PauseReason::VerifyMismatch => "verify_mismatch",
            PauseReason::ConfigChanged => "config_changed",
            PauseReason::CommitRefused => "commit_refused",
            PauseReason::BlockTooBig => "block_too_big",
        }
    }

    /// The pause row of this reason, with no position.
    pub fn row(self) -> PauseRow {
        PauseRow {
            reason: self.as_str(),
            at_block: None,
            at_log: None,
        }
    }

    /// The pause row of this reason at `block`.
    pub fn at(self, block: u64) -> PauseRow {
        PauseRow {
            at_block: Some(block),
            ..self.row()
        }
    }
}

/// The pause a refused block leads to: none when the input was malformed (the batch fails instead).
pub fn of_apply_error(error: &ApplyError) -> Option<PauseRow> {
    let at_log = |reason: PauseReason, at: &olobook_core::state::error::LogRef| PauseRow {
        reason: reason.as_str(),
        at_block: Some(at.ordinal.block),
        at_log: Some(at.ordinal.log_index),
    };
    let at_block = |block: u64| PauseRow {
        reason: PauseReason::ReducerDefect.as_str(),
        at_block: Some(block),
        at_log: None,
    };
    match error {
        ApplyError::BookDecode { at, .. } => Some(at_log(PauseReason::DecodeError, at)),
        ApplyError::Inconsistent { at, .. } | ApplyError::Arithmetic { at, .. } => {
            Some(at_log(PauseReason::InconsistentLog, at))
        }
        ApplyError::Invariant { at, .. } | ApplyError::State { at, .. } => {
            Some(at_log(PauseReason::ReducerDefect, at))
        }
        ApplyError::BlockInvariant { block, .. } | ApplyError::BrokenInvariant { block, .. } => {
            Some(at_block(*block))
        }
        ApplyError::Input { .. } => None,
    }
}

/// Whether `error`, of a batch's commit, refuses the batch's data (SYNC.md 6.2): an error of SQLSTATE class 22 (data
/// exception), 23 (integrity constraint violation) or 54 (program limit exceeded), or a value that does not fit its
/// column before it is sent. The same batch would be refused each time.
pub fn refuses_data(error: &StoreError) -> bool {
    match error {
        StoreError::Database(sqlx::Error::Database(database)) => {
            database.code().is_some_and(|code| {
                ["22", "23", "54"]
                    .iter()
                    .any(|class| code.starts_with(class))
            })
        }
        StoreError::Column(..) => true,
        StoreError::Database(_)
        | StoreError::Migrate(_)
        | StoreError::Row { .. }
        | StoreError::CommandFenced { .. }
        | StoreError::Fenced { .. } => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_primitives::B256;
    use olobook_core::protocol::error::ArithmeticError;
    use olobook_core::protocol::ids::Ordinal;
    use olobook_core::state::error::{InputFault, LogRef};

    const AT: LogRef = LogRef {
        ordinal: Ordinal {
            block: 120,
            log_index: 7,
            sub_index: 0,
        },
        tx: B256::ZERO,
    };

    /// Spec: SYNC 6.4 (the reason and the log's position: `inconsistent_log` for the chain's data, `reducer_defect` for
    /// a defect of the reducer), EVENTS 1.5 (a book log the core refuses stops the chain's pipeline; a malformed input is
    /// no log of the chain)
    #[test]
    fn a_refused_log_pauses_at_its_position() {
        let arithmetic = ApplyError::Arithmetic {
            at: AT,
            source: ArithmeticError { op: "a sum" },
        };
        assert_eq!(
            of_apply_error(&arithmetic),
            Some(PauseRow {
                reason: "inconsistent_log",
                at_block: Some(120),
                at_log: Some(7)
            })
        );
        let state = ApplyError::State {
            at: AT,
            what: "a record's sums",
        };
        assert_eq!(
            of_apply_error(&state),
            Some(PauseRow {
                reason: "reducer_defect",
                at_block: Some(120),
                at_log: Some(7)
            })
        );
        let broken = ApplyError::BrokenInvariant {
            block: 121,
            what: "a slot's words",
        };
        assert_eq!(
            of_apply_error(&broken),
            Some(PauseRow {
                reason: "reducer_defect",
                at_block: Some(121),
                at_log: None
            })
        );
        let input = ApplyError::Input {
            block: 120,
            fault: InputFault::NotAfterCursor { cursor: 121 },
        };
        assert_eq!(of_apply_error(&input), None);
    }
}
