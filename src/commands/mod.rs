//! The operators' commands (SYNC.md 7.4): a CLI queues one (`cli`) and waits for the result the writer's executor
//! (`executor`) writes back; each command's own steps are its module's (`unpause`, `export`, `drop_month`,
//! `resync`, `retire`).

pub mod cli;
pub mod drop_month;
pub mod executor;
pub mod export;
pub mod resync;
pub mod retire;
pub mod unpause;

use serde_json::{Value, json};

/// A command's failure (SYNC.md 7.4, "Errors, progress and results"): its code, message and details.
#[derive(Clone, Debug, PartialEq)]
pub struct Failure {
    /// The code (`unknown_deployment`, `not_live`, ...).
    pub code: &'static str,
    /// What happened.
    pub message: String,
    /// More fields of the result (`reason`, `check`, ...).
    pub details: Value,
}

impl Failure {
    /// A failure with no details.
    pub fn new(code: &'static str, message: impl Into<String>) -> Failure {
        Failure {
            code,
            message: message.into(),
            details: json!({}),
        }
    }

    /// The `result` of a failed command: `{ "error": code, "message", ... }`.
    pub fn result(&self) -> Value {
        let mut result = json!({ "error": self.code, "message": self.message });
        if let (Some(to), Value::Object(from)) = (result.as_object_mut(), self.details.clone()) {
            to.extend(from);
        }
        result
    }
}

/// How a command's run ended.
#[derive(Clone, Debug, PartialEq)]
pub enum Done {
    /// Succeeded with this result, for the executor to write.
    Succeeded(Value),
    /// Ended in the transaction of its last effect already (`unpause`, a resync's replay).
    Ended,
}

/// Why a command's run stopped short of its end.
#[derive(Debug)]
pub enum Stop {
    /// It failed: the executor writes `failed` with this result.
    Failure(Failure),
    /// A fenced write matched no row: this process is no longer the writer (exit code 3), and writes nothing more.
    Fenced(crate::store::StoreError),
    /// The `COMMIT` of an effect failed, its outcome unknown, where what the run does next depends on it (a resync's
    /// steps 2 and 4, SYNC.md 7.4): the writer role ends (exit code 3), and the writer that takes over continues the
    /// command from the database (Lifecycle step 7).
    Unknown(crate::store::StoreError),
}

impl From<Failure> for Stop {
    fn from(failure: Failure) -> Stop {
        Stop::Failure(failure)
    }
}

impl From<crate::store::StoreError> for Stop {
    fn from(error: crate::store::StoreError) -> Stop {
        match error {
            crate::store::StoreError::CommandFenced { .. }
            | crate::store::StoreError::Fenced { .. } => Stop::Fenced(error),
            other @ (crate::store::StoreError::Database(_)
            | crate::store::StoreError::Migrate(_)
            | crate::store::StoreError::Column(..)
            | crate::store::StoreError::Row { .. }) => {
                Stop::Failure(Failure::new("database_error", other.to_string()))
            }
        }
    }
}

/// How a command's run ended.
pub type Outcome = Result<Done, Stop>;

/// The command names (SCHEMA.md 2.5).
pub mod names {
    /// `unpause`.
    pub const UNPAUSE: &str = "unpause";
    /// `resync-chain`.
    pub const RESYNC: &str = "resync-chain";
    /// `drop-history-month`.
    pub const DROP_MONTH: &str = "drop-history-month";
    /// `export-snapshot`.
    pub const EXPORT: &str = "export-snapshot";
    /// `retire-chain`.
    pub const RETIRE: &str = "retire-chain";
    /// Every command, each `olobook_commands_total{command}` exported at 0 from the writer's start (SYNC.md 9).
    pub const ALL: [&str; 5] = [UNPAUSE, RESYNC, DROP_MONTH, EXPORT, RETIRE];
}
