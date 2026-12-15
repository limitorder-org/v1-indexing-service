//! The label values that a metric's recording sites and its series at 0 (`zero.rs`) share (SYNC.md 9): one list per
//! label, so that a value the code records is one the writer exports at 0 from its start. This holds by convention: a
//! recording site names these constants, never a literal, and a value added to a module is added to its `ALL`; no test
//! checks either.

/// `olobook_phase_seconds{phase}`: a live commit's parts (SYNC.md 9, 10.6).
pub(crate) mod phase {
    /// From its last block's first head to that block's input accepted.
    pub(crate) const FETCH: &str = "fetch";
    /// The blocks in memory.
    pub(crate) const APPLY: &str = "apply";
    /// The reads of SYNC.md 5.
    pub(crate) const READS: &str = "reads";
    /// The transaction.
    pub(crate) const COMMIT: &str = "commit";
    /// The messages and the view.
    pub(crate) const PUBLISH: &str = "publish";
    /// Every phase.
    pub(crate) const ALL: [&str; 5] = [FETCH, APPLY, READS, COMMIT, PUBLISH];
}

/// `olobook_takeovers_total{path}`: how a writer started a deployment's pipeline (SYNC.md 9, 7.8).
pub(crate) mod path {
    /// A deployment a planned handover prepared, started in the live mode.
    pub(crate) const LIVE: &str = "live";
    /// Any other start.
    pub(crate) const CATCH_UP: &str = "catch_up";
    /// Every path.
    pub(crate) const ALL: [&str; 2] = [LIVE, CATCH_UP];
}

/// `olobook_reconcile_total{account}`: the checked account's kind, never its address (SYNC.md 9, 5.4).
pub(crate) mod account {
    /// A clone's account.
    pub(crate) const CLONE: &str = "clone";
    /// The router's account.
    pub(crate) const ROUTER: &str = "router";
    /// Every account kind.
    pub(crate) const ALL: [&str; 2] = [CLONE, ROUTER];
}

/// `olobook_attribution_unknown_total{kind}` (SYNC.md 9).
pub(crate) mod attribution {
    /// A `broker_transfers` row with `attributed = false`.
    pub(crate) const TRANSFER: &str = "transfer";
    /// A take with `flows_known = false`.
    pub(crate) const ROUTER_TAKE: &str = "router_take";
    /// Every kind.
    pub(crate) const ALL: [&str; 2] = [TRANSFER, ROUTER_TAKE];
}

/// `olobook_rpc_requests_total{result}`: each call's answer (SYNC.md 9, 2.5).
pub(crate) mod result {
    /// A result.
    pub(crate) const OK: &str = "ok";
    /// An error, of the call or of its request, but those of `NOT_FOUND`.
    pub(crate) const ERROR: &str = "error";
    /// An answer of SYNC.md 2.5's "Not found": the provider lacks the block (a not-found error, or a `null` its caller
    /// asks again).
    pub(crate) const NOT_FOUND: &str = "not_found";
    /// Every result.
    pub(crate) const ALL: [&str; 3] = [OK, ERROR, NOT_FOUND];
}

/// `olobook_rpc_batch_fallbacks_total{reason}`: why a batch's calls went as single requests (SYNC.md 9, 2.5).
pub(crate) mod batch_fallback {
    /// The provider refused the batch.
    pub(crate) const REFUSED: &str = "refused";
    /// It was sent while a refusal's wait ran.
    pub(crate) const WAITING: &str = "waiting";
    /// Every reason.
    pub(crate) const ALL: [&str; 2] = [REFUSED, WAITING];
}

/// `olobook_commands_total{outcome}`: the outcomes the writer writes (SYNC.md 9, 7.4).
pub(crate) mod command_outcome {
    /// The command succeeded.
    pub(crate) const SUCCEEDED: &str = "succeeded";
    /// The command failed.
    pub(crate) const FAILED: &str = "failed";
    /// Every outcome.
    pub(crate) const ALL: [&str; 2] = [SUCCEEDED, FAILED];
}

/// `olobook_fetch_hedges_total{outcome}`: what became of a hedged ask's answer (SYNC.md 9, 10.4).
pub(crate) mod hedge_outcome {
    /// One of the accepted value's votes.
    pub(crate) const USED: &str = "used";
    /// Abandoned once a value was accepted without it.
    pub(crate) const ABANDONED: &str = "abandoned";
    /// Failed.
    pub(crate) const FAILED: &str = "failed";
    /// Another value.
    pub(crate) const OUTVOTED: &str = "outvoted";
    /// Every outcome.
    pub(crate) const ALL: [&str; 4] = [USED, ABANDONED, FAILED, OUTVOTED];
}

/// `olobook_push_inconsistencies_total{reason}`: what was inconsistent in a chain's pushed headers (SYNC.md 9, 10.4).
pub(crate) mod push_inconsistency {
    /// A header's fields do not give the hash it states.
    pub(crate) const HASH: &str = "hash";
    /// Two providers' headers of one hash differ.
    pub(crate) const FIELDS: &str = "fields";
    /// A block read over HTTP after it was taken has another parent or time.
    pub(crate) const HEADER: &str = "header";
    /// A block read over HTTP after it was taken has logs.
    pub(crate) const LOGS: &str = "logs";
    /// Every reason.
    pub(crate) const ALL: [&str; 4] = [HASH, FIELDS, HEADER, LOGS];
}
