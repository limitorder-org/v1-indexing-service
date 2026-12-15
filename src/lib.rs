//! olobook-indexer: OloBook's indexing service (docs/ARCHITECTURE.md, "The indexing service"). It fetches the logs of
//! each configured deployment, applies them with olobook-core, commits what the core outputs to PostgreSQL and
//! publishes it to the API's subscribers. Every rule a client also runs is the core's; this crate does the I/O, the
//! orchestration and the persistence (ARCHITECTURE.md, "Code layout").

#![forbid(unsafe_code)]
#![deny(missing_docs)]
// Amounts and block numbers use checked arithmetic, nothing indexes past an end, and domain enums are matched without
// a wildcard (CONTRIBUTING.md R13, R18, R19). Test code is exempt.
#![cfg_attr(
    not(test),
    deny(
        clippy::arithmetic_side_effects,
        clippy::indexing_slicing,
        clippy::wildcard_enum_match_arm
    )
)]

pub mod advertise;
pub mod api;
pub mod apply;
pub mod backoff;
pub mod clock;
pub mod commands;
pub mod config;
pub mod fault;
pub mod fetch;
pub mod follow;
pub mod handover;
pub mod leader;
pub mod live;
pub mod metrics;
pub mod pipeline;
pub mod process;
pub mod rpc;
pub mod shutdown;
pub mod snapshot;
pub mod start;
pub mod store;
pub mod task;
pub mod test_support;
pub mod verify;
pub mod version;
pub mod view;
pub mod writer;
