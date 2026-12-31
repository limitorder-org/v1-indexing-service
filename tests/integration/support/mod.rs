//! Helpers the integration tests share: a temporary database, a provider answering from a frozen stream, one a test
//! scripts, a chain whose headers give their hashes, a scripted `newHeads` WebSocket per provider, the process's metrics, and a provider for the provider
//! probe's checks.

#[path = "../../acceptance/support/contracts.rs"]
pub(crate) mod contracts;
pub(crate) mod devnet_api;
pub(crate) mod fake_chain;
pub(crate) mod heads;
pub(crate) mod metrics;
pub(crate) mod multicall;
pub(crate) mod pg;
pub(crate) mod probe_provider;
pub(crate) mod scripted;
pub(crate) mod sealed;
