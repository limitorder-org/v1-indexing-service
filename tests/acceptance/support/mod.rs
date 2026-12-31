//! What the acceptance scenarios share: the local chain and its fixture, and the integration tests' temporary
//! PostgreSQL database.

pub(crate) mod actions;
pub(crate) mod anvil;
pub(crate) mod client;
pub(crate) mod contracts;
pub(crate) mod dump;
pub(crate) mod expected;
pub(crate) mod generator;
pub(crate) mod live_run;
pub(crate) mod metrics;
pub(crate) mod paths;
#[path = "../../integration/support/pg.rs"]
pub(crate) mod pg;
pub(crate) mod proxy;
pub(crate) mod recorder;
pub(crate) mod recording;
pub(crate) mod rpc_proxy;
pub(crate) mod service;
pub(crate) mod strategy;
pub(crate) mod tcp_hold;
pub(crate) mod ws_proxy;
