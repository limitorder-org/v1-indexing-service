//! What the harness shares with the acceptance scenarios (ACCEPTANCE.md 1): the local chain loaded from a frozen
//! fixture, the service run as processes of the binary, the OLO transactions written by olobook-core's encoders, and
//! the integration tests' temporary PostgreSQL database.

#[path = "../../acceptance/support/actions.rs"]
#[expect(
    dead_code,
    reason = "the acceptance runs' transactions: the harness sends the clones', the book's and the tokens' alone"
)]
pub(crate) mod actions;
#[path = "../../acceptance/support/anvil.rs"]
#[expect(
    dead_code,
    reason = "the acceptance chain's module: its scenario steps and reorgs are the acceptance scenarios' alone"
)]
pub(crate) mod anvil;
#[path = "../../acceptance/support/contracts.rs"]
pub(crate) mod contracts;
#[path = "../../acceptance/support/dump.rs"]
#[expect(
    dead_code,
    reason = "the acceptance comparisons: the harness reads no token's metadata blocks"
)]
pub(crate) mod dump;
#[path = "../../acceptance/support/metrics.rs"]
#[expect(
    dead_code,
    reason = "the acceptance scenarios' metrics: the harness reads the reconciliation's outcomes alone"
)]
pub(crate) mod metrics;
#[path = "../../integration/support/pg.rs"]
#[expect(
    dead_code,
    reason = "the integration tests' database: the harness needs no database migrated to a given step"
)]
pub(crate) mod pg;
#[path = "../../acceptance/support/service.rs"]
#[expect(
    dead_code,
    reason = "the acceptance scenarios' processes: the harness kills, pauses and hands over none"
)]
pub(crate) mod service;
#[path = "../../acceptance/support/strategy.rs"]
#[expect(
    dead_code,
    reason = "what a strategy says of its pairs: the harness reads `legPairOf` alone"
)]
pub(crate) mod strategy;
