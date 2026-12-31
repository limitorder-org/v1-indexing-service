//! One deployment's pipeline (SYNC.md 6): batches of fetched ranges applied, committed and published. A failure or a
//! pause of one deployment never stops another (SYNC.md 1).

pub mod backfill;
pub mod balances;
pub mod batch;
pub mod blocks;
pub mod chain_reads;
pub mod control;
pub mod first_start;
pub mod instructions;
pub mod live;
pub mod metadata;
#[cfg(test)]
mod paced;
pub mod pause;
pub mod pending;
pub mod publish;
pub mod reconcile;
pub mod reorg;
pub mod round;
pub mod run;
pub mod sources;
