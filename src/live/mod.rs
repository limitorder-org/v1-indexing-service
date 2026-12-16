//! The live mode's parts beside the deployment's task (SYNC.md 10): the head trigger (`heads`), the per-block fetch
//! (`block_fetch`), its logs bloom (`bloom`) and the blocks taken from pushed headers in its place (`push`), the rollback
//! handler (`rollbacks`) and the finalized block on the live timer with the confirmed block it moves (`finality`). They change nothing themselves: they send the task
//! instructions (SYNC.md 10.2).

pub mod block_fetch;
pub mod bloom;
pub mod finality;
pub mod heads;
pub mod push;
pub mod rollbacks;
