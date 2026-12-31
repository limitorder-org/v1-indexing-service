//! The live mode's parts beside the deployment's task (SYNC.md 10): the head trigger (`heads`), the per-block fetch
//! (`block_fetch`) with the headers the providers push (`push`) and the logs bloom (`bloom`), the rollback handler
//! (`rollbacks`), the finalized block on the live timer with the confirmed block it moves (`finality`), and the minute's
//! read of the providers nothing else asks (`quiet`). They change nothing themselves: they send the task instructions
//! (SYNC.md 10.2).

pub mod block_fetch;
pub mod bloom;
pub mod finality;
pub mod heads;
pub mod push;
pub mod quiet;
pub mod rollbacks;
