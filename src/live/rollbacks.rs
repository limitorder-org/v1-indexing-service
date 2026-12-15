//! The rollback handler (SYNC.md 10.5, 4.3 step 1): it runs beside the deployment's task and finds forks; the task only
//! runs the rollbacks it sends. Its triggers are a header the per-block fetch got that does not chain (10.4) and the
//! head trigger's hints: a head at or below the cursor whose hash is not the deployment's (10.3). Its check reads, in
//! one batch per provider asked, the headers of the cursor block and the 15 blocks below it (none at or below `fc`),
//! agreed as one read (3.3, 3.5 "Headers of several blocks"). Only a header on another hash than the deployment's is
//! evidence of a fork, a missing one none; from the cursor down, the first header that is the deployment's is the fork
//! point `Y` when a header above it was evidence, else the next 16 below, down to `fc + 1`; when none above `fc` is,
//! the chain's hash at `fc` decides: `fc`'s, `Y = fc`; another, a reorg deeper than finality (4.4). With no evidence,
//! the trigger was one provider's alone and nothing rolls back. With no tail (the cursor is `fc`), the chain's hash at
//! `fc` is compared at once: another, 4.4; `fc`'s, nothing rolls back. A check whose reads fail is run again after the
//! backoff (2.5), each failure sent to the task, whose retries and pauses they are (3.6): a hash at `fc` the chain has
//! none for is too few answers.

use alloy_primitives::B256;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use tokio::sync::{Notify, mpsc, watch};
use tokio_util::sync::CancellationToken;

use crate::pipeline::instructions::{Instruction, Instructions, Journal, RollBackTo};
use crate::rpc::agree::{AgreeError, Pool, Read};
use crate::rpc::calls::header_call;
use crate::rpc::classify::Attempt;
use crate::rpc::normalize;
use crate::rpc::{BlockTag, Header, RpcError, RpcTransport};

use super::heads::HeadsView;

/// SYNC.md 10.5: the headers one check reads in a batch, the cursor's and the 15 below it.
pub const HEADERS_PER_CHECK: u64 = 16;

/// The failed checks waiting for the task (SYNC.md 3.6): what it counts is that the check keeps failing and since when,
/// so a few suffice; one more, not sent while they wait, is a failure the task has counted the like of.
const FAILURES: usize = 4;

/// Where the chain leaves the deployment (SYNC.md 10.5).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fork {
    /// Every header read is the deployment's, or missing (a provider a block or two behind, SYNC.md 10.5): nothing
    /// rolls back.
    None,
    /// Roll back to `Y`.
    At(RollBackTo),
    /// The chain's block at `fc` is not `fc`'s (SYNC.md 4.4).
    Deep {
        /// `fc` as the journal had it.
        confirmed: (u64, B256),
    },
}

/// A trigger of the rollback handler: a header that does not chain (SYNC.md 10.4).
#[derive(Clone, Debug, Default)]
pub struct Trigger {
    asked: Arc<Notify>,
}

impl Trigger {
    /// The chain should be checked.
    pub fn check(&self) {
        self.asked.notify_one();
    }

    /// Resolves once a check is asked: at the next, or at one asked since the last wait.
    pub async fn asked(&self) {
        self.asked.notified().await;
    }
}

/// A check whose reads did not agree or found too few providers (SYNC.md 3.6, 10.5): the error, and whether the read
/// touched a finalized block (headers from at or below the latest `Fz`, or the chain's hash at `fc`), where a
/// disagreement pauses the deployment at once.
#[derive(Debug)]
pub struct Failed {
    /// Why the read failed.
    pub error: AgreeError,
    /// The read touched a finalized block: its lowest number was at or below the latest `Fz`, or it was `fc`'s hash.
    pub finalized: bool,
}

impl Failed {
    /// The task's error for it (SYNC.md 3.6): a `FinalRead` when it touched a finalized block, a `Read` otherwise. A
    /// disagreement then pauses the deployment at once on a finalized block, and on the tail once it has lasted
    /// `max_disagreement_secs`; too few answers pause it with `rpc_unavailable` either way.
    pub fn into_error(self) -> crate::pipeline::batch::BatchError {
        if self.finalized {
            crate::pipeline::batch::BatchError::FinalRead(crate::fetch::RangeError::Agree(
                self.error,
            ))
        } else {
            crate::pipeline::batch::BatchError::Read(self.error)
        }
    }
}

/// SYNC.md 10.5's check of `journal` against the chain `rpc` agrees on. Only a header with another hash than the
/// journal's at its number is evidence of a fork; a number the chain has no header for (a provider a block or two
/// behind) is none. From the cursor down, the first header that is the journal's is the fork point when a header above
/// it was evidence; with no evidence, nothing rolls back. With no tail (the cursor is `fc`), the chain's hash at `fc`
/// is compared at once: another is a reorg deeper than finality, `fc`'s none.
/// A read of headers that fails touches a finalized block when its lowest number is at or below `fz`, the latest `Fz`
/// agreed (3.6), as the read of `fc`'s hash always does.
pub async fn fork<T: RpcTransport>(
    rpc: &Pool<T>,
    journal: &Journal,
    fz: u64,
) -> Result<Fork, Failed> {
    let (fc, fc_hash) = journal.confirmed;
    let (cursor, _) = journal.cursor();
    if cursor <= fc {
        let replaced = hash_at_fc(rpc, fc).await? != fc_hash;
        return Ok(if replaced {
            Fork::Deep {
                confirmed: journal.confirmed,
            }
        } else {
            Fork::None
        });
    }
    let mut top = cursor;
    let mut evidence = false;
    while top > fc {
        // the 16 numbers ending at `top`, none at or below fc: `top` is above fc, so fc + 1 does not overflow and is
        // the floor; below 16 the subtraction stops at block 0, which that floor lifts
        let bottom = top
            .saturating_sub(HEADERS_PER_CHECK.saturating_sub(1))
            .max(fc.saturating_add(1));
        let headers = headers(rpc, bottom, top).await.map_err(|error| Failed {
            error,
            finalized: bottom <= fz,
        })?;
        for number in (bottom..=top).rev() {
            let Some(chain) = headers.get(&number) else {
                continue;
            };
            if journal.hash_at(number) == Some(*chain) {
                return Ok(if evidence {
                    Fork::At(RollBackTo {
                        to: number,
                        hash: *chain,
                    })
                } else {
                    Fork::None
                });
            }
            evidence = true;
        }
        // bottom is above fc, so at least 1: the next batch ends at or above fc, which stops the loop
        top = bottom.saturating_sub(1);
    }
    if !evidence {
        return Ok(Fork::None);
    }
    let at_fc = hash_at_fc(rpc, fc).await?;
    Ok(if at_fc != fc_hash {
        Fork::Deep {
            confirmed: journal.confirmed,
        }
    } else {
        Fork::At(RollBackTo {
            to: fc,
            hash: fc_hash,
        })
    })
}

/// The chain's hash at `fc` (SYNC.md 10.5, 4.3 step 1): a read that touches a finalized block (3.6).
async fn hash_at_fc<T: RpcTransport>(rpc: &Pool<T>, fc: u64) -> Result<B256, Failed> {
    rpc.agree_hash(fc).await.map_err(|error| Failed {
        error,
        finalized: true,
    })
}

/// The agreed hashes of the blocks `from ..= to` the chain has, one batch per provider asked (SYNC.md 2.5, 10.5; 3.5,
/// "Headers of several blocks"). A block the chain no longer has (it is shorter than the deployment's) has none: it is
/// not asked again, unlike a block another provider named first (2.5, "Not found").
async fn headers<T: RpcTransport>(
    rpc: &Pool<T>,
    from: u64,
    to: u64,
) -> Result<BTreeMap<u64, B256>, AgreeError> {
    let read = format!("the headers of blocks {from} to {to}");
    // SYNC.md 3.3 step 5: a provider that still has the block just replaced is outvoted, a failed answer, unless the
    // read reaches a finalized block
    let agreed = rpc
        .agree(Read::at(&read, from), |provider| {
            Box::pin(async move {
                let calls: Vec<_> = (from..=to)
                    .map(|number| header_call(BlockTag::Number(number)))
                    .collect();
                let answers = provider.batch_with_retries(&calls, &|_, _| false).await?;
                let mut headers = Vec::new();
                for answer in answers {
                    let header: Option<Header> =
                        serde_json::from_value(answer).map_err(|error| Attempt::Failed {
                            attempts: 1,
                            error: RpcError::Decode(error.to_string()),
                        })?;
                    headers.extend(header);
                }
                let bytes = normalize::header_rows(&headers);
                Ok((headers, bytes))
            })
        })
        .await?;
    Ok(agreed
        .value
        .into_iter()
        .map(|header| (header.number.to::<u64>(), header.hash))
        .collect())
}

/// Starts the rollback handler: it checks the chain at each trigger, and at each new hint of `heads` against `journal`
/// (a head at or below the cursor whose hash is not the deployment's, checked once), and sends what it finds on
/// `queue`; it stops when `cancel` fires.
pub fn spawn<T: RpcTransport>(
    rpc: Arc<Pool<T>>,
    (mut journal, mut heads, fz): (
        watch::Receiver<Journal>,
        watch::Receiver<HeadsView>,
        watch::Receiver<(u64, B256)>,
    ),
    queue: Instructions,
    cancel: CancellationToken,
) -> (Trigger, mpsc::Receiver<Failed>) {
    let trigger = Trigger::default();
    let found = trigger.clone();
    let (failures, failed) = mpsc::channel(FAILURES);
    tokio::spawn(async move {
        let mut checked = BTreeSet::new();
        loop {
            let check = tokio::select! {
                () = cancel.cancelled() => return,
                () = found.asked() => true,
                changed = heads.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    hinted(&heads.borrow_and_update(), &journal.borrow(), &mut checked)
                }
                changed = journal.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    hinted(&heads.borrow(), &journal.borrow_and_update(), &mut checked)
                }
            };
            if !check {
                continue;
            }
            let Some(fork) = checked_again(&rpc, (&journal, &fz), &failures, &cancel).await else {
                return;
            };
            let instruction = match fork {
                Fork::None => continue,
                Fork::At(to) => Instruction::RollBack(to),
                Fork::Deep { confirmed } => Instruction::Deep { confirmed },
            };
            if queue.send(instruction).await.is_err() {
                return;
            }
        }
    });
    (trigger, failed)
}

/// The check of the journal as it is at each try (SYNC.md 10.5), tried again after the backoff of 2.5 while its reads
/// fail; each failure goes to the task, whose retries and pauses they are (3.6: a read of the live mode). None once
/// `cancel` fires.
async fn checked_again<T: RpcTransport>(
    rpc: &Pool<T>,
    (journal, fz): (&watch::Receiver<Journal>, &watch::Receiver<(u64, B256)>),
    failures: &mpsc::Sender<Failed>,
    cancel: &CancellationToken,
) -> Option<Fork> {
    let mut attempt: u32 = 0;
    loop {
        let at = journal.borrow().clone();
        let latest = fz.borrow().0;
        let found = tokio::select! {
            () = cancel.cancelled() => return None,
            found = fork(rpc, &at, latest) => found,
        };
        let failed = match found {
            Ok(fork) => return Some(fork),
            Err(failed) => failed,
        };
        tracing::warn!(chain = rpc.label(), error = %failed.error, "rollback handler: the check's reads failed");
        // the task counts the failures that reach it: one it has not taken yet stands for those after it
        failures.try_send(failed).ok();
        let wait = crate::backoff::delay(attempt);
        // the backoff caps at 15 s long before u32::MAX attempts
        attempt = attempt.saturating_add(1);
        tokio::select! {
            () = cancel.cancelled() => return None,
            () = tokio::time::sleep(wait) => {}
        }
    }
}

/// SYNC.md 10.3, "Hints": a head at or below the cursor whose hash is not the deployment's at that number, which
/// `checked` has not seen; `checked` keeps those above `fc`.
fn hinted(heads: &HeadsView, journal: &Journal, checked: &mut BTreeSet<(u64, B256)>) -> bool {
    let (cursor, _) = journal.cursor();
    checked.retain(|(number, _)| *number > journal.confirmed.0);
    let mut new = false;
    for (number, by) in heads.seen.range(..=cursor) {
        let Some(ours) = journal.hash_at(*number) else {
            continue;
        };
        for hash in by.values().filter(|hash| **hash != ours) {
            new |= checked.insert((*number, *hash));
        }
    }
    new
}

#[cfg(test)]
#[path = "rollbacks_tests.rs"]
mod tests;
