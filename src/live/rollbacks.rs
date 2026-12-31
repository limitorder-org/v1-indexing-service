//! The rollback handler (SYNC.md 10.5, 4.3 step 1): it runs beside the deployment's task and finds forks; the task only
//! runs the rollbacks it sends. Its triggers are a header the per-block fetch got that does not chain (10.4) and the
//! head trigger's hints: a head at or below the cursor whose hash is not the deployment's (10.3). Its check reads, in
//! one batch per provider asked, the headers of the cursor block and the 15 blocks below it (none at or below `fc`, and
//! never some above the latest `Fz` with some at or below it), agreed as one read (3.3, 3.5 "Headers of several
//! blocks"). Only a header on another hash than the deployment's is evidence of a fork, a missing one none; from the
//! cursor down, the first header that is the deployment's is the fork point `Y` when a header above it was evidence,
//! else the next batch below, down to `fc + 1`; when none above `fc` is, the chain's hash at `fc` decides: `fc`'s,
//! `Y = fc`; another, a reorg deeper than finality (4.4). With no evidence, the trigger was one provider's alone and
//! nothing rolls back. With no tail (the cursor is `fc`), the chain's hash at `fc` is compared at once: another, 4.4;
//! `fc`'s, nothing rolls back. A check whose reads fail is run again after the backoff (2.5), each failure sent to the
//! task, whose retries and pauses they are (3.6): a hash at `fc` the chain has none for is too few answers.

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

/// SYNC.md 10.5's check of `journal` against the chain `rpc` agrees on. Only a header with another hash than the
/// journal's at its number is evidence of a fork; a number the chain has no header for (a provider a block or two
/// behind) is none. From the cursor down, the first header that is the journal's is the fork point when a header above
/// it was evidence; with no evidence, nothing rolls back. With no tail (the cursor is `fc`), the chain's hash at `fc`
/// is compared at once: another is a reorg deeper than finality, `fc`'s none.
/// No read holds numbers on both sides of the latest `Fz` agreed, so that one that does not agree is about the
/// head, or touches a finalized block (3.6), as the read of `fc`'s hash always does. A read that fails is the task's:
/// its retries and pauses are 3.6's.
pub async fn fork<T: RpcTransport>(rpc: &Pool<T>, journal: &Journal) -> Result<Fork, AgreeError> {
    let (fc, fc_hash) = journal.confirmed;
    let (cursor, _) = journal.cursor();
    if cursor <= fc {
        let replaced = rpc.agree_hash(fc).await? != fc_hash;
        return Ok(if replaced {
            Fork::Deep {
                confirmed: journal.confirmed,
            }
        } else {
            Fork::None
        });
    }
    let fz = rpc.latest_finalized().unwrap_or(fc);
    let mut top = cursor;
    let mut evidence = false;
    while top > fc {
        // the 16 numbers ending at `top`, none at or below fc, nor at or below fz when `top` is above it: `top` is
        // above the floor's block, so that block + 1 does not overflow; below 16 the subtraction stops at block 0,
        // which the floor lifts
        let floor = if top <= fz { fc } else { fc.max(fz) };
        let bottom = top
            .saturating_sub(HEADERS_PER_CHECK.saturating_sub(1))
            .max(floor.saturating_add(1));
        let headers = headers(rpc, bottom, top).await?;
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
    let at_fc = rpc.agree_hash(fc).await?;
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
    // read is of finalized blocks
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
/// (a head at or below the cursor whose hash is not the deployment's, once a provider), and sends what it finds on
/// `queue`; it stops when `cancel` fires.
pub fn spawn<T: RpcTransport>(
    rpc: Arc<Pool<T>>,
    (mut journal, mut heads): (watch::Receiver<Journal>, watch::Receiver<HeadsView>),
    queue: Instructions,
    cancel: CancellationToken,
) -> (Trigger, mpsc::Receiver<AgreeError>) {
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
            let Some(fork) = checked_again(&rpc, &journal, &failures, &cancel).await else {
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
    journal: &watch::Receiver<Journal>,
    failures: &mpsc::Sender<AgreeError>,
    cancel: &CancellationToken,
) -> Option<Fork> {
    let mut attempt: u32 = 0;
    loop {
        let at = journal.borrow().clone();
        let found = tokio::select! {
            () = cancel.cancelled() => return None,
            found = fork(rpc, &at) => found,
        };
        let error = match found {
            Ok(fork) => return Some(fork),
            Err(error) => error,
        };
        tracing::warn!(chain = rpc.label(), %error, "rollback handler: the check's reads failed");
        // the task counts the failures that reach it: one it has not taken yet stands for those after it
        failures.try_send(error).ok();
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
/// `checked` has not seen from its provider: after a reorg the providers name the new block one after another, and the
/// check of the first one's may still find the others on the block replaced. `checked` keeps those above `fc`.
fn hinted(
    heads: &HeadsView,
    journal: &Journal,
    checked: &mut BTreeSet<(u64, usize, B256)>,
) -> bool {
    let (cursor, _) = journal.cursor();
    checked.retain(|(number, ..)| *number > journal.confirmed.0);
    let mut new = false;
    for (number, by) in heads.seen.range(..=cursor) {
        let Some(ours) = journal.hash_at(*number) else {
            continue;
        };
        for (provider, hash) in by.iter().filter(|(_, hash)| **hash != ours) {
            new |= checked.insert((*number, *provider, *hash));
        }
    }
    new
}

#[cfg(test)]
#[path = "rollbacks_tests.rs"]
mod tests;
