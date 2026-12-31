//! A planned handover, the writer's side (SYNC.md 7.8, the writer's steps 1 to 4): at its planned stop it announces the
//! handover in its row, fenced by its epoch, closes its streams with 1012 (it goes on serving those opened after), and
//! stops its executor's claims; it goes on writing and reads the row every 100 ms, for a claim within 1 s and the
//! successor's readiness within `service.handover_wait_ms`, each read bounded by what is left of the wait it serves.
//! Once the successor is ready it stops at the end of its next publish of any deployment, or 1 s later. Each step is
//! logged (SYNC.md 9, "A handover's logs").

use sqlx::PgPool;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::time::Instant;

use crate::api::state::{Registry, Streams};
use crate::store::{StoreError, handovers};

/// How often the writer reads its handover's row (SYNC.md 7.8, the writer's step 2).
pub const READ_EVERY: Duration = Duration::from_millis(100);
/// How long it waits for a follower's claim (the writer's step 3).
pub const CLAIM_WITHIN: Duration = Duration::from_secs(1);
/// How long, once the successor is ready, it waits for its next publish before it stops (the writer's step 4).
pub const ALIGN_WITHIN: Duration = Duration::from_secs(1);

/// How the writer's part of a planned handover ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Handed {
    /// The successor was ready: the writer stops at a block boundary.
    Ready,
    /// A follower claimed it, but was not ready in time.
    NotReady,
    /// No follower claimed it.
    Unclaimed,
    /// The announcement found another writer's epoch: this process is no longer the writer (exit code 3).
    Fenced,
    /// The announcement failed: the writer stops as without a handover (SYNC.md 7.6).
    Failed,
}

/// What the writer's part reads and stops.
pub struct Writer<'a> {
    /// The database.
    pub pool: &'a PgPool,
    /// `service.instance`.
    pub instance: &'a str,
    /// This writer's `instance_writer.epoch`.
    pub epoch: i64,
    /// `service.handover_wait_ms`.
    pub wait: Duration,
    /// The API's streams.
    pub streams: &'a Streams,
    /// The deployments it publishes.
    pub registry: &'a Registry,
    /// Set from the announcement on: the command executor claims no command (SYNC.md 7.4 step 2).
    pub executor_idle: &'a AtomicBool,
}

impl Writer<'_> {
    /// The writer's steps 1 to 3, and step 4's wait for a block boundary: how they ended. The caller stops (7.6).
    pub async fn hand_over(&self) -> Handed {
        let epoch = self.epoch;
        if let Err(handed) = self.announced().await {
            return handed;
        }
        tracing::info!(handover = epoch, step = "announced", "handover");
        self.executor_idle.store(true, Ordering::Release);
        self.streams.close_all(false);
        let start = Instant::now();
        // a claim within 1 s, but never past the wait itself
        let (claim_by, ready_by) = (
            start.checked_add(CLAIM_WITHIN.min(self.wait)),
            start.checked_add(self.wait),
        );
        let mut claimed = false;
        loop {
            tokio::time::sleep(READ_EVERY).await;
            let left = if claimed { ready_by } else { claim_by }.map_or(Duration::ZERO, |by| {
                by.saturating_duration_since(Instant::now())
            });
            match tokio::time::timeout(left, self.read()).await {
                Ok(Ok(Some(handover))) => {
                    if let Some(successor) = handover.successor.as_deref()
                        && !claimed
                    {
                        claimed = true;
                        tracing::info!(handover = epoch, step = "claimed", successor, "handover");
                    }
                    if handover.ready {
                        tracing::info!(handover = epoch, step = "ready", "handover");
                        break;
                    }
                }
                Ok(Ok(None)) => {}
                Ok(Err(error)) => {
                    tracing::warn!(handover = epoch, %error, "handover: the row could not be read")
                }
                Err(_) => tracing::warn!(
                    handover = epoch,
                    "handover: the row's read ran past the wait it serves"
                ),
            }
            let now = Instant::now();
            if !claimed && claim_by.is_none_or(|by| now >= by) {
                tracing::info!(handover = epoch, step = "unclaimed", "handover");
                return Handed::Unclaimed;
            }
            if ready_by.is_none_or(|by| now >= by) {
                tracing::info!(handover = epoch, step = "not_ready", "handover");
                return Handed::NotReady;
            }
        }
        self.at_a_boundary().await;
        Handed::Ready
    }

    /// The writer's step 1's announcement, at most [`CLAIM_WITHIN`]: one whose answer takes longer is given up, and the
    /// writer stops as with no planned handover (7.6). Its row may have been made all the same: a follower that claims
    /// it then waits for the lock queued and takes over by 7.2 and 7.3. How the handover ended when it was given up.
    async fn announced(&self) -> Result<(), Handed> {
        let epoch = self.epoch;
        match tokio::time::timeout(CLAIM_WITHIN, self.announce()).await {
            Ok(Ok(true)) => Ok(()),
            Ok(Ok(false)) => {
                tracing::error!(
                    handover = epoch,
                    step = "fenced",
                    "handover: another writer holds the instance"
                );
                Err(Handed::Fenced)
            }
            Ok(Err(error)) => {
                tracing::warn!(handover = epoch, %error, "handover: the announcement failed; stopping without one");
                Err(Handed::Failed)
            }
            Err(_) => {
                tracing::warn!(
                    handover = epoch,
                    "handover: the announcement took over 1 s; stopping without one"
                );
                Err(Handed::Failed)
            }
        }
    }

    async fn announce(&self) -> Result<bool, StoreError> {
        let mut conn = self.pool.acquire().await?;
        handovers::announce(&mut conn, self.instance, self.epoch).await
    }

    async fn read(&self) -> Result<Option<handovers::Handover>, StoreError> {
        let mut conn = self.pool.acquire().await?;
        handovers::read(&mut conn, self.instance, self.epoch).await
    }

    /// The end of the next publish of any deployment, or [`ALIGN_WITHIN`]: on the deployment that commits most often,
    /// the next block is then as far off as it can be (SYNC.md 7.8, the writer's step 4).
    async fn at_a_boundary(&self) {
        let mut moves: Vec<_> = self
            .registry
            .all()
            .iter()
            .map(|served| served.publisher.moves())
            .collect();
        let published = async {
            if moves.is_empty() {
                return std::future::pending().await;
            }
            let changed = moves.iter_mut().map(|moves| Box::pin(moves.changed()));
            drop(futures_util::future::select_all(changed).await);
        };
        tokio::select! {
            () = published => {}
            () = tokio::time::sleep(ALIGN_WITHIN) => {}
        }
    }
}
