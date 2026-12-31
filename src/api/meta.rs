//! The meta every response carries and the consistent read behind it (API.md 1.3, 1.4): the handler reads the
//! published view, then opens a `REPEATABLE READ, READ ONLY` transaction and reads the deployment's generation and the
//! cursor's block, hash and status; when they are the view's, every value of the response comes from that view and
//! that transaction; else it waits 50 ms and starts again. Each read of the served state for the response checks that
//! the state is still at the view; when a block was published since, the handler drops what it read and starts again
//! at once from the published view. Both kinds of start spend the request's 20 attempts; once they are spent, `503
//! busy`. A `resyncing` chain answers `503 syncing`, and so does one not yet `live` in its current life, except where
//! the endpoint says otherwise (1.5).

use alloy_primitives::{Address, B256};
use serde::Serialize;
use sqlx::{PgPool, Postgres, Transaction};
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use super::error::ApiError;
use crate::store::StoreError;
use crate::store::columns::{parse_word, unsigned};
use crate::store::cursor::CursorStatus;
use crate::view::PublishedView;

/// This document's version (API.md 1.3 `protocolVersion`).
pub const PROTOCOL_VERSION: u32 = 1;

/// The consistent read's attempts and their wait (API.md 1.3).
const ATTEMPTS: u32 = 20;
const WAIT: Duration = Duration::from_millis(50);

/// A request's attempts at a consistent read (API.md 1.3): each check of the database against the view spends one,
/// whether the check finds them apart or the response's reads of the served state then find it moved. Each attempt
/// holds a handle on the request's count.
#[derive(Clone, Debug)]
pub struct Attempts {
    left: Arc<AtomicU32>,
}

impl Default for Attempts {
    /// A request's 20.
    fn default() -> Self {
        Attempts {
            left: Arc::new(AtomicU32::new(ATTEMPTS)),
        }
    }
}

impl Attempts {
    /// Spends one: false when none is left.
    fn spend(&self) -> bool {
        // one request's attempts run one after another: the count alone is shared
        self.left
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                left.checked_sub(1)
            })
            .is_ok()
    }
}

/// A deployment's history coverage (SCHEMA.md 2.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct HistoryFrom {
    /// The first block whose history rows exist.
    pub block: u64,
    /// Every block after this time has its history rows.
    pub time: u64,
}

/// `Meta` (API.md 1.3).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Meta {
    /// The chain.
    pub chain_id: u64,
    /// The deployment's generation.
    pub generation: i64,
    /// The book.
    #[serde(serialize_with = "crate::view::message::lower_address")]
    pub book: Address,
    /// The block every value is read at.
    pub synced_block: u64,
    /// Its hash.
    #[serde(serialize_with = "crate::view::message::lower_hash")]
    pub synced_hash: B256,
    /// Its time.
    pub synced_time: u64,
    /// The finalized block.
    pub finalized_block: u64,
    /// The latest agreed head seen.
    pub chain_head: u64,
    /// `backfill`, `live`, `paused` or `resyncing`.
    pub status: &'static str,
    /// API.md's version.
    pub protocol_version: u32,
    /// olobook-core's.
    pub reducer_version: u32,
    /// The history coverage.
    pub history_from: HistoryFrom,
    /// The coverage starts at the book's start block.
    pub history_complete: bool,
}

/// A deployment as its API reads it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Target {
    /// `dep`.
    pub dep: i16,
    /// The chain.
    pub chain_id: u64,
    /// The book.
    pub book: Address,
    /// The book's deployment block as its `deployments` row has it (SCHEMA.md 2.1), whatever a later configuration says.
    pub book_start: u64,
}

/// What the read requires of the chain's life (API.md 1.5).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Needs {
    /// Live once in its current life (every endpoint but `anomalies`).
    Live,
    /// Any life but `resyncing` (`anomalies`, 2.3).
    Any,
}

/// A status's name (SCHEMA.md 1.3).
pub fn status_name(status: CursorStatus) -> &'static str {
    match status {
        CursorStatus::Backfill => "backfill",
        CursorStatus::Live => "live",
        CursorStatus::Paused => "paused",
        CursorStatus::Resyncing => "resyncing",
    }
}

/// The deployment and cursor rows a consistent read compares with the view.
struct Durable {
    generation: i64,
    block: u64,
    hash: B256,
    status: CursorStatus,
    live: bool,
    history_from: HistoryFrom,
    book_start: u64,
}

async fn durable(tx: &mut Transaction<'static, Postgres>, dep: i16) -> Result<Durable, StoreError> {
    let r = sqlx::query!(
        r#"SELECT d.generation, d.book_start_block, d.history_from_block,
                  extract(epoch FROM d.history_from_time)::bigint AS "history_from_time!",
                  c.block_number, c.block_hash, c.status, c.live_since_block
             FROM deployments d JOIN chain_cursor c ON c.dep = d.dep WHERE d.dep = $1"#,
        dep
    )
    .fetch_one(&mut **tx)
    .await?;
    Ok(Durable {
        generation: r.generation,
        block: unsigned(r.block_number, "block_number")?,
        hash: parse_word(&r.block_hash, "block_hash")?,
        status: CursorStatus::from_code(r.status)?,
        live: r.live_since_block.is_some(),
        history_from: HistoryFrom {
            block: unsigned(r.history_from_block, "history_from_block")?,
            time: unsigned(r.history_from_time, "history_from_time")?,
        },
        book_start: unsigned(r.book_start_block, "book_start_block")?,
    })
}

fn store_error(error: impl std::fmt::Display) -> ApiError {
    ApiError::internal(error.to_string())
}

/// The consistent read (API.md 1.3): the meta and the open transaction at the view `view` gives, each check spending
/// one of `attempts`; `503 busy` once they are spent. `min_block` is the request's `minBlock` (1.4).
pub async fn consistent(
    pool: &PgPool,
    target: Target,
    view: impl Fn() -> Arc<PublishedView>,
    needs: Needs,
    min_block: Option<u64>,
    attempts: &Attempts,
) -> Result<(Meta, Transaction<'static, Postgres>), ApiError> {
    while attempts.spend() {
        let view = view();
        let mut tx = pool
            .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .await
            .map_err(store_error)?;
        let durable = durable(&mut tx, target.dep).await.map_err(store_error)?;
        if durable.status == CursorStatus::Resyncing || (needs == Needs::Live && !durable.live) {
            return Err(ApiError::syncing(None));
        }
        if (durable.generation, durable.block, durable.hash)
            == (view.generation, view.block, view.hash)
        {
            let meta = Meta {
                chain_id: target.chain_id,
                generation: durable.generation,
                book: target.book,
                synced_block: view.block,
                synced_hash: view.hash,
                synced_time: view.time,
                finalized_block: view.finalized_block,
                chain_head: view.chain_head,
                status: status_name(durable.status),
                protocol_version: PROTOCOL_VERSION,
                reducer_version: olobook_core::REDUCER_VERSION,
                history_from: durable.history_from,
                history_complete: durable.history_from.block == durable.book_start,
            };
            if let Some(min) = min_block.filter(|min| meta.synced_block < *min) {
                tracing::debug!(min, synced = meta.synced_block, "not synced");
                return Err(ApiError::not_synced(meta.synced_block).with_meta(meta));
            }
            return Ok((meta, tx));
        }
        drop(tx);
        tokio::time::sleep(WAIT).await;
    }
    Err(ApiError::busy())
}

/// Runs `read` on the served state when it is at exactly the view `meta` names (API.md 1.3: every value of a response
/// comes from one view); [`ApiError::moved`] when a block was published since, on which [`at_one_view`] starts the
/// response's read again.
pub fn at_view<R>(
    publisher: &crate::view::Publisher,
    meta: &Meta,
    read: impl FnOnce(&olobook_core::state::DeploymentState) -> R,
) -> Result<R, ApiError> {
    publisher.with_served(|served| {
        if served.is_at((meta.synced_block, meta.synced_hash)) {
            Ok(read(served.state()))
        } else {
            Err(ApiError::moved())
        }
    })
}

/// A response's read at one view (API.md 1.3): `attempt` runs from [`consistent`] to the response on the request's
/// attempts, and runs again at once, from the published view, each time a read of the served state finds it moved;
/// nothing of a dropped attempt reaches the response. [`consistent`] spends the attempts and answers `503 busy` once
/// they are spent.
pub async fn at_one_view<R, F>(mut attempt: impl FnMut(Attempts) -> F) -> Result<R, ApiError>
where
    F: Future<Output = Result<R, ApiError>>,
{
    let attempts = Attempts::default();
    loop {
        match attempt(attempts.clone()).await {
            // the view has moved on already, or is a publish's last step away: no wait
            Err(error) if error.is_moved() => {}
            answered => return answered,
        }
    }
}
