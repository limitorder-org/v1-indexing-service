//! A writer's start of one deployment (SYNC.md 7.2 steps 1 and 3, 7.3, 7.7): a deployment without a `deployments`
//! row is first-started (7.1); any other has its epoch raised, its reducer version checked, and its state loaded from
//! the database, unless it is `resyncing`. A deployment whose config sources differ from its row is loaded, then
//! paused with `config_changed` over no pause or an `rpc_unavailable` one; one whose sources equal its row again has a
//! `config_changed` pause lifted. A planned handover's successor first follows on until the state it follows is at the
//! raised cursor (7.8).

use olobook_core::state::DeploymentState;
use sqlx::PgPool;

use crate::config::ChainConfig;
use crate::pipeline::batch::Deployment;
use crate::pipeline::first_start::{self, FIRST_EPOCH, FirstStartError};
use crate::pipeline::pause::PauseReason;
use crate::rpc::RpcTransport;
use crate::rpc::agree::Pool;
use crate::store::StoreError;
use crate::store::cursor::{self, CursorStatus};
use crate::store::deployments::{self, Stored};
use crate::store::load;

/// A started deployment.
#[derive(Debug)]
pub enum Start {
    /// Its pipeline runs from `state`.
    Running {
        /// The deployment, with this writer's epoch.
        deployment: Deployment,
        /// Its state at the cursor.
        state: DeploymentState,
        /// `backfill`, `live`, or `paused` with `rpc_unavailable`, which the pipeline lifts.
        status: CursorStatus,
        /// Paused with `rpc_unavailable`.
        unavailable: bool,
        /// A book state held at the cursor was kept (SYNC.md 7.3), a former follower's, or the writer's own when the
        /// deployment is started again in the same process (an unpause): its publisher, events window and streams go
        /// on.
        kept: bool,
    },
    /// Paused for a reason only an operator lifts: its pipeline does not run (SYNC.md 6.4).
    Paused {
        /// The deployment.
        deployment: Deployment,
        /// Its state, which the API serves.
        state: DeploymentState,
        /// The pause's reason.
        reason: String,
        /// A book state held at the cursor was kept.
        kept: bool,
    },
    /// `resyncing`: not loaded (SYNC.md 7.3).
    Resyncing {
        /// The deployment.
        deployment: Deployment,
    },
}

/// Why a deployment did not start.
#[derive(Debug, thiserror::Error)]
pub enum StartError {
    /// Its state was written by another reducer version: the writer releases the lock and exits (SYNC.md 7.7).
    #[error(
        "reducer_mismatch: deployment {dep} was written by reducer version {stored}, this build is {ours}"
    )]
    ReducerMismatch {
        /// The deployment.
        dep: i16,
        /// `chain_cursor.reducer_version`.
        stored: i32,
        /// This build's.
        ours: u32,
    },
    /// The first start failed (nothing was written).
    #[error(transparent)]
    FirstStart(#[from] FirstStartError),
    /// The first start from a snapshot failed (nothing was written; STATE.md 8.3).
    #[error(transparent)]
    Import(#[from] crate::snapshot::import::ImportError),
    /// The database failed.
    #[error(transparent)]
    Store(#[from] StoreError),
}

/// Whether the config's sources and start blocks equal the row's (SCHEMA.md 2.1).
fn same_sources(stored: &Stored, chain: &ChainConfig) -> bool {
    stored.config == chain.core_config() && stored.starts == first_start::start_blocks(chain)
}

/// Starts the deployment `chain` names.
pub async fn start<T: RpcTransport>(
    pool: &PgPool,
    rpc: &Pool<T>,
    chain: &ChainConfig,
    held: &Held<'_>,
) -> Result<Start, StartError> {
    let catch_up = |_| -> futures_util::future::BoxFuture<'_, ()> { Box::pin(async {}) };
    start_catching_up(pool, rpc, (chain, None), (held, &catch_up)).await
}

/// [`start`], with `catch_up` run once the deployment's epoch is raised, before the state the process holds is compared
/// with the cursor, or before its first start (SYNC.md 7.8, the successor's step 4), its steps logged with the planned
/// `handover` it takes over (SYNC.md 9).
pub async fn start_catching_up<T: RpcTransport>(
    pool: &PgPool,
    rpc: &Pool<T>,
    (chain, handover): (&ChainConfig, Option<i64>),
    (held, catch_up): (&Held<'_>, &CatchUp<'_>),
) -> Result<Start, StartError> {
    let config = chain.core_config();
    let mut conn = pool.acquire().await.map_err(StoreError::from)?;
    if let Some(stored) = deployments::find(&mut conn, config.chain_id, config.book).await? {
        return start_existing(&mut conn, &stored, (chain, handover), (held, catch_up)).await;
    }
    drop(conn);
    catch_up(None).await;
    let starts = first_start::start_blocks(chain);
    let started = if chain.snapshot_import == "none" {
        first_start::from_start(pool, rpc, config, &starts).await?
    } else {
        crate::snapshot::import::import(pool, rpc, chain, &reqwest::Client::new()).await?
    };
    Ok(Start::Running {
        deployment: Deployment {
            dep: started.row.dep,
            generation: started.row.generation,
            epoch: FIRST_EPOCH,
            config,
            book_start: starts.book,
        },
        state: started.state,
        status: CursorStatus::Backfill,
        unavailable: false,
        kept: false,
    })
}

/// The state the process holds at a cursor `(block, hash)`, a former follower's, or the writer's own when the
/// deployment is started again in the same process (an unpause), with its generation; none when it holds another or
/// none (SYNC.md 7.3).
pub type Held<'a> =
    dyn Fn((u64, alloy_primitives::B256)) -> Option<(DeploymentState, i64)> + Sync + 'a;

/// Where a start finds a deployment: the cursor its epoch's raise returned and its generation; none for one with no row,
/// first-started.
pub type At = Option<((u64, alloy_primitives::B256), i64)>;

/// What runs once a start knows where it finds its deployment: a planned handover's successor follows on until the state
/// it follows is there, at once for one with no row, then stops following it (SYNC.md 7.8, the successor's step 4); any
/// other start does nothing.
pub type CatchUp<'a> = dyn Fn(At) -> futures_util::future::BoxFuture<'a, ()> + Sync + 'a;

/// SYNC.md 7.3: a book state the process holds at exactly the durable cursor, of the deployment's
/// generation, is kept, the accounts, hourly values and journal the database's (`adopt_for_writer`); any other state is
/// loaded from the database (STATE.md 7). Whether the held state was kept.
async fn takeover_or_load(
    conn: &mut sqlx::PgConnection,
    dep: i16,
    config: olobook_core::state::DeploymentConfig,
    held: Option<DeploymentState>,
) -> Result<(DeploymentState, bool), StartError> {
    if let Some(mut state) = held {
        let cursor = load::cursor(conn, dep)
            .await?
            .ok_or_else(|| no_cursor(dep))?;
        let accounts = crate::store::rows::read::accounts(conn, dep).await?;
        let hourly = crate::store::rows::read::hourly(conn, dep).await?;
        let journal = load::journal(conn, dep).await?;
        let finalized = (cursor.finalized_block, cursor.finalized_hash);
        match state.adopt_for_writer(finalized, &accounts, &hourly, &journal) {
            Ok(()) => {
                tracing::info!(
                    dep,
                    block = cursor.block,
                    "start: the book state held at the cursor kept"
                );
                return Ok((state, true));
            }
            Err(error) => {
                tracing::warn!(dep, %error, "start: the book state held at the cursor refused, loading the database's")
            }
        }
    }
    let state = load::state(conn, dep, config)
        .await?
        .ok_or_else(|| no_cursor(dep))?;
    Ok((state, false))
}

fn no_cursor(dep: i16) -> StoreError {
    StoreError::Column("chain_cursor", format!("deployment {dep} has no cursor"))
}

/// SYNC.md 7.2 step 1, 7.7, 7.3 for a deployment that has its row.
async fn start_existing(
    conn: &mut sqlx::PgConnection,
    stored: &Stored,
    (chain, handover): (&ChainConfig, Option<i64>),
    (held, catch_up): (&Held<'_>, &CatchUp<'_>),
) -> Result<Start, StartError> {
    let dep = stored.row.dep;
    let raised = cursor::raise_epoch(conn, dep)
        .await?
        .ok_or_else(|| no_cursor(dep))?;
    tracing::info!(
        chain = chain.chain_id,
        block = raised.block,
        epoch = raised.epoch,
        handover,
        step = "raised",
        "handover"
    );
    let standing = cursor::standing(conn, dep)
        .await?
        .ok_or_else(|| no_cursor(dep))?;
    let ours = olobook_core::REDUCER_VERSION;
    if u32::try_from(standing.reducer_version).ok() != Some(ours) {
        return Err(StartError::ReducerMismatch {
            dep,
            stored: standing.reducer_version,
            ours,
        });
    }
    let deployment = Deployment {
        dep,
        generation: stored.row.generation,
        epoch: raised.epoch,
        config: stored.config,
        book_start: stored.starts.book,
    };
    if standing.status == CursorStatus::Resyncing {
        return Ok(Start::Resyncing { deployment });
    }
    catch_up(Some(((raised.block, raised.hash), stored.row.generation))).await;
    // a state of another generation (a resync's, SYNC.md 7.4) may stand at the same block and hash: the generation
    // must be the row's too
    let at_cursor = held((raised.block, raised.hash))
        .filter(|(_, generation)| *generation == stored.row.generation)
        .map(|(state, _)| state);
    let (state, kept) = takeover_or_load(conn, dep, stored.config, at_cursor).await?;
    tracing::info!(
        chain = chain.chain_id,
        block = raised.block,
        handover,
        kept,
        step = "loaded",
        "handover"
    );
    let reason = settle_config_pause(
        conn,
        &deployment,
        standing.paused_reason.as_deref(),
        same_sources(stored, chain),
    )
    .await?;
    // `live` once a batch ended at the head, until a resync (SYNC.md 5.1)
    let status = if standing.live_since_block.is_some() {
        CursorStatus::Live
    } else {
        CursorStatus::Backfill
    };
    Ok(started((deployment, state, kept), status, reason))
}

/// A loaded deployment's start: running, `unavailable` under `rpc_unavailable`, or paused for another `reason`.
fn started(
    (deployment, state, kept): (Deployment, DeploymentState, bool),
    status: CursorStatus,
    reason: Option<String>,
) -> Start {
    match reason {
        None => Start::Running {
            deployment,
            state,
            status,
            unavailable: false,
            kept,
        },
        Some(reason) if reason == PauseReason::RpcUnavailable.as_str() => Start::Running {
            deployment,
            state,
            status,
            unavailable: true,
            kept,
        },
        Some(reason) => Start::Paused {
            deployment,
            state,
            reason,
            kept,
        },
    }
}

/// SYNC.md 7.3: pauses with `config_changed` when the sources differ (over no pause or `rpc_unavailable`), lifts it
/// when they are equal again; the pause's reason after it.
async fn settle_config_pause(
    conn: &mut sqlx::PgConnection,
    deployment: &Deployment,
    reason: Option<&str>,
    same: bool,
) -> Result<Option<String>, StartError> {
    let dep = deployment.dep;
    Ok(match (same, reason) {
        (false, None | Some("rpc_unavailable")) => {
            cursor::pause(
                conn,
                dep,
                deployment.epoch,
                &PauseReason::ConfigChanged.row(),
            )
            .await?;
            tracing::error!(
                dep,
                "the config's sources differ from the deployment's: paused"
            );
            Some(PauseReason::ConfigChanged.as_str().to_owned())
        }
        (true, Some("config_changed")) => {
            cursor::lift_config_changed(conn, dep, deployment.epoch).await?;
            tracing::info!(
                dep,
                "the config's sources equal the deployment's again: config_changed lifted"
            );
            None
        }
        (_, other) => other.map(str::to_owned),
    })
}
