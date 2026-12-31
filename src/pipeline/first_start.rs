//! A deployment's first start from the book's deployment block (SYNC.md 7.1, `snapshot_import = "none"`), in two
//! phases so that a stop at any point leaves either nothing or a whole deployment. Phase 1 reads and writes nothing: the
//! chain id, the start block's parent and the book's deployer (SYNC.md 2.4), refusing a start block whose first book
//! log is not the constructor's, and whether the configuration's current router and factories answer as such (7.9).
//! Phase 2 is one transaction under the partitions lock (SCHEMA.md 5): the `deployments` row, its `chain_cursor` at the
//! block before the book's deployment block, status `backfill`, epoch 1, the starting writer's (SYNC.md 7.2), and the
//! state before the book's first log, `row_images` of the core's constructor: the `book_settings` row and the sources,
//! the configuration's. The history coverage starts at the book's deployment block (SCHEMA.md 2.1).

use alloy_primitives::Address;
use olobook_core::state::types::Cursor;
use olobook_core::state::{DeploymentConfig, DeploymentState, Sources};
use sqlx::PgPool;

use super::sources;
use crate::fetch::RangeError;
use crate::fetch::once::{self, OnceError};
use crate::rpc::RpcTransport;
use crate::rpc::agree::{AgreeError, Pool};
use crate::store::StoreError;
use crate::store::deployments::{self, DeploymentRow, Start};
use crate::store::partitions;
use crate::store::rows::state;

/// The epoch a first start writes, which the starting writer then holds (SYNC.md 7.1 phase 2).
pub const FIRST_EPOCH: i64 = 1;

/// Why a first start failed. Nothing was written unless the error is the commit's own.
#[derive(Debug, thiserror::Error)]
pub enum FirstStartError {
    /// The providers' chain id is not the config's, or did not agree (SYNC.md 2.4).
    #[error("chain id: {0}")]
    ChainId(#[from] AgreeError),
    /// A one-time read failed, or the start block is not the book's deployment block.
    #[error(transparent)]
    Read(#[from] OnceError),
    /// A current router, BrokerFactory or FlipStrategyFactory of the configuration does not answer as one (SYNC.md 7.1,
    /// 7.9).
    #[error("sources: {contract}, to be a current one, does not answer as one: {answered}")]
    Sources {
        /// The contract.
        contract: Address,
        /// What it answered.
        answered: String,
    },
    /// The transaction of phase 2 failed. A `deployments` row of the same chain and book means another writer
    /// started the deployment first: it is then started as an existing one.
    #[error(transparent)]
    Store(#[from] StoreError),
}

/// A first-started deployment: its database identity and the state at its cursor.
#[derive(Debug)]
pub struct Started {
    /// Its `deployments` row.
    pub row: DeploymentRow,
    /// The state before the book's first log.
    pub state: DeploymentState,
}

/// A first start's phase 1 (SYNC.md 7.1), reading and writing nothing: the state before the first log of the book of
/// `config`, deployed at `book_start`, going by `sources`, and where the deployment starts.
pub async fn read<T: RpcTransport>(
    rpc: &Pool<T>,
    (config, sources): (DeploymentConfig, Sources),
    book_start: u64,
) -> Result<(DeploymentState, Start), FirstStartError> {
    rpc.check_chain_id(config.chain_id).await?;
    let (block, hash, time) = once::start_parent(rpc, book_start)
        .await
        .map_err(OnceError::from)?;
    let deployer = once::deployer(rpc, config.book, book_start).await?;
    let wrong = sources::check_current(rpc, config.book, &sources).await;
    if let Some((contract, answered)) =
        wrong.map_err(|error| OnceError::from(RangeError::from(error)))?
    {
        return Err(FirstStartError::Sources { contract, answered });
    }
    let cursor = Cursor {
        block,
        hash,
        time,
        finalized_block: block,
        finalized_hash: hash,
    };
    let start = Start {
        block,
        hash,
        time,
        history_from_block: book_start,
        history_from_time: time,
    };
    Ok((
        DeploymentState::new(config, sources, deployer, cursor),
        start,
    ))
}

/// First-starts the deployment of `config` from its book's deployment block, `book_start`, going by `sources`.
pub async fn from_start<T: RpcTransport>(
    db: &PgPool,
    rpc: &Pool<T>,
    (config, sources): (DeploymentConfig, Sources),
    book_start: u64,
) -> Result<Started, FirstStartError> {
    let (state, start) = read(rpc, (config, sources), book_start).await?;
    // phase 2: one transaction
    let mut tx = db.begin().await.map_err(StoreError::from)?;
    partitions::lock(&mut tx).await?;
    let row = deployments::insert(&mut tx, &config, book_start, &start, FIRST_EPOCH).await?;
    state::write(&mut tx, row.dep, &state.row_images()).await?;
    tx.commit().await.map_err(StoreError::from)?;
    tracing::info!(
        dep = row.dep,
        generation = row.generation,
        block = start.block,
        "deployment first-started"
    );
    Ok(Started { row, state })
}
