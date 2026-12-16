//! A deployment's first start from the book's deployment block (SYNC.md 7.1, `snapshot_import = "none"`), in two
//! phases so that a stop at any point leaves either nothing or a whole deployment. Phase 1 reads and writes nothing: the
//! chain id, the start block's parent and the book's deployer (SYNC.md 2.4), refusing a start block whose first book
//! log is not the constructor's. Phase 2 is one transaction under the partitions lock (SCHEMA.md 5): the `deployments`
//! row, its `chain_cursor` at the block before the book's deployment block, status `backfill`, epoch 1, the starting
//! writer's (SYNC.md 7.2), and the state before the book's first log, `row_images` of the core's constructor: the
//! `book_settings` row alone. The history coverage starts at the book's deployment block (SCHEMA.md 2.1).

use olobook_core::state::types::Cursor;
use olobook_core::state::{DeploymentConfig, DeploymentState};
use sqlx::PgPool;

use crate::config::ChainConfig;
use crate::fetch::once::{self, OnceError};
use crate::rpc::RpcTransport;
use crate::rpc::agree::{AgreeError, Pool};
use crate::store::StoreError;
use crate::store::deployments::{self, DeploymentRow, Start, StartBlocks};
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

/// The configured start blocks of a chain's sources.
pub fn start_blocks(chain: &ChainConfig) -> StartBlocks {
    StartBlocks {
        book: chain.book.start_block,
        router: chain.router.as_ref().map(|s| s.start_block),
        broker_factory: chain.broker_factory.as_ref().map(|s| s.start_block),
        flip_factory: chain.flip_strategy_factory.as_ref().map(|s| s.start_block),
    }
}

/// First-starts the deployment of `config` from the book's deployment block `starts.book`.
pub async fn from_start<T: RpcTransport>(
    db: &PgPool,
    rpc: &Pool<T>,
    config: DeploymentConfig,
    starts: &StartBlocks,
) -> Result<Started, FirstStartError> {
    // phase 1: reads, writing nothing
    rpc.check_chain_id(config.chain_id).await?;
    let (block, hash, time) = once::start_parent(rpc, starts.book)
        .await
        .map_err(OnceError::from)?;
    let deployer = once::deployer(rpc, config.book, starts.book).await?;
    let cursor = Cursor {
        block,
        hash,
        time,
        finalized_block: block,
        finalized_hash: hash,
    };
    let state = DeploymentState::new(config, deployer, cursor);
    let start = Start {
        block,
        hash,
        time,
        history_from_block: starts.book,
        history_from_time: time,
    };

    // phase 2: one transaction
    let mut tx = db.begin().await.map_err(StoreError::from)?;
    partitions::lock(&mut tx).await?;
    let row = deployments::insert(&mut tx, &config, starts, &start, FIRST_EPOCH).await?;
    state::write(&mut tx, row.dep, &state.row_images()).await?;
    tx.commit().await.map_err(StoreError::from)?;
    tracing::info!(dep = row.dep, generation = row.generation, block, %deployer, "deployment first-started");
    Ok(Started { row, state })
}
