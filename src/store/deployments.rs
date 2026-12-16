//! The `deployments` row and its first cursor (SCHEMA.md 2.1, 2.2; SYNC.md 7.1 phase 2): written once, in the
//! transaction that writes the state before the book's first log, so a `deployments` row always has its cursor; an
//! import marks its row in the same transaction (STATE.md 8.3).

use alloy_primitives::B256;
use olobook_core::state::DeploymentConfig;
use sqlx::PgConnection;

use super::StoreError;
use super::columns::{address, big, parse_address, unsigned, word};
use super::cursor::CursorStatus;

/// A deployment's database identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeploymentRow {
    /// `dep`, the database's own number for it.
    pub dep: i16,
    /// The life of `dep` (SCHEMA.md 2.1): new at every (re)creation.
    pub generation: i64,
}

/// Where a new deployment starts (SYNC.md 7.1): the block before the book's deployment block (or a snapshot's block),
/// and its history coverage.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Start {
    /// The cursor block.
    pub block: u64,
    /// Its hash.
    pub hash: B256,
    /// Its time, unix seconds.
    pub time: u64,
    /// The first block whose history rows exist (STATE.md 8.6).
    pub history_from_block: u64,
    /// Every block after this time has its history rows.
    pub history_from_time: u64,
}

/// The configured start blocks of the optional sources, none for an unconfigured one (SCHEMA.md 2.1).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StartBlocks {
    /// The book's deployment block.
    pub book: u64,
    /// The router's.
    pub router: Option<u64>,
    /// The broker factory's.
    pub broker_factory: Option<u64>,
    /// The strategy factory's.
    pub flip_factory: Option<u64>,
}

/// Marks a deployment imported from a snapshot at `block` (SCHEMA.md 2.1 `imported_block`; STATE.md 8.3 step 5), in
/// the transaction that inserts its row. A deployment started from the book's first log is never marked: its column
/// stays null, as an image without the column leaves it.
pub async fn mark_imported(
    conn: &mut PgConnection,
    dep: i16,
    block: u64,
) -> Result<(), StoreError> {
    sqlx::query!(
        "UPDATE deployments SET imported_block = $2 WHERE dep = $1",
        dep,
        big(block, "imported_block")?,
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Inserts the `deployments` row (`dep` = max + 1) and its `chain_cursor` at `start`, with `epoch` as the writer's
/// fencing token, in the caller's transaction (SYNC.md 7.1 phase 2).
pub async fn insert(
    conn: &mut PgConnection,
    config: &DeploymentConfig,
    starts: &StartBlocks,
    start: &Start,
    epoch: i64,
) -> Result<DeploymentRow, StoreError> {
    let optional = |block: Option<u64>| block.map(|b| big(b, "start_block")).transpose();
    let row = sqlx::query!(
        "INSERT INTO deployments (dep, chain_id, book, book_start_block, router, router_start_block, broker_factory,
                                  broker_factory_start_block, flip_factory, flip_factory_start_block,
                                  history_from_block, history_from_time)
         SELECT coalesce(max(dep), 0) + 1, $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, to_timestamp($11::bigint)
           FROM deployments
         RETURNING dep, generation",
        big(config.chain_id, "chain_id")?,
        address(config.book),
        big(starts.book, "book_start_block")?,
        config.router.map(address),
        optional(starts.router)?,
        config.broker_factory.map(address),
        optional(starts.broker_factory)?,
        config.flip_factory.map(address),
        optional(starts.flip_factory)?,
        big(start.history_from_block, "history_from_block")?,
        big(start.history_from_time, "history_from_time")?,
    )
    .fetch_one(&mut *conn)
    .await?;
    sqlx::query!(
        "INSERT INTO chain_cursor (dep, block_number, block_hash, block_time, finalized_number, finalized_hash, epoch,
                                   status, reducer_version, updated_at)
         VALUES ($1, $2, $3, to_timestamp($4::bigint), $2, $3, $5, $6, $7, now())",
        row.dep,
        big(start.block, "block_number")?,
        word(start.hash),
        big(start.time, "block_time")?,
        epoch,
        CursorStatus::Backfill.code(),
        i32::try_from(olobook_core::REDUCER_VERSION)
            .map_err(|_| StoreError::Column("reducer_version", "exceeds integer".to_owned()))?,
    )
    .execute(&mut *conn)
    .await?;
    Ok(DeploymentRow {
        dep: row.dep,
        generation: row.generation,
    })
}

/// A `deployments` row as a start reads it (SYNC.md 7.3; SCHEMA.md 2.1): its identity, its sources and their start
/// blocks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stored {
    /// `dep` and generation.
    pub row: DeploymentRow,
    /// Its sources.
    pub config: DeploymentConfig,
    /// Their start blocks.
    pub starts: StartBlocks,
}

/// The row of the deployment of `chain_id`'s `book`, none before its first start.
pub async fn find(
    conn: &mut PgConnection,
    chain_id: u64,
    book: alloy_primitives::Address,
) -> Result<Option<Stored>, StoreError> {
    let row = sqlx::query!(
        "SELECT dep, generation, chain_id, book, book_start_block, router, router_start_block, broker_factory,
                broker_factory_start_block, flip_factory, flip_factory_start_block
           FROM deployments WHERE chain_id = $1 AND book = $2",
        big(chain_id, "chain_id")?,
        address(book),
    )
    .fetch_optional(&mut *conn)
    .await?;
    let Some(r) = row else {
        return Ok(None);
    };
    let source =
        |a: Option<Vec<u8>>, column: &'static str| a.map(|a| parse_address(&a, column)).transpose();
    let start = |b: Option<i64>, column: &'static str| b.map(|b| unsigned(b, column)).transpose();
    Ok(Some(Stored {
        row: DeploymentRow {
            dep: r.dep,
            generation: r.generation,
        },
        config: DeploymentConfig {
            chain_id: unsigned(r.chain_id, "chain_id")?,
            book: parse_address(&r.book, "book")?,
            router: source(r.router, "router")?,
            broker_factory: source(r.broker_factory, "broker_factory")?,
            flip_factory: source(r.flip_factory, "flip_factory")?,
        },
        starts: StartBlocks {
            book: unsigned(r.book_start_block, "book_start_block")?,
            router: start(r.router_start_block, "router_start_block")?,
            broker_factory: start(r.broker_factory_start_block, "broker_factory_start_block")?,
            flip_factory: start(r.flip_factory_start_block, "flip_factory_start_block")?,
        },
    }))
}
