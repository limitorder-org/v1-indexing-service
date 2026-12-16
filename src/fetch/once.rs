//! The one-time reads of a deployment's first start (SYNC.md 2.4), each agreed: the book's deployer, the `from` of the
//! transaction of the book's first log at its start block (the constructor's `FeeRecipientSet`), and the start
//! block's parent, the cursor a first start rests on. A first log that is not the constructor's is refused (SYNC.md 7.1). The chain id check is the pool's (`Pool::check_chain_id`).

use alloy_primitives::{Address, B256};
use olobook_core::protocol::topics;

use super::range::RangeError;
use super::reads;
use crate::rpc::agree::Pool;
use crate::rpc::{LogBlocks, LogFilter, RpcTransport};

/// Why a one-time read failed.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum OnceError {
    /// A read failed or did not agree.
    #[error(transparent)]
    Read(#[from] RangeError),
    /// The book's first log at the configured start block is not its constructor's `FeeRecipientSet`, or there is
    /// none: the block is not the book's deployment block (SYNC.md 7.1; CONFIG.md 3.4).
    #[error("block {block} is not the book's deployment block: its first book log is {found}")]
    NotDeploymentBlock {
        /// The configured start block.
        block: u64,
        /// The first log's first topic, or that there is none.
        found: String,
    },
}

/// The book's deployer (SYNC.md 2.4): the sender of the transaction of the book's first log at `book_start`, which
/// must be the constructor's `FeeRecipientSet` (SYNC.md 7.1).
pub async fn deployer<T: RpcTransport>(
    pool: &Pool<T>,
    book: Address,
    book_start: u64,
) -> Result<Address, OnceError> {
    let filter = LogFilter {
        addresses: vec![book],
        topics: Vec::new(),
    };
    let agreed = reads::logs(
        pool,
        &format!("the book's logs at block {book_start}"),
        LogBlocks::Range(book_start, book_start),
        &[filter],
    )
    .await
    .map_err(RangeError::from)?;
    let first = agreed
        .value
        .into_iter()
        .flatten()
        .filter(|log| !log.removed)
        .min_by_key(|log| log.log_index);
    let not_deployment = |found: String| OnceError::NotDeploymentBlock {
        block: book_start,
        found,
    };
    let first = first.ok_or_else(|| not_deployment("none".to_owned()))?;
    match first.topics.first() {
        Some(topic) if *topic == topics::FEE_RECIPIENT_SET => {}
        Some(topic) => return Err(not_deployment(format!("of topic {topic:#x}"))),
        None => return Err(not_deployment("an anonymous log".to_owned())),
    }
    let senders = reads::senders(pool, &[first.transaction_hash], book_start)
        .await
        .map_err(RangeError::from)?;
    senders
        .get(&first.transaction_hash)
        .map(|sender| sender.from)
        .ok_or_else(|| {
            RangeError::Inconsistent(format!("no transaction {}", first.transaction_hash)).into()
        })
}

/// The start block's parent (SYNC.md 2.4): its number, hash and time.
pub async fn start_parent<T: RpcTransport>(
    pool: &Pool<T>,
    book_start: u64,
) -> Result<(u64, B256, u64), RangeError> {
    let number = book_start.saturating_sub(1);
    let header = reads::header(pool, number)
        .await?
        .ok_or_else(|| RangeError::Inconsistent(format!("no header of block {number}")))?;
    Ok((number, header.hash, header.timestamp.to()))
}
