//! A range's agreed reads (SYNC.md 2.3, 3.3, 3.5): logs of a set of requests over a block range or one block by its
//! hash, headers, and transaction senders, each agreed across the deployment's providers. One block whose logs a
//! provider refuses as too big is read from it by the block's receipts (2.3, "A block refused as too big").

use alloy_primitives::{Address, B256};
use std::collections::BTreeMap;

use super::plan;
use super::whole;
use crate::rpc::agree::{AgreeError, Agreed, Pool, Read};
use crate::rpc::classify::{Attempt, with_retries};
use crate::rpc::normalize;
use crate::rpc::{
    BlockTag, Header, LogBlocks, LogFilter, Provider, RpcLog, RpcTransport, TxSender,
};

/// SYNC.md 2.3: a JSON-RPC batch holds up to 100 sender reads.
const SENDER_BATCH: usize = 100;

/// The logs of `requests` over `blocks`, agreed as one read (SYNC.md 3.5: each request's logs, a request whose
/// address list is split sent as several and merged). Every agreeing answer is returned: a log's time is used only
/// when they all give the same one (SYNC.md 2.3).
pub async fn logs<T: RpcTransport>(
    pool: &Pool<T>,
    read: &str,
    blocks: LogBlocks,
    requests: &[LogFilter],
) -> Result<Agreed<Vec<Vec<RpcLog>>>, AgreeError> {
    // a range by its lowest block; a block by its hash, which a provider that lacks it fails rather than answers otherwise
    let read = match blocks {
        LogBlocks::Range(from, _) => Read::at(read, from),
        LogBlocks::Hash(_) => Read::finalized(read),
    };
    pool.agree(read, |provider| {
        let requests = requests.to_vec();
        Box::pin(async move {
            let answer = match (by_requests(provider, blocks, &requests).await, blocks) {
                (Err(Attempt::Split { .. }), LogBlocks::Range(from, to)) if from == to => {
                    whole::read(provider, (from, None), &|| ())
                        .await?
                        .answers(&requests)
                }
                (answer, _) => answer?,
            };
            let bytes = normalize::logs(&answer);
            Ok((answer, bytes))
        })
    })
    .await
}

/// One provider's logs of each of `requests` over `blocks`, the parts of a split address list merged (SYNC.md 2.3).
async fn by_requests<T: RpcTransport>(
    provider: &Provider<T>,
    blocks: LogBlocks,
    requests: &[LogFilter],
) -> Result<Vec<Vec<RpcLog>>, Attempt> {
    let mut answer = Vec::with_capacity(requests.len());
    for request in requests {
        let mut logs = Vec::new();
        for part in plan::parts(request) {
            logs.extend(with_retries("eth_getLogs", || provider.logs(blocks, &part)).await?);
        }
        answer.push(logs);
    }
    Ok(answer)
}

/// The agreed header of block `number`, none when the agreeing providers lack it.
pub async fn header<T: RpcTransport>(
    pool: &Pool<T>,
    number: u64,
) -> Result<Option<Header>, AgreeError> {
    let read = format!("the header of block {number}");
    let agreed = pool
        .agree(Read::at(&read, number), |provider| {
            Box::pin(async move {
                let header = with_retries("eth_getBlockByNumber", || {
                    provider.header(BlockTag::Number(number))
                })
                .await?;
                let bytes = normalize::headers(&[header]);
                Ok((header, bytes))
            })
        })
        .await?;
    Ok(agreed.value)
}

/// The agreed senders of `hashes`, in batches of up to 100 (SYNC.md 2.3), of transactions in blocks from `lowest` on
/// (3.3 step 5). A transaction the agreeing providers lack is absent from the map.
pub async fn senders<T: RpcTransport>(
    pool: &Pool<T>,
    hashes: &[B256],
    lowest: u64,
) -> Result<BTreeMap<B256, TxSender>, AgreeError> {
    let mut found = BTreeMap::new();
    for chunk in hashes.chunks(SENDER_BATCH) {
        let chunk = chunk.to_vec();
        let read = format!("the senders of {} transactions", chunk.len());
        let agreed = pool
            .agree(Read::at(&read, lowest), |provider| {
                let chunk = chunk.clone();
                Box::pin(async move {
                    let answer =
                        with_retries("eth_getTransactionByHash", || provider.senders(&chunk))
                            .await?;
                    // a transaction under another hash than asked is no answer for it
                    let answer: Vec<Option<TxSender>> = chunk
                        .iter()
                        .zip(answer)
                        .map(|(hash, sender)| sender.filter(|sender| sender.hash == *hash))
                        .collect();
                    let bytes = normalize::senders(&answer);
                    Ok((answer, bytes))
                })
            })
            .await?;
        for sender in agreed.value.into_iter().flatten() {
            found.insert(sender.hash, sender);
        }
    }
    Ok(found)
}

/// The senders' `from` alone.
pub fn froms(senders: &BTreeMap<B256, TxSender>) -> BTreeMap<B256, Address> {
    senders
        .iter()
        .map(|(hash, sender)| (*hash, sender.from))
        .collect()
}
