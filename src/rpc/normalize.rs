//! The bytes providers' answers are compared by (SYNC.md 3.5): each read's answer normalized, so that equal chain data
//! gives equal bytes whatever a provider adds (`blockTimestamp`, `removed`) or how it orders logs, then hashed with
//! keccak256 (SYNC.md 3.3 step 3).

use alloy_primitives::{Address, B256, keccak256};

use super::calls::{Header, RpcLog, TxSender};

/// The hash a vote is counted by.
pub fn digest(bytes: &[u8]) -> B256 {
    keccak256(bytes)
}

/// The logs of a set of requests, in the set's order (Q1 to Q4, the parts of a split address list merged): each
/// request as its count of logs (u32), then its logs without `removed` ones, sorted by `(blockNumber, logIndex)`, each
/// as `address 20 | topic count u8 |
/// topics 32 each | data length u32 | data | blockNumber u64 | blockHash 32 | logIndex u32 | transactionHash 32 |
/// transactionIndex u32`. A field that does not fit its width is written saturated: no chain gives one, and a
/// provider that does is outvoted by the others' honest bytes.
pub fn logs(requests: &[Vec<RpcLog>]) -> Vec<u8> {
    let mut out = Vec::new();
    for logs in requests {
        let mut logs: Vec<&RpcLog> = logs.iter().filter(|log| !log.removed).collect();
        logs.sort_by_key(|log| (log.block_number, log.log_index));
        out.extend_from_slice(&u32::try_from(logs.len()).unwrap_or(u32::MAX).to_be_bytes());
        for log in logs {
            push_log(&mut out, log);
        }
    }
    out
}

/// One log: `address 20 | topic count u8 | topics 32 each | data length u32 | data | blockNumber u64 | blockHash 32 |
/// logIndex u32 | transactionHash 32 | transactionIndex u32`.
fn push_log(out: &mut Vec<u8>, log: &RpcLog) {
    out.extend_from_slice(log.address.as_slice());
    out.push(u8::try_from(log.topics.len()).unwrap_or(u8::MAX));
    for topic in &log.topics {
        out.extend_from_slice(topic.as_slice());
    }
    out.extend_from_slice(
        &u32::try_from(log.data.len())
            .unwrap_or(u32::MAX)
            .to_be_bytes(),
    );
    out.extend_from_slice(&log.data);
    out.extend_from_slice(&log.block_number.to::<u64>().to_be_bytes());
    out.extend_from_slice(log.block_hash.as_slice());
    out.extend_from_slice(&narrow(log.log_index.to::<u64>()).to_be_bytes());
    out.extend_from_slice(log.transaction_hash.as_slice());
    out.extend_from_slice(&narrow(log.transaction_index.to::<u64>()).to_be_bytes());
}

/// A block header's row: `number u64 | hash 32 | parentHash 32 | timestamp u64`.
fn push_header(out: &mut Vec<u8>, header: &Header) {
    out.extend_from_slice(&header.number.to::<u64>().to_be_bytes());
    out.extend_from_slice(header.hash.as_slice());
    out.extend_from_slice(header.parent_hash.as_slice());
    out.extend_from_slice(&header.timestamp.to::<u64>().to_be_bytes());
}

/// One block fetched on its own (SYNC.md 3.5, 10.4): its header; its log count `u32`, then its logs without `removed`
/// ones, deduplicated by `(blockHash, logIndex)` and sorted by `logIndex`, each as a log of [`logs`]; its sender count
/// `u32`, then its senders sorted by transaction hash, each `hash 32 | from 20`.
pub fn block(
    header: &Header,
    logs: &[RpcLog],
    senders: &std::collections::BTreeMap<B256, Address>,
) -> Vec<u8> {
    let mut out = Vec::new();
    push_header(&mut out, header);
    let unique: std::collections::BTreeMap<(u64, B256), &RpcLog> = logs
        .iter()
        .filter(|log| !log.removed)
        .map(|log| ((log.log_index.to::<u64>(), log.block_hash), log))
        .collect();
    out.extend_from_slice(
        &u32::try_from(unique.len())
            .unwrap_or(u32::MAX)
            .to_be_bytes(),
    );
    for log in unique.values() {
        push_log(&mut out, log);
    }
    out.extend_from_slice(
        &u32::try_from(senders.len())
            .unwrap_or(u32::MAX)
            .to_be_bytes(),
    );
    for (hash, from) in senders {
        out.extend_from_slice(hash.as_slice());
        out.extend_from_slice(from.as_slice());
    }
    out
}

/// The headers of several blocks (SYNC.md 3.5, 10.5): each block's header row, in ascending block order.
pub fn header_rows(headers: &[Header]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut sorted: Vec<&Header> = headers.iter().collect();
    sorted.sort_by_key(|header| header.number);
    for header in sorted {
        push_header(&mut out, header);
    }
    out
}

fn narrow(value: u64) -> u32 {
    u32::try_from(value).unwrap_or(u32::MAX)
}

/// A block header: `number u64 | hash 32 | parentHash 32 | timestamp u64`; headers of several blocks one after
/// another, a block the provider lacks as one zero byte.
pub fn headers(headers: &[Option<Header>]) -> Vec<u8> {
    let mut out = Vec::new();
    for header in headers {
        match header {
            Some(header) => {
                out.push(1);
                out.extend_from_slice(&header.number.to::<u64>().to_be_bytes());
                out.extend_from_slice(header.hash.as_slice());
                out.extend_from_slice(header.parent_hash.as_slice());
                out.extend_from_slice(&header.timestamp.to::<u64>().to_be_bytes());
            }
            None => out.push(0),
        }
    }
    out
}

/// Transaction senders: `hash 32 | from 20` each, a transaction the provider lacks as one zero byte.
pub fn senders(senders: &[Option<TxSender>]) -> Vec<u8> {
    let mut out = Vec::new();
    for sender in senders {
        match sender {
            Some(sender) => {
                out.push(1);
                out.extend_from_slice(sender.hash.as_slice());
                out.extend_from_slice(sender.from.as_slice());
            }
            None => out.push(0),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_primitives::{Bytes, U64};

    fn log(block: u64, index: u64, removed: bool, time: Option<u64>) -> RpcLog {
        RpcLog {
            address: Address::repeat_byte(1),
            topics: vec![B256::repeat_byte(2)],
            data: Bytes::from(vec![3, 4]),
            block_number: U64::from(block),
            block_hash: B256::repeat_byte(5),
            log_index: U64::from(index),
            transaction_hash: B256::repeat_byte(6),
            transaction_index: U64::from(0),
            removed,
            block_timestamp: time.map(U64::from),
        }
    }

    /// Spec: SYNC 3.5 (logs sorted by block and index, removed ones dropped, provider-added fields not compared)
    #[test]
    fn logs_compare_by_chain_data_only() {
        let one = vec![vec![log(7, 1, false, Some(100)), log(7, 0, false, None)]];
        let other = vec![vec![
            log(7, 0, false, Some(999)),
            log(7, 1, false, None),
            log(7, 2, true, None),
        ]];
        assert_eq!(digest(&logs(&one)), digest(&logs(&other)));
        let shifted = vec![vec![log(7, 0, false, None), log(8, 1, false, None)]];
        assert_ne!(digest(&logs(&one)), digest(&logs(&shifted)));
        // a log of Q2 is not a log of Q3: the requests stay apart
        let split = vec![vec![log(7, 0, false, None)], vec![log(7, 1, false, None)]];
        assert_ne!(digest(&logs(&one)), digest(&logs(&split)));
        assert_eq!(
            logs(&[vec![log(7, 0, false, None)]]).len(),
            4 + 20 + 1 + 32 + 4 + 2 + 8 + 32 + 4 + 32 + 4
        );
    }
}
