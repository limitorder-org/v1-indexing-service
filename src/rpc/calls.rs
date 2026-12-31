//! The typed reads of SYNC.md 2.3, 2.4, 5.1 and 5.3 over one provider: logs by range or by block hash (EIP-234),
//! block headers, transaction senders and `eth_call` at a block pinned by its hash (EIP-1898).

use alloy_primitives::{Address, B256, Bytes, U64};
use serde::Deserialize;
use serde_json::{Value, json};

use super::provider::{Provider, RpcError};
use super::transport::RpcTransport;

/// `eth_blockNumber`.
const BLOCK_NUMBER: &str = "eth_blockNumber";
/// `eth_call`.
const CALL: &str = "eth_call";
/// `eth_chainId`.
const CHAIN_ID: &str = "eth_chainId";
/// `eth_getBlockByNumber`.
const GET_BLOCK_BY_NUMBER: &str = "eth_getBlockByNumber";
/// `eth_getCode`.
const GET_CODE: &str = "eth_getCode";
/// `eth_getLogs`.
const GET_LOGS: &str = "eth_getLogs";
/// `eth_getTransactionByHash`.
const GET_TRANSACTION_BY_HASH: &str = "eth_getTransactionByHash";
/// `eth_getTransactionReceipt`.
const GET_TRANSACTION_RECEIPT: &str = "eth_getTransactionReceipt";

/// Every method this module's calls make over HTTP, each a constant above that every call names: each provider's
/// `olobook_rpc_requests_total{method}` is exported at 0 for these from the deployment's start (SYNC.md 9).
pub(crate) const METHODS: [&str; 8] = [
    BLOCK_NUMBER,
    CALL,
    CHAIN_ID,
    GET_BLOCK_BY_NUMBER,
    GET_CODE,
    GET_LOGS,
    GET_TRANSACTION_BY_HASH,
    GET_TRANSACTION_RECEIPT,
];

/// The blocks a log request covers: a range of final blocks by number, or one tail block by its hash (SYNC.md 2.3).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogBlocks {
    /// `fromBlock` to `toBlock`, inclusive.
    Range(u64, u64),
    /// `blockHash` (EIP-234).
    Hash(B256),
}

/// One `eth_getLogs` filter (EVENTS.md 2; SYNC.md 2.3): an address list (empty: any address) and topic positions
/// (`None`: any topic; `Some`: one of these).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogFilter {
    /// The emitters; empty matches any.
    pub addresses: Vec<Address>,
    /// Topic 0, 1, ...
    pub topics: Vec<Option<Vec<B256>>>,
}

impl LogFilter {
    /// Whether a log of `topics` matches the filter's, as `eth_getLogs` matches them: by position, a log with fewer
    /// topics than the filter has positions matching none.
    pub fn matches(&self, topics: &[B256]) -> bool {
        self.topics.len() <= topics.len()
            && (self.topics.iter().zip(topics))
                .all(|(wanted, topic)| wanted.as_ref().is_none_or(|any| any.contains(topic)))
    }
}

/// A log as the RPC returns it.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RpcLog {
    /// The emitter.
    pub address: Address,
    /// Its topics.
    pub topics: Vec<B256>,
    /// Its data.
    pub data: Bytes,
    /// Its block.
    pub block_number: U64,
    /// Its block's hash.
    pub block_hash: B256,
    /// Its index in the block.
    pub log_index: U64,
    /// Its transaction.
    pub transaction_hash: B256,
    /// Its transaction's index in the block.
    pub transaction_index: U64,
    /// Set by a provider for a log of a block it has dropped (SYNC.md 3.5: dropped before agreement).
    #[serde(default)]
    pub removed: bool,
    /// The block's time, when the provider adds it.
    #[serde(default)]
    pub block_timestamp: Option<U64>,
}

/// A block header's fields this service reads (SYNC.md 3.5: number, hash, parent hash, timestamp).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Header {
    /// Its number.
    pub number: U64,
    /// Its hash.
    pub hash: B256,
    /// Its parent's hash.
    pub parent_hash: B256,
    /// Its time, unix seconds.
    pub timestamp: U64,
}

/// A transaction's sender, with the block it was found in (SYNC.md 2.3: a tail answer's block hash is checked).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TxSender {
    /// The transaction.
    pub hash: B256,
    /// Its `from`.
    pub from: Address,
    /// Its block's hash.
    pub block_hash: Option<B256>,
}

/// A transaction's receipt as SYNC.md 10.4 step 3 reads it: its sender, its block, and every log of the transaction.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Receipt {
    /// The transaction.
    pub transaction_hash: B256,
    /// Its sender.
    pub from: Address,
    /// Its block's hash.
    pub block_hash: B256,
    /// Its block's number.
    pub block_number: U64,
    /// Every log it emitted.
    pub logs: Vec<RpcLog>,
}

/// A block named by a tag or a number, for a header.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BlockTag {
    /// A number.
    Number(u64),
    /// `latest`.
    Latest,
    /// `finalized`.
    Finalized,
    /// `safe`.
    Safe,
}

impl BlockTag {
    fn param(self) -> Value {
        match self {
            BlockTag::Number(n) => Value::String(format!("{n:#x}")),
            BlockTag::Latest => Value::String("latest".to_owned()),
            BlockTag::Finalized => Value::String("finalized".to_owned()),
            BlockTag::Safe => Value::String("safe".to_owned()),
        }
    }
}

/// The JSON of one log request.
pub fn log_params(blocks: LogBlocks, filter: &LogFilter) -> Value {
    let mut object = serde_json::Map::new();
    match blocks {
        LogBlocks::Range(from, to) => {
            object.insert("fromBlock".to_owned(), json!(format!("{from:#x}")));
            object.insert("toBlock".to_owned(), json!(format!("{to:#x}")));
        }
        LogBlocks::Hash(hash) => {
            object.insert("blockHash".to_owned(), json!(hash));
        }
    }
    if !filter.addresses.is_empty() {
        object.insert("address".to_owned(), json!(filter.addresses));
    }
    let topics: Vec<Value> = filter
        .topics
        .iter()
        .map(|position| position.as_ref().map_or(Value::Null, |set| json!(set)))
        .collect();
    object.insert("topics".to_owned(), Value::Array(topics));
    Value::Array(vec![Value::Object(object)])
}

/// `eth_getBlockByNumber(block, false)` as a call of a batch (SYNC.md 2.5, Batches).
pub fn header_call(block: BlockTag) -> (&'static str, Value) {
    (GET_BLOCK_BY_NUMBER, json!([block.param(), false]))
}

/// `eth_getLogs` as a call of a batch.
pub fn logs_call(blocks: LogBlocks, filter: &LogFilter) -> (&'static str, Value) {
    (GET_LOGS, log_params(blocks, filter))
}

/// `eth_getTransactionReceipt` as a call of a batch.
pub fn receipt_call(transaction: B256) -> (&'static str, Value) {
    (GET_TRANSACTION_RECEIPT, json!([transaction]))
}

/// The block that `hash` names, which must be canonical (EIP-1898, SYNC.md 3.3).
fn at_hash(hash: B256) -> Value {
    json!({ "blockHash": hash, "requireCanonical": true })
}

/// `eth_getCode` of `address` at the block `hash` names, as a call of a batch.
pub fn code_call(address: Address, hash: B256) -> (&'static str, Value) {
    (GET_CODE, json!([address, at_hash(hash)]))
}

/// `eth_call` of `data` to `to` at the block `hash` names, as a call of a batch.
pub fn contract_call(to: Address, data: &Bytes, hash: B256) -> (&'static str, Value) {
    (CALL, json!([{ "to": to, "data": data }, at_hash(hash)]))
}

impl<T: RpcTransport> Provider<T> {
    /// `eth_getLogs`.
    pub async fn logs(
        &self,
        blocks: LogBlocks,
        filter: &LogFilter,
    ) -> Result<Vec<RpcLog>, RpcError> {
        self.call(GET_LOGS, log_params(blocks, filter)).await
    }

    /// `eth_getBlockByNumber(n, false)`; none when the provider has no such block.
    pub async fn header(&self, block: BlockTag) -> Result<Option<Header>, RpcError> {
        self.call(GET_BLOCK_BY_NUMBER, json!([block.param(), false]))
            .await
    }

    /// `eth_blockNumber`.
    pub async fn block_number(&self) -> Result<u64, RpcError> {
        let number: U64 = self.call(BLOCK_NUMBER, json!([])).await?;
        Ok(number.to())
    }

    /// `eth_chainId`.
    pub async fn chain_id(&self) -> Result<u64, RpcError> {
        let id: U64 = self.call(CHAIN_ID, json!([])).await?;
        Ok(id.to())
    }

    /// `eth_getTransactionByHash` for each of `hashes`, in one batch; none for a transaction the provider lacks.
    pub async fn senders(&self, hashes: &[B256]) -> Result<Vec<Option<TxSender>>, RpcError> {
        let calls: Vec<(&str, Value)> = hashes
            .iter()
            .map(|hash| (GET_TRANSACTION_BY_HASH, json!([hash])))
            .collect();
        self.batch(&calls)
            .await?
            .into_iter()
            .map(|answer| {
                serde_json::from_value(answer?).map_err(|error| RpcError::Decode(error.to_string()))
            })
            .collect()
    }

    /// `eth_call` of `data` to `to` at the block `block_hash` names, which must be canonical (EIP-1898, SYNC.md 3.3).
    pub async fn call_at(
        &self,
        to: Address,
        data: &Bytes,
        block_hash: B256,
    ) -> Result<Bytes, RpcError> {
        let (method, params) = contract_call(to, data, block_hash);
        self.call(method, params).await
    }

    /// [`Self::call_at`] with the call's `gas` named, so that every provider runs it with the same, and at most `most`
    /// bytes of the response read: none for a longer one (SYNC.md 5.3).
    pub async fn call_at_with_gas(
        &self,
        to: Address,
        data: &Bytes,
        block_hash: B256,
        gas: u64,
        most: usize,
    ) -> Result<Option<Bytes>, RpcError> {
        let call = json!({ "to": to, "data": data, "gas": format!("{gas:#x}") });
        self.call_up_to(CALL, json!([call, at_hash(block_hash)]), most)
            .await
    }
}
