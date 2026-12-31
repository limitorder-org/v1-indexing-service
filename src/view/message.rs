//! The stream's messages (API.md 4.3), as JSON with the encodings of API.md 1.2: addresses lowercase `0x` + 40 hex,
//! hashes `0x` + 64 hex, numbers below 2^53 as JSON numbers, fields camelCase and never omitted.

use alloy_primitives::{Address, B256};
use olobook_core::protocol::events::RawLog;
use olobook_core::protocol::ids::TokenId;
use olobook_core::state::{FlipFactory, Sources, TokenMetadata};
use serde::{Deserialize, Serialize, Serializer};
use std::collections::BTreeMap;

/// A lowercase `0x` address (API.md 1.2).
pub(crate) fn lower_address<S: Serializer>(
    value: &Address,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&format!("{value:#x}"))
}

/// A lowercase `0x` hash (API.md 1.2).
pub(crate) fn lower_hash<S: Serializer>(value: &B256, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&format!("{value:#x}"))
}

fn lower_hash_option<S: Serializer>(
    value: &Option<B256>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match value {
        Some(hash) => lower_hash(hash, serializer),
        None => serializer.serialize_none(),
    }
}

fn lower_hashes<S: Serializer>(values: &[B256], serializer: S) -> Result<S::Ok, S::Error> {
    serializer.collect_seq(values.iter().map(|hash| format!("{hash:#x}")))
}

fn hex_bytes<S: Serializer>(value: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&format!("0x{}", alloy_primitives::hex::encode(value)))
}

fn sender_map<S: Serializer>(
    value: &BTreeMap<B256, Address>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.collect_map(
        value
            .iter()
            .map(|(tx, from)| (format!("{tx:#x}"), format!("{from:#x}"))),
    )
}

/// A `Log` of a block message: the RPC's fields (API.md 4.3).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MessageLog {
    /// The emitter.
    #[serde(serialize_with = "lower_address")]
    pub address: Address,
    /// Its topics.
    #[serde(serialize_with = "lower_hashes")]
    pub topics: Vec<B256>,
    /// Its data.
    #[serde(serialize_with = "hex_bytes")]
    pub data: Vec<u8>,
    /// Its index in the block.
    pub log_index: u32,
    /// Its transaction.
    #[serde(serialize_with = "lower_hash")]
    pub tx_hash: B256,
    /// Its transaction's index.
    pub tx_index: u32,
}

impl From<&RawLog> for MessageLog {
    fn from(log: &RawLog) -> Self {
        Self {
            address: log.address,
            topics: log.topics.clone(),
            data: log.data.clone(),
            log_index: log.log_index,
            tx_hash: log.tx_hash,
            tx_index: log.tx_index,
        }
    }
}

/// A token whose record the block changed, with its metadata as the writer has it: one the block registered, or one
/// whose metadata was read since (SYNC.md 5.3; API.md 4.3 `tokens`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MessageToken {
    /// Its id.
    pub token_id: u32,
    /// Its address.
    #[serde(serialize_with = "lower_address")]
    pub address: Address,
    /// `symbol()`, null when unreadable or not read yet.
    pub symbol: Option<String>,
    /// `name()`, null when unreadable or not read yet.
    pub name: Option<String>,
    /// `decimals()`, null when unreadable or not read yet.
    pub decimals: Option<u8>,
    /// The block they were read at; null until they are.
    pub metadata_block: Option<u64>,
}

impl MessageToken {
    /// Token `token_id` at `address`, with `metadata` as the state holds it: block 0 while it is not read.
    pub fn new(token_id: TokenId, address: Address, metadata: &TokenMetadata) -> Self {
        Self {
            token_id: token_id.0,
            address,
            symbol: metadata.symbol.clone(),
            name: metadata.name.clone(),
            decimals: metadata.decimals,
            metadata_block: (metadata.block != 0).then_some(metadata.block),
        }
    }

    /// Its metadata as the state holds it.
    pub fn metadata(&self) -> TokenMetadata {
        TokenMetadata {
            symbol: self.symbol.clone(),
            name: self.name.clone(),
            decimals: self.decimals,
            block: self.metadata_block.unwrap_or(0),
        }
    }
}

/// The routers and factories a state lists, each list in its order, the current one last (API.md 4.3 `sources`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MessageSources {
    /// The routers.
    pub routers: Vec<Address>,
    /// The BrokerFactories.
    pub broker_factories: Vec<Address>,
    /// The FlipStrategyFactories.
    pub flip_factories: Vec<MessageFlipFactory>,
}

/// A FlipStrategyFactory of [`MessageSources`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MessageFlipFactory {
    /// Its address.
    pub address: Address,
    /// The BrokerFactory whose clones it serves.
    pub broker_factory: Address,
}

impl From<&Sources> for MessageSources {
    fn from(sources: &Sources) -> Self {
        let factory = |factory: &FlipFactory| MessageFlipFactory {
            address: factory.address,
            broker_factory: factory.broker_factory,
        };
        Self {
            routers: sources.routers.clone(),
            broker_factories: sources.broker_factories.clone(),
            flip_factories: sources.flip_factories.iter().map(factory).collect(),
        }
    }
}

impl From<&MessageSources> for Sources {
    fn from(sources: &MessageSources) -> Self {
        let factory = |factory: &MessageFlipFactory| FlipFactory {
            address: factory.address,
            broker_factory: factory.broker_factory,
        };
        Self {
            routers: sources.routers.clone(),
            broker_factories: sources.broker_factories.clone(),
            flip_factories: sources.flip_factories.iter().map(factory).collect(),
        }
    }
}

/// A `block` message (API.md 4.3): an applied block with every log applied in it, its senders, its tokens and the
/// state hashes after it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BlockMessage {
    /// Always `"block"`.
    #[serde(rename = "type")]
    pub kind: &'static str,
    /// The block number.
    pub number: u64,
    /// Its hash.
    #[serde(serialize_with = "lower_hash")]
    pub hash: B256,
    /// Its time.
    pub time: u64,
    /// Its parent's hash; null for a final block whose header was not read (SYNC.md 6.3).
    #[serde(serialize_with = "lower_hash_option")]
    pub parent_hash: Option<B256>,
    /// Whether it is at or below the finalized block when published.
    pub finalized: bool,
    /// Its logs, every source, in position order.
    pub logs: Vec<MessageLog>,
    /// The senders read for it.
    #[serde(serialize_with = "sender_map")]
    pub senders: BTreeMap<B256, Address>,
    /// The tokens whose records it changed.
    pub tokens: Vec<MessageToken>,
    /// The routers and factories it sets, whole; null in a block that does not change them (SYNC.md 7.9).
    pub sources: Option<MessageSources>,
    /// The book hash after it (STATE.md 9.1).
    #[serde(serialize_with = "lower_hash")]
    pub book_hash: B256,
    /// The full hash after it.
    #[serde(serialize_with = "lower_hash")]
    pub full_hash: B256,
}

/// A `rollback` message (API.md 4.3).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RollbackMessage {
    /// Always `"rollback"`.
    #[serde(rename = "type")]
    pub kind: &'static str,
    /// The block rolled back to.
    pub to_block: u64,
    /// Its hash.
    #[serde(serialize_with = "lower_hash")]
    pub to_hash: B256,
}

/// A `finalized` message (API.md 4.3).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct FinalizedMessage {
    /// Always `"finalized"`.
    #[serde(rename = "type")]
    pub kind: &'static str,
    /// The finalized block.
    pub block: u64,
    /// Its hash.
    #[serde(serialize_with = "lower_hash")]
    pub hash: B256,
}
