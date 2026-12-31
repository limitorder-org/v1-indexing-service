//! The stream's messages as a follower reads them (API.md 4.3; SYNC.md 7.5): each text frame parsed back into the
//! message it carries, a `block` message into the same `BlockMessage` the writer published.

use alloy_primitives::{Address, B256, Bytes};
use serde::Deserialize;
use std::collections::BTreeMap;

use super::message::{BlockMessage, MessageLog, MessageSources, MessageToken};
use crate::api::meta::status_name;
use crate::store::cursor::CursorStatus;

/// A message of the stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Incoming {
    /// The stream's first frame without a resume.
    Hello {
        /// The writer's generation.
        generation: i64,
    },
    /// An applied block.
    Block(Box<BlockMessage>),
    /// Undo every block above `to_block`.
    Rollback {
        /// The fork point.
        to_block: u64,
        /// Its hash.
        to_hash: B256,
    },
    /// The finalized block moved.
    Finalized {
        /// The block.
        block: u64,
        /// Its hash.
        hash: B256,
    },
    /// Every 10 s without another message.
    Heartbeat {
        /// The writer's head.
        chain_head: u64,
        /// Its synced block.
        synced_block: u64,
        /// Its status; none for one this service does not know (API.md 1.8).
        status: Option<CursorStatus>,
    },
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireLog {
    address: Address,
    topics: Vec<B256>,
    data: Bytes,
    log_index: u32,
    tx_hash: B256,
    tx_index: u32,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireToken {
    token_id: u32,
    address: Address,
    symbol: Option<String>,
    name: Option<String>,
    decimals: Option<u8>,
    metadata_block: Option<u64>,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
enum Wire {
    #[serde(rename = "hello")]
    Hello { generation: i64 },
    #[serde(rename = "block", rename_all = "camelCase")]
    Block {
        number: u64,
        hash: B256,
        time: u64,
        parent_hash: Option<B256>,
        finalized: bool,
        logs: Vec<WireLog>,
        senders: BTreeMap<B256, Address>,
        tokens: Vec<WireToken>,
        sources: Option<Box<MessageSources>>,
        book_hash: B256,
        full_hash: B256,
    },
    #[serde(rename = "rollback", rename_all = "camelCase")]
    Rollback { to_block: u64, to_hash: B256 },
    #[serde(rename = "finalized")]
    Finalized { block: u64, hash: B256 },
    #[serde(rename = "heartbeat", rename_all = "camelCase")]
    Heartbeat {
        chain_head: u64,
        synced_block: u64,
        status: String,
    },
}

/// The status a name of SCHEMA.md 1.3 names (API.md 4.3 `heartbeat`); none for any other.
fn status_named(name: &str) -> Option<CursorStatus> {
    [
        CursorStatus::Backfill,
        CursorStatus::Live,
        CursorStatus::Paused,
        CursorStatus::Resyncing,
    ]
    .into_iter()
    .find(|status| status_name(*status) == name)
}

/// The message a text frame carries; none for a message this service does not know (API.md 1.8: clients accept
/// unknown values, so a newer writer's extra message is skipped).
pub fn parse(text: &str) -> Result<Option<Incoming>, serde_json::Error> {
    let value: serde_json::Value = serde_json::from_str(text)?;
    let known = matches!(
        value.get("type").and_then(serde_json::Value::as_str),
        Some("hello" | "block" | "rollback" | "finalized" | "heartbeat")
    );
    if !known {
        return Ok(None);
    }
    Ok(Some(match serde_json::from_value::<Wire>(value)? {
        Wire::Hello { generation } => Incoming::Hello { generation },
        Wire::Block {
            number,
            hash,
            time,
            parent_hash,
            finalized,
            logs,
            senders,
            tokens,
            sources,
            book_hash,
            full_hash,
        } => Incoming::Block(Box::new(BlockMessage {
            kind: "block",
            number,
            hash,
            time,
            parent_hash,
            finalized,
            logs: logs
                .into_iter()
                .map(|log| MessageLog {
                    address: log.address,
                    topics: log.topics,
                    data: log.data.to_vec(),
                    log_index: log.log_index,
                    tx_hash: log.tx_hash,
                    tx_index: log.tx_index,
                })
                .collect(),
            senders,
            tokens: tokens
                .into_iter()
                .map(|token| MessageToken {
                    token_id: token.token_id,
                    address: token.address,
                    symbol: token.symbol,
                    name: token.name,
                    decimals: token.decimals,
                    metadata_block: token.metadata_block,
                })
                .collect(),
            sources: sources.map(|sources| *sources),
            book_hash,
            full_hash,
        })),
        Wire::Rollback { to_block, to_hash } => Incoming::Rollback { to_block, to_hash },
        Wire::Finalized { block, hash } => Incoming::Finalized { block, hash },
        Wire::Heartbeat {
            chain_head,
            synced_block,
            status,
        } => Incoming::Heartbeat {
            chain_head,
            synced_block,
            status: status_named(&status),
        },
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::view::MessageFlipFactory;
    use olobook_core::protocol::ids::TokenId;
    use olobook_core::state::TokenMetadata;

    /// Spec: API 4.3 (the messages and their fields; a `block` message as the writer published it), 1.8 (an unknown
    /// type is skipped)
    #[test]
    fn a_published_block_message_parses_back_to_itself() {
        let message = BlockMessage {
            kind: "block",
            number: 7,
            hash: B256::repeat_byte(1),
            time: 1_800_000_000,
            parent_hash: None,
            finalized: true,
            logs: vec![MessageLog {
                address: Address::repeat_byte(2),
                topics: vec![B256::repeat_byte(3)],
                data: vec![0xab, 0xcd],
                log_index: 4,
                tx_hash: B256::repeat_byte(5),
                tx_index: 0,
            }],
            senders: BTreeMap::from([(B256::repeat_byte(5), Address::repeat_byte(6))]),
            tokens: vec![MessageToken {
                token_id: 1,
                address: Address::repeat_byte(7),
                symbol: Some("WETH".to_owned()),
                name: None,
                decimals: Some(18),
                metadata_block: Some(7),
            }],
            sources: Some(MessageSources {
                routers: vec![Address::repeat_byte(10), Address::repeat_byte(11)],
                broker_factories: vec![Address::repeat_byte(12)],
                flip_factories: vec![MessageFlipFactory {
                    address: Address::repeat_byte(13),
                    broker_factory: Address::repeat_byte(12),
                }],
            }),
            book_hash: B256::repeat_byte(8),
            full_hash: B256::repeat_byte(9),
        };
        let text = serde_json::to_string(&message).unwrap();
        let hex = |byte: &str| format!("0x{}", byte.repeat(20));
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&text).unwrap()["sources"],
            serde_json::json!({
                "routers": [hex("0a"), hex("0b")],
                "brokerFactories": [hex("0c")],
                "flipFactories": [{ "address": hex("0d"), "brokerFactory": hex("0c") }],
            })
        );
        assert_eq!(
            parse(&text).unwrap(),
            Some(Incoming::Block(Box::new(message)))
        );
        let rollback = r#"{"type":"rollback","toBlock":5,"toHash":"0x0101010101010101010101010101010101010101010101010101010101010101"}"#;
        assert_eq!(
            parse(rollback).unwrap(),
            Some(Incoming::Rollback {
                to_block: 5,
                to_hash: B256::repeat_byte(1)
            })
        );
        assert_eq!(parse(r#"{"type":"news"}"#).unwrap(), None);
    }

    /// Spec: API 4.3 (`tokens`: `metadataBlock` null until the metadata is read, else the block it was read at), SCHEMA
    /// 3.3 (0 in the state until then)
    #[test]
    fn a_token_not_read_yet_has_no_metadata_block() {
        let token = |block| {
            let metadata = TokenMetadata {
                symbol: None,
                name: Some("Token".to_owned()),
                decimals: None,
                block,
            };
            let token = MessageToken::new(TokenId(3), Address::repeat_byte(4), &metadata);
            assert_eq!(token.metadata(), metadata);
            serde_json::to_value(&token).unwrap()
        };
        let mut expected = serde_json::json!({
            "tokenId": 3, "address": Address::repeat_byte(4), "symbol": null, "name": "Token", "decimals": null,
            "metadataBlock": null
        });
        assert_eq!(token(0), expected);
        expected["metadataBlock"] = 7.into();
        assert_eq!(token(7), expected);
    }
}
