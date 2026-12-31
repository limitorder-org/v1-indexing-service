//! A stream whose blocks are sealed (SYNC.md 10.4, "Pushed headers"): each block's hash is that of a header of Ethereum's,
//! which a push can then give whole. The header's RLP and bloom are built here, apart from the service's code: its
//! parent, number, time and bloom are the block's, its other fields any.

use alloy_primitives::{Address, B256, Bloom, hex, keccak256};
use serde_json::{Value, json};

use super::fake_chain::StreamBlock;

/// The stream sealed, each block with the header a push gives; `bloom` a block's.
pub(crate) fn sealed(
    stream: &[StreamBlock],
    bloom: impl Fn(&StreamBlock) -> Bloom,
) -> Vec<(StreamBlock, Value)> {
    let mut parent: Option<String> = None;
    (stream.iter().cloned())
        .map(|mut block| {
            if let Some(parent) = parent.take() {
                block.parent_hash = parent;
            }
            let (hash, header) = seal(&block, bloom(&block));
            block.hash = hash;
            parent = Some(block.hash.clone());
            (block, header)
        })
        .collect()
}

/// The bloom of a block's logs.
pub(crate) fn bloom_of(block: &StreamBlock) -> Bloom {
    let mut bloom = Bloom::ZERO;
    for log in &block.logs {
        let emitter: Address = serde_json::from_value(log["address"].clone()).unwrap();
        let topics: Vec<B256> = serde_json::from_value(log["topics"].clone()).unwrap();
        bloom.accrue_raw_log(emitter, &topics);
    }
    bloom
}

fn bytes(value: &str) -> Vec<u8> {
    hex::decode(value).unwrap()
}

/// `n` with no leading zero byte, as RLP has a number.
fn number(n: u64) -> Vec<u8> {
    n.to_be_bytes()
        .into_iter()
        .skip_while(|byte| *byte == 0)
        .collect()
}

/// An RLP item of up to 2^16 bytes, `short` its prefix's base (0x80 a string, 0xc0 a list).
fn item(short: u8, payload: &[u8]) -> Vec<u8> {
    let length = payload.len();
    let mut out = match (short, payload) {
        (0x80, [byte]) if *byte < 0x80 => Vec::new(),
        _ if length < 56 => vec![short + u8::try_from(length).unwrap()],
        _ => {
            let length = number(u64::try_from(length).unwrap());
            let mut prefix = vec![short + 55 + u8::try_from(length.len()).unwrap()];
            prefix.extend(length);
            prefix
        }
    };
    out.extend(payload);
    out
}

/// A block's hash and its header as a push gives it.
fn seal(block: &StreamBlock, bloom: Bloom) -> (String, Value) {
    let word = |byte: u8| B256::repeat_byte(byte).to_vec();
    let fields: [(&str, Vec<u8>, bool); 16] = [
        ("parentHash", bytes(&block.parent_hash), false),
        ("sha3Uncles", word(0x1d), false),
        ("miner", Address::repeat_byte(0xa1).to_vec(), false),
        ("stateRoot", word(0x5a), false),
        ("transactionsRoot", word(0x56), false),
        ("receiptsRoot", word(0x57), false),
        ("logsBloom", bloom.to_vec(), false),
        ("difficulty", number(0), true),
        ("number", number(block.number), true),
        ("gasLimit", number(30_000_000), true),
        ("gasUsed", number(0), true),
        ("timestamp", number(block.time), true),
        ("extraData", Vec::new(), false),
        ("mixHash", word(0x58), false),
        ("nonce", vec![0; 8], false),
        ("baseFeePerGas", number(7), true),
    ];
    let mut payload = Vec::new();
    let mut header = json!({});
    for (name, value, quantity) in fields {
        payload.extend(item(0x80, &value));
        let text = hex::encode(&value);
        header[name] = if quantity {
            let digits = text.trim_start_matches('0');
            json!(format!(
                "0x{}",
                if digits.is_empty() { "0" } else { digits }
            ))
        } else {
            json!(format!("0x{text}"))
        };
    }
    let hash = format!("{:#x}", keccak256(item(0xc0, &payload)));
    header["hash"] = json!(hash);
    (hash, header)
}
