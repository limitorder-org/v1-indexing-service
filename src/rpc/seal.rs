//! A pushed header's seal (SYNC.md 10.4, "Pushed headers"): a block's hash is the Keccak-256 of the RLP of its header, so a
//! header whose fields give the hash it states is that block's, every field of it, its `logsBloom` included. The fields
//! are Ethereum's, in the header's order, which Arbitrum Nitro's and the OP Stack's headers have too (Nitro keeps its own
//! values in `extraData`, `mixHash` and `nonce`); a field of a provider's that is none of them is not hashed.

use alloy_primitives::{Address, B64, B256, Bloom, Bytes, U256, keccak256};
use alloy_rlp::Encodable;
use serde::de::DeserializeOwned;
use serde_json::Value;

/// What a pushed header's fields say of the hash it states.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Seal {
    /// They give it: the header is the block's.
    Proven,
    /// Some are missing or do not decode: nothing is known of the hash.
    Lacking,
    /// They give another.
    Broken,
}

/// The seal of `header`, which states `hash`.
pub fn of(header: &Value, hash: B256) -> Seal {
    let Some(payload) = payload(header) else {
        return Seal::Lacking;
    };
    let mut rlp = Vec::new();
    let list = alloy_rlp::Header {
        list: true,
        payload_length: payload.len(),
    };
    list.encode(&mut rlp);
    rlp.extend_from_slice(&payload);
    if keccak256(&rlp) == hash {
        Seal::Proven
    } else {
        Seal::Broken
    }
}

/// One field's encoder.
type Put = fn(&Value, &str, &mut Vec<u8>) -> Option<()>;

/// The fields every header has, in order (`baseFeePerGas` since London, which every configured chain is past).
const FIELDS: [(&str, Put); 16] = [
    ("parentHash", put::<B256>),
    ("sha3Uncles", put::<B256>),
    ("miner", put::<Address>),
    ("stateRoot", put::<B256>),
    ("transactionsRoot", put::<B256>),
    ("receiptsRoot", put::<B256>),
    ("logsBloom", put::<Bloom>),
    ("difficulty", put::<U256>),
    ("number", put::<U256>),
    ("gasLimit", put::<U256>),
    ("gasUsed", put::<U256>),
    ("timestamp", put::<U256>),
    ("extraData", put::<Bytes>),
    ("mixHash", put::<B256>),
    ("nonce", put::<B64>),
    ("baseFeePerGas", put::<U256>),
];

/// The fields later forks add at the end, in order (Shanghai, Cancun, Prague, Amsterdam): a chain has the first of
/// them, up to its fork's.
const ADDED: [(&str, Put); 7] = [
    ("withdrawalsRoot", put::<B256>),
    ("blobGasUsed", put::<U256>),
    ("excessBlobGas", put::<U256>),
    ("parentBeaconBlockRoot", put::<B256>),
    ("requestsHash", put::<B256>),
    ("blockAccessListHash", put::<B256>),
    ("slotNumber", put::<U256>),
];

/// The RLP of the header's fields, one after the other; none when one is missing or does not decode.
fn payload(header: &Value) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    for (name, put) in FIELDS {
        put(header, name, &mut out)?;
    }
    let mut ended = false;
    for (name, put) in ADDED {
        match field(header, name) {
            None => ended = true,
            // one after a missing one: the missing one is a field of this header's too
            Some(_) if ended => return None,
            Some(_) => put(header, name, &mut out)?,
        }
    }
    Some(out)
}

/// The field `name` of `header`, unless it is missing or null (as a node gives a field its chain's headers do not have).
fn field<'h>(header: &'h Value, name: &str) -> Option<&'h Value> {
    header.get(name).filter(|value| !value.is_null())
}

fn put<V: DeserializeOwned + Encodable>(
    header: &Value,
    name: &str,
    out: &mut Vec<u8>,
) -> Option<()> {
    V::deserialize(field(header, name)?).ok()?.encode(out);
    Some(())
}

#[cfg(test)]
#[path = "seal_tests.rs"]
mod tests;
