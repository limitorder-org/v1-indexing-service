//! Multicall3's `aggregate3` as a test's provider answers it: its calls out of an `eth_call`'s data, and its result.

use alloy_primitives::{Address, U256, hex};

/// The calls of `data`, `aggregate3((address,bool,bytes)[])` as the service encodes it: each contract and its calldata.
pub(crate) fn calls(data: &str) -> Vec<(Address, Vec<u8>)> {
    let data = hex::decode(data).unwrap();
    // after the selector: the array's offset, its length, then its elements' offsets from there
    let array = &data[68..];
    (0..word(&data[36..]))
        .map(|i| {
            // the contract, whether it may fail, the bytes' offset, their length, the bytes
            let call = &array[word(&array[32 * i..])..];
            let length = word(&call[96..]);
            let to = Address::from_slice(&call[12..32]);
            (to, call[128..128 + length].to_vec())
        })
        .collect()
}

/// `aggregate3`'s result: what each call returned, none for one that failed.
pub(crate) fn result(answers: &[Option<Vec<u8>>]) -> String {
    let word = |value: usize| U256::from(value).to_be_bytes::<32>();
    let (mut offsets, mut elements) = (Vec::new(), Vec::new());
    for answer in answers {
        offsets.extend(word(32 * answers.len() + elements.len()));
        let bytes = answer.as_deref().unwrap_or_default();
        for value in [usize::from(answer.is_some()), 64, bytes.len()] {
            elements.extend(word(value));
        }
        elements.extend(bytes);
        elements.resize(elements.len().next_multiple_of(32), 0);
    }
    let array = [word(32), word(answers.len())].concat();
    hex::encode_prefixed([array, offsets, elements].concat())
}

fn word(bytes: &[u8]) -> usize {
    U256::from_be_slice(&bytes[..32]).to()
}
