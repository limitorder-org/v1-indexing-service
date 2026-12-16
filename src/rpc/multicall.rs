//! Multicall3's `aggregate3` (SYNC.md 5.1 step 3): many calls in one `eth_call`, each allowed to fail, encoded and
//! decoded by the ABI's rules for `aggregate3((address,bool,bytes)[])` and its `(bool,bytes)[]` result.

use alloy_primitives::{Address, Bytes, U256, address};

/// Multicall3's address, the same on every chain (SYNC.md 5.1).
pub const MULTICALL3: Address = address!("0xcA11bde05977b3631167028862bE2a173976CA11");

/// `aggregate3((address,bool,bytes)[])`.
const AGGREGATE3: [u8; 4] = [0x82, 0xad, 0x56, 0xcb];

/// One ABI word holding `value`.
fn word(value: usize) -> [u8; 32] {
    U256::from(value).to_be_bytes::<32>()
}

/// `len` rounded up to whole words.
fn padded(len: usize) -> Option<usize> {
    len.checked_add(31)?.checked_div(32)?.checked_mul(32)
}

/// The calldata of `aggregate3` with each call allowed to fail; none when the sizes do not fit.
pub fn encode(calls: &[(Address, Bytes)]) -> Option<Bytes> {
    let mut heads = Vec::with_capacity(calls.len());
    let mut tails = Vec::new();
    let mut offset = calls.len().checked_mul(32)?;
    for (target, data) in calls {
        heads.extend_from_slice(&word(offset));
        let mut tuple = Vec::new();
        let mut target_word = [0_u8; 32];
        target_word
            .get_mut(12..)?
            .copy_from_slice(target.as_slice());
        tuple.extend_from_slice(&target_word);
        tuple.extend_from_slice(&word(1));
        tuple.extend_from_slice(&word(96));
        tuple.extend_from_slice(&word(data.len()));
        tuple.extend_from_slice(data);
        // four head words, then the data padded to whole words
        tuple.resize(padded(data.len())?.checked_add(128)?, 0);
        offset = offset.checked_add(tuple.len())?;
        tails.extend(tuple);
    }
    let mut out = AGGREGATE3.to_vec();
    out.extend_from_slice(&word(32));
    out.extend_from_slice(&word(calls.len()));
    out.extend(heads);
    out.extend(tails);
    Some(Bytes::from(out))
}

/// The word at `at` as a `usize`; none past the end or when it does not fit.
fn read_word(data: &[u8], at: usize) -> Option<usize> {
    let bytes = data.get(at..at.checked_add(32)?)?;
    usize::try_from(U256::from_be_slice(bytes)).ok()
}

/// The results of `aggregate3`, each call's return data or none where it failed; none when the bytes are not that
/// result's encoding.
pub fn decode(data: &[u8]) -> Option<Vec<Option<Bytes>>> {
    let array = read_word(data, 0)?;
    let count = read_word(data, array)?;
    let elements = array.checked_add(32)?;
    let mut results = Vec::with_capacity(count.min(data.len() / 32));
    for i in 0..count {
        let element =
            elements.checked_add(read_word(data, elements.checked_add(i.checked_mul(32)?)?)?)?;
        let success = read_word(data, element)?;
        let bytes_at = element.checked_add(read_word(data, element.checked_add(32)?)?)?;
        let len = read_word(data, bytes_at)?;
        let start = bytes_at.checked_add(32)?;
        let bytes = data.get(start..start.checked_add(len)?)?;
        results.push(match success {
            0 => None,
            1 => Some(Bytes::copy_from_slice(bytes)),
            _ => return None,
        });
    }
    Some(results)
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_primitives::keccak256;

    /// Spec: SYNC 5.1 (Multicall3 `aggregate3`)
    #[test]
    fn the_selector_is_aggregate3s() {
        let hash = keccak256(b"aggregate3((address,bool,bytes)[])");
        assert_eq!(hash.get(..4), Some(&AGGREGATE3[..]));
    }

    /// Spec: SYNC 5.1 (each call allowed to fail); the ABI's encoding of a dynamic array of dynamic tuples, written out
    /// word by word
    #[test]
    fn calls_encode_as_the_abi_lays_them_out() {
        let target = address!("0x00000000000000000000000000000000000000aa");
        let encoded = encode(&[(target, Bytes::from(vec![0xab; 33]))]).unwrap();
        let words: Vec<String> = encoded[4..]
            .chunks(32)
            .map(alloy_primitives::hex::encode)
            .collect();
        let w = |v: u8| format!("{:0>64}", format!("{v:x}"));
        let mut expected = vec![w(0x20), w(1), w(0x20)];
        expected.push(format!("{:0>64}", "aa"));
        expected.extend([w(1), w(0x60), w(33)]);
        expected.push("ab".repeat(32));
        expected.push(format!("ab{}", "0".repeat(62)));
        assert_eq!(words, expected);
        assert_eq!(encoded[..4], AGGREGATE3);
    }

    /// Spec: SYNC 5.1 (an individual call that failed leaves its pair unread); the ABI's encoding of `(bool,bytes)[]`
    #[test]
    fn results_decode_with_failures_kept_apart() {
        let w = |v: usize| word(v).to_vec();
        let mut data = Vec::new();
        for part in [w(0x20), w(2), w(0x40), w(0xc0)] {
            data.extend(part);
        }
        // first: success, 32 bytes of 7
        data.extend(w(1));
        data.extend(w(0x40));
        data.extend(w(32));
        data.extend(w(7));
        // second: failure, empty data
        data.extend(w(0));
        data.extend(w(0x40));
        data.extend(w(0));
        let results = decode(&data).unwrap();
        assert_eq!(results, vec![Some(Bytes::from(w(7))), None]);
        assert_eq!(decode(&data[..data.len() - 32]), None, "a truncated result");
    }
}
