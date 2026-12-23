//! Column values (SCHEMA.md 1.1): how the core's typed values become PostgreSQL parameters and back. Token amounts
//! (`numeric(78,0)`) travel as decimal text, so no value is rounded; times as unix seconds, made `timestamptz` by the
//! SQL (`to_timestamp`) and read back as `extract(epoch ...)`; addresses and hashes as `bytea`. An enumeration's code
//! (SCHEMA.md 1.3) is the one byte of its canonical encoding (STATE.md 8.1, 6.2).

use alloy_primitives::{Address, B256, U256};
use olobook_core::state::encoding::{Decode, Encode, decode, encode};

use super::StoreError;

/// A token amount as `numeric` text.
pub(crate) fn amount(value: U256) -> String {
    value.to_string()
}

/// A block number, or any `u64`, as `bigint`.
pub(crate) fn big(value: u64, column: &'static str) -> Result<i64, StoreError> {
    i64::try_from(value).map_err(|_| StoreError::Column(column, format!("{value} exceeds bigint")))
}

/// A `u32` as `integer` (log indices, ticks, incarnations).
pub(crate) fn int(value: u32, column: &'static str) -> Result<i32, StoreError> {
    i32::try_from(value).map_err(|_| StoreError::Column(column, format!("{value} exceeds integer")))
}

/// A `bigint` read back as `u64`.
pub(crate) fn unsigned(value: i64, column: &'static str) -> Result<u64, StoreError> {
    u64::try_from(value).map_err(|_| StoreError::Column(column, format!("{value} is negative")))
}

/// An address as `bytea`.
pub(crate) fn address(value: Address) -> Vec<u8> {
    value.to_vec()
}

/// A hash or a 256-bit word as `bytea`.
pub(crate) fn word(value: B256) -> Vec<u8> {
    value.to_vec()
}

/// A 256-bit number held as a word (`markets.key`, `batch_slots.word`) as `bytea`, big-endian.
pub(crate) fn word_of(value: U256) -> Vec<u8> {
    value.to_be_bytes::<32>().to_vec()
}

/// A hash read back from `bytea`.
pub(crate) fn parse_word(bytes: &[u8], column: &'static str) -> Result<B256, StoreError> {
    B256::try_from(bytes).map_err(|_| StoreError::Column(column, "not 32 bytes".to_owned()))
}

/// An enumeration's code: its one-byte canonical encoding (SCHEMA.md 1.3, STATE.md 8.1).
pub(crate) fn code<T: Encode>(value: &T) -> Result<i16, StoreError> {
    match encode(value).as_slice() {
        [code] => Ok(i16::from(*code)),
        other => Err(StoreError::Column(
            "enumeration",
            format!("encodes to {} bytes, not 1", other.len()),
        )),
    }
}

/// An address read back from `bytea`.
pub(crate) fn parse_address(bytes: &[u8], column: &'static str) -> Result<Address, StoreError> {
    Address::try_from(bytes).map_err(|_| StoreError::Column(column, "not 20 bytes".to_owned()))
}

/// A token amount read back from `numeric` text.
pub(crate) fn parse_amount(text: &str, column: &'static str) -> Result<U256, StoreError> {
    U256::from_str_radix(text, 10)
        .map_err(|_| StoreError::Column(column, format!("{text} is no amount")))
}

/// A sum of amounts that SQL made in `numeric`, held at `2^256 − 1` past it (EVENTS.md 1.5): decimal digits that do not
/// fit 256 bits read as `2^256 − 1`, as `held_add` over the same terms gives.
pub(crate) fn parse_held_sum(text: &str, column: &'static str) -> Result<U256, StoreError> {
    match parse_amount(text, column) {
        Ok(sum) => Ok(sum),
        Err(_) if !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit()) => Ok(U256::MAX),
        Err(error) => Err(error),
    }
}

/// A 256-bit number held as a word read back from `bytea`, big-endian.
pub(crate) fn parse_word_of(bytes: &[u8], column: &'static str) -> Result<U256, StoreError> {
    Ok(U256::from_be_bytes(parse_word(bytes, column)?.0))
}

/// An `integer` (or `smallint`, or `bigint`) read back as the narrower unsigned type the core holds.
pub(crate) fn narrow<T: TryFrom<i64>>(
    value: impl Into<i64>,
    column: &'static str,
) -> Result<T, StoreError> {
    let value = value.into();
    T::try_from(value).map_err(|_| StoreError::Column(column, format!("{value} is out of range")))
}

/// An enumeration read back from its code (SCHEMA.md 1.3): the one byte of its canonical encoding.
pub(crate) fn parse_code<T: Decode>(value: i16, column: &'static str) -> Result<T, StoreError> {
    let byte = u8::try_from(value)
        .map_err(|_| StoreError::Column(column, format!("{value} is no code")))?;
    decode(&[byte]).map_err(|error| StoreError::Column(column, error.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Spec: ALGORITHMS 6 (the lifetime sums held at 2^256 − 1 past it), EVENTS 1.5
    #[test]
    fn a_sum_past_256_bits_reads_as_held() {
        let max = U256::MAX.to_string();
        assert_eq!(parse_held_sum(&max, "c").unwrap(), U256::MAX);
        // 2^256, and a sum of a hundred of the largest amounts
        let past = "115792089237316195423570985008687907853269984665640564039457584007913129639936";
        assert_eq!(parse_held_sum(past, "c").unwrap(), U256::MAX);
        assert_eq!(parse_held_sum(&format!("{max}00"), "c").unwrap(), U256::MAX);
        assert_eq!(parse_held_sum("42", "c").unwrap(), U256::from(42_u64));
        assert!(parse_held_sum("-1", "c").is_err());
        assert!(parse_amount(past, "c").is_err());
    }
}
