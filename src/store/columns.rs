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
