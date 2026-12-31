//! The binary `COPY` format (SCHEMA.md 6 step 2: history rows by `COPY ... FROM STDIN (FORMAT binary)`): a header,
//! then each row as its field count and each field's length and bytes, then a trailer. Numeric, time and bytea
//! values are encoded as PostgreSQL's binary send functions write them. One of the dynamic SQL modules of
//! CONTRIBUTING.md R32: its column lists are checked against the schema by a Postgres test.

use alloy_primitives::U256;

use super::StoreError;

/// Seconds from 1970-01-01 to 2000-01-01, PostgreSQL's epoch for `timestamptz`.
const PG_EPOCH_UNIX_SECS: i64 = 946_684_800;

/// One `COPY` stream's bytes, built row by row.
#[derive(Debug)]
pub struct CopyBuffer {
    bytes: Vec<u8>,
    rows: usize,
}

impl Default for CopyBuffer {
    fn default() -> Self {
        Self::new()
    }
}

impl CopyBuffer {
    /// An empty stream: the signature, no flags, no header extension.
    pub fn new() -> Self {
        let mut bytes = b"PGCOPY\n\xff\r\n\0".to_vec();
        bytes.extend_from_slice(&0_i32.to_be_bytes());
        bytes.extend_from_slice(&0_i32.to_be_bytes());
        Self { bytes, rows: 0 }
    }

    /// Rows written so far.
    pub fn rows(&self) -> usize {
        self.rows
    }

    /// Starts a row of `fields` fields.
    pub fn row(&mut self, fields: i16) -> &mut Self {
        self.bytes.extend_from_slice(&fields.to_be_bytes());
        self.rows = self.rows.saturating_add(1); // a count, far below usize::MAX
        self
    }

    fn field(&mut self, value: &[u8]) -> Result<&mut Self, StoreError> {
        let length = i32::try_from(value.len())
            .map_err(|_| StoreError::Column("copy", "a field above 2 GiB".to_owned()))?;
        self.bytes.extend_from_slice(&length.to_be_bytes());
        self.bytes.extend_from_slice(value);
        Ok(self)
    }

    /// A `NULL`.
    pub fn null(&mut self) -> &mut Self {
        self.bytes.extend_from_slice(&(-1_i32).to_be_bytes());
        self
    }

    /// A `smallint`.
    pub fn i16(&mut self, value: i16) -> Result<&mut Self, StoreError> {
        self.field(&value.to_be_bytes())
    }

    /// An `integer`.
    pub fn i32(&mut self, value: i32) -> Result<&mut Self, StoreError> {
        self.field(&value.to_be_bytes())
    }

    /// A `bigint`.
    pub fn i64(&mut self, value: i64) -> Result<&mut Self, StoreError> {
        self.field(&value.to_be_bytes())
    }

    /// A `boolean`.
    pub fn bool(&mut self, value: bool) -> Result<&mut Self, StoreError> {
        self.field(&[u8::from(value)])
    }

    /// A `bytea`.
    pub fn bytes(&mut self, value: &[u8]) -> Result<&mut Self, StoreError> {
        self.field(value)
    }

    /// A `text`.
    pub fn text(&mut self, value: &str) -> Result<&mut Self, StoreError> {
        self.field(value.as_bytes())
    }

    /// A `jsonb`: version 1, then the JSON text.
    pub fn jsonb(&mut self, value: &serde_json::Value) -> Result<&mut Self, StoreError> {
        let mut body = vec![1_u8];
        body.extend_from_slice(value.to_string().as_bytes());
        self.field(&body)
    }

    /// A `timestamptz` from unix seconds: microseconds since 2000-01-01.
    pub fn time(&mut self, unix_secs: u64) -> Result<&mut Self, StoreError> {
        let micros = i64::try_from(unix_secs)
            .ok()
            .and_then(|secs| secs.checked_sub(PG_EPOCH_UNIX_SECS))
            .and_then(|secs| secs.checked_mul(1_000_000))
            .ok_or_else(|| {
                StoreError::Column("timestamptz", format!("{unix_secs} out of range"))
            })?;
        self.field(&micros.to_be_bytes())
    }

    /// A non-negative `numeric` with no fraction (SCHEMA.md 1.1, `numeric(78,0)`).
    pub fn numeric(&mut self, value: U256) -> Result<&mut Self, StoreError> {
        let body = numeric_send(value, false)?;
        self.field(&body)
    }

    /// A signed `numeric` with no fraction: `negative` gives its sign (`account_mismatches.gross`, `external`).
    pub fn signed_numeric(
        &mut self,
        magnitude: U256,
        negative: bool,
    ) -> Result<&mut Self, StoreError> {
        let body = numeric_send(magnitude, negative && !magnitude.is_zero())?;
        self.field(&body)
    }

    /// A `bigint[]` of one dimension, or of none when it is empty: the dimensions, no null among the elements, the
    /// element's type; the dimension's length and first index, 1; then each element with its length.
    pub fn i64s(&mut self, values: &[i64]) -> Result<&mut Self, StoreError> {
        const BIGINT: i32 = 20;
        let length = i32::try_from(values.len())
            .map_err(|_| StoreError::Column("copy", "an array past 2^31".to_owned()))?;
        let mut body = [i32::from(length > 0), 0, BIGINT]
            .map(i32::to_be_bytes)
            .concat();
        if length > 0 {
            body.extend([length, 1].map(i32::to_be_bytes).concat());
        }
        for value in values {
            body.extend(8_i32.to_be_bytes());
            body.extend(value.to_be_bytes());
        }
        self.field(&body)
    }

    /// The trailer, and the stream's bytes.
    pub fn finish(mut self) -> Vec<u8> {
        self.bytes.extend_from_slice(&(-1_i16).to_be_bytes());
        self.bytes
    }
}

/// `numeric_send` of an integer: its base-10,000 digits, most significant first, with the weight of the first.
fn numeric_send(value: U256, negative: bool) -> Result<Vec<u8>, StoreError> {
    let base = U256::from(10_000_u32);
    let overflow = || StoreError::Column("numeric", "digit".to_owned());
    let mut digits: Vec<i16> = Vec::new();
    let mut rest = value;
    while !rest.is_zero() {
        let digit = rest.checked_rem(base).ok_or_else(overflow)?;
        digits.push(i16::try_from(digit.to::<u32>()).map_err(|_| overflow())?);
        rest = rest.checked_div(base).ok_or_else(overflow)?;
    }
    digits.reverse();
    // The weight counts every digit; trailing zero digits are then implied by it, as numeric_send writes them.
    let weight = i16::try_from(digits.len())
        .map_err(|_| overflow())?
        .saturating_sub(1); // at most 20 digits
    while digits.last() == Some(&0) {
        digits.pop();
    }
    let count = i16::try_from(digits.len()).map_err(|_| overflow())?;
    let mut out = Vec::with_capacity(digits.len().saturating_mul(2).saturating_add(8));
    out.extend_from_slice(&count.to_be_bytes());
    out.extend_from_slice(&weight.max(0).to_be_bytes());
    let sign: u16 = if negative { 0x4000 } else { 0x0000 };
    out.extend_from_slice(&sign.to_be_bytes());
    out.extend_from_slice(&0_i16.to_be_bytes()); // dscale: no fraction
    for digit in digits {
        out.extend_from_slice(&digit.to_be_bytes());
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Spec: SCHEMA 1.1 (`numeric(78,0)`), 6 step 2 (binary COPY); PostgreSQL's numeric_send layout
    #[test]
    fn numeric_digits_and_weight() {
        // 0: no digits, weight 0.
        assert_eq!(
            numeric_send(U256::ZERO, false).unwrap(),
            vec![0, 0, 0, 0, 0, 0, 0, 0]
        );
        // 12,345,678 = 1234 | 5678: two digits, weight 1.
        assert_eq!(
            numeric_send(U256::from(12_345_678_u64), false).unwrap(),
            vec![0, 2, 0, 1, 0, 0, 0, 0, 0x04, 0xd2, 0x16, 0x2e]
        );
        // 10^8 = 1 | 0000 | 0000: trailing zero digits dropped, weight 2.
        assert_eq!(
            numeric_send(U256::from(100_000_000_u64), false).unwrap(),
            vec![0, 1, 0, 2, 0, 0, 0, 0, 0, 1]
        );
        assert_eq!(
            &numeric_send(U256::from(5_u8), true).unwrap()[4..6],
            &[0x40, 0]
        );
    }
}
