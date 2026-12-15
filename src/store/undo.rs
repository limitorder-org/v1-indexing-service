//! `tail_blocks.undo` (SCHEMA.md 2.3; STATE.md 6.2): a block's undo record in the core's canonical encoding, then
//! zstd-compressed at level 3. The core encodes and decodes the record; this service compresses it.

use olobook_core::state::undo::UndoRecord;

use super::StoreError;

/// The compression level of STATE.md 6.2.
pub const LEVEL: i32 = 3;

/// The column's bytes for `record`.
pub fn compress(record: &UndoRecord) -> Result<Vec<u8>, StoreError> {
    zstd::bulk::compress(&record.to_bytes(), LEVEL)
        .map_err(|error| StoreError::Column("tail_blocks.undo", error.to_string()))
}

/// The record the column's `bytes` hold; refused when they are not a zstd frame of a canonical record.
pub fn decompress(bytes: &[u8]) -> Result<UndoRecord, StoreError> {
    let encoded = zstd::stream::decode_all(bytes)
        .map_err(|error| StoreError::Column("tail_blocks.undo", error.to_string()))?;
    UndoRecord::from_bytes(&encoded)
        .map_err(|error| StoreError::Column("tail_blocks.undo", error.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_primitives::B256;

    /// Spec: STATE 6.2 (the canonical encoding, then zstd at level 3); SCHEMA 2.3
    #[test]
    fn a_record_round_trips_through_the_column() {
        let record = UndoRecord {
            cursor: (41, B256::repeat_byte(7), 1_800_000_000),
            memory: Vec::new(),
            rows: Vec::new(),
            windows: Vec::new(),
        };
        let bytes = compress(&record).unwrap();
        assert_eq!(
            bytes.get(..4),
            Some(&[0x28, 0xb5, 0x2f, 0xfd][..]),
            "a zstd frame"
        );
        assert_eq!(decompress(&bytes).unwrap(), record);
        assert!(
            decompress(&record.to_bytes()).is_err(),
            "an uncompressed record is refused"
        );
    }
}
