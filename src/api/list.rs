//! What every paged list shares (API.md 1.6): `limit`, the page's direction from `before`, `after` and `fromBlock`,
//! the fetch of one row more than the page to know whether older rows follow, `next`, and the wire forms of a row's
//! ordinal (EVENTS.md 1.2) and addresses (API.md 1.2).

use alloy_primitives::{Address, U256};
use serde_json::Value;

use super::cursor::Direction;
use super::error::ApiError;
use super::meta::Meta;
use super::params::Params;

/// API.md 1.6: `limit` 1 to 1,000, 100 by default.
pub const DEFAULT_LIMIT: u64 = 100;
/// API.md 1.6: the largest `limit`.
pub const MAX_LIMIT: u64 = 1_000;

/// A list's filter parameters in canonical form (API.md 1.6).
pub type Canonical = Vec<(&'static str, String)>;

/// An ordinal (EVENTS.md 1.2): `block × 2^40 + logIndex × 2^16 + subIndex`, as a decimal string.
pub fn ordinal(block: u64, log_index: u32, sub_index: u32) -> String {
    let shifted = |value: U256, bits: usize| value.checked_shl(bits).unwrap_or(U256::MAX);
    let value =
        shifted(U256::from(block), 40) | shifted(U256::from(log_index), 16) | U256::from(sub_index);
    value.to_string()
}

/// An address as the API writes it: lowercase hex with `0x` (API.md 1.2).
pub fn hex_address(address: Address) -> String {
    format!("{address:#x}")
}

/// A page's direction and position from `before`, `after` and `fromBlock` (API.md 1.6): at most one of them.
pub struct PageOf {
    /// `before` (or none): newest first; `after` or `fromBlock`: oldest first.
    pub direction: Direction,
    /// The request's cursor.
    pub cursor: Option<String>,
    /// `fromBlock`.
    pub from_block: Option<u64>,
    /// `limit`.
    pub limit: u64,
}

/// The page of a list that reads both ways (API.md 1.6).
pub fn page_of(params: &Params) -> Result<PageOf, ApiError> {
    let which = params.at_most_one(&["before", "after", "fromBlock"])?;
    Ok(PageOf {
        direction: if matches!(which, Some("after" | "fromBlock")) {
            Direction::After
        } else {
            Direction::Before
        },
        cursor: which
            .filter(|w| *w != "fromBlock")
            .and_then(|w| params.text(w))
            .map(str::to_owned),
        from_block: params.number("fromBlock", 0, u64::MAX)?,
        limit: limit(params)?,
    })
}

/// The page of a newest-first list (API.md 1.6): `before` and `limit` only.
pub fn page_before(params: &Params) -> Result<PageOf, ApiError> {
    Ok(PageOf {
        direction: Direction::Before,
        cursor: params.text("before").map(str::to_owned),
        from_block: None,
        limit: limit(params)?,
    })
}

fn limit(params: &Params) -> Result<u64, ApiError> {
    Ok(params
        .number("limit", 1, MAX_LIMIT)?
        .unwrap_or(DEFAULT_LIMIT))
}

/// The meta's generation as a cursor holds it.
pub fn generation(meta: &Meta) -> u64 {
    meta.generation.unsigned_abs()
}

/// A block number or log index as a query binds it.
pub fn signed(value: u64) -> i64 {
    // block numbers and log indices stay far below 2^63
    i64::try_from(value).unwrap_or(i64::MAX)
}

/// An index field as a query binds it.
pub fn small(value: u64) -> i32 {
    // an index field holds a u32 below 2^31 in these tables
    i32::try_from(value).unwrap_or(i32::MAX)
}

/// `next` (API.md 1.6): newest first, the last row's cursor when an older row exists; oldest first, the last row's
/// cursor, or on an empty page the request's own.
pub fn next(page: &PageOf, last: Option<String>, more: bool) -> Value {
    match page.direction {
        Direction::Before => last.filter(|_| more).map_or(Value::Null, Value::String),
        Direction::After => last
            .or_else(|| page.cursor.clone())
            .map_or(Value::Null, Value::String),
    }
}

/// A page's limit and one more, to know whether more rows follow.
pub fn limits(page: &PageOf) -> (usize, i64) {
    let limit = usize::try_from(page.limit).unwrap_or(usize::MAX);
    // at most 1,000 by the parameter's range
    (limit, signed(page.limit).saturating_add(1))
}

/// API.md 7: a response holds at most 16 MiB of JSON.
pub const RESPONSE_MAX: usize = 16 * 1024 * 1024;
/// What a page's envelope (`meta`, `next`, a list's other fields) may take of a response.
const ENVELOPE: usize = 64 * 1024;

/// What a page's rows may take of a response, its envelope beside them.
pub const PAGE_MAX: usize = RESPONSE_MAX - ENVELOPE;

/// How many of a page's rows, in page order, fit in `budget` bytes of JSON: at least one, so a page always moves on.
pub fn fitting(rows: &[Value], budget: usize) -> usize {
    fitting_sizes(rows.iter().map(|row| row.to_string().len()), budget)
}

/// As [`fitting`], for rows whose JSON has these `sizes`.
pub fn fitting_sizes(sizes: impl Iterator<Item = usize>, budget: usize) -> usize {
    let (mut used, mut rows) = (0_usize, 0_usize);
    for size in sizes {
        // a row's JSON and its separator; sizes are far below usize::MAX
        used = used.saturating_add(size).saturating_add(1);
        if used > budget {
            return rows.max(1);
        }
        rows = rows.saturating_add(1);
    }
    rows
}

/// API.md 7: a page that would exceed 16 MiB of JSON besides `used` bytes is cut: `rows` and their JSON keep the rows
/// that fit, and the answer is whether it was cut (so `next` is given).
pub fn cut<T>(rows: &mut Vec<T>, json: &mut Vec<Value>, used: usize) -> bool {
    // the envelope and `used` stay far below 16 MiB
    let budget = PAGE_MAX.saturating_sub(used);
    let kept = fitting(json, budget);
    let was = json.len() > kept;
    json.truncate(kept);
    rows.truncate(kept);
    was
}

/// A decoded cursor's key as `N` fields.
pub fn key_of<const N: usize>(key: &[u64]) -> Result<[u64; N], ApiError> {
    key.get(..N)
        .and_then(|k| <[u64; N]>::try_from(k).ok())
        .ok_or_else(|| ApiError::bad_cursor("the cursor's key is short"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Spec: API 7 (a page that would exceed the response's size is cut, and `next` given; at least one row moves the
    /// page on)
    #[test]
    fn a_page_is_cut_at_the_rows_that_fit() {
        let rows: Vec<Value> = (0..5).map(|i| serde_json::json!({ "n": i })).collect();
        let one = rows[0].to_string().len() + 1;
        assert_eq!(fitting(&rows, one * 5), 5);
        assert_eq!(fitting(&rows, one * 3), 3);
        assert_eq!(fitting(&rows, one * 3 - 1), 2);
        assert_eq!(fitting(&rows, 0), 1, "one row always moves the page on");
        let (mut items, mut json) = ((0..5).collect::<Vec<i32>>(), rows.clone());
        assert!(!cut(&mut items, &mut json, 0), "small pages are whole");
        assert_eq!((items.len(), json.len()), (5, 5));
    }

    /// Spec: EVENTS 1.2 (an ordinal is `block × 2^40 + logIndex × 2^16 + subIndex`)
    #[test]
    fn an_ordinal_packs_block_log_and_sub_index() {
        assert_eq!(ordinal(1, 2, 3), (1_u64 << 40 | 2 << 16 | 3).to_string());
    }
}
