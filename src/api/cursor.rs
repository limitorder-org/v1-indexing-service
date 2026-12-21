//! List cursors (API.md 1.6): base64url, without padding, of the canonical bytes (STATE.md 8.1) `version u8 = 1 | list
//! u8 | direction u8 | filter [u8; 8] | generation u64 | key`, the filter an array (a `u32` count, then its bytes), the
//! key the full key of the row the cursor stands at, its `block` fields `u64` and every other field `u32`. A cursor is
//! checked against the request's list, direction and filter (`400 bad_cursor`), the meta's generation (`410
//! cursor_stale`) and history coverage (`410 gone`).

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use sha2::{Digest, Sha256};

use super::error::ApiError;

/// The cursor format's version.
const VERSION: u8 = 1;

/// The lists of API.md 1.6, by their ids.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum List {
    /// 1: anomalies, `(block, logIndex)`.
    Anomalies,
    /// 2: takes, `(block, logIndex)`.
    Takes,
    /// 3: fills, `(block, logIndex, subIndex)`.
    Fills,
    /// 4: batch updates, `(block, logIndex)`.
    BatchUpdates,
    /// 5: open orders, `(createdBlock, createdLogIndex, createdSub)`.
    OpenOrders,
    /// 6: closed orders, `(closedBlock, closedLogIndex, createdBlock, createdLogIndex, createdSub)`.
    ClosedOrders,
    /// 7: history, `(block, logIndex, subIndex, seq, rank)`.
    History,
    /// 8: rebate rows, `(block, logIndex, subIndex, seq)`.
    Rebates,
    /// 9: hosting transfers, `(block, logIndex)`.
    Transfers,
    /// 10: fills and flips, `(block, logIndex, subIndex)`.
    FillsAndFlips,
}

/// A key field's width.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Field {
    Block,
    Index,
}

impl List {
    fn id(self) -> u8 {
        match self {
            List::Anomalies => 1,
            List::Takes => 2,
            List::Fills => 3,
            List::BatchUpdates => 4,
            List::OpenOrders => 5,
            List::ClosedOrders => 6,
            List::History => 7,
            List::Rebates => 8,
            List::Transfers => 9,
            List::FillsAndFlips => 10,
        }
    }

    /// The full key's fields, in comparison order.
    fn key(self) -> &'static [Field] {
        use Field::{Block, Index};
        match self {
            List::Anomalies | List::Takes | List::BatchUpdates | List::Transfers => &[Block, Index],
            List::Fills | List::OpenOrders | List::FillsAndFlips => &[Block, Index, Index],
            List::ClosedOrders => &[Block, Index, Block, Index, Index],
            List::History => &[Block, Index, Index, Index, Index],
            List::Rebates => &[Block, Index, Index, Index],
        }
    }
}

/// A page's direction: `before` (newest first) or `after` (oldest first).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Direction {
    /// 0: a newest-first page.
    Before,
    /// 1: an oldest-first page.
    After,
}

impl Direction {
    fn code(self) -> u8 {
        match self {
            Direction::Before => 0,
            Direction::After => 1,
        }
    }
}

/// The first 8 bytes of SHA-256 over the list's filter parameters in canonical form: each `name=value`, sorted by
/// name, joined by `&` (the caller gives every parameter but `before`, `after`, `fromBlock`, `limit`, `fills`, `flips`
/// and `minBlock`, each with its default when absent, in its canonical text).
pub fn filter_of(params: &[(&str, String)]) -> [u8; 8] {
    let mut sorted: Vec<&(&str, String)> = params.iter().collect();
    sorted.sort_by_key(|(name, _)| *name);
    let text = sorted
        .iter()
        .map(|(name, value)| format!("{name}={value}"))
        .collect::<Vec<_>>()
        .join("&");
    let digest = Sha256::digest(text.as_bytes());
    let mut filter = [0_u8; 8];
    for (to, from) in filter.iter_mut().zip(digest.iter()) {
        *to = *from;
    }
    filter
}

/// A list's request: what its cursors must match.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Scope {
    /// The list.
    pub list: List,
    /// The direction.
    pub direction: Direction,
    /// The filter's hash.
    pub filter: [u8; 8],
    /// The meta's generation.
    pub generation: u64,
}

impl Scope {
    /// The cursor standing at the row of full key `key` (its fields in comparison order, each `block` field `u64`).
    pub fn encode(&self, key: &[u64]) -> String {
        let mut bytes = vec![VERSION, self.list.id(), self.direction.code()];
        bytes.extend_from_slice(&8_u32.to_be_bytes());
        bytes.extend_from_slice(&self.filter);
        bytes.extend_from_slice(&self.generation.to_be_bytes());
        for (field, value) in self.list.key().iter().zip(key) {
            match field {
                Field::Block => bytes.extend_from_slice(&value.to_be_bytes()),
                // an index field holds a u32 (API.md 1.6)
                Field::Index => bytes
                    .extend_from_slice(&u32::try_from(*value).unwrap_or(u32::MAX).to_be_bytes()),
            }
        }
        URL_SAFE_NO_PAD.encode(bytes)
    }

    /// The full key of a request's cursor `text` (API.md 1.6, "Checking the cursor"): it decodes, and its list,
    /// direction and filter are this scope's (else `400 bad_cursor`); its generation is the meta's (else `410
    /// cursor_stale`); its row's block is not below `history_from` (else `410 gone`).
    pub fn decode(&self, text: &str, history_from: u64) -> Result<Vec<u64>, ApiError> {
        let bad = || ApiError::bad_cursor("the cursor does not decode, or is another list's");
        let bytes = URL_SAFE_NO_PAD.decode(text).map_err(|_| bad())?;
        let (head, rest) = bytes.split_at_checked(3).ok_or_else(bad)?;
        if head != [VERSION, self.list.id(), self.direction.code()] {
            return Err(bad());
        }
        let (count, rest) = rest.split_at_checked(4).ok_or_else(bad)?;
        let (filter, rest) = rest.split_at_checked(8).ok_or_else(bad)?;
        if count != 8_u32.to_be_bytes() || filter != self.filter {
            return Err(bad());
        }
        let (generation, mut rest) = rest.split_at_checked(8).ok_or_else(bad)?;
        let mut key = Vec::with_capacity(self.list.key().len());
        for field in self.list.key() {
            let width = match field {
                Field::Block => 8,
                Field::Index => 4,
            };
            let (value, tail) = rest.split_at_checked(width).ok_or_else(bad)?;
            key.push(value.iter().fold(0_u64, |n, b| (n << 8) | u64::from(*b)));
            rest = tail;
        }
        if !rest.is_empty() {
            return Err(bad());
        }
        if u64::from_be_bytes(generation.try_into().map_err(|_| bad())?) != self.generation {
            return Err(ApiError::cursor_stale());
        }
        if key.first().is_some_and(|block| *block < history_from) {
            return Err(ApiError::gone(
                "the cursor's rows were dropped, or never indexed here",
            ));
        }
        Ok(key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scope(list: List, direction: Direction) -> Scope {
        Scope {
            list,
            direction,
            filter: filter_of(&[("owner", "0xab".to_owned()), ("market", "3".to_owned())]),
            generation: 7,
        }
    }

    /// Spec: API 1.6 (a cursor: base64url without padding of `version 1 | list | direction | filter | generation |
    /// key`, block fields u64 and the others u32; STATE 8.1's canonical bytes)
    #[test]
    fn a_cursor_is_its_canonical_bytes_in_base64url() {
        let takes = scope(List::Takes, Direction::Before);
        let text = takes.encode(&[41, 3]);
        let bytes = URL_SAFE_NO_PAD.decode(&text).unwrap();
        assert_eq!(&bytes[..3], &[1, 2, 0]);
        assert_eq!(&bytes[3..7], &8_u32.to_be_bytes());
        assert_eq!(&bytes[7..15], &takes.filter);
        assert_eq!(&bytes[15..23], &7_u64.to_be_bytes());
        assert_eq!(&bytes[23..], &[0, 0, 0, 0, 0, 0, 0, 41, 0, 0, 0, 3]);
        assert!(!text.contains('=') && !text.contains('+') && !text.contains('/'));
        assert_eq!(takes.decode(&text, 0).unwrap(), vec![41, 3]);
        let history = scope(List::History, Direction::Before);
        assert_eq!(
            history
                .decode(&history.encode(&[9, 1, 2, 3, 4]), 0)
                .unwrap(),
            vec![9, 1, 2, 3, 4]
        );
    }

    /// Spec: API 1.6 (the filter: SHA-256 over `name=value` sorted by name and joined by `&`, its first 8 bytes)
    #[test]
    fn the_filter_is_the_sorted_parameters_hash() {
        let filter = filter_of(&[("owner", "0xab".to_owned()), ("market", "3".to_owned())]);
        let expected = Sha256::digest(b"market=3&owner=0xab");
        assert_eq!(&filter[..], &expected[..8]);
    }

    /// Spec: API 1.6 ("Checking the cursor": another list, direction or filter is `400 bad_cursor`, another generation
    /// `410 cursor_stale`, a block below the coverage `410 gone`, a block at it accepted), 1.5
    #[test]
    fn a_cursor_of_another_request_is_refused() {
        let takes = scope(List::Takes, Direction::Before);
        let text = takes.encode(&[41, 3]);
        let code = |scope: Scope, history: u64| scope.decode(&text, history).unwrap_err().code;
        assert_eq!(code(scope(List::Fills, Direction::Before), 0), "bad_cursor");
        assert_eq!(code(scope(List::Takes, Direction::After), 0), "bad_cursor");
        assert_eq!(
            code(
                Scope {
                    filter: [0; 8],
                    ..takes
                },
                0
            ),
            "bad_cursor"
        );
        assert_eq!(
            code(
                Scope {
                    generation: 8,
                    ..takes
                },
                0
            ),
            "cursor_stale"
        );
        assert_eq!(code(takes, 42), "gone");
        assert_eq!(
            takes.decode(&text, 41).unwrap(),
            vec![41, 3],
            "a cursor at historyFrom.block is not below it"
        );
        assert_eq!(takes.decode("!!", 0).unwrap_err().code, "bad_cursor");
        assert_eq!(
            takes.decode(&text[..text.len() - 2], 0).unwrap_err().code,
            "bad_cursor"
        );
    }
}
