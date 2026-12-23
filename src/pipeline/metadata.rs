//! Token metadata (SYNC.md 5.3; SCHEMA.md 3.3): `symbol()`, `name()` and `decimals()` by `eth_call` at one block, each
//! naming the same gas, [`GAS`], so every provider runs it alike. Each field is a read of its own, agreed: one the
//! providers do not agree on is null, and pauses nothing; its answers judge no provider. A call that fails in execution
//! (a revert or a halt, [`execution_failed`]), is answered in more than [`ANSWER_MAX`] bytes, or returns bytes that do
//! not decode stores null: a text is a string, or a bytes32 read up to its first zero byte, valid UTF-8 of at most
//! [`MAX_TEXT`] bytes with no zero byte; decimals a uint8. Any other error is no answer from its provider, and with
//! fewer than `T` answers in the time the read has, the field stays open. A batch's tokens are read before its commit
//! within [`BOUND`], [`AT_ONCE`] at a time; a token with a field open then is pending, and read again beside the
//! pipeline (`pending.rs`).

use alloy_primitives::{Address, B256, Bytes};
use futures_util::StreamExt;
use futures_util::future::join3;
use futures_util::stream::FuturesUnordered;
use olobook_core::state::TokenMetadata;
use olobook_core::state::types::Token;
use std::time::Duration;
use tokio::time::{Instant, timeout_at};

use crate::rpc::agree::{AgreeError, Disputed, Pool, Read};
use crate::rpc::classify::Attempt;
use crate::rpc::{RpcError, RpcTransport};

/// `symbol()`.
const SYMBOL: [u8; 4] = [0x95, 0xd8, 0x9b, 0x41];
/// `name()`.
const NAME: [u8; 4] = [0x06, 0xfd, 0xde, 0x03];
/// `decimals()`.
const DECIMALS: [u8; 4] = [0x31, 0x3c, 0xe5, 0x67];

/// SYNC.md 5.3: the gas every metadata call names.
pub const GAS: u64 = 30_000_000;

/// SYNC.md 5.3: the most bytes read of the response to a metadata call; a longer one counts as null.
pub const ANSWER_MAX: usize = 16 * 1024;

/// SYNC.md 5.3: the most bytes a text that decodes has.
pub const MAX_TEXT: usize = 256;

/// SYNC.md 5.3: how long a batch waits for its tokens' metadata before its commit, whatever their number.
pub const BOUND: Duration = Duration::from_secs(1);

/// SYNC.md 5.3: the tokens of a batch read at a time.
pub const AT_ONCE: usize = 10;

/// One field as a provider answers it, decoded: none when it reverts or does not decode.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Answered<V>(Option<V>);

/// A field has no block to dispute (SYNC.md 3.3 step 5).
impl<V> Disputed for Answered<V> {}

/// A field of a token's metadata as far as it is read (SYNC.md 5.3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Field<V> {
    /// Fewer than `T` providers have answered it.
    Open,
    /// Agreed: its value, or null.
    Agreed(Option<V>),
}

impl<V> Field<V> {
    /// A pending token's field as the state holds it: a value is agreed; null may be, and is read again.
    fn held(value: Option<V>) -> Self {
        match value {
            Some(value) => Field::Agreed(Some(value)),
            None => Field::Open,
        }
    }

    /// Its value, null while it is open.
    fn value(self) -> Option<V> {
        match self {
            Field::Agreed(value) => value,
            Field::Open => None,
        }
    }

    fn is_open(&self) -> bool {
        matches!(self, Field::Open)
    }
}

/// A token's three fields as far as they are read (SYNC.md 5.3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Fields {
    /// `symbol()`.
    pub symbol: Field<String>,
    /// `name()`.
    pub name: Field<String>,
    /// `decimals()`.
    pub decimals: Field<u8>,
}

impl Fields {
    /// Nothing read.
    pub const OPEN: Fields = Fields {
        symbol: Field::Open,
        name: Field::Open,
        decimals: Field::Open,
    };

    /// The fields of `token`, pending in the state.
    pub fn of(token: &Token) -> Self {
        Fields {
            symbol: Field::held(token.symbol.clone()),
            name: Field::held(token.name.clone()),
            decimals: Field::held(token.decimals),
        }
    }

    /// Whether a field is open.
    pub fn is_open(&self) -> bool {
        self.symbol.is_open() || self.name.is_open() || self.decimals.is_open()
    }

    /// The metadata they make, read at `block`: 0 says that the token is pending (SCHEMA.md 3.3).
    pub fn metadata(self, block: u64) -> TokenMetadata {
        TokenMetadata {
            symbol: self.symbol.value(),
            name: self.name.value(),
            decimals: self.decimals.value(),
            block,
        }
    }
}

/// Reads the fields of `token` that `known` has open, at once, at the block `head` names (SYNC.md 3.3, 5.3), each
/// agreed across the providers on its own; one not agreed by `until` stays open.
pub async fn read<T: RpcTransport>(
    pool: &Pool<T>,
    token: Address,
    known: Fields,
    (head, until): (B256, Instant),
) -> Fields {
    let at = (token, head);
    let (symbol, name, decimals) = join3(
        by(until, known.symbol, || {
            field(pool, at, ("symbol", SYMBOL), decode_text)
        }),
        by(until, known.name, || {
            field(pool, at, ("name", NAME), decode_text)
        }),
        by(until, known.decimals, || {
            field(pool, at, ("decimals", DECIMALS), decode_u8)
        }),
    )
    .await;
    Fields {
        symbol,
        name,
        decimals,
    }
}

/// `known`, or, when it is open, what `ask` agrees on by `until`; nothing is asked after it.
async fn by<V, F>(until: Instant, known: Field<V>, ask: impl FnOnce() -> F) -> Field<V>
where
    F: Future<Output = Result<Option<V>, AgreeError>>,
{
    if !known.is_open() || Instant::now() >= until {
        return known;
    }
    match timeout_at(until, ask()).await {
        Ok(Ok(value)) => Field::Agreed(value),
        // too few answers, or not in time
        Ok(Err(_)) | Err(_) => Field::Open,
    }
}

/// The metadata of a batch's tokens by `until`, in their order (SYNC.md 5.3): each `(token, block, hash)` read at that
/// block, [`AT_ONCE`] at a time. A token with a field open is pending: block 0, that field null.
pub async fn batch<T: RpcTransport>(
    pool: &Pool<T>,
    tokens: &[(Address, u64, B256)],
    until: Instant,
) -> Vec<TokenMetadata> {
    let mut waiting = tokens.iter().enumerate();
    let mut reading = FuturesUnordered::new();
    let mut fields: Vec<Fields> = vec![Fields::OPEN; tokens.len()];
    loop {
        while reading.len() < AT_ONCE
            && let Some((index, &(token, _, hash))) = waiting.next()
        {
            reading
                .push(async move { (index, read(pool, token, Fields::OPEN, (hash, until)).await) });
        }
        let Some((index, read)) = reading.next().await else {
            break;
        };
        if let Some(fields) = fields.get_mut(index) {
            *fields = read;
        }
    }
    (tokens.iter().zip(fields))
        .map(|(&(_, block, _), fields)| {
            let block = if fields.is_open() { 0 } else { block };
            fields.metadata(block)
        })
        .collect()
}

/// One field of `token` at the block `head` names, agreed (SYNC.md 3.3, 5.3): each provider's call, decoded by
/// `decode`, compared as absent or present with its bytes. None when the providers do not agree on it.
async fn field<T, V>(
    pool: &Pool<T>,
    (token, head): (Address, B256),
    (what, selector): (&str, [u8; 4]),
    decode: fn(&[u8]) -> Option<V>,
) -> Result<Option<V>, AgreeError>
where
    T: RpcTransport,
    V: Clone + Send + Encoded + 'static,
{
    let read = format!("the {what} of token {token}");
    let agreed = pool
        // pinned by a block's hash: a provider that lacks the block fails rather than answers otherwise
        .agree(Read::token(&read), |provider| {
            Box::pin(async move {
                let data = Bytes::from(selector.to_vec());
                let called = provider
                    .call_at_with_gas(token, &data, head, GAS, ANSWER_MAX)
                    .await;
                let value = answer(called)
                    .map_err(|error| Attempt::Failed { attempts: 1, error })?
                    .and_then(|bytes| decode(&bytes));
                let mut bytes = Vec::new();
                match &value {
                    Some(value) => {
                        bytes.push(1);
                        value.encode(&mut bytes);
                    }
                    None => bytes.push(0),
                }
                Ok((Answered(value), bytes))
            })
        })
        .await;
    match agreed {
        Ok(agreed) => Ok(agreed.value.0),
        // SYNC.md 5.3: a field the providers do not agree on is null; it pauses nothing
        Err(AgreeError::Disagreement { .. }) => {
            tracing::warn!(%token, field = what, "token metadata not agreed: stored null");
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

/// A field's value as its normalized bytes hold it (SYNC.md 3.5).
trait Encoded {
    /// Appends its bytes.
    fn encode(&self, bytes: &mut Vec<u8>);
}

impl Encoded for String {
    fn encode(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(&u32::try_from(self.len()).unwrap_or(u32::MAX).to_be_bytes());
        bytes.extend_from_slice(self.as_bytes());
    }
}

impl Encoded for u8 {
    fn encode(&self, bytes: &mut Vec<u8>) {
        bytes.push(*self);
    }
}

/// The call's bytes; none when they are more than [`ANSWER_MAX`] in the response or the call failed in execution, which
/// both store null. Any other error, a JSON-RPC one or the request's, is no answer: the provider's answer to the read
/// fails (SYNC.md 5.3).
fn answer(result: Result<Option<Bytes>, RpcError>) -> Result<Option<Bytes>, RpcError> {
    match result {
        Ok(bytes) => Ok(bytes),
        Err(error) if execution_failed(&error) => Ok(None),
        Err(other) => Err(other),
    }
}

/// What a message says of a call that failed in execution (SYNC.md 5.3): a revert, with data or without; out of gas;
/// an invalid or undefined opcode; a stack underflow, overflow or limit; an invalid jump; a write in a static call; return
/// data out of bounds; the call depth; a halt as `EVM error` writes it. Lower case.
const EXECUTION_FAILURES: [&str; 12] = [
    "revert",
    "out of gas",
    "opcode",
    "stack underflow",
    "stack overflow",
    "stack limit",
    "invalid jump",
    "write protection",
    "return data out of bounds",
    "call depth",
    "evm error",
    "evmerror",
];

/// Whether `error` is a call's failure in execution (SYNC.md 5.3): a JSON-RPC error of code 3, or one whose message (or
/// data) says the call reverted or halted. Every other error says nothing of the token.
pub fn execution_failed(error: &RpcError) -> bool {
    let RpcError::Rpc {
        code,
        message,
        data,
    } = error
    else {
        return false;
    };
    let text = format!("{message} {}", data.as_deref().unwrap_or_default()).to_lowercase();
    *code == 3
        || EXECUTION_FAILURES
            .iter()
            .any(|failure| text.contains(failure))
}

/// An ABI `string`, or a `bytes32` up to its first zero byte (SYNC.md 5.3), when it is valid UTF-8 of at most
/// [`MAX_TEXT`] bytes with no zero byte.
pub fn decode_text(bytes: &[u8]) -> Option<String> {
    let text = if bytes.len() == 32 {
        let end = bytes.iter().position(|b| *b == 0).unwrap_or(32);
        bytes.get(..end)?
    } else {
        let offset = usize::try_from(word_value(bytes.get(..32)?)?).ok()?;
        let length_word = bytes.get(offset..offset.checked_add(32)?)?;
        let length = usize::try_from(word_value(length_word)?).ok()?;
        let start = offset.checked_add(32)?;
        bytes.get(start..start.checked_add(length)?)?
    };
    if text.len() > MAX_TEXT || text.contains(&0) {
        return None;
    }
    String::from_utf8(text.to_vec()).ok()
}

/// A `uint8`: one word whose value is below 256.
pub fn decode_u8(bytes: &[u8]) -> Option<u8> {
    if bytes.len() != 32 {
        return None;
    }
    u8::try_from(word_value(bytes)?).ok()
}

/// A word's value when it fits a `u64`.
fn word_value(word: &[u8]) -> Option<u64> {
    let (high, low) = word.split_at_checked(24)?;
    if high.iter().any(|b| *b != 0) {
        return None;
    }
    Some(u64::from_be_bytes(low.try_into().ok()?))
}

#[cfg(test)]
#[path = "metadata_tests.rs"]
mod tests;
