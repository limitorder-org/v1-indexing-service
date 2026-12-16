//! The class of a failed request and its retries (SYNC.md 2.5): `split` (the range is too big: the range sizer
//! refetches it in parts, SYNC.md 2.2), `retry` (the same provider again after a backoff, up to 8 attempts) or `fatal`
//! (the provider's answer is failed for the round, SYNC.md 3.3). The class comes from the HTTP status and the error
//! text: the message, the data and the causes' messages, tried in SYNC.md 2.5's order.

use regex::Regex;
use std::future::Future;
use std::sync::LazyLock;

use super::provider::RpcError;
use super::transport::TransportError;
use crate::backoff;

/// SYNC.md 2.5: a request is tried at most 8 times against one provider.
pub const ATTEMPTS: u32 = 8;

/// What a failed request asks for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorClass {
    /// The range is too big; `hint` is the span the error names, if any.
    Split {
        /// The span the provider names.
        hint: Option<u64>,
    },
    /// Try the same provider again.
    Retry,
    /// The provider cannot answer this request.
    Fatal,
}

/// A request's outcome against one provider after its retries.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Attempt {
    /// The range is too big for this provider (SYNC.md 2.2).
    #[error("range too big (hint {hint:?}): {error}")]
    Split {
        /// The span the error names.
        hint: Option<u64>,
        /// The error.
        error: RpcError,
    },
    /// A fatal error, or the last of the attempts failed: the provider's answer is failed for the round.
    #[error("failed after {attempts} attempts: {error}")]
    Failed {
        /// How many attempts were made.
        attempts: u32,
        /// The last error.
        error: RpcError,
    },
}

/// The texts of SYNC.md 2.5, as patterns. A pattern that does not compile would be a bug of this file, which its tests
/// catch; it then matches nothing.
fn pattern(text: &str) -> Option<Regex> {
    Regex::new(text).ok()
}

fn matches(regex: &LazyLock<Option<Regex>>, text: &str) -> bool {
    regex.as_ref().is_some_and(|regex| regex.is_match(text))
}

/// A rate limit or a quota.
static RATE: LazyLock<Option<Regex>> = LazyLock::new(|| {
    pattern(
        r"(?i)rate.?limit|too many requests|\b429\b|throttl|capacity|exceeded .*(requests|rate|quota|compute units)|backoff",
    )
});
/// Past the head of a backend that lags the one that answered `latest`.
static BEYOND_HEAD: LazyLock<Option<Regex>> = LazyLock::new(|| {
    pattern(
        r"(?i)beyond (the )?(current )?head|extends beyond|out of range|exceeds? (the )?(current )?head|after (the )?(latest|last|current) block|greater than (the )?(latest|current|head)",
    )
});
/// The range or the result set is too big.
static TOO_BIG: LazyLock<Option<Regex>> = LazyLock::new(|| {
    pattern(
        r"(?i)block range|range (is )?too (large|wide|big)|too many (results|logs|blocks)|more than \d+ (results|logs)|result window|response size|response is too big|log response size|exceed(s|ed)? (the )?(max|maximum|limit)|max(imum)? (block )?range|query timeout|payload too large|request entity too large|\b413\b|limited to a \d|returned more than|query returned|range limit|block limit|logs? limit",
    )
});
/// A transient failure.
static TRANSIENT: LazyLock<Option<Regex>> = LazyLock::new(|| {
    pattern(
        r"(?i)timeout|timed out|fetch failed|network|socket|econnreset|econnrefused|enotfound|eai_again|503|502|504|gateway|unavailable|internal error|header not found|unknown block|missing trie node|try again|temporar",
    )
});
/// SYNC.md 2.5 (Not found): a block or header the provider does not have (yet).
static NOT_FOUND: LazyLock<Option<Regex>> = LazyLock::new(|| {
    pattern(
        r"(?i)(header|block)[^.]{0,30}not found|unknown (block|header)|not found[^.]{0,30}(block|header)",
    )
});
/// A split's hint: a number after one of these phrases, a `k` suffix meaning × 1,000.
static HINT_PHRASE: LazyLock<Option<Regex>> = LazyLock::new(|| {
    pattern(r"(?i)(limited to a|max block range|block range limit|up to a)\s*([0-9][0-9,]*)(k?)")
});
/// A split's hint: a `[0x.., 0x..]` pair.
static HINT_PAIR: LazyLock<Option<Regex>> =
    LazyLock::new(|| pattern(r"(?i)\[\s*0x([0-9a-f]+)\s*,\s*0x([0-9a-f]+)\s*\]"));

/// SYNC.md 2.5: method not found, invalid params.
const FATAL_CODES: &[i64] = &[-32_601, -32_602];

/// The class of `error`, a failure of `method`, in SYNC.md 2.5's order: the HTTP status; a rate limit or past the
/// head; too big; a timeout of `eth_getLogs`; transient; the fatal codes; anything else retries.
pub fn classify(method: &str, error: &RpcError) -> ErrorClass {
    let (status, code, text) = match error {
        RpcError::Transport(TransportError::Status { status, body }) => {
            (Some(*status), None, body.clone())
        }
        RpcError::Transport(TransportError::Timeout) => (None, None, "TimeoutError".to_owned()),
        RpcError::Transport(TransportError::Network(text)) | RpcError::Decode(text) => {
            (None, None, text.clone())
        }
        RpcError::Rpc {
            code,
            message,
            data,
        } => {
            let mut text = message.clone();
            if let Some(data) = data {
                text.push(' ');
                text.push_str(data);
            }
            (None, Some(*code), text)
        }
    };
    match status {
        Some(413) => {
            return ErrorClass::Split {
                hint: hint_of(error, &text),
            };
        }
        Some(status) if status == 429 || status >= 500 => return ErrorClass::Retry,
        Some(_) | None => {}
    }
    if matches(&RATE, &text) || matches(&BEYOND_HEAD, &text) {
        return ErrorClass::Retry;
    }
    if matches(&TOO_BIG, &text) {
        return ErrorClass::Split {
            hint: hint_of(error, &text),
        };
    }
    if text.contains("TimeoutError") {
        return if method == "eth_getLogs" {
            ErrorClass::Split { hint: None }
        } else {
            ErrorClass::Retry
        };
    }
    if matches(&TRANSIENT, &text) {
        return ErrorClass::Retry;
    }
    if code.is_some_and(|code| FATAL_CODES.contains(&code)) {
        return ErrorClass::Fatal;
    }
    ErrorClass::Retry
}

/// SYNC.md 2.5 (Not found): an error of class `retry` whose text says the block or header is not found or unknown.
pub fn is_not_found(method: &str, error: &RpcError) -> bool {
    if classify(method, error) != ErrorClass::Retry {
        return false;
    }
    let text = match error {
        RpcError::Rpc { message, data, .. } => {
            format!("{message} {}", data.as_deref().unwrap_or_default())
        }
        RpcError::Transport(TransportError::Status { body, .. }) => body.clone(),
        RpcError::Transport(TransportError::Network(text)) | RpcError::Decode(text) => text.clone(),
        RpcError::Transport(TransportError::Timeout) => return false,
    };
    matches(&NOT_FOUND, &text)
}

/// The span a `split` error names (SYNC.md 2.5): `data.from`/`data.to`, a `[0x.., 0x..]` pair, or a number after
/// "limited to a", "max block range", "block range limit" or "up to a" (a `k` suffix meaning × 1,000).
fn hint_of(error: &RpcError, text: &str) -> Option<u64> {
    if let RpcError::Rpc {
        data: Some(data), ..
    } = error
        && let Ok(value) = serde_json::from_str::<serde_json::Value>(data)
        && let (Some(from), Some(to)) = (
            value.get("from").and_then(quantity),
            value.get("to").and_then(quantity),
        )
    {
        return to.checked_sub(from)?.checked_add(1);
    }
    if let Some(pair) = HINT_PAIR.as_ref().and_then(|regex| regex.captures(text)) {
        let from = u64::from_str_radix(pair.get(1)?.as_str(), 16).ok()?;
        let to = u64::from_str_radix(pair.get(2)?.as_str(), 16).ok()?;
        return to.checked_sub(from)?.checked_add(1);
    }
    let phrase = HINT_PHRASE.as_ref()?.captures(text)?;
    let number: u64 = phrase.get(2)?.as_str().replace(',', "").parse().ok()?;
    if phrase.get(3).is_some_and(|k| !k.as_str().is_empty()) {
        number.checked_mul(1_000)
    } else {
        Some(number)
    }
}

fn quantity(value: &serde_json::Value) -> Option<u64> {
    match value {
        serde_json::Value::Number(number) => number.as_u64(),
        serde_json::Value::String(text) => match text.trim().strip_prefix("0x") {
            Some(hex) => u64::from_str_radix(hex, 16).ok(),
            None => text.trim().parse().ok(),
        },
        serde_json::Value::Null
        | serde_json::Value::Bool(_)
        | serde_json::Value::Array(_)
        | serde_json::Value::Object(_) => None,
    }
}

/// Runs `call` against one provider with SYNC.md 2.5's retries: a `retry` error waits the backoff and tries again,
/// up to 8 attempts; a `split` error of `eth_getLogs` returns at once (the range sizer handles it), and of any other
/// method is retried like a `retry` one; a `fatal` error, or the 8th failure, makes the answer failed.
pub async fn with_retries<R, F, Fut>(method: &str, mut call: F) -> Result<R, Attempt>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<R, RpcError>>,
{
    let mut attempt: u32 = 0;
    loop {
        let error = match call().await {
            Ok(answer) => return Ok(answer),
            Err(error) => error,
        };
        attempt = attempt.saturating_add(1); // at most ATTEMPTS
        match classify(method, &error) {
            ErrorClass::Split { hint } if method == "eth_getLogs" => {
                return Err(Attempt::Split { hint, error });
            }
            ErrorClass::Fatal => {
                return Err(Attempt::Failed {
                    attempts: attempt,
                    error,
                });
            }
            ErrorClass::Retry | ErrorClass::Split { .. } if attempt >= ATTEMPTS => {
                return Err(Attempt::Failed {
                    attempts: attempt,
                    error,
                });
            }
            ErrorClass::Retry | ErrorClass::Split { .. } => {
                // attempt is at least 1 here
                tokio::time::sleep(backoff::delay(attempt.saturating_sub(1))).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rpc(code: i64, message: &str, data: Option<&str>) -> RpcError {
        RpcError::Rpc {
            code,
            message: message.to_owned(),
            data: data.map(str::to_owned),
        }
    }

    fn status(status: u16, body: &str) -> RpcError {
        RpcError::Transport(TransportError::Status {
            status,
            body: body.to_owned(),
        })
    }

    /// Spec: SYNC 2.5 (the classes and their order: the status, a rate limit or past the head, too big, a timeout of
    /// eth_getLogs, transient, the fatal codes, else retry)
    #[test]
    fn errors_fall_into_their_classes() {
        let split = |hint| ErrorClass::Split { hint };
        let logs = |error: &RpcError| classify("eth_getLogs", error);
        assert_eq!(logs(&status(413, "")), split(None));
        assert_eq!(logs(&status(429, "slow down")), ErrorClass::Retry);
        assert_eq!(logs(&status(502, "")), ErrorClass::Retry);
        assert_eq!(
            logs(&rpc(
                -32_005,
                "query returned more than 10000 results",
                None
            )),
            split(None)
        );
        assert_eq!(
            logs(&rpc(-32_000, "block range is too wide", None)),
            split(None)
        );
        assert_eq!(
            logs(&rpc(-32_000, "Log response size exceeded", None)),
            split(None)
        );
        assert_eq!(
            logs(&rpc(
                -32_005,
                "daily request count exceeded, request rate limited",
                None
            )),
            ErrorClass::Retry
        );
        assert_eq!(
            logs(&rpc(
                -32_000,
                "block range extends beyond current head block",
                None
            )),
            ErrorClass::Retry,
            "past the head is tried before too big"
        );
        assert_eq!(
            logs(&rpc(-32_005, "limit exceeded", None)),
            ErrorClass::Retry
        );
    }

    /// Spec: SYNC 2.5 (transient texts retry; −32601 and −32602 are fatal only when no text matched; a client-side
    /// timeout splits an eth_getLogs and retries anything else; anything else retries)
    #[test]
    fn codes_and_timeouts_fall_into_their_classes() {
        let split = |hint| ErrorClass::Split { hint };
        let logs = |error: &RpcError| classify("eth_getLogs", error);
        assert_eq!(
            classify("eth_call", &rpc(-32_000, "header not found", None)),
            ErrorClass::Retry
        );
        assert_eq!(
            classify("eth_call", &rpc(-32_000, "missing trie node", None)),
            ErrorClass::Retry
        );
        assert_eq!(
            classify("eth_foo", &rpc(-32_601, "the method does not exist", None)),
            ErrorClass::Fatal
        );
        assert_eq!(
            classify("eth_call", &rpc(-32_602, "invalid argument 1", None)),
            ErrorClass::Fatal
        );
        assert_eq!(
            classify("eth_call", &rpc(-32_602, "please try again", None)),
            ErrorClass::Retry,
            "a transient text is tried before the fatal codes"
        );
        assert_eq!(
            classify("eth_call", &rpc(3, "execution reverted", None)),
            ErrorClass::Retry
        );
        assert_eq!(
            logs(&RpcError::Transport(TransportError::Timeout)),
            split(None)
        );
        assert_eq!(
            classify(
                "eth_getBlockByNumber",
                &RpcError::Transport(TransportError::Timeout)
            ),
            ErrorClass::Retry
        );
        assert_eq!(
            classify(
                "eth_call",
                &RpcError::Transport(TransportError::Network("ECONNRESET".to_owned()))
            ),
            ErrorClass::Retry
        );
    }

    /// Spec: SYNC 2.5 (a split's hint: data.from/to, a [0x.., 0x..] pair, "limited to a N", "max block range N",
    /// "block range limit N", "up to a N", a k suffix meaning × 1,000)
    #[test]
    fn split_hints_name_the_span() {
        let hint = |error: RpcError| match classify("eth_getLogs", &error) {
            ErrorClass::Split { hint } => hint,
            ErrorClass::Retry | ErrorClass::Fatal => panic!("not a split: {error:?}"),
        };
        assert_eq!(
            hint(rpc(
                -32_005,
                "query returned more than 10000 results",
                Some(r#"{"from":"0x10","to":"0x1f"}"#)
            )),
            Some(16)
        );
        assert_eq!(
            hint(rpc(
                -32_005,
                "query returned more than 10000 results. Try with this block range [0x5a0, 0x5df].",
                None
            )),
            Some(64)
        );
        assert_eq!(
            hint(rpc(
                -32_000,
                "eth_getLogs is limited to a 10,000 range",
                None
            )),
            Some(10_000)
        );
        assert_eq!(
            hint(rpc(-32_000, "max block range 2k exceeded", None)),
            Some(2_000)
        );
        assert_eq!(
            hint(rpc(-32_000, "block range limit 500 exceeded", None)),
            Some(500)
        );
        assert_eq!(
            hint(rpc(
                -32_000,
                "log range is limited: up to a 2K block range per request, block range limit",
                None
            )),
            Some(2_000)
        );
        assert_eq!(hint(rpc(-32_000, "too many logs", None)), None);
    }

    /// Spec: SYNC 2.5 (retry errors back off and are retried up to 8 attempts; a split of eth_getLogs returns at once;
    /// a fatal error fails at once)
    #[tokio::test(start_paused = true)]
    async fn retries_stop_at_eight_attempts() {
        use std::sync::atomic::{AtomicU32, Ordering};
        let tries = AtomicU32::new(0);
        let failed = with_retries("eth_call", || async {
            tries.fetch_add(1, Ordering::Relaxed);
            Err::<(), _>(rpc(-32_000, "header not found", None))
        })
        .await;
        assert!(matches!(failed, Err(Attempt::Failed { attempts: 8, .. })));
        assert_eq!(tries.load(Ordering::Relaxed), 8);

        let tries = AtomicU32::new(0);
        let answered = with_retries("eth_call", || async {
            if tries.fetch_add(1, Ordering::Relaxed) < 2 {
                Err(rpc(-32_000, "timeout", None))
            } else {
                Ok(7)
            }
        })
        .await;
        assert_eq!(answered, Ok(7));

        let split = with_retries("eth_getLogs", || async {
            Err::<(), _>(rpc(-32_005, "query returned more than 10000 results", None))
        })
        .await;
        assert!(matches!(split, Err(Attempt::Split { hint: None, .. })));
        let fatal = with_retries("eth_foo", || async {
            Err::<(), _>(rpc(-32_601, "no such method", None))
        })
        .await;
        assert!(matches!(fatal, Err(Attempt::Failed { attempts: 1, .. })));
    }
}
