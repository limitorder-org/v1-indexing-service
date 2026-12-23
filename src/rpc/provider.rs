//! One JSON-RPC provider (SYNC.md 2.5, 3.1): the request envelope, the answer or the provider's error. Retries, the
//! error classes and agreement across providers are layered on top of it (SYNC.md 2.5, 3).

use futures_util::future::join_all;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;
use tokio::time::Instant;

use super::classify::{ATTEMPTS, Attempt, ErrorClass, classify, is_not_found, is_too_big};
use super::transport::{RpcTransport, TransportError};
use crate::backoff;

/// SYNC.md 2.5 (Not found): a call the provider answers as not found is asked again this many times at most...
pub const NOT_FOUND_TRIES: u32 = 10;
/// ...this long apart, in place of the backoff.
pub const NOT_FOUND_WAIT: Duration = Duration::from_millis(50);
/// SYNC.md 2.5 (Batches): a provider that refuses a batch is sent single requests for this long, then one batch is
/// tried again...
pub const BATCH_COOLDOWN: Duration = Duration::from_secs(600);
/// ...the wait doubling at each refusal of the batch tried again, up to this; a batch answered resets it.
pub const BATCH_COOLDOWN_MAX: Duration = Duration::from_secs(3_600);

/// Why a call has no usable answer.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum RpcError {
    /// The request got no JSON-RPC answer.
    #[error(transparent)]
    Transport(#[from] TransportError),
    /// The provider answered with a JSON-RPC error.
    #[error("JSON-RPC error {code}: {message}")]
    Rpc {
        /// Its code.
        code: i64,
        /// Its message.
        message: String,
        /// Its `data`, as JSON text, when it has one.
        data: Option<String>,
    },
    /// The answer is not the JSON a call expects.
    #[error("malformed answer: {0}")]
    Decode(String),
}

#[derive(Serialize)]
struct Request<'a> {
    jsonrpc: &'static str,
    id: u64,
    method: &'a str,
    params: &'a Value,
}

/// A provider of a deployment's `rpc_http` list, known by its index there (CONFIG.md 1: never by URL).
#[derive(Debug)]
pub struct Provider<T> {
    index: usize,
    transport: T,
    next_id: AtomicU64,
    /// The deployment's chain, the label of its metrics (SYNC.md 9).
    label: String,
    /// Whether its calls go as batches or, after it refused one, as single requests (SYNC.md 2.5, Batches).
    batching: Mutex<Batching>,
}

/// SYNC.md 2.5 (Batches): how a provider's calls are sent, as batches or, after a refusal, as single requests.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Batching {
    /// Batches go.
    On,
    /// It refused a batch: single requests until `until`, the end of a wait of `cooldown`, then one batch is tried
    /// again.
    Off { until: Instant, cooldown: Duration },
    /// One batch is tried again after a wait of `cooldown`; every other call goes as single requests meanwhile.
    Trying { cooldown: Duration },
}

/// How one call of [`Provider::batch`] is sent.
enum Sending {
    /// As one batch, batches being on.
    Batch,
    /// As the batch tried again after a refusal's wait of `cooldown`.
    Trial(Duration),
    /// As single requests.
    Singles,
}

impl<T> Provider<T> {
    fn batching(&self) -> std::sync::MutexGuard<'_, Batching> {
        self.batching.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl<T: RpcTransport> Provider<T> {
    /// The provider at `index` of its list.
    pub fn new(index: usize, transport: T) -> Self {
        Self {
            index,
            transport,
            next_id: AtomicU64::new(1),
            label: String::new(),
            batching: Mutex::new(Batching::On),
        }
    }

    /// How the next batch goes: as a batch while batches are on; as single requests while a refusal's wait runs or
    /// another call tries a batch again; once the wait has ended, as the one batch tried again.
    fn sending(&self) -> Sending {
        let mut batching = self.batching();
        match *batching {
            Batching::On => Sending::Batch,
            Batching::Off { until, cooldown } if Instant::now() >= until => {
                *batching = Batching::Trying { cooldown };
                Sending::Trial(cooldown)
            }
            Batching::Off { .. } | Batching::Trying { .. } => Sending::Singles,
        }
    }

    /// Its index in `rpc_http`.
    pub fn index(&self) -> usize {
        self.index
    }

    /// Posts a request's `body`.
    async fn post(&self, body: Vec<u8>) -> Result<Vec<u8>, TransportError> {
        waited(self.transport.post(body)).await
    }

    /// The body of one request.
    fn request(&self, method: &str, params: &Value) -> Result<Vec<u8>, RpcError> {
        serde_json::to_vec(&Request {
            jsonrpc: "2.0",
            id: self.next_id.fetch_add(1, Ordering::Relaxed),
            method,
            params,
        })
        .map_err(|error| RpcError::Decode(error.to_string()))
    }

    /// Calls `method` and decodes its result.
    pub async fn call<R: DeserializeOwned>(
        &self,
        method: &str,
        params: Value,
    ) -> Result<R, RpcError> {
        self.call_counted(method, params, 0, &|_, _| false).await
    }

    /// [`Self::call`] as call `index` of a batch sent as single requests, its answer counted as a block the provider
    /// lacks when `missing` says so (SYNC.md 9, 2.5 "Not found").
    async fn call_counted<R: DeserializeOwned>(
        &self,
        method: &str,
        params: Value,
        index: usize,
        missing: &(dyn Fn(usize, &Value) -> bool + Sync),
    ) -> Result<R, RpcError> {
        let body = self.request(method, &params)?;
        let answered = async {
            let answer = self.post(body).await?;
            let envelope: Value = serde_json::from_slice(&answer)
                .map_err(|error| RpcError::Decode(error.to_string()))?;
            result::<Value>(envelope)
        }
        .await;
        let lacking = answered.as_ref().is_ok_and(|value| missing(index, value));
        let answered = answered.and_then(|value| {
            serde_json::from_value(value).map_err(|error| RpcError::Decode(error.to_string()))
        });
        let outcome = counted(method, answered.as_ref().err(), lacking);
        crate::metrics::rpc_request(&self.label, (self.index, method, outcome));
        answered
    }

    /// [`Self::call`], reading at most `most` bytes of the response: none for a longer one, which is an answer all the
    /// same (SYNC.md 5.3).
    pub async fn call_up_to<R: DeserializeOwned>(
        &self,
        method: &str,
        params: Value,
        most: usize,
    ) -> Result<Option<R>, RpcError> {
        let body = self.request(method, &params)?;
        let answer = waited(self.transport.post_up_to(body, most)).await;
        let answered = answer.map_err(RpcError::from).and_then(|answer| {
            let Some(bytes) = answer else {
                return Ok(None);
            };
            let envelope: Value = serde_json::from_slice(&bytes)
                .map_err(|error| RpcError::Decode(error.to_string()))?;
            result::<R>(envelope).map(Some)
        });
        let outcome = counted(method, answered.as_ref().err(), false);
        crate::metrics::rpc_request(&self.label, (self.index, method, outcome));
        answered
    }

    /// Labels the provider's metrics with its deployment's chain.
    pub(crate) fn set_label(&mut self, label: &str) {
        label.clone_into(&mut self.label);
    }

    /// Calls each `(method, params)` in one JSON-RPC batch, one request and one round trip (SYNC.md 2.5, Batches); each
    /// call's answer in the order asked, and counted on its own (SYNC.md 9); a call the answer lacks fails on its own. A
    /// provider that refuses a batch (an answer that is not an array, or an HTTP status 4xx other than 429) is sent this
    /// batch's calls as single requests, concurrently, and every later batch's for `BATCH_COOLDOWN`; then one batch is
    /// tried again, the other calls still single meanwhile: answered, batches go on, and the next refusal's wait is
    /// `BATCH_COOLDOWN` again; refused, the wait doubles, up to `BATCH_COOLDOWN_MAX`; any other end lets the next batch
    /// be tried again. Each refusal is logged with the batch's calls, and with the wait it starts, if any; each batch
    /// sent as single requests is counted (SYNC.md 9). Any other error of the request itself (429, 5xx, a timeout, the
    /// network) is the whole batch's.
    pub async fn batch(
        &self,
        calls: &[(&str, Value)],
    ) -> Result<Vec<Result<Value, RpcError>>, RpcError> {
        self.batch_counted(calls, &|_, _| false).await
    }

    /// [`Self::batch`], each call's answer counted as a block the provider lacks when `missing` says so (SYNC.md 9, 2.5
    /// "Not found"): for a caller that asks such an answer again after 50 ms.
    pub(crate) async fn batch_counted(
        &self,
        calls: &[(&str, Value)],
        missing: &(dyn Fn(usize, &Value) -> bool + Sync),
    ) -> Result<Vec<Result<Value, RpcError>>, RpcError> {
        if calls.is_empty() {
            return Ok(Vec::new());
        }
        let trial = match self.sending() {
            Sending::Batch => None,
            Sending::Trial(cooldown) => Some(Trial {
                provider: self,
                cooldown,
                settled: false,
            }),
            Sending::Singles => {
                crate::metrics::rpc_batch_fallback(
                    &self.label,
                    self.index,
                    crate::metrics::labels::batch_fallback::WAITING,
                );
                return Ok(self.singles(calls, missing).await);
            }
        };
        let first = self.next_id.fetch_add(
            u64::try_from(calls.len()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        let requests: Vec<Request<'_>> = (calls.iter().zip(first..))
            .map(|((method, params), id)| Request {
                jsonrpc: "2.0",
                id,
                method,
                params,
            })
            .collect();
        let body =
            serde_json::to_vec(&requests).map_err(|error| RpcError::Decode(error.to_string()))?;
        let answer = match self.post(body).await {
            Ok(answer) => answer,
            Err(TransportError::Status { status, .. }) if refuses(status) => {
                self.refused(trial, &format!("HTTP {status}"), calls.len());
                return Ok(self.singles(calls, missing).await);
            }
            Err(error) => {
                for (method, _) in calls {
                    crate::metrics::rpc_request(
                        &self.label,
                        (self.index, method, crate::metrics::labels::result::ERROR),
                    );
                }
                return Err(error.into());
            }
        };
        let Ok(Value::Array(envelopes)) = serde_json::from_slice::<Value>(&answer) else {
            self.refused(trial, "no array in answer", calls.len());
            return Ok(self.singles(calls, missing).await);
        };
        if let Some(trial) = trial {
            trial.answered();
        }
        let mut by_id: std::collections::BTreeMap<u64, Value> = envelopes
            .into_iter()
            .filter_map(|envelope| Some((envelope.get("id")?.as_u64()?, envelope)))
            .collect();
        let ids: Vec<u64> = (first..).take(calls.len()).collect();
        // a call the answer lacks failed on its own, of class `retry` (SYNC.md 2.5)
        Ok(ids
            .iter()
            .zip(calls)
            .enumerate()
            .map(|(index, (id, (method, _)))| {
                let answer = by_id
                    .remove(id)
                    .ok_or_else(|| RpcError::Decode(format!("no answer for batch id {id}")))
                    .and_then(result::<Value>);
                let lacking = answer.as_ref().is_ok_and(|value| missing(index, value));
                let outcome = counted(method, answer.as_ref().err(), lacking);
                crate::metrics::rpc_request(&self.label, (self.index, method, outcome));
                answer
            })
            .collect())
    }

    /// The provider refused a batch of `calls` calls (`why`): the one tried again, whose wait doubles, or the first
    /// since batches went, whose wait is `BATCH_COOLDOWN`; one sent before an earlier refusal starts no wait. Then
    /// single requests. Each refusal is counted and logged (SYNC.md 2.5, 9).
    fn refused(&self, trial: Option<Trial<'_, T>>, why: &str, calls: usize) {
        crate::metrics::rpc_batch_fallback(
            &self.label,
            self.index,
            crate::metrics::labels::batch_fallback::REFUSED,
        );
        // settled before the lock is taken: a trial dropped unsettled takes it itself
        let tried = trial.map(Trial::settle);
        let cooldown = {
            let mut batching = self.batching();
            let cooldown = match (tried, *batching) {
                // at most BATCH_COOLDOWN_MAX, an hour
                (Some(tried), _) => Some(tried.saturating_mul(2).min(BATCH_COOLDOWN_MAX)),
                (None, Batching::On) => Some(BATCH_COOLDOWN),
                (None, Batching::Off { .. } | Batching::Trying { .. }) => None,
            };
            if let Some(cooldown) = cooldown {
                let until = Instant::now()
                    .checked_add(cooldown)
                    .unwrap_or_else(Instant::now);
                *batching = Batching::Off { until, cooldown };
            }
            cooldown
        };
        match cooldown {
            Some(cooldown) => tracing::warn!(
                chain = self.label,
                provider = self.index,
                why,
                calls,
                cooldown_secs = cooldown.as_secs(),
                "provider refused a JSON-RPC batch of {calls} calls: single requests for {} s, then one batch is \
                 tried again",
                cooldown.as_secs()
            ),
            None => tracing::warn!(
                chain = self.label,
                provider = self.index,
                why,
                calls,
                "provider refused a JSON-RPC batch of {calls} calls: its calls go as single requests"
            ),
        }
    }

    /// The calls as single requests, concurrently, each counted as [`Self::batch_counted`] counts it.
    async fn singles(
        &self,
        calls: &[(&str, Value)],
        missing: &(dyn Fn(usize, &Value) -> bool + Sync),
    ) -> Vec<Result<Value, RpcError>> {
        join_all(calls.iter().enumerate().map(|(index, (method, params))| {
            self.call_counted::<Value>(method, params.clone(), index, missing)
        }))
        .await
    }

    /// One batch of [`Self::batch_noting`] with SYNC.md 2.5's rules (Batches, Not found): each call's error is
    /// classified on its own. A `fatal` one makes the answer failed; a `split` one of `eth_getLogs` returns it (the
    /// caller reads the block by its receipts, 2.3); a `retry` one sends the whole batch again after the backoff, the
    /// attempts counted per batch, at most 8, its calls as single requests once one was refused as too big. A call
    /// answered with a not-found error, or with a value `missing` says is a block the provider lacks, sends the batch
    /// again after 50 ms instead, at most 10 times, before the answer is failed. The answers, in the order asked.
    async fn one_batch(
        &self,
        calls: &[(&str, Value)],
        missing: &(dyn Fn(usize, &Value) -> bool + Sync),
        absent: u32,
        lacks: &(dyn Fn() + Sync),
    ) -> Result<Vec<Value>, Attempt> {
        let (mut attempt, mut absent, mut apart) = (0_u32, absent, false);
        loop {
            let failed = match self.sent(calls, missing, apart).await {
                Ok(answers) => match settled(calls, answers, missing) {
                    Settled::Answers(values) => return Ok(values),
                    Settled::Failed(error) => {
                        // attempts stay below ATTEMPTS
                        return Err(Attempt::Failed {
                            attempts: attempt.saturating_add(1),
                            error,
                        });
                    }
                    Settled::Split(hint, error) => return Err(Attempt::Split { hint, error }),
                    Settled::Absent(error) => {
                        lacks();
                        absent = absent.saturating_add(1); // at most NOT_FOUND_TRIES
                        if absent > NOT_FOUND_TRIES {
                            // both counts stay below a few dozen
                            return Err(Attempt::Failed {
                                attempts: attempt.saturating_add(absent),
                                error,
                            });
                        }
                        tokio::time::sleep(NOT_FOUND_WAIT).await;
                        continue;
                    }
                    Settled::Retry(error, big) => {
                        apart |= big;
                        error
                    }
                },
                Err(error) if classify("batch", &error) == ErrorClass::Fatal => {
                    // attempts stay below ATTEMPTS
                    return Err(Attempt::Failed {
                        attempts: attempt.saturating_add(1),
                        error,
                    });
                }
                Err(error) => error,
            };
            attempt = attempt.saturating_add(1); // at most ATTEMPTS
            if attempt >= ATTEMPTS {
                return Err(Attempt::Failed {
                    attempts: attempt,
                    error: failed,
                });
            }
            // attempt is at least 1 here
            tokio::time::sleep(backoff::delay(attempt.saturating_sub(1))).await;
        }
    }

    /// A batch's answers: sent as [`Self::batch_counted`] sends it, or, `apart`, its calls as single requests, a call
    /// of it having been refused as too big (SYNC.md 2.5, Batches).
    async fn sent(
        &self,
        calls: &[(&str, Value)],
        missing: &(dyn Fn(usize, &Value) -> bool + Sync),
        apart: bool,
    ) -> Result<Vec<Result<Value, RpcError>>, RpcError> {
        if !apart {
            return self.batch_counted(calls, missing).await;
        }
        let refused = crate::metrics::labels::batch_fallback::REFUSED;
        crate::metrics::rpc_batch_fallback(&self.label, self.index, refused);
        Ok(self.singles(calls, missing).await)
    }

    /// Whether a refusal's wait is running or a batch is being tried again (SYNC.md 2.5): its calls go as single
    /// requests.
    pub fn sends_singles(&self) -> bool {
        *self.batching() != Batching::On
    }
}

/// The batch tried again after a wait of `cooldown` (SYNC.md 2.5, Batches): refused, the wait doubles; answered,
/// batches go on; any other end (an error that is no refusal, a call abandoned, 10.4) lets the next batch be tried.
struct Trial<'p, T> {
    provider: &'p Provider<T>,
    cooldown: Duration,
    settled: bool,
}

impl<T> Trial<'_, T> {
    /// It ends refused: its wait, which `Provider::refused` doubles.
    fn settle(mut self) -> Duration {
        self.settled = true;
        self.cooldown
    }

    /// The provider answered it: batches go on, and the next refusal's wait is `BATCH_COOLDOWN` again.
    fn answered(mut self) {
        self.settled = true;
        *self.provider.batching() = Batching::On;
        tracing::info!(
            chain = self.provider.label,
            provider = self.provider.index,
            "provider answered a JSON-RPC batch again: batches go on"
        );
    }
}

impl<T> Drop for Trial<'_, T> {
    fn drop(&mut self) {
        if !self.settled {
            *self.provider.batching() = Batching::Off {
                until: Instant::now(),
                cooldown: self.cooldown,
            };
        }
    }
}

/// SYNC.md 2.5, Batches: an HTTP status that refuses a batch, 4xx but 429 (a rate limit, retried); 413 too, a batch too
/// big for the provider, which single requests avoid.
fn refuses(status: u16) -> bool {
    (400..500).contains(&status) && status != 429
}

/// What a batch's answers mean together (SYNC.md 2.5, Batches).
enum Settled {
    /// Every call answered.
    Answers(Vec<Value>),
    /// A call failed for good.
    Failed(RpcError),
    /// A call of `eth_getLogs` was refused as too big.
    Split(Option<u64>, RpcError),
    /// A call names a block the provider does not have yet.
    Absent(RpcError),
    /// A call should be tried again after the backoff; whether one was refused as too big, which sends them apart.
    Retry(RpcError, bool),
}

/// The batch's outcome: a fatal call first, then a split, then a block not found, then a retry.
fn settled(
    calls: &[(&str, Value)],
    answers: Vec<Result<Value, RpcError>>,
    missing: &(dyn Fn(usize, &Value) -> bool + Sync),
) -> Settled {
    let (mut split, mut absent, mut retry, mut big) = (None, None, None, false);
    let mut values = Vec::with_capacity(answers.len());
    for (index, ((method, _), answer)) in calls.iter().zip(answers).enumerate() {
        match answer {
            Ok(value) if missing(index, &value) => {
                absent.get_or_insert_with(|| {
                    RpcError::Decode(format!("{method}: the provider lacks the block"))
                });
            }
            Ok(value) => values.push(value),
            Err(error) => match classify(method, &error) {
                ErrorClass::Fatal => return Settled::Failed(error),
                ErrorClass::Split { hint } if *method == "eth_getLogs" => {
                    split.get_or_insert((hint, error));
                }
                ErrorClass::Retry if is_not_found(method, &error) => {
                    absent.get_or_insert(error);
                }
                ErrorClass::Split { .. } | ErrorClass::Retry => {
                    big |= is_too_big(method, &error);
                    retry.get_or_insert(error);
                }
            },
        }
    }
    if let Some((hint, error)) = split {
        Settled::Split(hint, error)
    } else if let Some(error) = absent {
        Settled::Absent(error)
    } else if let Some(error) = retry {
        Settled::Retry(error, big)
    } else {
        Settled::Answers(values)
    }
}

/// The `result` a call's answer counts under in `olobook_rpc_requests_total` (SYNC.md 9): `not_found` for SYNC.md 2.5's
/// "Not found", a JSON-RPC error of class `retry` whose text says the block or header is not found or unknown, or an
/// answer `lacking`, which its caller takes for a block the provider lacks; `error` for every other failure, the
/// request's own (429, 5xx, a timeout, the network) included; `ok` for any other answer.
fn counted(method: &str, error: Option<&RpcError>, lacking: bool) -> &'static str {
    use crate::metrics::labels::result;
    match error {
        None if lacking => result::NOT_FOUND,
        None => result::OK,
        Some(error @ RpcError::Rpc { .. }) if is_not_found(method, error) => result::NOT_FOUND,
        Some(_) => result::ERROR,
    }
}

/// The answer to `request`: however it ends, the task that waited for it is moving (API.md 2.2).
async fn waited<R>(request: impl Future<Output = R>) -> R {
    let answer = request.await;
    super::watched::request_ended();
    answer
}

/// The `result` of a JSON-RPC response, or its `error`.
fn result<R: DeserializeOwned>(mut envelope: Value) -> Result<R, RpcError> {
    if let Some(error) = envelope.get("error").filter(|e| !e.is_null()) {
        return Err(RpcError::Rpc {
            code: error
                .get("code")
                .and_then(Value::as_i64)
                .unwrap_or_default(),
            message: error
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
            data: error.get("data").map(Value::to_string),
        });
    }
    let value = envelope
        .get_mut("result")
        .map(Value::take)
        .ok_or_else(|| RpcError::Decode("neither result nor error".to_owned()))?;
    serde_json::from_value(value).map_err(|error| RpcError::Decode(error.to_string()))
}

#[path = "provider_batched.rs"]
mod batched;
pub use batched::{BATCH_CALLS, BATCHES_IN_FLIGHT};

#[cfg(test)]
#[path = "provider_tests.rs"]
mod tests;
