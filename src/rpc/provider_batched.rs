//! One provider's answers to many calls at once (SYNC.md 2.5, Batches): the calls in batches of at most
//! [`BATCH_CALLS`], at most [`BATCHES_IN_FLIGHT`] of them at a time, all the calls of one read (10.4, 10.5), or each
//! call settled on its own (3.3, "Reads asked together").

use futures_util::future::{join_all, try_join_all};
use serde_json::Value;

use super::{NOT_FOUND_TRIES, NOT_FOUND_WAIT, Provider, RpcError};
use crate::backoff;
use crate::rpc::classify::{ATTEMPTS, Attempt, ErrorClass, classify, is_not_found, is_too_big};
use crate::rpc::transport::RpcTransport;

/// SYNC.md 2.5, Batches: the most calls one batch holds, below providers' own limits (commonly 1,000).
pub const BATCH_CALLS: usize = 100;

/// SYNC.md 2.5, Batches: the most batches of one step in flight to one provider.
pub const BATCHES_IN_FLIGHT: usize = 10;

/// What became of one call of a batch.
enum Call {
    /// Its answer, or its failure for good.
    Settled(Result<Value, Attempt>),
    /// The provider lacks its block (SYNC.md 2.5, "Not found"): asked again after `NOT_FOUND_WAIT`.
    Absent(RpcError),
    /// An error to retry after the backoff.
    Retry(RpcError),
}

impl<T: RpcTransport> Provider<T> {
    /// [`Self::batch_noting`] with nothing to note, for calls whose block was not asked for before.
    pub async fn batch_with_retries(
        &self,
        calls: &[(&str, Value)],
        missing: &(dyn Fn(usize, &Value) -> bool + Sync),
    ) -> Result<Vec<Value>, Attempt> {
        self.batch_noting(calls, missing, 0, &|| ()).await
    }

    /// The answers of one read's calls, in the order asked: the calls go as batches of at most `BATCH_CALLS`, sent
    /// `BATCHES_IN_FLIGHT` at a time, each with SYNC.md 2.5's rules and its own retries. A call that fails for good
    /// fails them all. The calls' block was already answered as not found `absent` times; `lacks` is called at each
    /// answer saying the provider lacks the block (2.5, "Not found"), before it is asked again: a read of the live mode
    /// then also asks a provider that has named the block (10.4, "Hedged asks").
    pub async fn batch_noting(
        &self,
        calls: &[(&str, Value)],
        missing: &(dyn Fn(usize, &Value) -> bool + Sync),
        absent: u32,
        lacks: &(dyn Fn() + Sync),
    ) -> Result<Vec<Value>, Attempt> {
        let batches: Vec<&[(&str, Value)]> = calls.chunks(BATCH_CALLS).collect();
        let mut answers = Vec::with_capacity(calls.len());
        let mut first: usize = 0;
        for wave in batches.chunks(BATCHES_IN_FLIGHT) {
            let mut sent = Vec::with_capacity(wave.len());
            for batch in wave {
                let start = first;
                sent.push(async move {
                    // an index among the read's calls, far below usize::MAX
                    let named = |at: usize, value: &Value| missing(start.saturating_add(at), value);
                    self.one_batch(batch, &named, absent, lacks).await
                });
                // at most calls.len()
                first = first.saturating_add(batch.len());
            }
            answers.extend(try_join_all(sent).await?.into_iter().flatten());
        }
        Ok(answers)
    }

    /// Each call's answer, in the order asked: the calls go as batches of at most `BATCH_CALLS`, sent
    /// `BATCHES_IN_FLIGHT` at a time, each batch with SYNC.md 2.5's rules and each of its calls settled on its
    /// own (SYNC.md 3.3, "Reads asked together"). A call answered with a value `missing` says is a block the provider
    /// lacks, or with a not-found error, is asked again with its batch after 50 ms, up to 10 times (2.5, "Not found").
    pub async fn batched(
        &self,
        calls: &[(&str, Value)],
        missing: &(dyn Fn(usize, &Value) -> bool + Sync),
    ) -> Vec<Result<Value, Attempt>> {
        let batches: Vec<&[(&str, Value)]> = calls.chunks(BATCH_CALLS).collect();
        let mut answers = Vec::with_capacity(calls.len());
        let mut first: usize = 0;
        for wave in batches.chunks(BATCHES_IN_FLIGHT) {
            let mut sent = Vec::with_capacity(wave.len());
            for batch in wave {
                sent.push(self.settle_each(batch, first, missing));
                // at most calls.len()
                first = first.saturating_add(batch.len());
            }
            for answered in join_all(sent).await {
                answers.extend(answered);
            }
        }
        answers
    }

    /// One batch, its calls settled each on its own (SYNC.md 2.5): a `fatal` error, an answer that does not decode or
    /// a `split` error of `eth_getLogs` fails that call; a `retry` error sends the whole batch again after the
    /// backoff, the attempts counted per batch, at most 8, its calls as single requests once one was refused as too
    /// big; a call the provider lacks sends it again after 50 ms instead, at most 10 times. An error of the request
    /// itself is every call's. `first` is the index in the step's calls of the batch's first call, as `missing` names
    /// it.
    async fn settle_each(
        &self,
        calls: &[(&str, Value)],
        first: usize,
        missing: &(dyn Fn(usize, &Value) -> bool + Sync),
    ) -> Vec<Result<Value, Attempt>> {
        let (mut attempt, mut absent, mut apart) = (0_u32, 0_u32, false);
        // an index among the step's calls, far below usize::MAX
        let lacks = |at: usize, value: &Value| missing(first.saturating_add(at), value);
        loop {
            // attempts stay below ATTEMPTS
            let made = attempt.saturating_add(1);
            let answers = match self.sent(calls, &lacks, apart).await {
                Ok(answers) => answers,
                Err(error)
                    if classify("batch", &error) == ErrorClass::Fatal || made >= ATTEMPTS =>
                {
                    return calls
                        .iter()
                        .map(|_| {
                            Err(Attempt::Failed {
                                attempts: made,
                                error: error.clone(),
                            })
                        })
                        .collect();
                }
                Err(_) => {
                    attempt = made;
                    // attempt is at least 1 here
                    tokio::time::sleep(backoff::delay(attempt.saturating_sub(1))).await;
                    continue;
                }
            };
            let settled: Vec<Call> = calls
                .iter()
                .zip(answers)
                .enumerate()
                .map(|(at, ((method, _), answer))| {
                    // an index among the step's calls, far below usize::MAX
                    call(method, first.saturating_add(at), answer, made, missing)
                })
                .collect();
            apart |= (calls.iter().zip(&settled)).any(
                |((method, _), call)| matches!(call, Call::Retry(error) if is_too_big(method, error)),
            );
            let lacking = settled.iter().any(|call| matches!(call, Call::Absent(_)));
            let retried = settled.iter().any(|call| matches!(call, Call::Retry(_)));
            if lacking && absent < NOT_FOUND_TRIES {
                absent = absent.saturating_add(1); // at most NOT_FOUND_TRIES
                tokio::time::sleep(NOT_FOUND_WAIT).await;
                continue;
            }
            if retried && made < ATTEMPTS {
                attempt = made;
                // attempt is at least 1 here
                tokio::time::sleep(backoff::delay(attempt.saturating_sub(1))).await;
                continue;
            }
            return settled
                .into_iter()
                .map(|call| match call {
                    Call::Settled(answer) => answer,
                    Call::Absent(error) | Call::Retry(error) => Err(Attempt::Failed {
                        // both counts stay below a few dozen
                        attempts: made.saturating_add(absent),
                        error,
                    }),
                })
                .collect();
        }
    }
}

/// One call's answer in a batch's attempt `made`, classified (SYNC.md 2.5).
fn call(
    method: &str,
    index: usize,
    answer: Result<Value, RpcError>,
    made: u32,
    missing: &(dyn Fn(usize, &Value) -> bool + Sync),
) -> Call {
    match answer {
        Ok(value) if missing(index, &value) => Call::Absent(RpcError::Decode(format!(
            "{method}: the provider lacks the block"
        ))),
        Ok(value) => Call::Settled(Ok(value)),
        Err(error) => match classify(method, &error) {
            ErrorClass::Fatal => Call::Settled(Err(Attempt::Failed {
                attempts: made,
                error,
            })),
            ErrorClass::Split { hint } if method == "eth_getLogs" => {
                Call::Settled(Err(Attempt::Split { hint, error }))
            }
            ErrorClass::Retry if is_not_found(method, &error) => Call::Absent(error),
            ErrorClass::Split { .. } | ErrorClass::Retry => Call::Retry(error),
        },
    }
}
