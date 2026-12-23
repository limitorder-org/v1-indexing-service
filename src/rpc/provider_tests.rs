//! Tests of one JSON-RPC provider's batches (SYNC.md 2.5, Batches) against a transport that answers from a script: the
//! per-call errors and the temporary ones, on the real clock; the refusal and its wait of single requests, and the
//! batch tried again, on a paused clock; each answer's `result` in `olobook_rpc_requests_total` (SYNC.md 9).

use super::*;
use serde_json::json;
use std::sync::Mutex;

/// How the scripted provider answers a batch.
#[derive(Clone, Copy)]
enum Batches {
    /// Every call.
    Answer,
    /// This HTTP status.
    Refuse(u16),
    /// An error object in place of the array.
    NoArray,
    /// The array without the last call's answer.
    LoseOne,
    /// No answer, ever.
    Hang,
}

/// A provider that answers each call with its first param, except a method named in `errors` with that error once;
/// its `n`th batch as `batches[n]`, the last of them for every later one.
struct Scripted {
    batches: Vec<Batches>,
    posts: Mutex<Vec<Value>>,
    errors: Mutex<Vec<(&'static str, i64, &'static str)>>,
}

impl RpcTransport for std::sync::Arc<Scripted> {
    async fn post(&self, body: Vec<u8>) -> Result<Vec<u8>, TransportError> {
        let request: Value = serde_json::from_slice(&body).unwrap();
        let batches = {
            let mut posts = self.posts.lock().unwrap();
            let arrays = posts.iter().filter(|post| post.is_array()).count();
            posts.push(request.clone());
            self.batches[arrays.min(self.batches.len() - 1)]
        };
        let answer = |request: &Value| {
            let method = request["method"].as_str().unwrap();
            let mut errors = self.errors.lock().unwrap();
            if let Some(at) = errors.iter().position(|(m, _, _)| *m == method) {
                let (_, code, message) = errors.remove(at);
                return json!({ "jsonrpc": "2.0", "id": request["id"], "error": { "code": code, "message": message } });
            }
            json!({ "jsonrpc": "2.0", "id": request["id"], "result": request["params"][0] })
        };
        let response = match (&request, batches) {
            (Value::Array(_), Batches::Hang) => std::future::pending().await,
            (Value::Array(_), Batches::Refuse(status)) => {
                return Err(TransportError::Status {
                    status,
                    body: "batch requests are not supported".to_owned(),
                });
            }
            (Value::Array(_), Batches::NoArray) => {
                json!({ "jsonrpc": "2.0", "id": null, "error": { "code": -32_600, "message": "batches are off" } })
            }
            (Value::Array(batch), Batches::LoseOne) => {
                Value::Array(batch.iter().take(batch.len() - 1).map(answer).collect())
            }
            (Value::Array(batch), Batches::Answer) => {
                Value::Array(batch.iter().map(answer).collect())
            }
            (single, _) => answer(single),
        };
        Ok(serde_json::to_vec(&response).unwrap())
    }
}

fn provider(
    batches: Vec<Batches>,
    errors: Vec<(&'static str, i64, &'static str)>,
) -> (Provider<std::sync::Arc<Scripted>>, std::sync::Arc<Scripted>) {
    let scripted = std::sync::Arc::new(Scripted {
        batches,
        posts: Mutex::new(Vec::new()),
        errors: Mutex::new(errors),
    });
    (Provider::new(0, std::sync::Arc::clone(&scripted)), scripted)
}

fn calls() -> Vec<(&'static str, Value)> {
    vec![("eth_a", json!([1])), ("eth_b", json!([2]))]
}

fn singles(scripted: &Scripted) -> usize {
    let posts = scripted.posts.lock().unwrap();
    posts.iter().filter(|post| post.is_object()).count()
}

fn batches(scripted: &Scripted) -> usize {
    let posts = scripted.posts.lock().unwrap();
    posts.iter().filter(|post| post.is_array()).count()
}

async fn advance(secs: u64) {
    tokio::time::advance(Duration::from_secs(secs)).await;
}

/// Spec: SYNC 2.5 (Batches: a provider that refuses a batch, by an answer that is not an array or an HTTP status
/// 4xx other than 429, is sent that batch's calls and every later batch's as single requests while its wait runs)
#[tokio::test(start_paused = true)]
async fn a_refused_batch_goes_as_single_requests_while_its_wait_runs() {
    for batches in [
        Batches::Refuse(400),
        Batches::Refuse(404),
        Batches::Refuse(413),
        Batches::NoArray,
    ] {
        let (provider, scripted) = provider(vec![batches], Vec::new());
        let answers = provider.batch(&calls()).await.unwrap();
        assert_eq!(answers, vec![Ok(json!(1)), Ok(json!(2))]);
        assert!(provider.sends_singles());
        provider.batch(&calls()).await.unwrap();
        let posts = scripted.posts.lock().unwrap().len();
        assert_eq!((posts, singles(&scripted)), (5, 4));
    }
}

/// Spec: SYNC 2.5 (Batches: a call other than an `eth_getLogs` refused as too big has its batch's calls sent again as
/// single requests, after the backoff, by either way of settling a batch; the next batch goes as a batch), 9
/// (`olobook_rpc_batch_fallbacks_total{reason="refused"}`)
#[test]
fn a_call_refused_as_too_big_sends_its_batch_as_single_requests() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap();
    // the first call's error is another one: every call's error is looked at
    let errors = vec![
        ("eth_a", -32_000, "try again"),
        ("eth_b", -32_003, "response too large"),
    ];
    metrics::with_local_recorder(&recorder, || {
        runtime.block_on(async {
            for each in [false, true] {
                let (provider, scripted) = provider(vec![Batches::Answer], errors.clone());
                let answers: Vec<Value> = if each {
                    let answers = provider.batched(&calls(), &|_, _| false).await;
                    answers.into_iter().map(Result::unwrap).collect()
                } else {
                    let answers = provider.batch_with_retries(&calls(), &|_, _| false).await;
                    answers.unwrap()
                };
                assert_eq!(answers, vec![json!(1), json!(2)]);
                assert_eq!((batches(&scripted), singles(&scripted)), (1, 2), "{each}");
                assert!(!provider.sends_singles(), "no refusal of batches");
            }
        });
    });
    let fallbacks =
        "olobook_rpc_batch_fallbacks_total{chain=\"\",provider=\"0\",reason=\"refused\"} 2";
    let rendered = handle.render();
    assert!(rendered.lines().any(|line| line == fallbacks), "{rendered}");
}

/// Spec: SYNC 2.5 (Batches: a call that fails with a `retry` error, or with a refusal of the class `split` that names
/// no size, sends the whole batch to that provider again after the backoff)
#[tokio::test]
async fn a_calls_retry_error_sends_the_batch_again() {
    for error in ["rate limit", "Exceeded maximum concurrent connections"] {
        let (provider, scripted) = provider(vec![Batches::Answer], vec![("eth_b", -32_000, error)]);
        let answers = provider
            .batch_with_retries(&calls(), &|_, _| false)
            .await
            .unwrap();
        assert_eq!(answers, vec![json!(1), json!(2)]);
        let posts = scripted.posts.lock().unwrap();
        assert_eq!(posts.len(), 2);
        assert!(posts.iter().all(Value::is_array), "{error}");
    }
}

/// Spec: SYNC 2.5 (Batches: a call that fails with a `fatal` error makes that provider's answer to the read failed)
#[tokio::test]
async fn a_calls_fatal_error_fails_the_answer() {
    let (provider, scripted) = provider(
        vec![Batches::Answer],
        vec![("eth_a", -32_601, "method not found")],
    );
    assert!(matches!(
        provider.batch_with_retries(&calls(), &|_, _| false).await,
        Err(Attempt::Failed { .. })
    ));
    assert_eq!(scripted.posts.lock().unwrap().len(), 1);
}

/// Spec: SYNC 2.5 (Batches: HTTP 429 and 5xx are temporary, retried as a batch; an answer that lacks a call's id
/// fails that call, retried; neither is a refusal)
#[tokio::test]
async fn temporary_errors_and_a_lacking_answer_are_retried_as_a_batch() {
    for first in [Batches::Refuse(429), Batches::Refuse(503), Batches::LoseOne] {
        let (provider, scripted) = provider(vec![first, Batches::Answer], Vec::new());
        let answers = provider
            .batch_with_retries(&calls(), &|_, _| false)
            .await
            .unwrap();
        assert_eq!(answers, vec![json!(1), json!(2)]);
        assert!(!provider.sends_singles());
        assert_eq!(singles(&scripted), 0);
    }
}

/// A provider that answers each call with its first param after 100 ms, and counts the requests it holds at once.
#[derive(Default)]
struct Slow {
    held: Mutex<usize>,
    most: Mutex<usize>,
    sizes: Mutex<Vec<usize>>,
}

impl RpcTransport for std::sync::Arc<Slow> {
    async fn post(&self, body: Vec<u8>) -> Result<Vec<u8>, TransportError> {
        let batch: Vec<Value> = serde_json::from_slice(&body).unwrap();
        self.sizes.lock().unwrap().push(batch.len());
        {
            let mut held = self.held.lock().unwrap();
            *held += 1;
            let mut most = self.most.lock().unwrap();
            *most = (*most).max(*held);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        *self.held.lock().unwrap() -= 1;
        let answers: Vec<Value> = batch
            .iter()
            .map(|call| json!({ "jsonrpc": "2.0", "id": call["id"], "result": call["params"][0] }))
            .collect();
        Ok(serde_json::to_vec(&answers).unwrap())
    }
}

/// Spec: SYNC 2.5 (Batches: a batch holds at most 100 calls; more go as several, sent at once, at most 10 in flight to
/// one provider: 1,150 calls are 12 batches in two waves; the answers are the calls', in order)
#[tokio::test(start_paused = true)]
async fn a_reads_calls_go_in_batches_of_100_ten_at_once() {
    let slow = std::sync::Arc::new(Slow::default());
    let provider = Provider::new(0, std::sync::Arc::clone(&slow));
    let calls: Vec<(&str, Value)> = (0..1_150).map(|n| ("eth_n", json!([n]))).collect();
    let start = Instant::now();
    let answers = provider
        .batch_with_retries(&calls, &|_, _| false)
        .await
        .unwrap();
    assert_eq!(answers, (0..1_150).map(|n| json!(n)).collect::<Vec<_>>());
    let mut sizes = [100; 12];
    sizes[11] = 50;
    assert_eq!(*slow.sizes.lock().unwrap(), sizes);
    assert_eq!(*slow.most.lock().unwrap(), 10);
    assert_eq!(start.elapsed(), Duration::from_millis(200));
}

/// Spec: SYNC 2.5 (Batches: each batch retried on its own; "Not found": a call whose block the provider lacks sends its
/// batch again after 50 ms, and says so): of 250 calls, only the batch of the call answered as not found, the 151st, is
/// sent again, and each answer is judged as the call it answers
#[tokio::test(start_paused = true)]
async fn only_the_batch_of_a_lacking_call_is_sent_again() {
    let (provider, scripted) = provider(
        vec![Batches::Answer],
        vec![("eth_late", -32_000, "header not found")],
    );
    let calls: Vec<(&str, Value)> = (0..250)
        .map(|n| (if n == 150 { "eth_late" } else { "eth_n" }, json!([n])))
        .collect();
    let (misplaced, lacked) = (Mutex::new(0), Mutex::new(0));
    let missing = |index: usize, value: &Value| {
        if *value != json!(index) {
            *misplaced.lock().unwrap() += 1;
        }
        false
    };
    let start = Instant::now();
    let answers = provider
        .batch_noting(&calls, &missing, 0, &|| *lacked.lock().unwrap() += 1)
        .await
        .unwrap();
    assert_eq!(answers, (0..250).map(|n| json!(n)).collect::<Vec<_>>());
    assert_eq!(*misplaced.lock().unwrap(), 0);
    assert_eq!(*lacked.lock().unwrap(), 1);
    assert_eq!(start.elapsed(), NOT_FOUND_WAIT);
    let posts = scripted.posts.lock().unwrap();
    let firsts: Vec<u64> = (posts.iter().map(|post| &post[0]["params"][0]))
        .map(|first| first.as_u64().unwrap())
        .collect();
    assert_eq!(firsts, vec![0, 100, 200, 100]);
}

/// Spec: SYNC 2.5 (Batches: after a refusal, single requests for 10 minutes, then one batch is tried again; refused
/// again, the wait doubles, up to 1 hour: the batches tried again at 10, 10 + 20, 30 + 40, 70 + 60 and 130 + 60
/// minutes)
#[tokio::test(start_paused = true)]
async fn a_batch_refused_again_doubles_the_wait_up_to_an_hour() {
    let (provider, scripted) = provider(vec![Batches::Refuse(404)], Vec::new());
    provider.batch(&calls()).await.unwrap();
    let mut tried = Vec::new();
    // a batch every 30 s for 200 minutes
    for half_minutes in 1..=400_u64 {
        advance(30).await;
        let before = batches(&scripted);
        provider.batch(&calls()).await.unwrap();
        if batches(&scripted) > before {
            tried.push(half_minutes / 2);
        }
    }
    assert_eq!(tried, vec![10, 30, 70, 130, 190]);
    assert!(provider.sends_singles());
}

/// Spec: SYNC 2.5 (Batches: a batch tried again that is answered resumes batches, and the next refusal's wait is 10
/// minutes again: refused at 0 and when tried again at 10 minutes, answered at 30, refused at 31, tried again at 41)
#[tokio::test(start_paused = true)]
async fn a_batch_answered_after_the_wait_resumes_batches_and_resets_it() {
    let refuse = Batches::Refuse(404);
    let (provider, scripted) = provider(vec![refuse, refuse, Batches::Answer, refuse], Vec::new());
    provider.batch(&calls()).await.unwrap();
    advance(600).await;
    provider.batch(&calls()).await.unwrap();
    advance(1_200).await;
    let answers = provider.batch(&calls()).await.unwrap();
    assert_eq!(answers, vec![Ok(json!(1)), Ok(json!(2))]);
    assert!(!provider.sends_singles());
    assert_eq!((batches(&scripted), singles(&scripted)), (3, 4));
    advance(60).await;
    provider.batch(&calls()).await.unwrap();
    advance(599).await;
    provider.batch(&calls()).await.unwrap();
    assert_eq!(batches(&scripted), 4);
    advance(1).await;
    provider.batch(&calls()).await.unwrap();
    assert_eq!(batches(&scripted), 5);
}

/// Spec: SYNC 2.5 (Batches: while the batch tried again is in flight, the other calls go as single requests; one that
/// ends otherwise, an HTTP 5xx or 429 or a call abandoned, leaves the wait as it was, 10 minutes, and lets the next
/// batch be tried again, here refused, so that the wait doubles to 20)
#[tokio::test(start_paused = true)]
async fn a_batch_tried_again_that_ends_otherwise_lets_the_next_be_tried() {
    let scripted = vec![
        Batches::Refuse(404),
        Batches::Refuse(503),
        Batches::Hang,
        Batches::Refuse(429),
        Batches::Refuse(404),
    ];
    let (provider, scripted) = provider(scripted, Vec::new());
    provider.batch(&calls()).await.unwrap();
    advance(600).await;
    assert!(provider.batch(&calls()).await.is_err());
    let tried = calls();
    let (abandoned, meanwhile) = tokio::join!(
        tokio::time::timeout(Duration::from_secs(1), provider.batch(&tried)),
        async {
            tokio::task::yield_now().await;
            provider.batch(&calls()).await
        }
    );
    assert!(abandoned.is_err());
    assert_eq!(meanwhile.unwrap(), vec![Ok(json!(1)), Ok(json!(2))]);
    assert_eq!((batches(&scripted), singles(&scripted)), (3, 4));
    assert!(provider.batch(&calls()).await.is_err());
    provider.batch(&calls()).await.unwrap();
    assert_eq!(batches(&scripted), 5);
    advance(1_199).await;
    provider.batch(&calls()).await.unwrap();
    assert_eq!(batches(&scripted), 5);
    advance(1).await;
    provider.batch(&calls()).await.unwrap();
    assert_eq!(batches(&scripted), 6);
}

/// The counts of `olobook_rpc_requests_total` for `chain` and `method` in `rendered`: `ok`, `error`, `not_found`.
fn results(rendered: &str, chain: &str, method: &str) -> (u64, u64, u64) {
    let count = |result: &str| {
        let series = format!(
            "olobook_rpc_requests_total{{chain=\"{chain}\",provider=\"0\",method=\"{method}\",result=\"{result}\"}}"
        );
        rendered
            .lines()
            .find_map(|line| line.strip_prefix(&series))
            .map_or(0, |value| value.trim().parse().unwrap())
    };
    (count("ok"), count("error"), count("not_found"))
}

/// A provider of chain `chain` that answers its batches as `batches` and `errors` once each.
fn labelled(
    chain: &str,
    batches: Vec<Batches>,
    errors: Vec<(&'static str, i64, &'static str)>,
) -> Provider<std::sync::Arc<Scripted>> {
    let (mut provider, _) = provider(batches, errors);
    provider.set_label(chain);
    provider
}

/// Each class of answer, each provider of its own chain: what [`each_answer_counts_under_its_result`] counts.
async fn ask_each_class() {
    let lacking = |index: usize, value: &Value| index == 0 && value.is_null();
    // a block the provider lacks, answered null eleven times: asked again 10 times, then failed
    let a = labelled("a", vec![Batches::Answer], Vec::new());
    let header = [("eth_getBlockByNumber", json!([null]))];
    assert!(a.batch_with_retries(&header, &lacking).await.is_err());
    // an unknown hash, then its logs; its batch-mate answered both times
    let b = labelled(
        "b",
        vec![Batches::Answer],
        vec![("eth_getLogs", -32_000, "unknown block")],
    );
    let calls = [
        ("eth_getLogs", json!(["0x1"])),
        ("eth_chainId", json!(["0x1"])),
    ];
    b.batch_with_retries(&calls, &|_, _| false).await.unwrap();
    // a rate limit, then the answer
    let c = labelled(
        "c",
        vec![Batches::Answer],
        vec![("eth_call", -32_005, "rate limit exceeded")],
    );
    let call = [("eth_call", json!(["0x1"]))];
    c.batch_with_retries(&call, &|_, _| false).await.unwrap();
    // the request's own 503, then the answer
    let d = labelled("d", vec![Batches::Refuse(503), Batches::Answer], Vec::new());
    let block = [("eth_getBlockByNumber", json!(["0x1"]))];
    d.batch_with_retries(&block, &|_, _| false).await.unwrap();
    // a refused batch's single requests: the lacking header and a transaction no read asks again
    let e = labelled("e", vec![Batches::Refuse(400)], Vec::new());
    let singles = [
        ("eth_getBlockByNumber", json!([null])),
        ("eth_getTransactionByHash", json!([null])),
    ];
    assert!(e.batch_with_retries(&singles, &lacking).await.is_err());
    // single calls: a null no read asks again, and a header not found
    let f = labelled(
        "f",
        vec![Batches::Answer],
        vec![("eth_getLogs", -32_000, "header not found")],
    );
    let none: Value = f.call("eth_getBlockByNumber", json!([null])).await.unwrap();
    assert_eq!(none, Value::Null);
    assert!(
        f.call::<Value>("eth_getLogs", json!(["0x1"]))
            .await
            .is_err()
    );
    // the second of two batches of a step, its lacking call the step's 101st
    let g = labelled("g", vec![Batches::Answer], Vec::new());
    let mut step = vec![("eth_chainId", json!(["0x1"])); BATCH_CALLS];
    step.push(("eth_getBlockByNumber", json!([null])));
    let answers = g
        .batched(&step, &|index, value| {
            index == BATCH_CALLS && value.is_null()
        })
        .await;
    assert!(answers.last().unwrap().is_err());
    // a response read up to a size: a longer one, and one refused
    let h = labelled(
        "h",
        vec![Batches::Answer],
        vec![("eth_call", -32_000, "rate limit")],
    );
    let call = || h.call_up_to::<Value>("eth_call", json!(["0".repeat(100)]), 100);
    assert!(call().await.is_err());
    assert_eq!(call().await, Ok(None));
}

/// Spec: SYNC 9 (`olobook_rpc_requests_total{result}`: `not_found`, an answer of 2.5's "Not found" class, a JSON-RPC
/// error saying the block or header is not found or unknown, or a `null` its read asks again because the provider
/// lacks the block; `error`, every other failure, the request's own included, 429, 5xx, a timeout, the network; `ok`,
/// any other answer), 2.5 (Not found: such an answer is asked again after 50 ms, up to 10 times; each call of a batch
/// counts on its own, and so does each single request of a refused one)
#[test]
fn each_answer_counts_under_its_result() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap();
    metrics::with_local_recorder(&recorder, || runtime.block_on(ask_each_class()));
    let rendered = handle.render();
    let at = |chain, method| results(&rendered, chain, method);
    assert_eq!(
        at("a", "eth_getBlockByNumber"),
        (0, 0, 11),
        "null, 11 times"
    );
    assert_eq!(
        at("b", "eth_getLogs"),
        (1, 0, 1),
        "unknown block, then logs"
    );
    assert_eq!(at("b", "eth_chainId"), (2, 0, 0), "the batch-mate");
    assert_eq!(at("c", "eth_call"), (1, 1, 0), "a rate limit is an error");
    assert_eq!(
        at("d", "eth_getBlockByNumber"),
        (1, 1, 0),
        "a 503 is an error"
    );
    assert_eq!(
        at("e", "eth_getBlockByNumber"),
        (0, 0, 11),
        "single requests"
    );
    assert_eq!(
        at("e", "eth_getTransactionByHash"),
        (11, 0, 0),
        "not asked for its null"
    );
    assert_eq!(
        at("f", "eth_getBlockByNumber"),
        (1, 0, 0),
        "a null of a single call"
    );
    assert_eq!(at("f", "eth_getLogs"), (0, 0, 1), "header not found");
    assert_eq!(at("g", "eth_chainId"), (100, 0, 0), "the first batch, once");
    assert_eq!(
        at("g", "eth_getBlockByNumber"),
        (0, 0, 11),
        "the 101st call"
    );
    assert_eq!(at("h", "eth_call"), (1, 1, 0), "a longer one is an answer");
}
