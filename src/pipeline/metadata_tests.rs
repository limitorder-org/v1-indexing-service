//! Token metadata (SYNC.md 5.3): what decodes, what a provider's answer says, how the fields are agreed, and the time a
//! batch's tokens have.

use super::*;
use crate::config::Finality;
use crate::pipeline::paced::{self, NOW, Paced, Says};
use crate::rpc::agree::Settings;
use crate::rpc::{Provider, TransportError};
use crate::test_support::ManualClock;
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn word(value: u64) -> Vec<u8> {
    let mut w = vec![0_u8; 24];
    w.extend_from_slice(&value.to_be_bytes());
    w
}

/// An ABI string of `text`.
fn string(text: &[u8]) -> Vec<u8> {
    let mut bytes = word(32);
    bytes.extend(word(u64::try_from(text.len()).unwrap()));
    bytes.extend(text);
    bytes.resize(64 + text.len().div_ceil(32) * 32, 0);
    bytes
}

/// Spec: SYNC 5.3 (a text is a string, or a bytes32 read up to its first zero byte; decimals a uint8), SCHEMA 3.3
#[test]
fn metadata_decodes_as_the_book_reads_it() {
    assert_eq!(decode_text(&string(b"WBNB")).as_deref(), Some("WBNB"));
    let mut bytes32 = b"MKR".to_vec();
    bytes32.resize(32, 0);
    assert_eq!(decode_text(&bytes32).as_deref(), Some("MKR"));
    assert_eq!(decode_text(&[1, 2, 3]), None);
    assert_eq!(decode_u8(&word(18)), Some(18));
    assert_eq!(decode_u8(&word(256)), None);
}

/// Spec: SYNC 5.3 (a text decodes only when it is valid UTF-8 with no zero byte and at most 256 bytes; any other is
/// null), SCHEMA 3.3
#[test]
fn a_text_with_a_zero_byte_or_past_256_bytes_is_null() {
    assert_eq!(decode_text(&string(b"A\0B")), None);
    assert_eq!(decode_text(&string(b"\0")), None);
    let most = "é".repeat(128);
    assert_eq!(most.len(), 256);
    assert_eq!(decode_text(&string(most.as_bytes())), Some(most.clone()));
    assert_eq!(decode_text(&string(format!("{most}a").as_bytes())), None);
    assert_eq!(decode_text(&string(&[0xff, 0xfe])), None);
    // a bytes32 ends at its first zero byte, so it holds none
    let mut bytes32 = b"A\0B".to_vec();
    bytes32.resize(32, 0);
    assert_eq!(decode_text(&bytes32).as_deref(), Some("A"));
}

/// A call's answer: its bytes, or a revert.
type Reply = Result<Vec<u8>, ()>;

/// Each provider's answers, by selector; every call it was sent is kept.
struct Token {
    answers: Vec<([u8; 4], Reply)>,
    calls: Mutex<Vec<Value>>,
}

#[derive(Clone)]
struct Scripted(Arc<Token>);

impl RpcTransport for Scripted {
    async fn post(&self, body: Vec<u8>) -> Result<Vec<u8>, TransportError> {
        let call: Value = serde_json::from_slice(&body).unwrap();
        self.0.calls.lock().unwrap().push(call.clone());
        let data: Bytes = serde_json::from_value(call["params"][0]["data"].clone()).unwrap();
        let answer = self
            .0
            .answers
            .iter()
            .find(|(selector, _)| data.as_ref() == selector)
            .map(|(_, answer)| answer.clone())
            .unwrap();
        let response = match answer {
            Ok(bytes) => {
                json!({ "jsonrpc": "2.0", "id": call["id"], "result": Bytes::from(bytes) })
            }
            Err(()) => json!({ "jsonrpc": "2.0", "id": call["id"],
                               "error": { "code": 3, "message": "execution reverted" } }),
        };
        Ok(serde_json::to_vec(&response).unwrap())
    }
}

fn pool(tokens: &[Arc<Token>], threshold: usize) -> Pool<Scripted> {
    let settings = Settings {
        threshold,
        quarantine: Duration::from_secs(60),
        max_head_age: u64::MAX,
        max_head_lag: u64::MAX,
        finality: Finality::Depth(64),
    };
    let providers = tokens
        .iter()
        .enumerate()
        .map(|(index, token)| Provider::new(index, Scripted(Arc::clone(token))))
        .collect();
    Pool::new(
        providers,
        settings,
        Arc::new(ManualClock::new_for_test(1_000)),
    )
}

fn token(symbol: &[u8], name: Reply, decimals: u64) -> Arc<Token> {
    Arc::new(Token {
        answers: vec![
            (SYMBOL, Ok(string(symbol))),
            (NAME, name),
            (DECIMALS, Ok(word(decimals))),
        ],
        calls: Mutex::new(Vec::new()),
    })
}

const TOKEN: Address = Address::repeat_byte(0x71);
const HEAD: B256 = B256::repeat_byte(0x4e);

/// The metadata of one token of a batch, read at block 77.
async fn agreed<T: RpcTransport>(pool: &Pool<T>) -> TokenMetadata {
    let read = batch(pool, &[(TOKEN, 77, HEAD)], Instant::now() + BOUND).await;
    assert_eq!(read.len(), 1);
    read[0].clone()
}

/// Spec: SYNC 5.3 (each call names its gas, 30,000,000; each field is agreed on its own, and one the providers do
/// not agree on is null and pauses nothing), SYNC 3.3 (a value needs `T` votes), 3.6
#[tokio::test]
async fn each_field_is_agreed_on_its_own_and_one_not_agreed_is_null() {
    let name = || Ok(string(b"Token"));
    let tokens = [
        token(b"AAA", name(), 18),
        token(b"BBB", name(), 18),
        token(b"CCC", name(), 6),
    ];
    let pool = pool(&tokens, 2);
    let metadata = agreed(&pool).await;
    assert_eq!(
        metadata,
        TokenMetadata {
            symbol: None,
            name: Some("Token".to_owned()),
            decimals: Some(18),
            block: 77,
        }
    );
    for token in &tokens {
        for call in token.calls.lock().unwrap().iter() {
            assert_eq!(call["method"], "eth_call");
            assert_eq!(call["params"][0]["gas"], "0x1c9c380");
            assert_eq!(call["params"][0]["to"], json!(TOKEN));
            assert_eq!(call["params"][1]["blockHash"], json!(HEAD));
        }
    }
    assert_eq!(GAS, 30_000_000);
}

/// Spec: SYNC 5.3 (a call that reverts stores null; too few answers is no agreement to store: the field stays open and
/// the token is pending, its metadata block 0), SCHEMA 3.3
#[tokio::test]
async fn a_revert_is_null_and_too_few_answers_leave_the_token_pending() {
    let one = pool(&[token(b"AAA", Err(()), 18)], 1);
    let metadata = agreed(&one).await;
    assert_eq!(metadata.symbol.as_deref(), Some("AAA"));
    assert_eq!((metadata.name, metadata.block), (None, 77));
    let too_few = pool(&[token(b"AAA", Err(()), 18)], 2);
    assert_eq!(agreed(&too_few).await, Fields::OPEN.metadata(0));
}

/// Spec: SYNC 5.3 (a field's answers say nothing of the providers: one unlike the accepted value quarantines no
/// provider, and a field no value agrees on counts in no disagreement), 3.2, 3.3 step 5, 9
#[test]
fn a_fields_answers_judge_no_provider() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let name = || Ok(string(b"Token"));
    // the symbol: the first two answers differ, the third agrees with the first; the decimals: no two agree
    let tokens = [
        token(b"AAA", name(), 18),
        token(b"BBB", name(), 6),
        token(b"AAA", name(), 8),
    ];
    let pool = pool(&tokens, 2);
    let metadata = metrics::with_local_recorder(&recorder, || runtime.block_on(agreed(&pool)));
    assert_eq!(
        (metadata.symbol.as_deref(), metadata.decimals),
        (Some("AAA"), None)
    );
    assert_eq!(pool.healthy(), vec![0, 1, 2], "no provider quarantined");
    assert!(
        !handle.render().contains("olobook_rpc_disagreements_total"),
        "no disagreement counted"
    );
}

/// Spec: SYNC 5.3 (a failure in execution is a JSON-RPC error of code 3 or one whose message says the call reverted
/// or halted; any other error is no answer)
#[test]
fn only_a_failure_in_execution_is_the_tokens_answer() {
    let rpc = |code: i64, message: &str| RpcError::Rpc {
        code,
        message: message.to_owned(),
        data: None,
    };
    let failures = [
        // geth and its forks: a revert with data, one without, the VM's errors
        rpc(3, "execution reverted: not a token"),
        rpc(-32_000, "execution reverted"),
        rpc(-32_000, "out of gas"),
        rpc(-32_000, "invalid opcode: INVALID"),
        rpc(-32_000, "invalid opcode: opcode 0xef not defined"),
        rpc(-32_000, "stack underflow (0 <=> 1)"),
        rpc(-32_000, "stack limit reached 1024 (1023)"),
        rpc(-32_000, "invalid jump destination"),
        rpc(-32_000, "write protection"),
        rpc(-32_000, "return data out of bounds"),
        rpc(-32_000, "max call depth exceeded"),
        // reth's halts, and anvil's
        rpc(-32_000, "EVM error InvalidFEOpcode"),
        rpc(-32_003, "EvmError: StackOverflow"),
        rpc(-32_015, "VM execution error: Reverted"),
    ];
    for failure in &failures {
        assert!(execution_failed(failure), "{failure}");
    }
    let none = [
        rpc(-32_000, "header for hash not found"),
        rpc(-32_000, "missing trie node 0x.. (path )"),
        rpc(-32_000, "execution aborted (timeout = 5s)"),
        rpc(-32_000, "gas limit too high"),
        rpc(-32_000, "intrinsic gas too low"),
        rpc(
            429,
            "Your app has exceeded its compute units per second capacity",
        ),
        rpc(-32_602, "invalid argument 0: json: cannot unmarshal"),
        RpcError::Transport(TransportError::Timeout),
        RpcError::Decode("not JSON".to_owned()),
    ];
    for error in &none {
        assert!(!execution_failed(error), "{error}");
    }
}

/// How one provider of the transient tests answers.
#[derive(Clone, Copy)]
enum Node {
    /// The token's answers: `USDC`, `USD Coin`, 6.
    Answers,
    /// A node that does not have the pinned block yet.
    LacksBlock,
    /// A provider whose request times out.
    TimesOut,
}

impl RpcTransport for Node {
    async fn post(&self, body: Vec<u8>) -> Result<Vec<u8>, TransportError> {
        let call: Value = serde_json::from_slice(&body).unwrap();
        let data: Bytes = serde_json::from_value(call["params"][0]["data"].clone()).unwrap();
        let response = match self {
            Node::Answers => {
                let result = match data.as_ref() {
                    d if d == SYMBOL => string(b"USDC"),
                    d if d == NAME => string(b"USD Coin"),
                    _ => word(6),
                };
                json!({ "jsonrpc": "2.0", "id": call["id"], "result": Bytes::from(result) })
            }
            Node::LacksBlock => json!({ "jsonrpc": "2.0", "id": call["id"],
                "error": { "code": -32_000, "message": "header for hash not found" } }),
            Node::TimesOut => return Err(TransportError::Timeout),
        };
        Ok(serde_json::to_vec(&response).unwrap())
    }
}

fn nodes(nodes: &[Node], threshold: usize) -> Pool<Node> {
    let settings = Settings {
        threshold,
        quarantine: Duration::from_secs(60),
        max_head_age: u64::MAX,
        max_head_lag: u64::MAX,
        finality: Finality::Depth(64),
    };
    let providers = (nodes.iter().enumerate())
        .map(|(index, node)| Provider::new(index, *node))
        .collect();
    Pool::new(
        providers,
        settings,
        Arc::new(ManualClock::new_for_test(1_000)),
    )
}

/// Spec: SYNC 5.3 (a response of more than 16 KiB counts as null, agreed as any other answer, though the text at its
/// start decodes: the token is not pending)
#[tokio::test]
async fn a_field_answered_in_more_than_16_kib_is_null() {
    // 0x and two characters a byte in the response, beside its envelope
    let padded = |bytes: usize| {
        let mut name = string(b"USD Coin");
        name.resize(bytes, 0);
        token(b"USDC", Ok(name), 6)
    };
    let read = |bytes: usize| async move {
        let metadata = agreed(&pool(&[padded(bytes), padded(bytes)], 2)).await;
        assert_eq!(metadata.symbol.as_deref(), Some("USDC"));
        (metadata.name, metadata.block)
    };
    assert_eq!(read(8_000).await, (Some("USD Coin".to_owned()), 77));
    assert_eq!(read(8_192).await, (None, 77));
}

/// Spec: SYNC 5.3 (an error that is no failure in execution is no answer, so a provider that lacks the pinned block
/// and one that times out are no votes for null: with fewer than `T` answers the token is pending, and its metadata is
/// read once the providers answer)
#[tokio::test]
async fn a_provider_without_the_block_is_no_vote_for_null() {
    let lagging = nodes(&[Node::Answers, Node::LacksBlock, Node::TimesOut], 2);
    assert_eq!(agreed(&lagging).await, Fields::OPEN.metadata(0));
    let two = nodes(&[Node::Answers, Node::LacksBlock], 2);
    assert_eq!(agreed(&two).await, Fields::OPEN.metadata(0));
    // read again once the lagging provider has the block
    let caught_up = nodes(&[Node::Answers, Node::LacksBlock, Node::Answers], 2);
    let metadata = agreed(&caught_up).await;
    assert_eq!(
        (
            metadata.symbol.as_deref(),
            metadata.name.as_deref(),
            metadata.decimals
        ),
        (Some("USDC"), Some("USD Coin"), Some(6))
    );
}

/// The metadata of tokens `1..=count` of a batch read at block 7, with how long it took.
async fn read_all(node: &Paced, count: u8) -> (Vec<TokenMetadata>, Duration) {
    let (pool, _) = paced::pool(std::slice::from_ref(node), 1);
    let asked: Vec<_> = (1..=count)
        .map(|n| (paced::token(n), 7, paced::hash(7)))
        .collect();
    let start = Instant::now();
    let read = batch(&pool, &asked, start + BOUND).await;
    (read, start.elapsed())
}

/// Token `n`'s metadata as [`Paced`] answers it, read at `block`.
fn metadata_of(n: u8, block: u64) -> TokenMetadata {
    TokenMetadata {
        symbol: Some(format!("S{n}")),
        name: Some(format!("N{n}")),
        decimals: Some(n),
        block,
    }
}

/// Spec: SYNC 5.3 (a batch's tokens are read 10 at a time, the three fields of each at once, all within 1 s whatever
/// their number; one with a field open then is pending)
#[tokio::test(start_paused = true)]
async fn a_batchs_tokens_have_one_second_together() {
    let node = Paced::new(|_, _| Says::After(Duration::from_millis(400)));
    let (read, took) = read_all(&node, 25).await;
    assert_eq!(took, Duration::from_secs(1));
    let expected: Vec<_> = (1..=25)
        .map(|n| match n {
            1..=20 => metadata_of(n, 7),
            _ => Fields::OPEN.metadata(0),
        })
        .collect();
    assert_eq!(read, expected);
    let at = |millis: u128| {
        let asked = node.asked();
        let tokens: Vec<u8> = (asked.iter())
            .filter(|asked| asked.at == millis)
            .map(|asked| asked.token)
            .collect();
        (
            tokens.len(),
            tokens.first().copied(),
            tokens.last().copied(),
        )
    };
    assert_eq!(at(0), (30, Some(1), Some(10)));
    assert_eq!(at(400), (30, Some(11), Some(20)));
    assert_eq!(at(800), (15, Some(21), Some(25)));
}

/// Spec: SYNC 5.3 (the bound is the batch's: a token that does not answer keeps one of the 10 places, and the others
/// are read in the ones left)
#[tokio::test(start_paused = true)]
async fn a_token_that_does_not_answer_holds_back_no_other() {
    let node = Paced::new(|token, _| match token {
        1 => Says::Never,
        _ => Says::After(Duration::from_millis(200)),
    });
    let (read, took) = read_all(&node, 30).await;
    assert_eq!(took, Duration::from_secs(1));
    assert_eq!(read[0], Fields::OPEN.metadata(0));
    for (n, read) in (2..=30).zip(&read[1..]) {
        assert_eq!(*read, metadata_of(n, 7));
    }
}

/// Spec: SYNC 5.3 (nothing is asked once the second is over: the tokens not come to are pending)
#[tokio::test(start_paused = true)]
async fn no_token_is_asked_after_the_second() {
    let node = Paced::new(|_, _| Says::Never);
    let (read, took) = read_all(&node, 25).await;
    assert_eq!(took, Duration::from_secs(1));
    assert_eq!(read, vec![Fields::OPEN.metadata(0); 25]);
    assert_eq!(node.asked().len(), 30);
}

/// Spec: SYNC 5.3 (a pending token keeps the fields agreed in time, the open ones null; a later read asks for the open
/// ones only), SCHEMA 3.3
#[tokio::test(start_paused = true)]
async fn a_field_agreed_is_kept_and_not_asked_again() {
    let node = Paced::new(|_, field| match field {
        "symbol" => NOW,
        _ => Says::Fails,
    });
    let (read, _) = read_all(&node, 1).await;
    let pending = TokenMetadata {
        symbol: Some("S1".to_owned()),
        ..Fields::OPEN.metadata(0)
    };
    assert_eq!(read, vec![pending]);
    let (pool, _) = paced::pool(std::slice::from_ref(&node), 1);
    let known = Fields {
        symbol: Field::Agreed(Some("KEPT".to_owned())),
        ..Fields::OPEN
    };
    node.answer(|_, _| NOW);
    let until = Instant::now() + BOUND;
    let fields = super::read(&pool, paced::token(1), known, (paced::hash(9), until)).await;
    assert!(!fields.is_open());
    assert_eq!(fields.metadata(9).symbol.as_deref(), Some("KEPT"));
    let again: Vec<_> = (node.asked().iter())
        .filter(|asked| asked.block == paced::hash(9))
        .map(|asked| asked.field)
        .collect();
    assert_eq!(again, vec!["name", "decimals"]);
}

/// Spec: SYNC 5.3 (a field's answers judge no provider: one that fails is no failed answer of 3.2, and one that does
/// not ends no row of them), 3.2
#[tokio::test(start_paused = true)]
async fn a_fields_failure_or_success_counts_for_no_providers_health() {
    let nodes = [Paced::new(|_, _| Says::Fails), Paced::new(|_, _| NOW)];
    let (pool, clock) = paced::pool(&nodes, 1);
    let token = [(paced::token(1), 7, paced::hash(7))];
    for now in [1_000, 1_006, 1_012, 1_018] {
        clock.set_for_test(now);
        let read = batch(&pool, &token, Instant::now() + BOUND).await;
        assert_eq!(read, vec![metadata_of(1, 7)], "the next provider answers");
    }
    assert_eq!(pool.healthy(), vec![0, 1], "its failures quarantine none");

    // the headers of the first provider fail, its tokens answer
    nodes[0].answer(|_, _| NOW);
    nodes[0].serve_headers(false);
    for now in [2_000, 2_006, 2_012] {
        clock.set_for_test(now);
        assert_eq!(pool.agree_hash(9).await.unwrap(), paced::hash(9));
        batch(&pool, &token, Instant::now() + BOUND).await;
    }
    assert_eq!(pool.healthy(), vec![1], "nor do its answers excuse others");
}
