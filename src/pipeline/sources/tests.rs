//! What the configuration makes of the lists of routers and factories (SYNC.md 7.9, 7.1), against a scripted chain that
//! answers which address has code and what each contract is.

use super::ask::{BOOK, BROKER_FACTORY, WETH};
use super::*;
use crate::config::{Finality, FinalityTag};
use crate::rpc::agree::Settings;
use crate::rpc::{Provider, TransportError};
use crate::test_support::ManualClock;
use alloy_primitives::{B256, U256, keccak256};
use olobook_core::state::types::Cursor;
use olobook_core::state::{DeploymentConfig, FlipFactory};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[path = "../../../tests/integration/support/multicall.rs"]
mod aggregate3;

const BOOK_AT: Address = Address::repeat_byte(0xb0);
const WETH_AT: Address = Address::repeat_byte(0xee);
/// The routers.
const R1: Address = Address::repeat_byte(0x11);
const R2: Address = Address::repeat_byte(0x12);
const R3: Address = Address::repeat_byte(0x13);
/// The BrokerFactories.
const B1: Address = Address::repeat_byte(0x21);
const B2: Address = Address::repeat_byte(0x22);
/// The FlipStrategyFactories.
const F1: Address = Address::repeat_byte(0x31);
const F2: Address = Address::repeat_byte(0x32);
const F3: Address = Address::repeat_byte(0x33);

/// The head of the scripted chain, and the cursor of the state.
const HEAD: u64 = 100;
const CURSOR: u64 = 90;

fn lists(routers: &[Address], brokers: &[Address], flips: &[(Address, Address)]) -> Sources {
    Sources {
        routers: routers.to_vec(),
        broker_factories: brokers.to_vec(),
        flip_factories: flips
            .iter()
            .map(|&(address, broker_factory)| FlipFactory {
                address,
                broker_factory,
            })
            .collect(),
    }
}

/// The lists of most cases: one router, one BrokerFactory and the FlipStrategyFactory that serves it.
fn first() -> Sources {
    lists(&[R1], &[B1], &[(F1, B1)])
}

/// A chain at one block: what has code there, and what each contract answers. Every request is kept.
#[derive(Default)]
struct Chain {
    answers: BTreeMap<(Address, [u8; 4]), Address>,
    /// Contracts with code that answer nothing asked here.
    others: Vec<Address>,
    asked: Mutex<Vec<Value>>,
}

impl Chain {
    fn router(mut self, router: Address, weth: Address) -> Self {
        self.answers.insert((router, BOOK.1), BOOK_AT);
        self.answers.insert((router, WETH.1), weth);
        self
    }

    fn broker_factory(mut self, factory: Address) -> Self {
        self.answers.insert((factory, BOOK.1), BOOK_AT);
        self
    }

    fn flip_factory(mut self, factory: Address, serves: Address) -> Self {
        self.answers.insert((factory, BROKER_FACTORY.1), serves);
        self
    }

    /// The chain with the contracts of [`first`].
    fn with_first() -> Self {
        Chain::default()
            .router(R1, WETH_AT)
            .broker_factory(B1)
            .flip_factory(F1, B1)
    }

    fn has_code(&self, address: Address) -> bool {
        self.others.contains(&address) || self.answers.keys().any(|(of, _)| *of == address)
    }

    /// `aggregate3`'s result: each call's answer, a revert where the contract has no such entry, nothing where there is
    /// no contract.
    fn aggregate(&self, data: &str) -> String {
        let answer = |(to, data): (Address, Vec<u8>)| {
            let answer = self.answers.get(&(to, data.try_into().unwrap()));
            match answer {
                Some(answer) => Some(answer.into_word().to_vec()),
                None => (!self.has_code(to)).then(Vec::new),
            }
        };
        let answers: Vec<_> = aggregate3::calls(data).into_iter().map(answer).collect();
        aggregate3::result(&answers)
    }

    fn answer(&self, request: &Value) -> Value {
        let params = &request["params"];
        let header = |number: u64| {
            json!({ "number": format!("{number:#x}"), "hash": B256::from(U256::from(number)),
                    "parentHash": B256::from(U256::from(number - 1)), "timestamp": "0x3e8" })
        };
        let result = match request["method"].as_str().unwrap() {
            "eth_blockNumber" => json!(format!("{HEAD:#x}")),
            "eth_getBlockByNumber" => {
                let tag = params[0].as_str().unwrap();
                let number = tag
                    .strip_prefix("0x")
                    .map(|hex| u64::from_str_radix(hex, 16).unwrap());
                header(number.unwrap_or(HEAD))
            }
            "eth_getCode" => {
                let address: Address = params[0].as_str().unwrap().parse().unwrap();
                json!(if self.has_code(address) { "0x60" } else { "0x" })
            }
            "eth_call" => json!(self.aggregate(params[0]["data"].as_str().unwrap())),
            other => panic!("{other}"),
        };
        json!({ "jsonrpc": "2.0", "id": request["id"], "result": result })
    }
}

/// The scripted chain behind one provider.
struct Scripted(Arc<Chain>);

impl RpcTransport for Scripted {
    async fn post(&self, body: Vec<u8>) -> Result<Vec<u8>, TransportError> {
        let request: Value = serde_json::from_slice(&body).unwrap();
        self.0.asked.lock().unwrap().push(request.clone());
        let answer = match &request {
            Value::Array(batch) => batch.iter().map(|one| self.0.answer(one)).collect(),
            one => self.0.answer(one),
        };
        Ok(serde_json::to_vec(&answer).unwrap())
    }
}

fn pool(chain: &Arc<Chain>) -> Pool<Scripted> {
    let settings = Settings {
        threshold: 1,
        quarantine: Duration::from_secs(60),
        max_head_age: u64::MAX,
        max_head_lag: u64::MAX,
        finality: Finality::Tag(FinalityTag::Finalized),
    };
    let provider = Provider::new(0, Scripted(Arc::clone(chain)));
    Pool::new(
        vec![provider],
        settings,
        Arc::new(ManualClock::new_for_test(1_000)),
    )
}

/// What `configured` makes of the lists `present` on `chain`, and the requests of the batch: each `eth_getCode`'s
/// address and each contract asked for its role.
async fn settled(chain: Chain, present: &Sources, configured: &Sources) -> (Sources, Vec<Value>) {
    let cursor = Cursor {
        block: CURSOR,
        hash: B256::from(U256::from(CURSOR)),
        time: 1_000,
        finalized_block: CURSOR,
        finalized_hash: B256::from(U256::from(CURSOR)),
    };
    let config = DeploymentConfig {
        chain_id: 1,
        book: BOOK_AT,
    };
    let state = DeploymentState::new(config, present.clone(), Address::ZERO, cursor);
    let chain = Arc::new(chain);
    let settled = settle(&pool(&chain), &state, configured).await.unwrap();
    let asked = std::mem::take(&mut *chain.asked.lock().unwrap());
    (settled, asked)
}

/// The requests that ask about contracts: `eth_getCode` and `eth_call`, one batch's or a request of its own.
fn about_contracts(asked: &[Value]) -> Vec<&Value> {
    let is = |one: &Value| {
        ["eth_getCode", "eth_call"]
            .iter()
            .any(|method| one["method"] == *method)
    };
    (asked.iter())
        .filter(|request| {
            request
                .as_array()
                .map_or(is(request), |batch| batch.iter().any(is))
        })
        .collect()
}

/// Spec: SYNC 7.9 (what each contract is asked: `book()`, `weth()`, `brokerFactory()`)
#[test]
fn the_questions_are_the_contracts_getters() {
    for (signature, selector) in [BOOK, WETH, BROKER_FACTORY] {
        assert_eq!(keccak256(signature)[..4], selector, "{signature}");
    }
}

/// Spec: SYNC 7.9 (the two compared: equal, nothing is read; nor is anything when an address is no longer named, which
/// stays, or when only entries that are not current change places)
#[tokio::test]
async fn nothing_new_asks_nothing() {
    let three = lists(&[R1, R2, R3], &[B1], &[]);
    let cases = [
        (first(), first(), first()),
        // R1 no longer named: it stays, in front
        (
            lists(&[R1, R2], &[B1], &[]),
            lists(&[R2], &[B1], &[]),
            lists(&[R1, R2], &[B1], &[]),
        ),
        (
            three,
            lists(&[R2, R1, R3], &[B1], &[]),
            lists(&[R2, R1, R3], &[B1], &[]),
        ),
        // no list configured
        (first(), Sources::default(), first()),
    ];
    for (present, configured, expected) in cases {
        let (settled, asked) = settled(Chain::with_first(), &present, &configured).await;
        assert_eq!(settled, expected);
        assert!(asked.is_empty());
    }
}

/// Spec: SYNC 7.9 (an address that the state does not list: `eth_getCode` at the agreed head, pinned by its hash, one
/// batch for them all; without code it is added), CONFIG 5.1 step 2 (each before the current one)
#[tokio::test]
async fn addresses_without_code_are_added_by_one_batch() {
    let configured = lists(&[R2, R1], &[B2, B1], &[(F2, B1), (F3, B2), (F1, B1)]);
    let (settled, asked) = settled(Chain::with_first(), &first(), &configured).await;
    assert_eq!(settled, configured);
    let batches = about_contracts(&asked);
    assert_eq!(batches.len(), 1, "one batch: {batches:?}");
    let at = json!({ "blockHash": B256::from(U256::from(HEAD)), "requireCanonical": true });
    let params: Vec<Value> = [R2, B2, F2, F3]
        .map(|address| json!([address, at]))
        .to_vec();
    let calls: Vec<Value> = (batches[0].as_array().unwrap().iter())
        .map(|call| call["params"].clone())
        .collect();
    assert_eq!(calls, params);
}

/// Spec: SYNC 7.9 (an address with code is refused and stays out; the others are taken as configured)
#[tokio::test]
async fn an_address_with_code_is_refused() {
    let configured = lists(&[R2, R3, R1], &[B2, B1], &[(F1, B1)]);
    let chain = Chain {
        others: vec![R3],
        ..Chain::with_first()
    };
    let (settled, _) = settled(chain, &first(), &configured).await;
    assert_eq!(settled, lists(&[R2, R1], &[B2, B1], &[(F1, B1)]));
    // refused alone, in the last place: nothing is added, and the state's current one stays
    let chain = Chain::with_first().router(R2, WETH_AT);
    let configured = lists(&[R1, R2], &[B1], &[(F1, B1)]);
    let (settled, _) = self::settled(chain, &first(), &configured).await;
    assert_eq!(settled, first());
}

/// Spec: SYNC 7.9 (one that is to become a current one: a router's `book()`, the book, and `weth()`, the present
/// current router's; a BrokerFactory's `book()`; a FlipStrategyFactory's `brokerFactory()`, the one it is listed with),
/// CONFIG 5.1 step 6
#[tokio::test]
async fn a_contract_that_answers_as_one_becomes_the_current_one() {
    let present = lists(&[R2, R1], &[B2, B1], &[(F3, B2), (F1, B1)]);
    let configured = lists(&[R1, R2], &[B1, B2], &[(F1, B1), (F3, B2)]);
    let chain = Chain::with_first()
        .router(R2, WETH_AT)
        .broker_factory(B2)
        .flip_factory(F3, B2);
    let (settled, asked) = settled(chain, &present, &configured).await;
    assert_eq!(settled, configured);
    assert_eq!(
        about_contracts(&asked).len(),
        1,
        "one request for every role"
    );
}

/// Spec: SYNC 7.9 (when one answers otherwise, or not at all, having no code, the lists keep the order the state has,
/// the added addresses in front)
#[tokio::test]
async fn a_wrong_role_keeps_the_states_order() {
    let present = lists(&[R2, R1], &[B2, B1], &[(F3, B2), (F1, B1)]);
    let configured = lists(&[R3, R1, R2], &[B1, B2], &[(F1, B1), (F3, B2)]);
    let kept = lists(&[R3, R2, R1], &[B2, B1], &[(F3, B2), (F1, B1)]);
    let right = || {
        Chain::with_first()
            .router(R2, WETH_AT)
            .broker_factory(B2)
            .flip_factory(F3, B2)
    };
    assert_eq!(settled(right(), &present, &configured).await.0, configured);
    let another = Address::repeat_byte(0xaa);
    let other_book = |mut chain: Chain, of: Address| {
        chain.answers.insert((of, BOOK.1), another);
        chain
    };
    let not_deployed = |mut chain: Chain, gone: Address| {
        chain.answers.retain(|(of, _), _| *of != gone);
        chain
    };
    let wrong = [
        ("a router of another book", other_book(right(), R2)),
        ("a router of another WETH", right().router(R2, another)),
        ("a router not deployed", not_deployed(right(), R2)),
        ("a BrokerFactory of another book", other_book(right(), B2)),
        ("a BrokerFactory not deployed", not_deployed(right(), B2)),
        (
            "a FlipStrategyFactory of another BrokerFactory",
            right().flip_factory(F3, B1),
        ),
        (
            "a FlipStrategyFactory not deployed",
            not_deployed(right(), F3),
        ),
    ];
    for (what, chain) in wrong {
        let (settled, _) = settled(chain, &present, &configured).await;
        assert_eq!(settled, kept, "{what}");
    }
    // a new address in the last place has no code, so it answers nothing
    let last = lists(&[R1, R2], &[B1], &[(F1, B1)]);
    let (settled, _) = settled(Chain::with_first(), &first(), &last).await;
    assert_eq!(settled, lists(&[R2, R1], &[B1], &[(F1, B1)]));
}

/// Spec: SYNC 7.9 (an entry is the state's only when it is the same, its list and its BrokerFactory included; an address
/// that the state lists otherwise is refused, and the state's entry stays)
#[tokio::test]
async fn an_address_the_state_lists_otherwise_is_refused() {
    // F1 with another BrokerFactory: nothing is asked of it, and the clones of B1 keep it
    let present = lists(&[R1], &[B2, B1], &[(F1, B1)]);
    let configured = lists(&[R1], &[B2, B1], &[(F1, B2)]);
    let (kept, asked) = settled(Chain::with_first(), &present, &configured).await;
    assert_eq!(kept, present);
    assert!(asked.is_empty());
    // a router in the BrokerFactories' list, with the FlipStrategyFactory that is to serve it
    let present = lists(&[R2, R1], &[B1], &[(F1, B1)]);
    let configured = lists(&[R1], &[R2, B1], &[(F2, R2), (F1, B1)]);
    let (kept, asked) = settled(Chain::with_first(), &present, &configured).await;
    assert_eq!(kept, present);
    assert!(asked.is_empty());
}

/// Spec: SYNC 7.9 (a FlipStrategyFactory is refused with its BrokerFactory, though it has no code itself)
#[tokio::test]
async fn a_flip_strategy_factory_is_refused_with_its_broker_factory() {
    let configured = lists(&[R1], &[B2, B1], &[(F2, B2), (F3, B1), (F1, B1)]);
    let chain = Chain::with_first().broker_factory(B2);
    let (settled, _) = settled(chain, &first(), &configured).await;
    assert_eq!(settled, lists(&[R1], &[B1], &[(F3, B1), (F1, B1)]));
}

/// Spec: SYNC 7.9 (a list that was empty has no current one to keep: the last of the addresses then added to it is its
/// current one at once; the other lists are not held back by it)
#[tokio::test]
async fn the_first_addresses_of_an_empty_list_are_taken_in_order() {
    let present = lists(&[R2, R1], &[], &[]);
    let configured = lists(&[R1, R2], &[B1, B2], &[(F2, B2)]);
    let chain = Chain::default().router(R1, WETH_AT).router(R2, WETH_AT);
    let (settled, _) = settled(chain, &present, &configured).await;
    assert_eq!(settled, configured);
}

/// Spec: SYNC 7.9 (at the cursor when that is higher than the agreed head)
#[tokio::test]
async fn a_cursor_above_the_head_is_asked_at() {
    let cursor = Cursor {
        block: HEAD + 5,
        hash: B256::from(U256::from(HEAD + 5)),
        time: 1_000,
        finalized_block: HEAD,
        finalized_hash: B256::from(U256::from(HEAD)),
    };
    let config = DeploymentConfig {
        chain_id: 1,
        book: BOOK_AT,
    };
    let state = DeploymentState::new(config, first(), Address::ZERO, cursor);
    let chain = Arc::new(Chain::with_first());
    let configured = lists(&[R2, R1], &[B1], &[(F1, B1)]);
    settle(&pool(&chain), &state, &configured).await.unwrap();
    let asked = chain.asked.lock().unwrap();
    let batch = about_contracts(&asked);
    let at = json!({ "blockHash": B256::from(U256::from(HEAD + 5)), "requireCanonical": true });
    assert_eq!(batch[0][0]["params"], json!([R2, at]));
}

/// Spec: SYNC 7.1 (a first start: the current ones of the configuration answer as 7.9 asks of one that is to become
/// current, else it fails; those that are not current are not asked), 9 (the log names the contract and what it
/// answered)
#[tokio::test]
async fn a_first_starts_current_contracts_must_answer() {
    let configured = lists(&[R2, R1], &[B2, B1], &[(F3, B2), (F1, B1)]);
    let wrong = async |chain: Chain, configured: &Sources| {
        let chain = Arc::new(chain);
        check_current(&pool(&chain), BOOK_AT, configured)
            .await
            .unwrap()
    };
    assert_eq!(wrong(Chain::with_first(), &configured).await, None);
    let alone = wrong(Chain::default(), &Sources::default()).await;
    assert_eq!(alone, None, "a book alone");
    let nothing = wrong(Chain::default(), &configured).await;
    let said = "book() nothing, weth() nothing".to_owned();
    assert_eq!(nothing, Some((R1, said)));
    let serves_another = Chain::with_first().flip_factory(F1, B2);
    let said = format!("brokerFactory() {B2}");
    assert_eq!(wrong(serves_another, &configured).await, Some((F1, said)));
    let mut no_weth = Chain::with_first();
    no_weth.answers.remove(&(R1, WETH.1));
    let said = format!("book() {BOOK_AT}, weth() nothing");
    assert_eq!(wrong(no_weth, &configured).await, Some((R1, said)));
}
