//! What the chain is asked of the configured routers and factories (SYNC.md 7.9), in one batch at one block: which
//! addresses have code (`eth_getCode`), and what the contracts that are to become current ones answer, in one
//! `aggregate3`.

use alloy_primitives::{Address, Bytes};
use olobook_core::state::Sources;
use serde_json::Value;
use std::collections::BTreeSet;

use crate::rpc::agree::{AgreeError, Disputed, Joint, Pool};
use crate::rpc::calls::{code_call, contract_call};
use crate::rpc::multicall::{self, MULTICALL3};
use crate::rpc::{RpcError, RpcTransport};

/// A getter: its signature and its selector.
type Getter = (&'static str, [u8; 4]);

/// Of a router and of a BrokerFactory.
pub(super) const BOOK: Getter = ("book()", [0x05, 0xa8, 0xda, 0x72]);
/// Of a router.
pub(super) const WETH: Getter = ("weth()", [0x3f, 0xc8, 0xce, 0xf3]);
/// Of a FlipStrategyFactory.
pub(super) const BROKER_FACTORY: Getter = ("brokerFactory()", [0xc7, 0x2c, 0x4c, 0x23]);

/// What a contract must answer.
#[derive(Clone, Copy, Debug)]
enum Expected {
    /// This address.
    Is(Address),
    /// What this contract answers the same question, itself included.
    As(Address),
}

/// A question to a contract, and its answer once asked: none for a call that failed or answered no address.
#[derive(Clone, Debug)]
struct Role {
    contract: Address,
    getter: Getter,
    expected: Expected,
    answer: Option<Address>,
}

/// The questions to the contracts that are to become current ones (SYNC.md 7.9).
#[derive(Clone, Debug, Default)]
pub(super) struct Roles(Vec<Role>);

impl Roles {
    /// What the current ones of `becoming` that are not `now`'s must answer: a router the `book` and the WETH of
    /// `now`'s current one, if there is one; a BrokerFactory the `book`; a FlipStrategyFactory the BrokerFactory it is
    /// listed with.
    pub(super) fn of(book: Address, becoming: &Sources, now: &Sources) -> Self {
        let comes = |current: fn(&Sources) -> Option<Address>| {
            current(becoming).filter(|address| current(now) != Some(*address))
        };
        let mut roles = Self::default();
        if let Some(router) = comes(Sources::current_router) {
            let present = now.current_router();
            roles.add(router, BOOK, Expected::Is(book));
            roles.add(router, WETH, Expected::As(present.unwrap_or(router)));
            if let Some(present) = present {
                roles.add(present, WETH, Expected::As(present));
            }
        }
        if let Some(factory) = comes(Sources::current_broker_factory) {
            roles.add(factory, BOOK, Expected::Is(book));
        }
        if let Some(factory) = comes(Sources::current_flip_factory)
            && let Some(serves) = becoming.current_broker_factory()
        {
            roles.add(factory, BROKER_FACTORY, Expected::Is(serves));
        }
        roles
    }

    fn add(&mut self, contract: Address, getter: Getter, expected: Expected) {
        self.0.push(Role {
            contract,
            getter,
            expected,
            answer: None,
        });
    }

    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    fn to(&self, contract: Address) -> impl Iterator<Item = &Role> {
        self.0.iter().filter(move |role| role.contract == contract)
    }

    /// Whether `contract` is asked anything.
    pub(super) fn ask_of(&self, contract: Address) -> bool {
        self.to(contract).next().is_some()
    }

    /// Whether `contract` answered every question to it as it must; not when none was asked of it.
    pub(super) fn prove(&self, contract: Address) -> bool {
        let as_expected = |role: &Role| {
            let expected = match role.expected {
                Expected::Is(address) => Some(address),
                Expected::As(other) => {
                    let mut same = self.to(other).filter(|same| same.getter == role.getter);
                    same.next().and_then(|same| same.answer)
                }
            };
            role.answer.is_some() && role.answer == expected
        };
        self.ask_of(contract) && self.to(contract).all(as_expected)
    }

    /// What `contract` answered, for a log.
    pub(super) fn answered(&self, contract: Address) -> String {
        if !self.ask_of(contract) {
            return "no code yet".to_owned();
        }
        let said = self.to(contract).map(|role| match role.answer {
            Some(answer) => format!("{} {answer}", role.getter.0),
            None => format!("{} nothing", role.getter.0),
        });
        said.collect::<Vec<_>>().join(", ")
    }
}

/// The answers at one block, as a provider gives them.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Answers {
    /// Whether each address asked for has code.
    codes: Vec<bool>,
    /// What each question was answered with.
    roles: Vec<Option<Address>>,
}

/// Answers of one block, named by its hash, have no block to dispute (SYNC.md 3.3 step 5).
impl Disputed for Answers {}

impl Answers {
    /// The answers to `codes` `eth_getCode` calls and, after them, `aggregate3`'s when there is one.
    fn of(codes: usize, values: Vec<Value>) -> Result<Self, RpcError> {
        let bytes = |value| -> Result<Bytes, RpcError> {
            serde_json::from_value(value).map_err(|error| RpcError::Decode(error.to_string()))
        };
        let mut values = values.into_iter();
        let codes = (values.by_ref().take(codes))
            .map(|value| Ok(!bytes(value)?.is_empty()))
            .collect::<Result<_, RpcError>>()?;
        let roles = match values.next() {
            Some(value) => multicall::decode(&bytes(value)?)
                .ok_or_else(|| RpcError::Decode("not an aggregate3 result".to_owned()))?,
            None => Vec::new(),
        };
        Ok(Self {
            codes,
            roles: roles
                .into_iter()
                .map(|answer| address_of(&answer?))
                .collect(),
        })
    }

    /// Their normalized bytes (SYNC.md 3.5).
    fn normalized(&self) -> Vec<u8> {
        let mut bytes: Vec<u8> = self
            .codes
            .iter()
            .map(|has_code| u8::from(*has_code))
            .collect();
        for role in &self.roles {
            bytes.push(u8::from(role.is_some()));
            bytes.extend_from_slice(role.unwrap_or_default().as_slice());
        }
        bytes
    }
}

/// The address an ABI word holds; none for anything else.
fn address_of(answer: &[u8]) -> Option<Address> {
    let word: [u8; 32] = answer.try_into().ok()?;
    let address = Address::from_word(word.into());
    (address.into_word() == word).then_some(address)
}

/// SYNC.md 7.9's one batch: which of `new` have code, and the answers to `roles`, at block `at`, pinned by its hash and
/// agreed.
pub(super) async fn ask<T: RpcTransport>(
    rpc: &Pool<T>,
    (new, roles): (&[Address], &mut Roles),
    at: u64,
) -> Result<BTreeSet<Address>, AgreeError> {
    let name = format!("the configured routers and factories at block {at}");
    let hash = rpc.agree_hash(at).await?;
    let mut calls: Vec<(&'static str, Value)> = new
        .iter()
        .map(|address| code_call(*address, hash))
        .collect();
    if !roles.is_empty() {
        let questions: Vec<(Address, Bytes)> = (roles.0.iter())
            .map(|role| (role.contract, Bytes::from(role.getter.1)))
            .collect();
        // a few calls of 4 bytes always fit; were they not to, the call fails with the read
        let data = multicall::encode(&questions).unwrap_or_default();
        calls.push(contract_call(MULTICALL3, &data, hash));
    }
    let read = Joint {
        name: name.clone(),
        lowest: None,
        calls,
    };
    let decode = |_: usize, values: Vec<Value>| {
        let answers = Answers::of(new.len(), values)?;
        let bytes = answers.normalized();
        Ok((answers, bytes))
    };
    let agreed = rpc.agree_each(&[read], &decode, None).await?;
    let agreed = (agreed.into_iter().next()).ok_or(AgreeError::Unavailable { read: name })?;
    for (role, answer) in roles.0.iter_mut().zip(agreed.value.roles) {
        role.answer = answer;
    }
    let has_code = new.iter().zip(agreed.value.codes).filter(|(_, code)| *code);
    Ok(has_code.map(|(address, _)| *address).collect())
}
