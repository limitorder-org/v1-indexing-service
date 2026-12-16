//! The harness's chain (VERIFICATION.md 2, "Setup"): the frozen fixture of `tests/attribution/fixtures/` loaded into a
//! fresh anvil, and the deployment it records: the contracts, the actors, the markets read back from the book, the
//! clones and their owners, strategies and delegates.

use alloy_primitives::{Address, U256};
use olobook_core::protocol::Tick;
use olobook_core::protocol::config_word::ConfigWord;
use olobook_core::protocol::grid;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::Path;

use crate::support::actions::{Abi, abi_call};
use crate::support::anvil::{Anvil, Fixture};

/// The fixture's directory.
pub(crate) fn fixture() -> Fixture {
    Fixture::load_from(&Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/attribution/fixtures"))
}

fn address(value: &Value) -> Address {
    value
        .as_str()
        .unwrap_or_else(|| panic!("no address: {value}"))
        .parse()
        .unwrap()
}

/// A market of the fixture: its id, config word, key and grid, its tokens and a mid the generator draws ticks around.
#[derive(Clone, Debug)]
pub(crate) struct Market {
    pub(crate) id: u32,
    pub(crate) c: U256,
    pub(crate) k: U256,
    pub(crate) spacing: u32,
    pub(crate) mid: Tick,
    pub(crate) base: Address,
    pub(crate) quote: Address,
    pub(crate) base_decimals: u32,
}

/// A clone of the fixture: its owner, its FlipStrategy (when it has one) and the delegate seated on it (when one is).
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Clone {
    pub(crate) clone: Address,
    pub(crate) owner: Address,
    pub(crate) strategy: Option<Address>,
    pub(crate) delegate: Option<Address>,
}

/// The deployment the fixture records (deployment.json), the markets read from the book.
#[derive(Clone, Debug)]
pub(crate) struct Deployment {
    pub(crate) book: Address,
    pub(crate) router: Address,
    pub(crate) weth: Address,
    pub(crate) broker_factory: Address,
    /// The strategy that is no FlipStrategy (tools/attribution/HostileStrategy.sol).
    pub(crate) hostile_strategy: Address,
    /// The hooked recipient of the receiver hook token (tools/attribution/HarnessTokens.sol).
    pub(crate) recipient: Address,
    pub(crate) sequencer: Address,
    /// The tokens by name: TKA, TKB, WETH, FEE, HOOK, HOST, RCPT.
    pub(crate) tokens: BTreeMap<String, Address>,
    pub(crate) markets: Vec<Market>,
    pub(crate) clones: Vec<Clone>,
    /// The actors by name (params.json's `actors`).
    pub(crate) actors: BTreeMap<String, Address>,
}

impl Deployment {
    /// The deployment of `fixture`, its markets read from the book on `anvil`.
    pub(crate) async fn read(fixture: &Fixture, anvil: &Anvil) -> Deployment {
        let d = &fixture.deployment;
        let book = address(&d["book"]);
        let tokens: BTreeMap<String, Address> = (d["tokens"].as_object().unwrap().iter())
            .map(|(name, a)| (name.clone(), address(a)))
            .collect();
        let mut markets = Vec::new();
        for m in d["markets"].as_array().unwrap() {
            let id = u32::try_from(m["id"].as_u64().unwrap()).unwrap();
            let (base, quote) = (address(&m["base"]), address(&m["quote"]));
            let base_decimals = if base == tokens["TKB"] { 6 } else { 18 };
            markets.push(market(anvil, book, id, (base, quote), base_decimals).await);
        }
        let option = |v: &Value| Some(address(v)).filter(|a| !a.is_zero());
        let clones = (d["clones"].as_array().unwrap().iter())
            .map(|c| Clone {
                clone: address(&c["clone"]),
                owner: address(&c["owner"]),
                strategy: option(&c["strategy"]),
                delegate: option(&c["delegate"]),
            })
            .collect();
        let actors = (d["actors"].as_object().unwrap().iter())
            .map(|(name, a)| (name.clone(), address(a)))
            .collect();
        Deployment {
            book,
            router: address(&d["router"]),
            weth: address(&d["weth"]),
            broker_factory: address(&d["brokerFactory"]),
            hostile_strategy: address(&d["hostileStrategy"]),
            recipient: address(&d["recipient"]),
            sequencer: address(&d["sequencer"]),
            tokens,
            markets,
            clones,
            actors,
        }
    }

    pub(crate) fn actor(&self, name: &str) -> Address {
        *self
            .actors
            .get(name)
            .unwrap_or_else(|| panic!("no actor {name}"))
    }

    pub(crate) fn token(&self, name: &str) -> Address {
        *self
            .tokens
            .get(name)
            .unwrap_or_else(|| panic!("no token {name}"))
    }

    /// A token's decimals: TKB's 6, every other token's 18.
    pub(crate) fn decimals(&self, token: Address) -> u32 {
        if token == self.token("TKB") { 6 } else { 18 }
    }

    /// The clone at `address`, when it is one of the fixture's.
    pub(crate) fn clone_at(&self, address: Address) -> Option<&Clone> {
        self.clones.iter().find(|c| c.clone == address)
    }
}

/// `eth_call` of `data` to `to` at the latest block: the answer's bytes.
pub(crate) async fn read_call(anvil: &Anvil, to: Address, data: &[u8]) -> Vec<u8> {
    let answer: String = anvil
        .call(
            "eth_call",
            json!([{ "to": format!("{to:#x}"), "data": format!("0x{}", alloy_primitives::hex::encode(data)) }, "latest"]),
        )
        .await;
    alloy_primitives::hex::decode(answer).unwrap()
}

/// Market `id`: its config word from the book (`configOf`), and a mid of about 2,123 quote tokens a base token, as the
/// acceptance chain's markets have (tests/acceptance/fixtures/params.json).
async fn market(
    anvil: &Anvil,
    book: Address,
    id: u32,
    (base, quote): (Address, Address),
    base_decimals: u32,
) -> Market {
    let answer = read_call(
        anvil,
        book,
        &abi_call("configOf(uint32)", vec![Abi::uint(u64::from(id))]),
    )
    .await;
    let c = U256::from_be_slice(&answer);
    let word = ConfigWord::decode(c);
    let exp10 = 4 - i32::try_from(base_decimals).unwrap();
    let mid = grid::snap(grid::tick_at(212_300, exp10).unwrap(), word.spacing, false);
    Market {
        id,
        c,
        k: word.key(),
        spacing: word.spacing,
        mid,
        base,
        quote,
        base_decimals,
    }
}
