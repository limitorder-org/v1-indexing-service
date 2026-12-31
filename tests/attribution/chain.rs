//! The harness's chain (VERIFICATION.md 2, "Setup"): the frozen fixture of `tests/attribution/fixtures/` loaded into a
//! fresh anvil, and the deployment it records: the contracts, the actors, the markets read back from the book, the
//! clones and their owners and delegates, and the strategies of each.

use alloy_primitives::{Address, U256};
use olobook_core::protocol::Tick;
use olobook_core::protocol::config_word::ConfigWord;
use olobook_core::protocol::grid;
use olobook_core::state::{FlipFactory, Sources};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::Path;

use crate::support::actions::{Abi, abi_call};
use crate::support::anvil::{Anvil, Fixture};

/// The fixture's directory.
pub(crate) fn fixture() -> Fixture {
    Fixture::load_from(&Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/attribution/fixtures"))
}

/// Where the router that logs an event for each trade is placed.
const EVENT_ROUTER: Address =
    alloy_primitives::address!("0x0000000000000000000000000000000000007e13");

/// The contents of the acceptance fixtures' file `name`, which hold the contracts placed here too.
fn acceptance(name: &str) -> Value {
    let path = crate::support::anvil::fixtures().join(name);
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

/// A fresh anvil with the fixture's chain, and on it the router that logs events with the contract its trades name, each its
/// runtime code at an address of its own: the frozen chain has neither, and no transaction makes them. The router's is what its
/// creation code answers for the fixture's book and WETH.
pub(crate) async fn start(fixture: &Fixture) -> Option<Anvil> {
    let anvil = Anvil::start(fixture).await?;
    let creation = acceptance("router-6f0c2c8.json")["routerCreationCode"].clone();
    let mut creation = alloy_primitives::hex::decode(creation.as_str().unwrap()).unwrap();
    for argument in ["book", "weth"] {
        creation.extend(address(&fixture.deployment[argument]).into_word().0);
    }
    let creation = alloy_primitives::hex::encode_prefixed(creation);
    let router: Value = (anvil.call("eth_call", json!([{ "data": creation }, "latest"]))).await;
    let told = acceptance("told.json");
    for (at, code) in [
        (json!(EVENT_ROUTER), &router),
        (told["address"].clone(), &told["runtimeCode"]),
    ] {
        let _: Value = anvil.call("anvil_setCode", json!([at, code])).await;
    }
    Some(anvil)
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

/// A clone of the fixture: its owner and the delegate seated on it (when one is).
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Clone {
    pub(crate) clone: Address,
    pub(crate) owner: Address,
    pub(crate) delegate: Option<Address>,
}

/// The deployment the fixture records (deployment.json), the markets read from the book.
#[derive(Clone, Debug)]
pub(crate) struct Deployment {
    pub(crate) book: Address,
    /// The fixture's routers, which log no event for a trade.
    pub(crate) routers: Vec<Address>,
    /// The router that logs an event for each trade, the current one, and the contract its trades name as their rules and
    /// their executor (tools/chain/Told.sol): placed on the fixture's chain ([`start`]).
    pub(crate) event_router: Address,
    pub(crate) told: Address,
    pub(crate) weth: Address,
    pub(crate) broker_factory: Address,
    /// The FlipStrategyFactories that serve it, the current one last.
    flip_factories: Vec<Address>,
    /// Each FlipStrategy and the clone it trades for.
    pub(crate) strategies: Vec<(Address, Clone)>,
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
        let list =
            |v: &Value| -> Vec<Address> { v.as_array().unwrap().iter().map(address).collect() };
        let mut clones = Vec::new();
        let mut strategies = Vec::new();
        for c in d["clones"].as_array().unwrap() {
            let clone = Clone {
                clone: address(&c["clone"]),
                owner: address(&c["owner"]),
                delegate: Some(address(&c["delegate"])).filter(|a| !a.is_zero()),
            };
            strategies.extend(list(&c["strategies"]).into_iter().map(|s| (s, clone)));
            clones.push(clone);
        }
        let actors = (d["actors"].as_object().unwrap().iter())
            .map(|(name, a)| (name.clone(), address(a)))
            .collect();
        Deployment {
            book,
            routers: list(&d["routers"]),
            event_router: EVENT_ROUTER,
            told: address(&acceptance("told.json")["address"]),
            weth: address(&d["weth"]),
            broker_factory: address(&d["brokerFactory"]),
            flip_factories: list(&d["flipFactories"]),
            strategies,
            hostile_strategy: address(&d["hostileStrategy"]),
            recipient: address(&d["recipient"]),
            sequencer: address(&d["sequencer"]),
            tokens,
            markets,
            clones,
            actors,
        }
    }

    /// The lists a service of this deployment is configured with (CONFIG.md 3.4).
    pub(crate) fn sources(&self) -> Sources {
        Sources {
            routers: self.every_router(),
            broker_factories: vec![self.broker_factory],
            flip_factories: (self.flip_factories.iter())
                .map(|address| FlipFactory {
                    address: *address,
                    broker_factory: self.broker_factory,
                })
                .collect(),
        }
    }

    /// The routers listed, the current one last.
    pub(crate) fn every_router(&self) -> Vec<Address> {
        let mut routers = self.routers.clone();
        routers.push(self.event_router);
        routers
    }

    /// Whether `address` is one of the routers.
    pub(crate) fn is_router(&self, address: Option<Address>) -> bool {
        address.is_some_and(|a| a == self.event_router || self.routers.contains(&a))
    }

    /// Whether `address` is one of the clones' strategies.
    pub(crate) fn is_strategy(&self, address: Address) -> bool {
        self.strategies.iter().any(|(s, _)| *s == address)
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

/// What the router that logs events holds in the book at the latest block, each token of a market that it holds.
pub(crate) async fn event_routers_account(
    anvil: &Anvil,
    d: &Deployment,
) -> BTreeMap<Address, U256> {
    let ids = d.markets.iter().flat_map(|market| {
        let word = ConfigWord::decode(market.c);
        [(word.base_id, market.base), (word.quote_id, market.quote)]
    });
    let mut held = BTreeMap::new();
    for (id, token) in ids.collect::<BTreeMap<_, _>>() {
        let of = vec![Abi::uint(u64::from(id.0)), Abi::address(d.event_router)];
        let data = abi_call("balanceOf(uint256,address)", of);
        let amount = U256::from_be_slice(&read_call(anvil, d.book, &data).await);
        if !amount.is_zero() {
            held.insert(token, amount);
        }
    }
    held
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
