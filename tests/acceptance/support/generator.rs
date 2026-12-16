//! The random runs of VERIFICATION.md 8 on the acceptance chain (ACCEPTANCE.md 1): from a seed alone, the OLO
//! transactions of each block and the reorgs. The transactions are clones and strategies created (a call to the new
//! clone in the creation's block among them), orders placed, taken, modified, cancelled and claimed by wallets and by
//! clones, router swaps, deposits and withdrawals, and markets listed over tokens the book has not registered yet;
//! several of them in one block at times. An opening funds the run's actors and lists market `M` as A1 does.
//!
//! The generator keeps a model of what the chain holds (markets, clones, the orders it placed) from the receipts of
//! what it sent, and undoes the model's changes of the blocks a reorg replaces. A transaction the model misjudged
//! reverts and logs nothing: the chain stays the truth, and the run counts the reverts. Every draw comes from the seed
//! and the chain's own state, never from the clock, so a seed replays the same run.

use alloy_primitives::{Address, U256};
use olobook_core::protocol::calls::BookCall;
use olobook_core::protocol::config_word::ConfigWord;
use olobook_core::protocol::grid;
use olobook_core::protocol::{Pos, Tick};
use serde_json::{Value, json};

use crate::support::actions::{self, Abi, Tx, abi_call};
use crate::support::anvil::{Anvil, Fixture};

/// The first position the run places at; every place takes a fresh one.
const FIRST_POS: u32 = 1_000;
/// At most this many markets the run lists over new tokens.
const NEW_TOKENS: usize = 3;
/// Base wei a wallet or an owner is given of each token, and puts in the book.
const FUNDS: u128 = 1_000_000 * 10_u128.pow(18);
const DEPOSIT: u128 = 1_000 * 10_u128.pow(18);

/// A market the run trades: its id, config word, key and grid, its tokens and the block that listed it.
#[derive(Clone, Debug)]
pub(crate) struct Market {
    c: U256,
    k: U256,
    spacing: u32,
    mid: Tick,
    pub(crate) base: Address,
    pub(crate) quote: Address,
    base_decimals: u32,
    listed: u64,
}

/// Who rests an order: a wallet in its own name, or a clone for its owner.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Maker {
    Wallet(Address),
    Clone { clone: Address, owner: Address },
}

/// An order the run placed.
#[derive(Clone, Debug)]
pub(crate) struct Order {
    maker: Maker,
    market: usize,
    pos: Pos,
    tick: Tick,
    bid: bool,
    amount: U256,
    placed: u64,
    closed: Option<u64>,
}

/// What a transaction changes in the model once it succeeds.
#[derive(Clone, Debug)]
pub(crate) enum Effect {
    None,
    Place(Order),
    Close(usize),
    Modify {
        order: usize,
        tick: Tick,
        amount: U256,
    },
    Clone {
        clone: Address,
        owner: Address,
    },
    Token {
        token: Address,
        decimals: u32,
    },
    Market {
        base: Address,
        quote: Address,
    },
}

/// One drawn transaction and its effect.
pub(crate) struct Drawn {
    pub(crate) tx: Tx,
    pub(crate) effect: Effect,
}

/// The run's addresses (deployment.json).
struct Deployment {
    book: Address,
    router: Address,
    broker_factory: Address,
    flip_factory: Address,
    base: Address,
    quote: Address,
    owner: Address,
}

pub(crate) struct Generator {
    rng: fastrand::Rng,
    d: Deployment,
    far: u64,
    market_params: Value,
    wallets: Vec<Address>,
    owners: Vec<Address>,
    markets: Vec<Market>,
    orders: Vec<Order>,
    clones: Vec<(Address, Address, u64)>,
    tokens: Vec<(Address, u32, u64)>,
    next_pos: u32,
    /// Base and quote runtime codes for new tokens of 18 and 6 decimals (BASE's and QUOTE's).
    codes: Vec<(Vec<u8>, u32)>,
}

fn address(value: &Value) -> Address {
    value.as_str().unwrap().parse().unwrap()
}

impl Generator {
    /// The generator of `seed` on the chain the fixture's prologue left.
    pub(crate) async fn new(seed: u64, fixture: &Fixture, anvil: &Anvil) -> Generator {
        let dep = &fixture.deployment;
        let accounts: Vec<String> = anvil.call("eth_accounts", json!([])).await;
        let account = |i: usize| accounts[i].parse::<Address>().unwrap();
        let d = Deployment {
            book: address(&dep["book"]),
            router: address(&dep["router"]),
            broker_factory: address(&dep["brokerFactory"]),
            flip_factory: address(&dep["flipFactory"]),
            base: address(&dep["base"]),
            quote: address(&dep["quote"]),
            owner: address(&dep["actors"]["D"]),
        };
        let mut codes = Vec::new();
        for (token, decimals) in [(d.base, 18), (d.quote, 6)] {
            let code: String = anvil
                .call("eth_getCode", json!([format!("{token:#x}"), "latest"]))
                .await;
            codes.push((alloy_primitives::hex::decode(code).unwrap(), decimals));
        }
        Generator {
            rng: fastrand::Rng::with_seed(seed),
            far: fixture.params["farTime"].as_u64().unwrap(),
            market_params: fixture.params["market"].clone(),
            wallets: vec![account(2), account(3), account(4), account(5)],
            owners: vec![account(1), account(6)],
            markets: Vec::new(),
            orders: Vec::new(),
            clones: Vec::new(),
            tokens: Vec::new(),
            next_pos: FIRST_POS,
            codes,
            d,
        }
    }

    /// The opening's blocks: market `M` listed; every wallet and owner given both tokens, every wallet's book account
    /// funded and the router allowed.
    pub(crate) fn opening(&self) -> Vec<Vec<Drawn>> {
        let d = &self.d;
        let plain = |tx: Tx| Drawn {
            tx,
            effect: Effect::None,
        };
        let mut first = vec![Drawn {
            tx: actions::list_market(d.owner, d.book, (d.base, d.quote), &self.market_params),
            effect: Effect::Market {
                base: d.base,
                quote: d.quote,
            },
        }];
        let mut second = Vec::new();
        for who in self.wallets.iter().chain(&self.owners) {
            for token in [d.base, d.quote] {
                first.push(plain(actions::mint(*who, token, *who, U256::from(FUNDS))));
            }
        }
        for who in &self.wallets {
            for token in [d.base, d.quote] {
                second.push(plain(actions::approve(*who, token, d.book)));
                second.push(plain(actions::approve(*who, token, d.router)));
                second.push(plain(actions::book_call(
                    *who,
                    d.book,
                    BookCall::Deposit {
                        token,
                        amount: deposit(token == d.quote),
                    },
                    "deposit",
                )));
            }
        }
        vec![first, second]
    }

    /// Applies the outcome of a block's transactions (`true`: it succeeded) mined at `block`.
    pub(crate) async fn mined(&mut self, anvil: &Anvil, block: u64, outcomes: Vec<(Effect, bool)>) {
        for (effect, ok) in outcomes {
            if !ok {
                continue;
            }
            match effect {
                Effect::None => {}
                Effect::Place(mut order) => {
                    order.placed = block;
                    self.orders.push(order);
                }
                Effect::Close(order) => self.orders[order].closed = Some(block),
                Effect::Modify {
                    order,
                    tick,
                    amount,
                } => {
                    self.orders[order].tick = tick;
                    self.orders[order].amount = amount;
                }
                Effect::Clone { clone, owner } => self.clones.push((clone, owner, block)),
                Effect::Token { token, decimals } => self.tokens.push((token, decimals, block)),
                Effect::Market { base, quote } => {
                    let market = self.listed(anvil, (base, quote), block).await;
                    self.markets.push(market);
                }
            }
        }
    }

    /// The market just listed: the next id, its config word read from the book.
    async fn listed(&self, anvil: &Anvil, (base, quote): (Address, Address), block: u64) -> Market {
        // the prologue lists two markets, and ids follow in order (OLO_INDEXING 3)
        let id = u32::try_from(self.markets.len()).unwrap() + 3;
        let data = abi_call("configOf(uint32)", vec![Abi::uint(u64::from(id))]);
        let to = format!("{:#x}", self.d.book);
        let answer: String = anvil
            .call(
                "eth_call",
                json!([{ "to": to, "data": format!("0x{}", alloy_primitives::hex::encode(data)) }, "latest"]),
            )
            .await;
        let c: U256 = answer.parse().unwrap();
        let word = ConfigWord::decode(c);
        let base_decimals = if base == self.d.base {
            18
        } else {
            self.tokens.iter().find(|t| t.0 == base).unwrap().1
        };
        // about 2,123 quote tokens a base token, as market M's ticks are (params.json)
        let exp10 = 4 - i32::try_from(base_decimals).unwrap();
        let mid = grid::snap(grid::tick_at(212_300, exp10).unwrap(), word.spacing, false);
        Market {
            c,
            k: word.key(),
            spacing: word.spacing,
            mid,
            base,
            quote,
            base_decimals,
            listed: block,
        }
    }

    /// Undoes what the model holds of the blocks above `fork`, which a reorg replaced.
    pub(crate) fn reorged(&mut self, fork: u64) {
        self.orders.retain(|o| o.placed <= fork);
        for order in &mut self.orders {
            if order.closed.is_some_and(|b| b > fork) {
                order.closed = None;
            }
        }
        self.clones.retain(|c| c.2 <= fork);
        self.tokens.retain(|t| t.2 <= fork);
        self.markets.retain(|m| m.listed <= fork);
    }

    /// Whether `block` created a clone the model holds.
    pub(crate) fn created(&self, block: u64) -> bool {
        self.clones.iter().any(|c| c.2 == block)
    }

    /// The draw of a reorg after a block: its depth (1 to 3, above the confirmed block `finalLag` = 4 below the head),
    /// or none.
    pub(crate) fn reorg(&mut self) -> Option<u64> {
        (self.rng.u32(..100) < 6).then(|| self.rng.u64(1..=3))
    }

    /// The transactions of a block that replaces one a reorg dropped: drawn as `block`'s, but for creations, whose
    /// addresses follow nonces the reorg changes.
    pub(crate) fn replacement(&mut self) -> Vec<Drawn> {
        let mut drawn = Vec::new();
        for _ in 0..self.rng.usize(..3) {
            let next = match self.rng.u32(..100) {
                0..30 => self.place(0, None),
                30..50 => self.take(),
                50..60 => self.modify(),
                60..75 => self.close(),
                75..85 => self.swap(),
                _ => self.move_funds(),
            };
            drawn.extend(next);
        }
        drawn
    }

    /// The transactions of the next block, `number`, drawn from the seed and the model.
    pub(crate) async fn block(&mut self, anvil: &Anvil, number: u64) -> Vec<Drawn> {
        let count = [0, 1, 1, 1, 2, 2, 2, 3, 3, 4][self.rng.usize(..10)];
        let mut drawn = Vec::new();
        let mut created = false;
        for _ in 0..count {
            let kind = self.rng.u32(..100);
            let next = match kind {
                0..22 => self.place(number, None),
                22..36 => self.take(),
                36..42 => self.modify(),
                42..54 => self.close(),
                54..64 => self.clone_action(number),
                64..69 if !created => {
                    created = true;
                    self.create_clone(anvil).await
                }
                64..69 => Vec::new(),
                69..79 => self.swap(),
                79..95 => self.move_funds(),
                _ if !created && self.tokens.len() < NEW_TOKENS => {
                    created = true;
                    self.new_market(anvil).await
                }
                _ => Vec::new(),
            };
            drawn.extend(next);
        }
        drawn
    }
}

fn deposit(quote: bool) -> U256 {
    // quote has 6 decimals: a thousand base tokens are worth about two million quote tokens at market M's ticks
    if quote {
        U256::from(DEPOSIT / 10_u128.pow(12) * 2_200)
    } else {
        U256::from(DEPOSIT)
    }
}

mod draws;
