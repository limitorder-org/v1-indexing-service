//! The generator (VERIFICATION.md 2, "Generator"): from a seed alone, each transaction of a run, one to eight actions
//! drawn with weights over what the actors can do (generator/draws.rs). A transaction of one action is sent by its
//! actor; one of more, by the driver `X` through the Sequencer, each action as its actor. The generator keeps a model of
//! the orders placed from the outcome of each action; an action the model misjudged reverts alone and moves nothing,
//! so the chain stays the truth and the run counts it. Every draw comes from the seed and the model, never from the
//! clock, so a seed replays the same run.
//!
//! The model also holds the strategies' Flip to Make pairs (hosted, flipped, amended, cancelled, moved into a newer
//! version by a fee change and a flip: generator/hosting.rs), and the clones the run makes with `createAt`, whose
//! addresses the run reads from the BrokerFactory before it starts.
//!
//! Besides the drawn transactions, a run has fixed ones: first, the wallets' approvals of the router that logs events and
//! what its executor trades with (generator/trades.rs); and the fee-on-transfer token's deposit into the first clone's
//! account, the book's owner turning that token's fee on, and the clone's withdrawal of that deposit alone, whose
//! account must then show S6's mismatch (P4).

mod batches;
mod biased;
mod calls;
mod draws;
mod hooks;
mod hosting;
mod owners;
mod routes;
mod s5;
mod trades;

pub(crate) use biased::TEMPLATES;

use alloy_primitives::{Address, U256};
use olobook_core::protocol::calls::BrokerCall;
use olobook_core::protocol::router_words::Hop;
use olobook_core::protocol::{Pos, Tick};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

use crate::chain::{Clone, Deployment};
use crate::support::actions::{self, Abi, Tx, abi_call};

/// The first position the run places at; every place takes a fresh one.
const FIRST_POS: u32 = 1_000;
/// The fee-on-transfer token's fee once it is on, in basis points: 1%.
const FEE_BPS: u64 = 100;
/// The fee-on-transfer token the first clone deposits before the fee is on and withdraws after: 1,000 tokens.
const FEE_DEPOSIT: u128 = 1_000 * 10_u128.pow(18);

/// An order the run placed: by a clone (for its owner, by the owner or the clone's delegate) or by a wallet itself.
#[derive(Clone, Debug)]
pub(crate) struct Order {
    /// The maker as the book logs it: the clone, or the wallet.
    maker: Address,
    /// The clone's owner, or the wallet.
    owner: Address,
    /// The clone's delegate, who may act on it too.
    delegate: Option<Address>,
    by_clone: bool,
    market: usize,
    /// The C of the version it was placed in.
    c: U256,
    pos: Pos,
    tick: Tick,
    bid: bool,
    amount: U256,
}

/// What an action changes in the model once it succeeds.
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
    /// Pairs hosted on a strategy, their ids the strategy's next ones in order.
    Hosted(Vec<Pair>),
    /// Pairs cancelled, by their index in the model.
    Ended(Vec<usize>),
    /// A pair's legs set to new ticks and amounts, by its index in the model.
    Amended {
        pair: usize,
        bid: (Tick, U256),
        ask: (Tick, U256),
    },
    /// A market's fee changed: a new version, whose C the run reads back.
    Version(usize),
    /// A clone made with `createAt`.
    Created(Clone),
    /// A batch slot posted.
    Batch(batches::Batch),
    /// A batch slot cancelled, by its index in the model.
    Unbatched(usize),
}

/// A Flip to Make pair the run hosted: its strategy and clone, its market and version, its id, and its legs' positions,
/// ticks and amounts.
#[derive(Clone, Debug)]
pub(crate) struct Pair {
    strategy: Address,
    clone: Clone,
    market: usize,
    c: U256,
    id: u32,
    bid: (Pos, Tick, U256),
    ask: (Pos, Tick, U256),
    live: bool,
}

/// One action of a transaction: who acts, the call, what it is, and what it changes in the model.
pub(crate) struct Action {
    /// What kind of call it is (the encoder's word: `flip op`, `swap`, ...).
    pub(crate) kind: &'static str,
    pub(crate) actor: Address,
    pub(crate) to: Address,
    /// The native currency the actor sends with it.
    pub(crate) value: U256,
    pub(crate) data: Vec<u8>,
    pub(crate) what: String,
    pub(crate) effect: Effect,
}

impl Action {
    fn of(tx: Tx, what: String, effect: Effect) -> Action {
        Action {
            kind: tx.what,
            actor: tx.from,
            to: tx.to.unwrap(),
            value: U256::ZERO,
            data: tx.data,
            what,
            effect,
        }
    }
}

/// A fixed transaction of the fee-on-transfer token whose block the run keeps (P4: S6).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum Step {
    /// The book's owner turns the fee on.
    FeeOn,
    /// The first clone's withdrawal of the token, alone, once the fee is on.
    FeeWithdrawal,
}

/// One drawn transaction: its sender, target, native value and calldata, and its actions.
pub(crate) struct Drawn {
    /// Its scenario: `random`, a biased sequence or a scenario of VERIFICATION.md 2 (generator/biased.rs), `S6` for the
    /// fee-on-transfer token's fixed steps.
    pub(crate) tag: &'static str,
    /// The fee-on-transfer step it is, if one.
    pub(crate) step: Option<Step>,
    pub(crate) from: Address,
    pub(crate) to: Address,
    pub(crate) value: U256,
    pub(crate) data: Vec<u8>,
    pub(crate) actions: Vec<Action>,
}

impl Drawn {
    /// What the transaction does, action by action.
    pub(crate) fn what(&self) -> String {
        (self.actions.iter())
            .map(|a| a.what.as_str())
            .collect::<Vec<_>>()
            .join("; ")
    }
}

pub(crate) struct Generator {
    rng: fastrand::Rng,
    d: Deployment,
    /// The orders, by the order they were placed; a closed one is `None`.
    orders: Vec<Option<Order>>,
    next_pos: u32,
    /// The transaction that turns the fee-on-transfer token's fee on.
    fee_on: usize,
    pairs: Vec<Pair>,
    /// Each strategy's next pair id.
    next_ids: BTreeMap<Address, u32>,
    /// The clones `createAt` can still make: the owner, the salt and the address.
    future: Vec<(Address, U256, Address)>,
    batches: Vec<batches::Batch>,
    /// Each clone's last batch slot.
    next_slots: BTreeMap<Address, u16>,
    /// S5's route while it awaits its second take's `paid`: the payer, the router and the hops (generator/s5.rs).
    s5_route: Option<(Address, Address, Vec<Hop>, s5::S5Kind)>,
    /// `MV`'s or `MVa`'s pair while it awaits its move (generator/hosting.rs).
    moving: Option<hosting::Moving>,
    /// When forcing (above), the index of the next biased sequence or scenario in `biased::TEMPLATES`.
    forced: Option<usize>,
}

impl Generator {
    /// The generator of `seed` for a run of `count` transactions, the fee turned on half-way; `future` the clones
    /// `createAt` can make.
    pub(crate) fn new(
        seed: u64,
        d: Deployment,
        count: usize,
        future: Vec<(Address, U256, Address)>,
    ) -> Generator {
        Generator {
            rng: fastrand::Rng::with_seed(seed),
            d,
            orders: Vec::new(),
            next_pos: FIRST_POS,
            fee_on: (count / 2).max(2),
            pairs: Vec::new(),
            next_ids: BTreeMap::new(),
            future,
            batches: Vec::new(),
            next_slots: BTreeMap::new(),
            s5_route: None,
            moving: None,
            forced: None,
        }
    }

    /// A market's new version, its C read back after a fee change.
    pub(crate) fn set_version(&mut self, market: usize, c: U256) {
        self.d.markets[market].c = c;
    }

    /// The generator with every biased sequence and scenario forced in turn, one at every third transaction (the
    /// corpus's scenarios run: corpus.rs); one that has nothing to act on yet comes round again.
    pub(crate) fn forcing(mut self) -> Generator {
        self.forced = Some(0);
        self
    }

    /// The run's transaction `index`: a fixed one, or one to eight drawn actions.
    pub(crate) fn next(&mut self, index: usize) -> Drawn {
        if index == 0 {
            return self.sequenced(self.allow_the_event_router());
        }
        let fixed = match index {
            i if i + 1 == self.fee_on => Some(self.fee_clone_call(true)),
            i if i == self.fee_on => {
                let tx = Tx {
                    from: self.d.actor("D"),
                    to: Some(self.d.token("FEE")),
                    data: abi_call("setFee(uint256)", vec![Abi::uint(FEE_BPS)]),
                    what: "set fee",
                };
                Some(Action::of(
                    tx,
                    format!("the fee token's fee set to {FEE_BPS} bps"),
                    Effect::None,
                ))
            }
            i if i == self.fee_on + 1 => Some(self.fee_clone_call(false)),
            _ => None,
        };
        let (tag, actions) = match fixed {
            Some(action) => ("S6", vec![action]),
            None if self.moving.is_some() => self.moved_after_a_cancel(),
            None if self.rng.u32(..40) == 0 && !self.future.is_empty() => {
                ("random", self.create_at())
            }
            None => self
                .biased(index)
                .unwrap_or_else(|| ("random", self.random())),
        };
        let mut drawn = self.sequenced(actions);
        drawn.tag = tag;
        drawn.step = match index {
            i if i == self.fee_on => Some(Step::FeeOn),
            i if i == self.fee_on + 1 => Some(Step::FeeWithdrawal),
            _ => None,
        };
        drawn
    }

    /// One to eight drawn actions; now and then the clone's own order right before a strategy's call.
    fn random(&mut self) -> Vec<Action> {
        if self.rng.u32(..25) == 0
            && let Some(actions) = self.own_before_strategy()
        {
            return actions;
        }
        let size = if self.rng.bool() {
            1
        } else {
            self.rng.usize(2..=8)
        };
        (0..size).map(|_| self.action()).collect()
    }

    /// One of the routers of the fixture, which log no event for a trade.
    fn router(&mut self) -> Address {
        self.d.routers[self.rng.usize(..self.d.routers.len())]
    }

    /// A biased sequence or a scenario: one transaction in five drawn, or when forcing the next in turn at every
    /// third.
    fn biased(&mut self, index: usize) -> Option<(&'static str, Vec<Action>)> {
        match self.forced {
            Some(next) if index % 3 == 2 => {
                self.forced = Some(next + 1);
                self.template_of(biased::TEMPLATES[next % biased::TEMPLATES.len()])
            }
            Some(_) => None,
            None if self.rng.u32(..5) == 0 => self.template(),
            None => None,
        }
    }

    /// The first clone's deposit of the fee-on-transfer token before the fee is on, or its withdrawal of it after.
    fn fee_clone_call(&self, deposit: bool) -> Action {
        let c = self.d.clones[0];
        let (token, amount) = (self.d.token("FEE"), U256::from(FEE_DEPOSIT));
        let (call, what) = if deposit {
            (BrokerCall::DepositToBook { token, amount }, "deposits")
        } else {
            (BrokerCall::Withdraw { token, amount }, "withdraws")
        };
        let tx = actions::clone_call(c.owner, c.clone, call, "fee token");
        let what = format!(
            "clone {:#x} {what} {amount} of the fee token, alone",
            c.clone
        );
        Action::of(tx, what, Effect::None)
    }

    /// The transaction of `actions`: its one action's, sent by its actor, or the Sequencer's run of them, sent by `X`.
    fn sequenced(&self, mut actions: Vec<Action>) -> Drawn {
        if actions.len() == 1 {
            let a = &actions[0];
            return Drawn {
                tag: "random",
                step: None,
                from: a.actor,
                to: a.to,
                value: a.value,
                data: a.data.clone(),
                actions,
            };
        }
        let calls = (actions.iter_mut())
            .map(|a| {
                Abi::Tuple(vec![
                    Abi::address(a.actor),
                    Abi::address(a.to),
                    Abi::Word(a.value),
                    Abi::Bytes(a.data.clone()),
                ])
            })
            .collect();
        Drawn {
            tag: "random",
            step: None,
            from: self.d.actor("X"),
            to: self.d.sequencer,
            value: U256::ZERO,
            data: abi_call(
                "run((address,address,uint256,bytes)[])",
                vec![Abi::Array(calls)],
            ),
            actions,
        }
    }

    /// Applies each action's outcome (`true`: it succeeded).
    pub(crate) fn mined(&mut self, outcomes: Vec<(Effect, bool)>) {
        for (effect, ok) in outcomes {
            if !ok {
                continue;
            }
            match effect {
                Effect::None | Effect::Version(_) => {}
                Effect::Place(order) => self.orders.push(Some(order)),
                Effect::Close(order) => self.orders[order] = None,
                Effect::Hosted(pairs) => self.hosted(pairs),
                Effect::Ended(pairs) => self.ended(&pairs),
                Effect::Amended { pair, bid, ask } => {
                    let pair = &mut self.pairs[pair];
                    (pair.bid.1, pair.bid.2) = bid;
                    (pair.ask.1, pair.ask.2) = ask;
                }
                Effect::Created(clone) => self.d.clones.push(clone),
                Effect::Batch(batch) => self.batches.push(batch),
                Effect::Unbatched(index) => self.batches[index].live = false,
                Effect::Modify {
                    order,
                    tick,
                    amount,
                } => {
                    if let Some(o) = &mut self.orders[order] {
                        o.tick = tick;
                        o.amount = amount;
                    }
                }
            }
        }
    }
}
