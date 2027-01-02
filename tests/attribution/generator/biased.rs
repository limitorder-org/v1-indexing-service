//! The biased sequences and the scenarios of VERIFICATION.md 2 ("Scenarios", and "Generator"'s biased sequences), each
//! one transaction of the Sequencer, its tag the run's precision is reported by:
//!
//! - `B1` a post-settle call followed by pre-settle calls of other callers on the same token, its owner's own deposit
//!   first;
//! - `B2` equal amounts in adjacent calls;
//! - `B3` two clones of one owner interleaved;
//! - `S1` an owner's withdrawal from its own account to itself while its clone acts; `S2` a third party's flip of a
//!   clone's pair and its `withdrawTo` the owner; `S3` an owner's two clones pulling one token; `S4` a third party's
//!   Transfer of 0 from an owner between a flip of its clone's pair and the third party's own place; `S5` a plain
//!   transfer of a route's second hop's `paid` into the book in that hop's window, its input from the router's account
//!   (generator/s5.rs, completed by the run once it has traced the hop); `S8` an owner's plain transfer right after its
//!   clone's bid paid from the clone's account, which pulls nothing, then one right before the clone's bid that pulls
//!   (S6 is the fixed fee-on-transfer steps: generator.rs);
//! - `B4` a router take followed by its clone's pull of the take's input, the take no candidate of it;
//! - `S5a`, `S5b`: S5's route whose transfer is not the take's input and `paid` (generator/s5.rs); `S8a`, `S8b`: the
//!   owner's own code sending the owner's tokens inside another's settle (generator/owners.rs);
//! - `R1`, `H1` and `H2`, of tokens' and recipients' hooks (generator/hooks.rs);
//! - `TR`, `ST`, `CT`, `CB`: take-then-rest, a clone's Stream, a clone's single take, a wallet's CALLBACK
//!   (generator/calls.rs);
//! - `MV` and `MVa`: a clone's own cancel of a leg of its pair right before a flip moves the pair (generator/hosting.rs),
//!   after a transaction of the book's owner alone, which cannot act in the Sequencer's: the fee change.

use alloy_primitives::{Address, U256};
use olobook_core::protocol::Pos;
use olobook_core::protocol::calls::{BookCall, BrokerCall, RouterCall, Swap};
use olobook_core::protocol::market_op::MarketOp;
use olobook_core::protocol::params::{ModifyParams, PlaceParams, Tag, TakeParams, hop, mode};
use olobook_core::protocol::router_words::{Amounts, Dest};
use olobook_core::protocol::take_list::{PoolEntry, TakeList};

use super::draws::SETTLE_WALLET;
use super::s5::S5Kind;
use super::{Action, Effect, Generator, Order};
use crate::chain::Clone;
use crate::support::actions::{self, Abi, Tx, abi_call};

/// A swap's deadline, far past any run.
const FAR: u64 = 4_000_000_000;

/// The biased sequences and the scenarios, by tag.
pub(crate) const TEMPLATES: [&str; 24] = [
    "B1", "B2", "B3", "B4", "S1", "S2", "S3", "S4", "S5", "S5a", "S5b", "S8", "S8a", "S8b", "R1",
    "H1", "H2", "TR", "ST", "CT", "CB", "EV", "MV", "MVa",
];

impl Generator {
    /// A biased sequence or a scenario, drawn with equal weights; none when the one drawn has nothing to act on.
    pub(super) fn template(&mut self) -> Option<(&'static str, Vec<Action>)> {
        let drawn = self.rng.usize(..TEMPLATES.len());
        self.template_of(TEMPLATES[drawn])
    }

    /// The biased sequence or scenario `tag`; none when it has nothing to act on.
    pub(super) fn template_of(&mut self, tag: &str) -> Option<(&'static str, Vec<Action>)> {
        match tag {
            "B1" => self.b1(),
            "B2" => Some(("B2", self.b2())),
            "B3" => self.b3("B3"),
            "B4" => self.b4(),
            "S1" => Some(("S1", self.s1())),
            "S2" => Some(("S2", self.s2())),
            "S3" => self.b3("S3"),
            "S4" => self.s4(),
            "S5" => self.s5(S5Kind::Paid),
            "S5a" => self.s5(S5Kind::More),
            "S5b" => self.s5(S5Kind::OtherToken),
            "S8" => Some(("S8", self.s8())),
            "S8a" => self.s8a(),
            "S8b" => self.s8b(),
            "R1" => self.r1(),
            "H1" => Some(("H1", vec![self.h1()])),
            "H2" => self.h2(),
            "TR" => some(
                "TR",
                [self.take_then_rest(false), self.take_then_rest(true)],
            ),
            "ST" => self.streams(),
            "CT" => some("CT", [self.clone_take()]),
            "EV" => self.ev(),
            "MV" => self.new_version_of_a_pair("MV"),
            "MVa" => self.new_version_of_a_pair("MVa"),
            _ => some("CB", [self.callback(false), self.callback(true)]),
        }
    }

    /// A clone's live order of a market's current version, by its index in the model.
    pub(super) fn clone_order(&mut self, keep: impl Fn(&Order) -> bool) -> Option<usize> {
        let current: Vec<U256> = self.d.markets.iter().map(|m| m.c).collect();
        let live = self.live(|o| o.by_clone && o.c == current[o.market] && keep(o));
        self.pick(&live)
    }

    /// An order of `market` on the side `bid`, paid by `flags`, placed by `actor` in its own name or through `clone`.
    pub(super) fn place_on(
        &mut self,
        (actor, clone): (Address, Option<Clone>),
        (market, bid, flags): (usize, bool, u8),
    ) -> Action {
        let m = self.d.markets[market].clone();
        let (tick, amount) = (self.tick(&m, bid), self.base_amount(&m));
        let pos = Pos(self.next_pos);
        self.next_pos += 1;
        let p = PlaceParams {
            is_bid: bid,
            tick,
            amount,
            pos,
            flags,
        };
        let order = Order {
            maker: clone.map_or(actor, |c| c.clone),
            owner: clone.map_or(actor, |c| c.owner),
            delegate: clone.and_then(|c| c.delegate),
            by_clone: clone.is_some(),
            market,
            c: m.c,
            pos,
            tick,
            bid,
            amount,
        };
        let op = MarketOp::Place { k: m.k, p };
        let what = format!("{actor:#x} places at {pos:?} in market {}", m.id);
        let tx = match clone {
            Some(c) => actions::clone_call(
                actor,
                c.clone,
                BrokerCall::Op {
                    op,
                    settlement: None,
                },
                "place",
            ),
            None => actions::book_op(actor, self.d.book, op, "place"),
        };
        Action::of(tx, what, Effect::Place(order))
    }

    /// A clone's live order amended by its owner, paid from the account and the owner's wallet (AUTO): post-settle.
    pub(super) fn amend_order(&mut self, index: usize) -> Action {
        let o = self.order(index);
        let m = self.d.markets[o.market].clone();
        let (tick, amount) = (self.tick(&m, o.bid), self.base_amount(&m));
        let p = ModifyParams {
            pos: o.pos,
            new_tick: tick,
            new_amount: amount,
            flags: mode::AUTO,
            tag: Tag::of_config(o.c),
        };
        let call = BrokerCall::Op {
            op: MarketOp::Modify { k: m.k, p },
            settlement: None,
        };
        let what = format!("{:#x} amends {:?} of clone {:#x}", o.owner, o.pos, o.maker);
        let effect = Effect::Modify {
            order: index,
            tick,
            amount,
        };
        Action::of(
            actions::clone_call(o.owner, o.maker, call, "amend"),
            what,
            effect,
        )
    }

    /// B1: a clone's amend (post-settle), then its owner's own `deposit` of the order's escrow token and a wallet's own
    /// place on the same side of the same market (pre-settle): the deposit's pull is the deposit's alone only by
    /// EVENTS.md 7.4's exact rule, the call before it able to move that token too.
    fn b1(&mut self) -> Option<(&'static str, Vec<Action>)> {
        let index = self.clone_order(|_| true)?;
        let o = self.order(index);
        let m = self.d.markets[o.market].clone();
        let token = if o.bid { m.quote } else { m.base };
        let amount = self.funds(token);
        let wallet = self.wallet();
        let amend = self.amend_order(index);
        let deposit = self.book_action(
            o.owner,
            BookCall::Deposit { token, amount },
            format!("{:#x} deposits {amount} itself", o.owner),
            Effect::None,
        );
        let place = self.place_on((wallet, None), (o.market, o.bid, SETTLE_WALLET));
        Some(("B1", vec![amend, deposit, place]))
    }

    /// B2: a clone's `depositToBook`, its owner's own `deposit` and a wallet's plain transfer, each of one amount of
    /// one token.
    fn b2(&mut self) -> Vec<Action> {
        let c = self.d.clones[self.rng.usize(..self.d.clones.len())];
        let token = self.token();
        let amount = self.funds(token);
        let wallet = self.wallet();
        let deposit = BrokerCall::DepositToBook { token, amount };
        vec![
            self.clone_action(
                c.owner,
                c.clone,
                deposit,
                format!("clone {:#x} deposits {amount}", c.clone),
                Effect::None,
            ),
            self.book_action(
                c.owner,
                BookCall::Deposit { token, amount },
                format!("{:#x} deposits {amount} itself", c.owner),
                Effect::None,
            ),
            self.transfer(wallet, token, amount),
        ]
    }

    /// B3 (and S3): two clones of one owner interleaved, each placing on one side of one market and depositing one
    /// token.
    fn b3(&mut self, tag: &'static str) -> Option<(&'static str, Vec<Action>)> {
        let owner = self.d.actor("O3");
        let clones: Vec<Clone> = self
            .d
            .clones
            .iter()
            .filter(|c| c.owner == owner)
            .copied()
            .collect();
        let first = self.pick(&clones)?;
        let others: Vec<Clone> = clones.iter().filter(|c| **c != first).copied().collect();
        let second = self.pick(&others)?;
        let market = self.market();
        let bid = self.rng.bool();
        let token = if bid {
            self.d.markets[market].quote
        } else {
            self.d.markets[market].base
        };
        let amount = self.funds(token);
        let mut out = vec![
            self.place_on((owner, Some(first)), (market, bid, mode::AUTO)),
            self.place_on((owner, Some(second)), (market, bid, mode::AUTO)),
        ];
        for c in [first, second] {
            let call = BrokerCall::DepositToBook { token, amount };
            out.push(self.clone_action(
                owner,
                c.clone,
                call,
                format!("clone {:#x} deposits {amount}", c.clone),
                Effect::None,
            ));
        }
        Some((tag, out))
    }

    /// S1: an owner deposits into its own account and withdraws it to itself while its clone places and withdraws.
    fn s1(&mut self) -> Vec<Action> {
        let c = self.d.clones[self.rng.usize(..self.d.clones.len())];
        let market = self.market();
        let token = self.d.markets[market].quote;
        let amount = self.funds(token);
        let bid = self.rng.bool();
        vec![
            self.book_action(
                c.owner,
                BookCall::Deposit { token, amount },
                format!("{:#x} deposits {amount} itself", c.owner),
                Effect::None,
            ),
            self.place_on((c.owner, Some(c)), (market, bid, mode::AUTO)),
            self.book_action(
                c.owner,
                BookCall::Withdraw { token, amount },
                format!("{:#x} withdraws {amount} itself", c.owner),
                Effect::None,
            ),
            self.clone_action(
                c.owner,
                c.clone,
                BrokerCall::Withdraw {
                    token,
                    amount: U256::MAX,
                },
                format!("clone {:#x} withdraws all", c.clone),
                Effect::None,
            ),
        ]
    }

    /// S2: the third party deposits, flips a clone's pair (when one is live) and withdraws to the clone's owner.
    fn s2(&mut self) -> Vec<Action> {
        let third = self.d.actor("T");
        let token = self.token();
        let amount = self.funds(token);
        let live: Vec<usize> = (0..self.pairs.len())
            .filter(|i| self.pairs[*i].live)
            .collect();
        let pair = self.pick(&live);
        let owner = pair.map_or(self.d.actor("O1"), |i| self.pairs[i].clone.owner);
        let deposit = BookCall::Deposit { token, amount };
        let mut out = vec![self.book_action(
            third,
            deposit,
            format!("the third party deposits {amount}"),
            Effect::None,
        )];
        out.extend(pair.map(|i| self.flip_pair(i)));
        out.push(self.book_action(
            third,
            BookCall::WithdrawTo {
                token,
                amount,
                to: owner,
            },
            format!("the third party withdraws {amount} to {owner:#x}"),
            Effect::None,
        ));
        out
    }

    /// S4: the third party flips a clone's pair, logs a Transfer of 0 from the clone's owner to the book, and places in
    /// its own name in the pair's market.
    fn s4(&mut self) -> Option<(&'static str, Vec<Action>)> {
        let live: Vec<usize> = (0..self.pairs.len())
            .filter(|i| self.pairs[*i].live)
            .collect();
        let index = self.pick(&live)?;
        let pair = self.pairs[index].clone();
        let third = self.d.actor("T");
        let flip = self.flip_pair(index);
        let token = self.d.markets[pair.market].quote;
        let data = abi_call(
            "transferFrom(address,address,uint256)",
            vec![
                Abi::address(pair.clone.owner),
                Abi::address(self.d.book),
                Abi::uint(0),
            ],
        );
        let zero = Action::of(
            Tx {
                from: third,
                to: Some(token),
                data,
                what: "zero",
            },
            format!("the third party logs 0 from {:#x}", pair.clone.owner),
            Effect::None,
        );
        let place = self.place_on((third, None), (pair.market, true, SETTLE_WALLET));
        Some(("S4", vec![flip, zero, place]))
    }

    /// S8: a clone's deposit of a market's quote token, its bid paid from its account (AUTO), which pulls none of it,
    /// then its owner's plain transfer of that token to the book (S8's case); then the case the rules tell apart:
    /// the clone's account emptied of it, its owner's plain transfer, and the clone's bid that pulls it from the owner
    /// between that transfer and its log (EVENTS.md 7.4, "One pull per token").
    fn s8(&mut self) -> Vec<Action> {
        let c = self.d.clones[self.rng.usize(..self.d.clones.len())];
        let market = self.market();
        let quote = self.d.markets[market].quote;
        // ten million tokens: more than any bid of the draws escrows (about 2,000 base tokens at the mid)
        let amount = U256::from(10_u64.pow(self.d.decimals(quote))) * U256::from(10_000_000_u64);
        let deposit = self.clone_action(
            c.owner,
            c.clone,
            BrokerCall::DepositToBook {
                token: quote,
                amount,
            },
            format!("clone {:#x} deposits {amount}", c.clone),
            Effect::None,
        );
        let bid = self.place_on((c.owner, Some(c)), (market, true, mode::AUTO));
        let sent = self.funds(quote) / U256::from(1_000_u16) + U256::from(1_u8);
        let transfer = self.transfer(c.owner, quote, sent);
        let emptied = self.clone_action(
            c.owner,
            c.clone,
            BrokerCall::Withdraw {
                token: quote,
                amount: U256::MAX,
            },
            format!("clone {:#x} withdraws all", c.clone),
            Effect::None,
        );
        let sent = self.funds(quote) / U256::from(1_000_u16) + U256::from(1_u8);
        let before = self.transfer(c.owner, quote, sent);
        let pulled = self.place_on((c.owner, Some(c)), (market, true, mode::AUTO));
        vec![deposit, bid, transfer, emptied, before, pulled]
    }

    /// B4: a wallet's bid, the clone's owner's swap selling into it the market's base, which the clone's account was
    /// emptied of, then the clone's ask, which pulls that base from the owner right after the router take's log: a
    /// router take is no candidate of what follows it (EVENTS.md 7.3, 7.4).
    fn b4(&mut self) -> Option<(&'static str, Vec<Action>)> {
        // TKA/TKB, WETH/TKB, TKA/WETH: markets whose base no hook or fee touches
        let market = self.rng.usize(..3);
        let m = self.d.markets[market].clone();
        let (c, _) = self.clone_and_actor();
        let emptied = self.clone_action(
            c.owner,
            c.clone,
            BrokerCall::Withdraw {
                token: m.base,
                amount: U256::MAX,
            },
            format!("clone {:#x} withdraws all", c.clone),
            Effect::None,
        );
        let bid = self.place_on((self.d.actor("W1"), None), (market, true, SETTLE_WALLET));
        let Effect::Place(order) = &bid.effect else {
            return None;
        };
        let (pos, tick, amount) = (order.pos, order.tick, order.amount);
        let swap = RouterCall::Swap(Swap {
            c: m.c,
            take: TakeParams {
                buy_base: false,
                amount: amount / U256::from(2_u8),
                mode: 0,
                max_left: U256::ZERO,
                router: hop::FROM_PAYER | hop::TO_RECIPIENT,
                tag: Tag::default(),
            },
            amounts: Amounts {
                amount_in: U256::from(1_u128 << 100),
                amount_out: U256::ZERO,
            },
            dest: Dest {
                recipient: c.owner,
                deadline: FAR,
                unwrap: false,
            },
            list: TakeList::pool([PoolEntry { pos, tick: tick.0 }]).ok()?,
        });
        let tx = actions::router_call(c.owner, self.router(), swap, "swap");
        let swap = Action::of(
            tx,
            format!(
                "{:#x} swaps the base of market {} into {pos:?}",
                c.owner, m.id
            ),
            Effect::None,
        );
        let ask = self.place_on((c.owner, Some(c)), (market, false, mode::AUTO));
        Some(("B4", vec![emptied, bid, swap, ask]))
    }

    /// A plain transfer of `amount` of `token` from `from` to the book's address.
    fn transfer(&self, from: Address, token: Address, amount: U256) -> Action {
        let data = abi_call(
            "transfer(address,uint256)",
            vec![Abi::address(self.d.book), Abi::Word(amount)],
        );
        let what = format!("{from:#x} sends {amount} of {token:#x} to the book's address");
        Action::of(
            Tx {
                from,
                to: Some(token),
                data,
                what: "transfer",
            },
            what,
            Effect::None,
        )
    }
}

/// A sequence of the actions that have something to act on, tagged `tag`; none when none has.
fn some<const N: usize>(
    tag: &'static str,
    actions: [Option<Action>; N],
) -> Option<(&'static str, Vec<Action>)> {
    let actions: Vec<Action> = actions.into_iter().flatten().collect();
    (!actions.is_empty()).then_some((tag, actions))
}
