//! Trades through the router that logs an event for each (VERIFICATION.md 2, "Generator"; v1-periphery docs/OLO_ROUTER.md):
//! a drawn route's legs as its takes, the first from the sender and the last to the recipient; or two takes of one market,
//! each from the sender to the recipient; with rules that have the output wait and keep none of it, a part or all; an
//! executor beside the takes; native ETH in and out. And `EV`: trades of two senders and one through an earlier router in one
//! transaction.

use alloy_primitives::{Address, U256};
use olobook_core::protocol::calls::RouterCall;
use olobook_core::protocol::params::{Tag, TakeParams, mode};
use olobook_core::protocol::router_trade::{Executor, RouterTake, RouterTrade, Rules};
use olobook_core::protocol::router_words::{Amounts, Dest};

use super::draws::WALLETS;
use super::routes::{AMOUNT_IN, FAR, Leg, NATIVE_IN};
use super::{Action, Effect, Generator};
use crate::support::actions::{self, Abi, abi_call};

impl Generator {
    /// One transaction: every wallet allows the router that logs events every token, as the fixture's wallets allow the
    /// others, and `T` gives the executor tokens to trade with.
    pub(super) fn allow_the_event_router(&self) -> Vec<Action> {
        let (router, told, giver) = (self.d.event_router, self.d.told, self.d.actor("T"));
        let mut out = Vec::new();
        for token in self.d.tokens.values() {
            for wallet in WALLETS.map(|name| self.d.actor(name)) {
                let approve = actions::approve(wallet, *token, router);
                let what = format!("{wallet:#x} allows {router:#x} its {token:#x}");
                out.push(Action::of(approve, what, Effect::None));
            }
            let amount = U256::from(1_000) * U256::from(10_u64.pow(self.d.decimals(*token)));
            let transfer = abi_call(
                "transfer(address,uint256)",
                vec![Abi::address(told), Abi::Word(amount)],
            );
            let transfer = actions::Tx {
                from: giver,
                to: Some(*token),
                data: transfer,
                what: "fund",
            };
            let what = format!("{told:#x} is given {amount} of {token:#x}");
            out.push(Action::of(transfer, what, Effect::None));
        }
        out
    }

    /// A trade of a wallet's through the router that logs events.
    pub(super) fn trade(&mut self) -> Option<Action> {
        let sender = self.wallet();
        self.trade_of(sender)
    }

    fn trade_of(&mut self, sender: Address) -> Option<Action> {
        let (start, legs, end) = self.route()?;
        let hops = legs.len();
        let mut takes = self.takes_of(legs);
        let waits = self.rng.u32(..3) == 0;
        if waits {
            let rules = self.rules_that_keep();
            for take in takes.iter_mut().filter(|take| take.to_recipient) {
                take.rules = Some(rules.clone());
            }
        }
        let executor = (self.rng.u32(..5) == 0).then(|| self.executor(start, end));
        let recipients: Vec<Address> = (WALLETS.iter().map(|w| self.d.actor(w)))
            .chain([Address::ZERO])
            .collect();
        let recipient = self.pick(&recipients)?;
        let native_in = start == self.d.weth && self.rng.u32(..3) == 0;
        let unwrap = end == self.d.weth && self.rng.u32(..3) == 0;
        let amounts = Amounts {
            amount_in: U256::from(if native_in { NATIVE_IN } else { AMOUNT_IN }),
            amount_out: U256::ZERO,
        };
        let dest = Dest {
            recipient,
            deadline: FAR,
            unwrap,
        };
        let what = format!(
            "{sender:#x} trades {start:#x} for {end:#x} ({hops} legs, {} takes, to {recipient:#x}{}{}{}{})",
            takes.len(),
            if waits { ", its output waits" } else { "" },
            if executor.is_some() {
                ", an executor"
            } else {
                ""
            },
            if native_in { ", native in" } else { "" },
            if unwrap { ", native out" } else { "" },
        );
        let trade = RouterTrade {
            channel: self.rng.u32(..1 << 24),
            executor,
            ..RouterTrade::over_the_book(amounts, dest, takes)
        };
        let call = RouterCall::Trade(trade);
        let tx = actions::router_call(sender, self.d.event_router, call, "trade");
        let mut action = Action::of(tx, what, Effect::None);
        if native_in {
            action.value = amounts.amount_in;
        }
        Some(action)
    }

    /// The takes of a route's legs: the first of a part of its orders, from the sender; each later one of all that the one
    /// before it gave, or, right after a purchase, now and then of half of it, so that the rest goes back. A route of one leg
    /// is now and then two takes, each from the sender to the recipient.
    fn takes_of(&mut self, legs: Vec<Leg>) -> Vec<RouterTake> {
        let last = legs.len() - 1;
        let mut takes: Vec<RouterTake> = Vec::new();
        let mut bought = None;
        for (i, leg) in legs.into_iter().enumerate() {
            let part = leg.base * U256::from(self.rng.u64(1..=100)) / U256::from(200_u8);
            let half_left = self.rng.u32(..3) == 0;
            let (amount, mode) = match bought {
                _ if i == 0 => (part, 0),
                Some(bought) if half_left && !leg.buy => (bought / U256::from(2_u8), 0),
                _ => (U256::ZERO, if leg.buy { mode::QUOTE } else { 0 }),
            };
            bought = (i == 0 && leg.buy).then_some(part);
            takes.push(RouterTake {
                c: self.d.markets[leg.market].c,
                word: TakeParams {
                    buy_base: leg.buy,
                    amount,
                    mode,
                    max_left: U256::ZERO,
                    router: 0,
                    tag: Tag::default(),
                },
                from_sender: i == 0,
                to_recipient: i == last,
                list: leg.list,
                rules: None,
            });
        }
        if last == 0 && self.rng.bool() {
            takes.push(takes[0].clone());
        }
        takes
    }

    /// Rules by which the output waits, and none of it, about a hundredth of a token or all of it stays.
    fn rules_that_keep(&mut self) -> Rules {
        let kept = match self.rng.u32(..3) {
            0 => U256::ZERO,
            1 => U256::from(self.rng.u64(1..10_000)),
            _ => U256::MAX,
        };
        Rules {
            address: self.d.told,
            data: kept.to_be_bytes::<32>().to_vec(),
        }
    }

    /// An executor's part from `start` to `end`: paid up to a thousandth of a token, it gives as much of the other, and
    /// answers bytes of no form.
    fn executor(&mut self, start: Address, end: Address) -> Executor {
        let amount = |generator: &mut Generator, token| {
            let unit = 10_u64.pow(generator.d.decimals(token) - 3);
            Abi::uint(generator.rng.u64(1..=unit))
        };
        let says: Vec<u8> = (0..self.rng.usize(..100))
            .map(|_| self.rng.u8(..))
            .collect();
        let plan = vec![amount(self, start), amount(self, end), Abi::Bytes(says)];
        Executor {
            address: self.d.told,
            token_in: start,
            token_out: end,
            by_output: false,
            // the arguments alone, without a selector
            plan: abi_call("", plan).split_off(4),
        }
    }

    /// EV: a trade of one wallet, a swap of another through an earlier router, and a trade of a third, in one transaction: two
    /// swaps with an event, each its own sender's, and one without, the transaction's sender's.
    pub(super) fn ev(&mut self) -> Option<(&'static str, Vec<Action>)> {
        let [one, two] = ["W1", "O3"].map(|name| self.d.actor(name));
        let actions = [self.trade_of(one)?, self.swap()?, self.trade_of(two)?];
        Some(("EV", actions.into()))
    }
}
