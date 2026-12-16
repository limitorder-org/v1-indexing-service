//! The sequences of tokens' and recipients' hooks (VERIFICATION.md 2, "Generator"'s biased sequences;
//! generator/biased.rs):
//!
//! - `R1` and `H1`, counterexamples the attribution rules (EVENTS.md 7.4) must hold against: a router take whose
//!   recipient's hook sends the input token to the book after a clone's pull of it; a clone's batch of two tokens, one
//!   of which sends the other to the book from inside its pull;
//! - `H2`: a router take whose input's pull sends another token to the book inside the take's window.

use alloy_primitives::U256;
use olobook_core::protocol::calls::{BookCall, RouterCall, Swap};
use olobook_core::protocol::params::{Tag, TakeParams, hop};
use olobook_core::protocol::router_words::{Amounts, Dest};
use olobook_core::protocol::take_list::{PoolEntry, TakeList};
use olobook_core::protocol::{Pos, Tick};

use super::draws::SETTLE_WALLET;
use super::{Action, Effect, Generator};
use crate::support::actions;

/// The markets of the counterexamples: the hostile token's and the receiver hook token's (deployment.json's sixth and
/// seventh).
const HOST_MARKET: usize = 5;
const RCPT_MARKET: usize = 6;
/// A swap's deadline, far past any run.
const FAR: u64 = 4_000_000_000;

impl Generator {
    /// R1: a wallet's ask in the receiver hook token's market, a clone's amend that pulls its quote, then the clone's
    /// owner's swap buying that ask, delivered to the hooked recipient, whose hook sends quote to the book.
    pub(super) fn r1(&mut self) -> Option<(&'static str, Vec<Action>)> {
        let tkb = self.d.token("TKB");
        let quoted: Vec<usize> = (0..self.d.markets.len())
            .filter(|i| self.d.markets[*i].quote == tkb)
            .collect();
        let index = self.clone_order(|o| quoted.contains(&o.market))?;
        let o = self.order(index);
        let wallet = self.d.actor("W2");
        let ask = self.place_on((wallet, None), (RCPT_MARKET, false, SETTLE_WALLET));
        let Effect::Place(order) = &ask.effect else {
            return None;
        };
        let (pos, tick, amount) = (order.pos, order.tick, order.amount);
        let m = self.d.markets[RCPT_MARKET].clone();
        let amend = self.amend_order(index);
        let swap = RouterCall::Swap(Swap {
            c: m.c,
            take: TakeParams {
                buy_base: true,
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
                recipient: self.d.recipient,
                deadline: FAR,
                unwrap: false,
            },
            list: TakeList::pool([PoolEntry { pos, tick: tick.0 }]).ok()?,
        });
        let tx = actions::router_call(o.owner, self.d.router, swap, "swap");
        let swap = Action::of(
            tx,
            format!("{:#x} swaps into the hooked recipient", o.owner),
            Effect::None,
        );
        Some(("R1", vec![ask, amend, swap]))
    }

    /// H1: a clone's batch of bids and asks in the hostile token's market: its pull of the hostile token sends quote to
    /// the book from inside it.
    pub(super) fn h1(&mut self) -> Action {
        let (clone, actor) = self.clone_and_actor();
        self.batch_post((clone, actor), HOST_MARKET)
    }

    /// H2: twice, a wallet's bid in the hostile token's market and an owner's swap selling the hostile token into it,
    /// the second time with the wallet's deposit between: the token's pull sends TKB to the book between the take's
    /// input and its output, so neither of the take's windows (EVENTS.md 7.3: after the bid's Placed, settled later;
    /// after the deposit, settled before) holds only the take's own Transfers.
    pub(super) fn h2(&mut self) -> Option<(&'static str, Vec<Action>)> {
        let wallet = self.d.actor("W1");
        let quote = self.d.markets[HOST_MARKET].quote;
        let mut out = Vec::new();
        for deposit in [false, true] {
            let bid = self.place_on((wallet, None), (HOST_MARKET, true, SETTLE_WALLET));
            let Effect::Place(order) = &bid.effect else {
                return None;
            };
            let (pos, tick, amount) = (order.pos, order.tick, order.amount);
            out.push(bid);
            if deposit {
                let amount = self.funds(quote);
                out.push(self.book_action(
                    wallet,
                    BookCall::Deposit {
                        token: quote,
                        amount,
                    },
                    format!("{wallet:#x} deposits {amount} itself"),
                    Effect::None,
                ));
            }
            out.push(self.sell_hostile((pos, tick), amount)?);
        }
        Some(("H2", out))
    }

    /// An owner's swap selling half of `amount` of the hostile token into the bid at `pos`, to itself.
    fn sell_hostile(&mut self, (pos, tick): (Pos, Tick), amount: U256) -> Option<Action> {
        let m = self.d.markets[HOST_MARKET].clone();
        let payer = self.d.actor(["O1", "O2", "O3"][self.rng.usize(..3)]);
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
                recipient: payer,
                deadline: FAR,
                unwrap: false,
            },
            list: TakeList::pool([PoolEntry { pos, tick: tick.0 }]).ok()?,
        });
        let tx = actions::router_call(payer, self.d.router, swap, "swap");
        Some(Action::of(
            tx,
            format!("{payer:#x} swaps the hostile token into {pos:?}"),
            Effect::None,
        ))
    }
}
