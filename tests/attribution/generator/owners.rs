//! The owners' own code sending the owners' tokens to the book inside another's settle (VERIFICATION.md 2, S8;
//! EVENTS.md 7.4): an actor's `Actor` code runs the hooks the actor sets in the transaction (tools/attribution/
//! Sequencer.sol, `setHooks`), and the transaction clears them at its end.
//!
//! - `S8a`: the owner's hook of the token with holders' hooks (SHK), run when its clone's Stream pulls SHK from it
//!   after the stream's `Ops`, sends TKB to the book first; the stream pulls TKB next: the hook's TKB is read as the
//!   clone's pull, and the clone's true pull of TKB after it loses its row (P2's case of S8). The book takes a pull
//!   only when its balance of the token grows by exactly the amount (v1-core `_pullPaid`), so a hook inside a pull can
//!   send only another token.
//! - `S8b`: the owner is the recipient of a swap it pays, and its hook of the token with recipients' hooks (RCPT) sends
//!   TKA to the book, right after its clone's amend in a market of TKA, which pulls nothing.

use alloy_primitives::{Address, U256};
use olobook_core::protocol::calls::{BrokerCall, RouterCall, Swap};
use olobook_core::protocol::market_op::MarketOp;
use olobook_core::protocol::params::{ModifyParams, Tag, TakeParams, hop, mode};
use olobook_core::protocol::router_words::{Amounts, Dest};
use olobook_core::protocol::take_list::{PoolEntry, TakeList};

use super::draws::SETTLE_WALLET;
use super::{Action, Effect, Generator, Order};
use crate::support::actions::{self, Abi, Tx, abi_call};

/// The markets of the token with recipients' hooks and of the token with holders' hooks (deployment.json's seventh and
/// eighth).
const RCPT_MARKET: usize = 6;
const SHK_MARKET: usize = 7;
/// A swap's deadline, far past any run.
const FAR: u64 = 4_000_000_000;

/// An actor's hooks (tools/attribution/Sequencer.sol `Hooks`), none set by default.
#[derive(Clone, Copy, Default)]
struct Hooks {
    sender: Address,
    before: U256,
    sends: Address,
    recipient_token: Address,
    received: U256,
}

impl Generator {
    /// `actor`'s hooks set to `h`, by the actor itself.
    fn set_hooks(&self, actor: Address, h: Hooks) -> Action {
        // a static tuple is encoded in place, as its fields are
        let data = abi_call(
            "setHooks((address,uint256,address,address,uint256))",
            vec![
                Abi::address(h.sender),
                Abi::Word(h.before),
                Abi::address(h.sends),
                Abi::address(h.recipient_token),
                Abi::Word(h.received),
            ],
        );
        let tx = Tx {
            from: actor,
            to: Some(actor),
            data,
            what: "hooks",
        };
        let what = if h.sender.is_zero() && h.recipient_token.is_zero() {
            format!("{actor:#x} clears its hooks")
        } else {
            format!("{actor:#x} sets its hooks")
        };
        Action::of(tx, what, Effect::None)
    }

    /// A clone's amend of the order `o` to `amount` (AUTO): post-settle, it pulls what the escrow grows by.
    fn amend_to(&self, o: &Order, amount: U256) -> Action {
        let m = &self.d.markets[o.market];
        let call = BrokerCall::Op {
            op: MarketOp::Modify {
                k: m.k,
                p: ModifyParams {
                    pos: o.pos,
                    new_tick: o.tick,
                    new_amount: amount,
                    flags: mode::AUTO,
                    tag: Tag::of_config(o.c),
                },
            },
            settlement: None,
        };
        let what = format!(
            "{:#x} amends {:?} of clone {:#x} to {amount}",
            o.owner, o.pos, o.maker
        );
        Action::of(
            actions::clone_call(o.owner, o.maker, call, "amend"),
            what,
            Effect::None,
        )
    }

    /// S8a (above).
    pub(super) fn s8a(&mut self) -> Option<(&'static str, Vec<Action>)> {
        let (clone, _) = self.clone_and_actor();
        let (shk, tkb) = (self.d.token("SHK"), self.d.token("TKB"));
        let mut out: Vec<Action> = [shk, tkb]
            .into_iter()
            .map(|token| {
                self.clone_action(
                    clone.owner,
                    clone.clone,
                    BrokerCall::Withdraw {
                        token,
                        amount: U256::MAX,
                    },
                    format!("clone {:#x} withdraws all of {token:#x}", clone.clone),
                    Effect::None,
                )
            })
            .collect();
        let hooks = Hooks {
            sender: shk,
            before: self.funds(tkb) / U256::from(1_000_u16) + U256::from(1_u8),
            sends: tkb,
            ..Hooks::default()
        };
        out.push(self.set_hooks(clone.owner, hooks));
        out.push(self.stream_ask_and_bid((clone.clone, clone.owner), SHK_MARKET)?);
        out.push(self.set_hooks(clone.owner, Hooks::default()));
        Some(("S8a", out))
    }

    /// S8b (above).
    pub(super) fn s8b(&mut self) -> Option<(&'static str, Vec<Action>)> {
        let tka = self.d.token("TKA");
        let markets = self.d.markets.clone();
        let index = self.clone_order(|o| {
            let m = &markets[o.market];
            m.base == tka || m.quote == tka
        })?;
        let o = self.order(index);
        let wallet = self.d.actor("W2");
        let ask = self.place_on((wallet, None), (RCPT_MARKET, false, SETTLE_WALLET));
        let Effect::Place(sold) = &ask.effect else {
            return None;
        };
        let (pos, tick, amount) = (sold.pos, sold.tick, sold.amount);
        let hooks = Hooks {
            recipient_token: self.d.token("RCPT"),
            sends: tka,
            received: self.funds(tka) / U256::from(1_000_u16) + U256::from(1_u8),
            ..Hooks::default()
        };
        let on = self.set_hooks(o.owner, hooks);
        let shrunk = self.amend_to(&o, o.amount * U256::from(3_u8) / U256::from(4_u8));
        let m = &self.d.markets[RCPT_MARKET];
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
                recipient: o.owner,
                deadline: FAR,
                unwrap: false,
            },
            list: TakeList::pool([PoolEntry { pos, tick: tick.0 }]).ok()?,
        });
        let tx = actions::router_call(o.owner, self.d.router, swap, "swap");
        let swap = Action::of(
            tx,
            format!("{:#x} swaps into itself, its hook paying TKA", o.owner),
            Effect::None,
        );
        let off = self.set_hooks(o.owner, Hooks::default());
        Some(("S8b", vec![ask, on, shrunk, swap, off]))
    }
}
