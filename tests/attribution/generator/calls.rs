//! The book calls of VERIFICATION.md 2's generator that take: a wallet's and a clone's take-then-rest, a clone's
//! single take, a clone's bulk with a Stream operation (the book's multicall: TAKE ops whose pulls follow the stream's
//! last log, its `Ops` or, for TAKE ops alone, its last `Take`: EVENTS.md 7.3, A10), and a wallet's place and take
//! paid by CALLBACK (the actor's `oloPayCallback`, which first tries a book call: A4). Each is a random draw, and each a
//! sequence of its own (`TR`, `ST`, `CT`, `CB`: generator/biased.rs).

use alloy_primitives::{Address, U256};
use olobook_core::protocol::Pos;
use olobook_core::protocol::calls::BrokerCall;
use olobook_core::protocol::market_op::MarketOp;
use olobook_core::protocol::ops_stream::{Op, OpsStream, TakeOp, TakeOpMode};
use olobook_core::protocol::params::{RestParams, Tag, TakeParams, mode};
use olobook_core::protocol::take_list::TakeList;

use super::draws::{SETTLE_CALLBACK, SETTLE_WALLET};
use super::{Action, Effect, Generator, Order};
use crate::chain::Clone;
use crate::support::actions::{self, Abi, Tx, abi_call};

/// A Broker's bulk operation kind `Stream` (IBroker `OpKind`), with header bit 7: the stream settles with AUTO.
const STREAM_AUTO: u8 = 7 | 0x80;

/// A take's side of a market: its best orders as a list, their base, and the market.
struct Side {
    market: usize,
    buy: bool,
    list: TakeList,
    base: U256,
}

impl Generator {
    /// A market's best orders on one side, drawn.
    fn some_side(&mut self) -> Option<Side> {
        let market = self.market();
        let buy = self.rng.bool();
        let (list, base) = self.side(market, buy)?;
        Some(Side {
            market,
            buy,
            list,
            base,
        })
    }

    /// Part of a side's base: what a take asks for.
    pub(super) fn part(&mut self, base: U256) -> U256 {
        (base * U256::from(self.rng.u64(1..=100)) / U256::from(100_u8)).max(U256::from(1_u8))
    }

    /// A take-then-rest by a wallet itself (WALLET) or through a clone (AUTO): part of a side, the rest placed at a
    /// limit beyond it.
    pub(super) fn take_then_rest(&mut self, by_clone: bool) -> Option<Action> {
        let side = self.some_side()?;
        let m = self.d.markets[side.market].clone();
        let (clone, actor) = self.clone_and_actor();
        let wallet = self.wallet();
        let limit = self.tick(&m, side.buy);
        let pos = Pos(self.next_pos);
        self.next_pos += 1;
        let p = RestParams {
            buy_base: side.buy,
            amount: self.part(side.base) + self.base_amount(&m),
            mode: if by_clone { mode::AUTO } else { mode::WALLET },
            limit_tick: limit,
            pos,
            tag: Tag::of_config(m.c),
        };
        let op = MarketOp::TakeThenRest {
            k: m.k,
            list: side.list,
            p,
        };
        let (tx, who) = if by_clone {
            let call = BrokerCall::Op {
                op,
                settlement: None,
            };
            let tx = actions::clone_call(actor, clone.clone, call, "take then rest");
            (
                tx,
                format!(
                    "{actor:#x} takes then rests through clone {:#x}",
                    clone.clone
                ),
            )
        } else {
            let tx = actions::book_op(wallet, self.d.book, op, "take then rest");
            (tx, format!("{wallet:#x} takes then rests itself"))
        };
        let what = format!("{who} in market {} at {pos:?}", m.id);
        Some(Action::of(tx, what, Effect::None))
    }

    /// A clone's single take of part of a side, paid from its account and its owner's wallet (AUTO).
    pub(super) fn clone_take(&mut self) -> Option<Action> {
        let side = self.some_side()?;
        let m = self.d.markets[side.market].clone();
        let (clone, actor) = self.clone_and_actor();
        let p = TakeParams {
            buy_base: side.buy,
            amount: self.part(side.base),
            mode: mode::AUTO,
            max_left: U256::ZERO,
            router: 0,
            tag: Tag::of_config(m.c),
        };
        let call = BrokerCall::Op {
            op: MarketOp::Take {
                k: m.k,
                list: side.list,
                p,
            },
            settlement: None,
        };
        let what = format!(
            "{actor:#x} takes in market {} through clone {:#x}",
            m.id, clone.clone
        );
        let tx = actions::clone_call(actor, clone.clone, call, "clone take");
        Some(Action::of(tx, what, Effect::None))
    }

    /// A clone's bulk of one Stream operation (AUTO): a TAKE op of part of a side, and with `place` a PLACE op after it,
    /// whose `Ops` then ends the stream (without it the stream's last log is its `Take`).
    pub(super) fn stream(&mut self, place: bool) -> Option<Action> {
        let side = self.some_side()?;
        let picked = self.clone_and_actor();
        self.stream_with(picked, side, place)
    }

    /// ST: a clone's account emptied of a market's base and quote, then its Stream in that market (with a PLACE op or
    /// not), whose deferred settle then pulls from the owner after the stream's last log (A10).
    pub(super) fn streams(&mut self) -> Option<(&'static str, Vec<Action>)> {
        let side = self.some_side()?;
        let (clone, actor) = self.clone_and_actor();
        let m = self.d.markets[side.market].clone();
        let mut out: Vec<Action> = [m.base, m.quote]
            .into_iter()
            .map(|token| {
                let call = BrokerCall::Withdraw {
                    token,
                    amount: U256::MAX,
                };
                let what = format!("clone {:#x} withdraws all of {token:#x}", clone.clone);
                self.clone_action(clone.owner, clone.clone, call, what, Effect::None)
            })
            .collect();
        let place = self.rng.bool();
        out.push(self.stream_with((clone, actor), side, place)?);
        Some(("ST", out))
    }

    /// A clone's bulk of one Stream operation (AUTO) taking part of `side` (above), sent by `actor`.
    fn stream_with(
        &mut self,
        (clone, actor): (Clone, Address),
        side: Side,
        place: bool,
    ) -> Option<Action> {
        let m = self.d.markets[side.market].clone();
        let mut ops = vec![Op::Take(TakeOp {
            word: 0,
            buy_base: side.buy,
            amount: self.part(side.base),
            mode: TakeOpMode::Take {
                quote_mode: false,
                fill_or_kill: false,
                max_left: U256::ZERO,
            },
            list: side.list.encode().ok()?,
        })];
        let mut effect = Effect::None;
        if place {
            let bid = self.rng.bool();
            let (tick, amount) = (self.tick(&m, bid), self.base_amount(&m));
            let pos = Pos(self.next_pos);
            self.next_pos += 1;
            ops.push(Op::Place {
                word: 0,
                tick,
                is_bid: bid,
                amount,
                pos,
                probes: 0,
            });
            effect = Effect::Place(Order {
                maker: clone.clone,
                owner: clone.owner,
                delegate: clone.delegate,
                by_clone: true,
                market: side.market,
                c: m.c,
                pos,
                tick,
                bid,
                amount,
            });
        }
        let what = format!(
            "{actor:#x} runs clone {:#x}'s stream: a take{} in market {}",
            clone.clone,
            if place { " and a place" } else { "" },
            m.id
        );
        Some(Action::of(
            stream_bulk((actor, clone.clone), m.k, ops)?,
            what,
            effect,
        ))
    }

    /// A clone's ask and bid in `market` in one Stream operation (AUTO), the ask first: the stream pulls its base, then
    /// its quote, from the owner after its `Ops` (A10).
    pub(super) fn stream_ask_and_bid(
        &mut self,
        (clone, actor): (Address, Address),
        market: usize,
    ) -> Option<Action> {
        let m = self.d.markets[market].clone();
        let mut ops = Vec::new();
        for bid in [false, true] {
            let pos = Pos(self.next_pos);
            self.next_pos += 1;
            ops.push(Op::Place {
                word: 0,
                tick: self.tick(&m, bid),
                is_bid: bid,
                amount: self.base_amount(&m),
                pos,
                probes: 0,
            });
        }
        let what = format!(
            "{actor:#x} runs clone {clone:#x}'s stream: an ask and a bid in market {}",
            m.id
        );
        Some(Action::of(
            stream_bulk((actor, clone), m.k, ops)?,
            what,
            Effect::None,
        ))
    }

    /// A wallet's own place or take paid by CALLBACK: the book calls the wallet's `oloPayCallback` for what it pays.
    pub(super) fn callback(&mut self, take: bool) -> Option<Action> {
        let wallet = self.wallet();
        if take {
            let side = self.some_side()?;
            let m = self.d.markets[side.market].clone();
            let p = TakeParams {
                buy_base: side.buy,
                amount: self.part(side.base),
                mode: mode::WALLET | mode::CALLBACK,
                max_left: U256::ZERO,
                router: 0,
                tag: Tag::of_config(m.c),
            };
            let op = MarketOp::Take {
                k: m.k,
                list: side.list,
                p,
            };
            let tx = actions::book_op(wallet, self.d.book, op, "callback take");
            let what = format!("{wallet:#x} takes in market {} by callback", m.id);
            return Some(Action::of(tx, what, Effect::None));
        }
        let market = self.market();
        let m = self.d.markets[market].clone();
        let (p, mut order) = self.place_params(&m, SETTLE_WALLET | SETTLE_CALLBACK);
        (order.maker, order.owner) = (wallet, wallet);
        let what = format!(
            "{wallet:#x} places at {:?} in market {} by callback",
            p.pos, m.id
        );
        let tx = actions::book_op(wallet, self.d.book, MarketOp::Place { k: m.k, p }, "place");
        Some(Action::of(tx, what, Effect::Place(order)))
    }
}

/// A clone's `runBulk` (Internal) of one Stream operation (AUTO) of `ops` over the market `k`, sent by `actor`.
fn stream_bulk((actor, clone): (Address, Address), k: U256, ops: Vec<Op>) -> Option<Tx> {
    let data = OpsStream {
        header: vec![k],
        ops,
    }
    .encode()
    .ok()?;
    let length = u32::try_from(data.len()).ok()?;
    let mut bulk = vec![STREAM_AUTO];
    bulk.extend(&length.to_be_bytes()[1..]);
    bulk.extend(data);
    let call = abi_call("runBulk(uint8,bytes)", vec![Abi::uint(0), Abi::Bytes(bulk)]);
    Some(Tx {
        from: actor,
        to: Some(clone),
        data: call,
        what: "stream",
    })
}
