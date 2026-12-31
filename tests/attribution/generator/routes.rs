//! A wallet's take of a market's best orders, and the router's swaps (VERIFICATION.md 2, "Generator"): `swap`, and `swapRoute` of one to four hops through the
//! random draws' markets, with random hop flags (a route's first hop from the payer most of the time, its last always
//! to the recipient, as OloRouter requires), paid by an owner or a wallet to anyone, an owner and the payer included;
//! native ETH in when the route starts at WETH, and out when it ends there; a FLIPS hop now and then.

use alloy_primitives::{Address, U256};
use olobook_core::protocol::Pos;
use olobook_core::protocol::calls::{RouterCall, Swap};
use olobook_core::protocol::market_op::MarketOp;
use olobook_core::protocol::params::{Tag, TakeParams, hop, mode};
use olobook_core::protocol::router_words::{Amounts, Dest, Flip, Hop};
use olobook_core::protocol::take_list::{PoolEntry, TakeList};

use super::draws::{MARKETS, WALLETS};
use super::{Action, Effect, Generator};
use crate::support::actions;

/// A seat's and a swap's deadline, far past any run.
pub(super) const FAR: u64 = 4_000_000_000;
/// What a swap paid in native ETH sends: 10 ETH, of which the router refunds what the route does not take.
pub(super) const NATIVE_IN: u128 = 10 * 10_u128.pow(18);
/// The byte offset of a pool list's first entry (its kind u8 and length u16 before it): where a flip writes its rest.
const FIRST_ENTRY: u16 = 3;
/// The most a swap paid from a wallet may take: far above any order's size (amountIn is a uint128).
pub(super) const AMOUNT_IN: u128 = 1 << 100;

/// One hop of a drawn route: its market, whether it buys base, and the best orders of the side it takes.
pub(super) struct Leg {
    pub(super) market: usize,
    pub(super) buy: bool,
    pub(super) list: TakeList,
    pub(super) base: U256,
}

impl Generator {
    /// The best live orders of the current version's side a take of `market` takes, at most three, as a take list, and their base.
    pub(super) fn side(&self, market: usize, buy: bool) -> Option<(TakeList, U256)> {
        let current = self.d.markets[market].c;
        let mut side = self.live(|o| o.market == market && o.c == current && o.bid != buy);
        side.sort_by_key(|i| {
            let tick = self.orders[*i].as_ref().unwrap().tick.0;
            if buy { tick } else { u32::MAX - tick }
        });
        side.truncate(3);
        if side.is_empty() {
            return None;
        }
        let base = side.iter().map(|i| self.order(*i).amount).sum();
        let list = TakeList::pool(side.iter().map(|i| {
            let o = self.order(*i);
            PoolEntry {
                pos: o.pos,
                tick: o.tick.0,
            }
        }))
        .unwrap();
        Some((list, base))
    }

    /// A route of one to four hops: its first token, its hops, its last token; none when a hop finds no order.
    pub(super) fn route(&mut self) -> Option<(Address, Vec<Leg>, Address)> {
        let mut legs: Vec<Leg> = Vec::new();
        let first = self.market();
        let buy = self.rng.bool();
        let m = &self.d.markets[first];
        let start = if buy { m.quote } else { m.base };
        let mut token = if buy { m.base } else { m.quote };
        let (list, base) = self.side(first, buy)?;
        legs.push(Leg {
            market: first,
            buy,
            list,
            base,
        });
        for _ in 1..self.rng.usize(1..=4) {
            let previous = legs.last().map(|l| l.market);
            let next: Vec<usize> = (0..MARKETS)
                .filter(|i| {
                    let m = &self.d.markets[*i];
                    (m.base == token || m.quote == token) && Some(*i) != previous
                })
                .collect();
            let Some(market) = self.pick(&next) else {
                break;
            };
            let m = &self.d.markets[market];
            // paying the quote buys the base
            let buy = m.quote == token;
            let out = if buy { m.base } else { m.quote };
            if out == start {
                break;
            }
            let (list, base) = self.side(market, buy)?;
            legs.push(Leg {
                market,
                buy,
                list,
                base,
            });
            token = out;
        }
        Some((start, legs, token))
    }

    /// A route's hops: the first takes a part of its orders' base; each later one all that the hops before left (auto:
    /// an auto sell is in base, an auto buy in quote). The first is paid from the payer most of the time; the last
    /// delivers to the recipient, and another now and then.
    fn hops(&mut self, legs: Vec<Leg>) -> Vec<Hop> {
        let last = legs.len() - 1;
        let mut hops = Vec::new();
        for (i, leg) in legs.into_iter().enumerate() {
            let m = &self.d.markets[leg.market];
            let from_payer = i == 0 && self.rng.u32(..10) != 0;
            let to_recipient = i == last || self.rng.u32(..10) == 0;
            let (amount, mode) = if i == 0 {
                let part = leg.base * U256::from(self.rng.u64(1..=100)) / U256::from(100_u8);
                (part, 0)
            } else {
                (U256::ZERO, if leg.buy { mode::QUOTE } else { 0 })
            };
            let take = TakeParams {
                buy_base: leg.buy,
                amount,
                mode,
                max_left: U256::ZERO,
                router: (if from_payer { hop::FROM_PAYER } else { 0 })
                    | (if to_recipient { hop::TO_RECIPIENT } else { 0 }),
                tag: Tag::default(),
            };
            hops.push(Hop {
                c: m.c,
                take,
                keep: U256::ZERO,
                list: leg.list,
                flips: Vec::new(),
            });
        }
        hops
    }

    /// A FLIPS hop now and then (a route's first hop, of a market whose current version holds a live pair): the flip
    /// of a pair of that market before the take, the rest it names written into the take list's first entry.
    fn flips(&mut self, hops: &mut [Hop], market: usize) -> bool {
        let current = self.d.markets[market].c;
        let pairs: Vec<usize> = (0..self.pairs.len())
            .filter(|i| {
                self.pairs[*i].live
                    && self.pairs[*i].market == market
                    && self.pairs[*i].c == current
            })
            .collect();
        let Some(index) = self.pick(&pairs).filter(|_| self.rng.u32(..3) == 0) else {
            return false;
        };
        let pair = self.pairs[index].clone();
        hops[0].take.router |= hop::FLIPS;
        hops[0].flips = vec![Flip {
            strategy: pair.strategy,
            pair_id: pair.id,
            rest_pos: Pos(0),
            probes: 2,
            entry: FIRST_ENTRY,
            version_tag: 0,
        }];
        true
    }

    /// A router swap: `swap` for a one-hop route half the time, `swapRoute` otherwise (always with a FLIPS hop,
    /// which `swap` does not read).
    pub(super) fn swap(&mut self) -> Option<Action> {
        let payer = self.wallet();
        let (start, legs, end) = self.route()?;
        let recipients: Vec<Address> = (WALLETS.iter().map(|w| self.d.actor(w)))
            .chain([Address::ZERO])
            .collect();
        let recipient = self.pick(&recipients)?;
        let native_in = start == self.d.weth && self.rng.u32(..3) == 0;
        let dest = Dest {
            recipient,
            deadline: FAR,
            unwrap: end == self.d.weth && self.rng.u32(..3) == 0,
        };
        let amounts = Amounts {
            amount_in: U256::from(if native_in { NATIVE_IN } else { AMOUNT_IN }),
            amount_out: U256::ZERO,
        };
        let last = legs.len() - 1;
        let market = legs[0].market;
        let mut hops = self.hops(legs);
        let flips = self.flips(&mut hops, market);
        let one = hops.len() == 1 && !flips && self.rng.bool();
        let what = format!(
            "{payer:#x} swaps {start:#x} for {end:#x} ({}, to {recipient:#x}{}{})",
            if one {
                "swap".to_owned()
            } else {
                format!("{} hops", last + 1)
            },
            if native_in { ", native in" } else { "" },
            if dest.unwrap { ", native out" } else { "" }
        );
        let value = if native_in {
            amounts.amount_in
        } else {
            U256::ZERO
        };
        let call = if one {
            let Hop { c, take, list, .. } = hops.remove(0);
            RouterCall::Swap(Swap {
                c,
                take,
                amounts,
                dest,
                list,
            })
        } else {
            RouterCall::SwapRoute {
                amounts,
                dest,
                hops,
            }
        };
        let tx = actions::router_call(payer, self.router(), call, "swap");
        let mut action = Action::of(tx, what, Effect::None);
        action.value = value;
        Some(action)
    }

    /// Part of the best live orders of one side of a market's current version, at most three, not the taker's own,
    /// taken by a wallet paid from and to its wallet (WALLET): it fills them.
    pub(super) fn take(&mut self) -> Option<Action> {
        let taker = self.wallet();
        let market = self.market();
        let buy = self.rng.bool();
        let current = self.d.markets[market].c;
        let mut side =
            self.live(|o| o.market == market && o.c == current && o.bid != buy && o.owner != taker);
        // best first: the lowest ask, the highest bid
        side.sort_by_key(|i| {
            let tick = self.orders[*i].as_ref().unwrap().tick.0;
            if buy { tick } else { u32::MAX - tick }
        });
        side.truncate(3);
        if side.is_empty() {
            return None;
        }
        let m = self.d.markets[market].clone();
        let total: U256 = side.iter().map(|i| self.order(*i).amount).sum();
        let amount = total * U256::from(self.rng.u64(1..=100)) / U256::from(100_u8);
        let list = TakeList::pool(side.iter().map(|i| {
            let o = self.order(*i);
            PoolEntry {
                pos: o.pos,
                tick: o.tick.0,
            }
        }))
        .unwrap();
        let p = TakeParams {
            buy_base: buy,
            amount,
            mode: mode::WALLET,
            max_left: U256::ZERO,
            router: 0,
            tag: Tag::of_config(m.c),
        };
        let what = format!("{taker:#x} takes {} orders of market {}", side.len(), m.id);
        let tx = actions::book_op(
            taker,
            self.d.book,
            MarketOp::Take { k: m.k, list, p },
            "take",
        );
        Some(Action::of(tx, what, Effect::None))
    }
}
