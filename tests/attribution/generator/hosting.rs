//! The draws of Hosting (VERIFICATION.md 2, "Generator"): Flip to Make pairs hosted, amended and cancelled through one
//! of a clone's FlipStrategies by its owner or its delegate, flipped by anyone, moved into a newer version by the book
//! owner's fee change and a flip; legs that name a position another pair names; orders the clone places itself at such
//! positions, right before a strategy's call among them; a bulk's Flip operation before a take, naming a strategy of
//! another clone, one of the same clone, or a contract that is no strategy; a clone made with `createAt`, its first
//! calls in the same transaction; and the sequence of a pair moved right after its clone cancelled a leg (`MV`, `MVa`).

use alloy_primitives::{Address, U256};
use olobook_core::protocol::config_word::ConfigWord;
use olobook_core::protocol::market_op::MarketOp;
use olobook_core::protocol::params::{Tag, TakeParams, mode};
use olobook_core::protocol::take_list::{PoolEntry, TakeList};
use olobook_core::protocol::{Pos, Tick};

use super::{Action, Effect, Generator, Order, Pair};
use crate::chain::Clone;
use crate::support::actions::{self, Abi, Tx, abi_call};
use olobook_core::protocol::broker_ops::encode_bulk;
use olobook_core::protocol::calls::BrokerCall;
use olobook_core::protocol::params::PlaceParams;

/// A bulk's Flip operation's header byte: OpKind.Flip (v1-periphery IBroker), its bit 7 clear.
const FLIP_OP: u8 = 8;
/// The byte offset of a pool list's first entry (its kind u8 and length u16 before it): where a flip writes its rest.
const FIRST_ENTRY: u16 = 3;
/// A pair's legs' place flags: AUTO (FlipStrategy `hostPairs`).
const AUTO: u64 = 0x04;
/// The least fee a market may carry: the book's global floor (tools/attribution/Setup.s.sol).
const FEE_FLOOR_PPM: u32 = 50;

/// A pair whose market has a new version, which the next transaction of its sequence `tag` moves: the pair, and the orders
/// its legs rest in, the one to take part of and the one its clone cancels, by their indices in the model.
pub(super) struct Moving {
    tag: &'static str,
    pair: usize,
    taken: usize,
    gone: usize,
}

/// The tag of a version, its C's bits 174-223 (the pair's version tag of a flip's `order`), as a word.
fn version_tag(c: U256) -> U256 {
    (c >> 174) & ((U256::from(1_u8) << 50) - U256::from(1_u8))
}

impl Generator {
    /// Pairs hosted: each with the strategy's next id, and its legs of amount above 0 as the clone's orders.
    pub(super) fn hosted(&mut self, pairs: Vec<Pair>) {
        for mut pair in pairs {
            let next = self.next_ids.entry(pair.strategy).or_insert(0);
            pair.id = *next;
            *next += 1;
            for (pos, tick, amount, bid) in [
                (pair.bid.0, pair.bid.1, pair.bid.2, true),
                (pair.ask.0, pair.ask.1, pair.ask.2, false),
            ] {
                if !amount.is_zero() {
                    self.orders.push(Some(Order {
                        maker: pair.clone.clone,
                        owner: pair.clone.owner,
                        delegate: pair.clone.delegate,
                        by_clone: true,
                        market: pair.market,
                        c: pair.c,
                        pos,
                        tick,
                        bid,
                        amount,
                    }));
                }
            }
            self.pairs.push(pair);
        }
    }

    /// Pairs cancelled: no longer live, their legs closed.
    pub(super) fn ended(&mut self, pairs: &[usize]) {
        for index in pairs {
            let pair = self.pairs[*index].clone();
            self.pairs[*index].live = false;
            for order in &mut self.orders {
                let leg = order.as_ref().is_some_and(|o| {
                    o.maker == pair.clone.clone
                        && o.c == pair.c
                        && (o.pos == pair.bid.0 || o.pos == pair.ask.0)
                });
                if leg {
                    *order = None;
                }
            }
        }
    }

    /// A clone that has a FlipStrategy, who acts on it (its owner, or its delegate when it has one) and one of its
    /// strategies.
    fn hosted_clone(&mut self) -> Option<(Clone, Address, Address)> {
        let strategies = self.d.strategies.clone();
        let (strategy, clone) = self.pick(&strategies)?;
        let actor = match clone.delegate {
            Some(delegate) if self.rng.bool() => delegate,
            _ => clone.owner,
        };
        Some((clone, actor, strategy))
    }

    /// Whether no order the model holds rests at `pos` of the version `c`.
    fn free(&self, c: U256, pos: Pos) -> bool {
        !(self.orders.iter().flatten()).any(|o| o.c == c && o.pos == pos)
    }

    fn fresh_pos(&mut self) -> Pos {
        self.next_pos += 1;
        Pos(self.next_pos - 1)
    }

    /// A leg's position: a fresh one, or now and then one of `named`, not `other` (the pair's other leg): for a leg
    /// that rests an order, one that holds none and that no leg of this call rests at (`resting`).
    fn leg_pos(
        &mut self,
        (c, rests): (U256, bool),
        (named, resting): (&[Pos], &[Pos]),
        other: Option<Pos>,
    ) -> Pos {
        if self.rng.u32(..4) == 0 {
            let open: Vec<Pos> = (named.iter().copied())
                .filter(|p| {
                    Some(*p) != other && (!rests || (self.free(c, *p) && !resting.contains(p)))
                })
                .collect();
            if let Some(pos) = self.pick(&open) {
                return pos;
            }
        }
        self.fresh_pos()
    }

    /// One to four pairs hosted in a market's current version, paid from the clone's account and the owner's wallet. A
    /// leg may name a position that a pair of the call, or of one of the clone's strategies, names already.
    pub(super) fn host(&mut self) -> Option<Action> {
        let (clone, actor, strategy) = self.hosted_clone()?;
        let market = self.market();
        let m = self.d.markets[market].clone();
        let mut named: Vec<Pos> = (self.pairs.iter())
            .filter(|p| p.clone == clone && p.c == m.c)
            .flat_map(|p| [p.bid.0, p.ask.0])
            .collect();
        let mut resting = Vec::new();
        let mut pairs = Vec::new();
        for _ in 0..self.rng.usize(1..=4) {
            let (bid_tick, ask_tick) = (self.tick(&m, true), self.tick(&m, false));
            let empty = self.rng.u32(..6);
            let bid_amount = if empty == 0 {
                U256::ZERO
            } else {
                self.base_amount(&m)
            };
            let ask_amount = if empty == 1 {
                U256::ZERO
            } else {
                self.base_amount(&m)
            };
            let bid_rests = !bid_amount.is_zero();
            let bid_pos = self.leg_pos((m.c, bid_rests), (&named, &resting), None);
            named.push(bid_pos);
            resting.extend(bid_rests.then_some(bid_pos));
            let ask_rests = !ask_amount.is_zero();
            let ask_pos = self.leg_pos((m.c, ask_rests), (&named, &resting), Some(bid_pos));
            named.push(ask_pos);
            resting.extend(ask_rests.then_some(ask_pos));
            pairs.push(Pair {
                strategy,
                clone,
                market,
                c: m.c,
                id: 0,
                bid: (bid_pos, bid_tick, bid_amount),
                ask: (ask_pos, ask_tick, ask_amount),
                live: true,
            });
        }
        Some(self.hosting(actor, pairs))
    }

    /// The call that hosts `pairs`, of one strategy and version, sent by `actor`.
    fn hosting(&self, actor: Address, pairs: Vec<Pair>) -> Action {
        let (strategy, m) = (pairs[0].strategy, &self.d.markets[pairs[0].market]);
        let mut bytes = Vec::new();
        for (pos, tick, amount) in pairs.iter().flat_map(|p| [p.bid, p.ask]) {
            bytes.extend(pos.0.to_be_bytes());
            bytes.extend(tick.0.to_be_bytes());
            bytes.extend(&amount.to_be_bytes::<32>()[18..]);
        }
        let data = abi_call(
            "hostPairs(uint256,bytes,uint8)",
            vec![Abi::Word(m.c), Abi::Bytes(bytes), Abi::uint(AUTO)],
        );
        let what = format!(
            "{actor:#x} hosts {} pairs in market {} on strategy {strategy:#x}",
            pairs.len(),
            m.id
        );
        Action::of(
            Tx {
                from: actor,
                to: Some(strategy),
                data,
                what: "host",
            },
            what,
            Effect::Hosted(pairs),
        )
    }

    /// The clone's own order at `pos`, on the side `bid` and at `tick`, placed by its owner or delegate and paid from
    /// its account and the owner's wallet.
    fn own_order(
        &mut self,
        clone: Clone,
        market: usize,
        (pos, tick, bid): (Pos, Tick, bool),
    ) -> Action {
        let actor = match clone.delegate {
            Some(delegate) if self.rng.bool() => delegate,
            _ => clone.owner,
        };
        let m = self.d.markets[market].clone();
        let amount = self.base_amount(&m);
        let p = PlaceParams {
            is_bid: bid,
            tick,
            amount,
            pos,
            flags: mode::AUTO,
        };
        let order = Order {
            maker: clone.clone,
            owner: clone.owner,
            delegate: clone.delegate,
            by_clone: true,
            market,
            c: m.c,
            pos,
            tick,
            bid,
            amount,
        };
        let what = format!(
            "{actor:#x} places at {pos:?}, which a pair names, in market {} through clone {:#x}",
            m.id, clone.clone
        );
        let call = BrokerCall::Op {
            op: MarketOp::Place { k: m.k, p },
            settlement: None,
        };
        self.clone_action(actor, clone.clone, call, what, Effect::Place(order))
    }

    /// The clone's own order where a leg of the pair at `index` would rest, when the leg's position holds none and
    /// the pair is of its market's current version.
    fn own_at(&mut self, index: usize) -> Option<Action> {
        let pair = self.pairs[index].clone();
        if pair.c != self.d.markets[pair.market].c {
            return None;
        }
        let legs: Vec<(Pos, Tick, bool)> = [
            (pair.bid.0, pair.bid.1, true),
            (pair.ask.0, pair.ask.1, false),
        ]
        .into_iter()
        .filter(|(pos, ..)| self.free(pair.c, *pos))
        .collect();
        let leg = self.pick(&legs)?;
        Some(self.own_order(pair.clone, pair.market, leg))
    }

    /// The clone's own order where a leg of some live pair would rest.
    pub(super) fn own_at_leg(&mut self) -> Option<Action> {
        let index = self.live_pair()?;
        self.own_at(index)
    }

    /// The clone's own order at a position a pair names, on that leg's side and at its tick, right before the
    /// strategy's call: a flip or an amend of that pair, or a hosting of a pair whose leg there is empty (EVENTS.md
    /// 5.6, "What the logs do not tell": the first shape).
    pub(super) fn own_before_strategy(&mut self) -> Option<Vec<Action>> {
        if self.rng.bool() {
            let index = self.live_pair()?;
            let own = self.own_at(index)?;
            let call = if self.rng.bool() {
                self.flip_pair(index)
            } else {
                self.amend_pair_at(index)
            };
            return Some(vec![own, call]);
        }
        let (clone, actor, strategy) = self.hosted_clone()?;
        let market = self.market();
        let m = self.d.markets[market].clone();
        let bid = self.rng.bool();
        let empty = (self.fresh_pos(), self.tick(&m, bid), U256::ZERO);
        let own = self.own_order(clone, market, (empty.0, empty.1, bid));
        let other = (self.fresh_pos(), self.tick(&m, !bid), self.base_amount(&m));
        let (bid_leg, ask_leg) = if bid { (empty, other) } else { (other, empty) };
        let pair = Pair {
            strategy,
            clone,
            market,
            c: m.c,
            id: 0,
            bid: bid_leg,
            ask: ask_leg,
            live: true,
        };
        Some(vec![own, self.hosting(actor, vec![pair])])
    }

    /// A live pair, by its index in the model.
    fn live_pair(&mut self) -> Option<usize> {
        let live: Vec<usize> = (0..self.pairs.len())
            .filter(|i| self.pairs[*i].live)
            .collect();
        self.pick(&live)
    }

    /// A flip of a live pair by anyone (most often the third party): in the market's current version, naming the
    /// pair's own version, an older one after a fee change (a move).
    pub(super) fn flip(&mut self) -> Option<Action> {
        let index = self.live_pair()?;
        Some(self.flip_pair(index))
    }

    /// The flip of the pair at `index` (above).
    pub(super) fn flip_pair(&mut self, index: usize) -> Action {
        let pair = self.pairs[index].clone();
        let actor = if self.rng.bool() {
            self.d.actor("T")
        } else {
            self.wallet()
        };
        let current = self.d.markets[pair.market].c;
        let tag = if pair.c == current {
            U256::ZERO
        } else {
            version_tag(pair.c)
        };
        let order = U256::from(pair.id) | (tag << 206);
        let probes = self.rng.u64(..3);
        let data = abi_call(
            "flip(uint256,uint256,uint32,uint8)",
            vec![
                Abi::Word(current),
                Abi::Word(order),
                Abi::uint(0),
                Abi::uint(probes),
            ],
        );
        let what = format!(
            "{actor:#x} flips pair {} of strategy {:#x}{}",
            pair.id,
            pair.strategy,
            if tag.is_zero() { "" } else { ", a move" }
        );
        let tx = Tx {
            from: actor,
            to: Some(pair.strategy),
            data,
            what: "flip",
        };
        Action::of(tx, what, Effect::None)
    }

    /// A live pair's legs set to new ticks and amounts by the owner or the delegate, paid as a host is.
    pub(super) fn amend_pair(&mut self) -> Option<Action> {
        let index = self.live_pair()?;
        Some(self.amend_pair_at(index))
    }

    /// The amend of the pair at `index` (above).
    fn amend_pair_at(&mut self, index: usize) -> Action {
        let pair = self.pairs[index].clone();
        let actor = match pair.clone.delegate {
            Some(delegate) if self.rng.bool() => delegate,
            _ => pair.clone.owner,
        };
        let m = self.d.markets[pair.market].clone();
        let (bid_tick, ask_tick) = (self.tick(&m, true), self.tick(&m, false));
        let (bid_amount, ask_amount) = (self.base_amount(&m), self.base_amount(&m));
        let data = abi_call(
            "amendPair(uint256,uint32,uint256,uint256,uint256,uint256,uint8)",
            vec![
                Abi::Word(pair.c),
                Abi::uint(u64::from(pair.id)),
                Abi::uint(u64::from(bid_tick.0)),
                Abi::Word(bid_amount),
                Abi::uint(u64::from(ask_tick.0)),
                Abi::Word(ask_amount),
                Abi::uint(AUTO),
            ],
        );
        let what = format!(
            "{actor:#x} amends pair {} of strategy {:#x}",
            pair.id, pair.strategy
        );
        Action::of(
            Tx {
                from: actor,
                to: Some(pair.strategy),
                data,
                what: "amend pair",
            },
            what,
            Effect::Amended {
                pair: index,
                bid: (bid_tick, bid_amount),
                ask: (ask_tick, ask_amount),
            },
        )
    }

    /// One to three live pairs of one strategy and version cancelled by the owner or the delegate, settled in the
    /// clone's account or paid to the owner.
    pub(super) fn cancel_pairs(&mut self) -> Option<Action> {
        let index = self.live_pair()?;
        let first = self.pairs[index].clone();
        let same: Vec<usize> = (0..self.pairs.len())
            .filter(|i| {
                let p = &self.pairs[*i];
                p.live && p.strategy == first.strategy && p.c == first.c
            })
            .take(self.rng.usize(1..=3))
            .collect();
        let actor = match first.clone.delegate {
            Some(delegate) if self.rng.bool() => delegate,
            _ => first.clone.owner,
        };
        let wallet = self.rng.bool();
        let ids = same
            .iter()
            .map(|i| Abi::uint(u64::from(self.pairs[*i].id)))
            .collect();
        let data = abi_call(
            "cancelPairs(uint256,uint32[],uint8)",
            vec![
                Abi::Word(first.c),
                Abi::Array(ids),
                Abi::uint(u64::from(wallet)),
            ],
        );
        let what = format!(
            "{actor:#x} cancels {} pairs of strategy {:#x} to the {}",
            same.len(),
            first.strategy,
            if wallet {
                "owner's wallet"
            } else {
                "clone's account"
            }
        );
        Some(Action::of(
            Tx {
                from: actor,
                to: Some(first.strategy),
                data,
                what: "cancel pairs",
            },
            what,
            Effect::Ended(same),
        ))
    }

    /// The book owner's fee change of a market that holds pairs: a new version, which a flip moves the pairs into.
    pub(super) fn fee_change(&mut self) -> Option<Action> {
        let index = self.live_pair()?;
        Some(self.fee_change_of(self.pairs[index].market))
    }

    /// The fee change of a market (above).
    fn fee_change_of(&mut self, market: usize) -> Action {
        let m = self.d.markets[market].clone();
        let fee = ConfigWord::decode(m.c).fee_ppm;
        let step = self.rng.u32(1..=100);
        let new = if fee >= FEE_FLOOR_PPM + step && self.rng.bool() {
            fee - step
        } else {
            fee + step
        };
        let data = abi_call(
            "setMarketFee(uint256,uint24,uint64)",
            vec![
                Abi::uint(u64::from(m.id)),
                Abi::uint(u64::from(new)),
                Abi::uint(0),
            ],
        );
        let book = self.d.book;
        let what = format!(
            "the book's owner sets market {}'s fee from {fee} to {new} ppm: a new version",
            m.id
        );
        Action::of(
            Tx {
                from: self.d.actor("D"),
                to: Some(book),
                data,
                what: "fee",
            },
            what,
            Effect::Version(market),
        )
    }

    /// The order the leg of `pair` on the side `bid` rests in, by its index in the model.
    fn leg_order(&self, pair: &Pair, bid: bool) -> Option<usize> {
        let (pos, tick, _) = if bid { pair.bid } else { pair.ask };
        let leg = (pair.clone.clone, pair.c, pos, tick, bid);
        self.live(|o| (o.maker, o.c, o.pos, o.tick, o.bid) == leg)
            .pop()
    }

    /// The first transaction of `tag`, `MV` or `MVa`: the fee change of a market with a pair of its current version whose
    /// legs both rest.
    pub(super) fn new_version_of_a_pair(
        &mut self,
        tag: &'static str,
    ) -> Option<(&'static str, Vec<Action>)> {
        let resting: Vec<(usize, usize, usize)> = (self.pairs.iter().enumerate())
            .filter(|(_, p)| p.live && p.c == self.d.markets[p.market].c)
            .filter_map(|(i, p)| Some((i, self.leg_order(p, true)?, self.leg_order(p, false)?)))
            .collect();
        let (pair, bid, ask) = self.pick(&resting)?;
        let (taken, gone) = if self.rng.bool() {
            (bid, ask)
        } else {
            (ask, bid)
        };
        self.moving = Some(Moving {
            tag,
            pair,
            taken,
            gone,
        });
        Some((tag, vec![self.fee_change_of(self.pairs[pair].market)]))
    }

    /// The second: a wallet takes part of one leg of that pair, its clone cancels the other itself, and a flip moves the
    /// pair: the strategy finds the cancelled leg empty, and rests there what the taken part makes (EVENTS.md 5.6, "Whose
    /// cancel it was"). In `MV` that is less than what the clone cancelled; in `MVa` more, a take before it having left the
    /// cancelled leg no more than that part.
    pub(super) fn moved_after_a_cancel(&mut self) -> (&'static str, Vec<Action>) {
        let moving = self.moving.take().unwrap();
        let (taken, gone) = (self.order(moving.taken), self.order(moving.gone));
        let part = self.part(taken.amount.min(gone.amount) / U256::from(2_u8));
        let mut out = vec![self.take_of(&taken, part)];
        if moving.tag == "MVa" {
            let left = self.part(part);
            out.push(self.take_of(&gone, gone.amount - left));
        }
        out.push(self.close_order(moving.gone, true));
        out.push(self.flip_pair(moving.pair));
        (moving.tag, out)
    }

    /// A wallet's take of `amount` of a pair's leg alone.
    fn take_of(&mut self, leg: &Order, amount: U256) -> Action {
        let wallet = self.wallet();
        let entry = PoolEntry {
            pos: leg.pos,
            tick: leg.tick.0,
        };
        let take = MarketOp::Take {
            k: self.d.markets[leg.market].k,
            list: TakeList::pool([entry]).unwrap(),
            p: TakeParams {
                buy_base: !leg.bid,
                amount,
                mode: mode::WALLET,
                max_left: U256::ZERO,
                router: 0,
                tag: Tag::of_config(leg.c),
            },
        };
        Action::of(
            actions::book_op(wallet, self.d.book, take, "take"),
            format!("{wallet:#x} takes {amount} of {:?}, a pair's leg", leg.pos),
            Effect::None,
        )
    }

    /// A clone's bulk of a Flip operation and a take after it (v1-periphery's Broker): the Flip names a strategy of a
    /// live pair (another clone's, or the clone's own, skipped: Locked) or the strategy that is no FlipStrategy; the
    /// take takes the pair's legs and the market's best orders, paid from the clone's account and its owner's wallet
    /// (AUTO).
    pub(super) fn flip_op(&mut self) -> Option<Action> {
        let index = self.live_pair()?;
        let pair = self.pairs[index].clone();
        let (clone, actor) = self.clone_and_actor();
        let m = self.d.markets[pair.market].clone();
        let hostile = self.rng.u32(..4) == 0;
        let strategy = if hostile {
            self.d.hostile_strategy
        } else {
            pair.strategy
        };
        let buy = self.rng.bool();
        let leg = if buy { pair.ask } else { pair.bid };
        let mut entries = vec![PoolEntry {
            pos: leg.0,
            tick: leg.1.0,
        }];
        let current = m.c;
        let others = self
            .live(|o| o.market == pair.market && o.c == current && o.bid != buy && o.pos != leg.0);
        entries.extend(others.iter().take(2).map(|i| {
            let o = self.order(*i);
            PoolEntry {
                pos: o.pos,
                tick: o.tick.0,
            }
        }));
        let list = TakeList::pool(entries).ok()?;
        let take = MarketOp::Take {
            k: m.k,
            list,
            p: TakeParams {
                buy_base: buy,
                amount: self.base_amount(&m),
                mode: mode::AUTO,
                max_left: U256::ZERO,
                router: 0,
                tag: Tag::of_config(m.c),
            },
        };
        let tag = if pair.c == current {
            U256::ZERO
        } else {
            version_tag(pair.c)
        };
        let mut ops = vec![FLIP_OP];
        ops.extend(strategy.as_slice());
        ops.extend(current.to_be_bytes::<32>());
        ops.extend(pair.id.to_be_bytes());
        ops.extend(&tag.to_be_bytes::<32>()[25..]);
        ops.push(self.rng.u8(..3));
        ops.push(0);
        ops.extend(FIRST_ENTRY.to_be_bytes());
        ops.extend(encode_bulk(&[take]).ok()?);
        let data = abi_call("runBulk(uint8,bytes)", vec![Abi::uint(0), Abi::Bytes(ops)]);
        let what = format!(
            "{actor:#x} runs clone {:#x}'s bulk: a Flip of {} then a take in market {}",
            clone.clone,
            if hostile {
                "the strategy that is no FlipStrategy".to_owned()
            } else {
                format!("pair {} of {:#x}", pair.id, pair.strategy)
            },
            m.id
        );
        Some(Action::of(
            Tx {
                from: actor,
                to: Some(clone.clone),
                data,
                what: "flip op",
            },
            what,
            Effect::None,
        ))
    }

    /// A clone made with `createAt` by its owner, who allowed its address a market's tokens before it existed, and its
    /// first deposit and order in the same transaction.
    pub(super) fn create_at(&mut self) -> Vec<Action> {
        let (owner, salt, address) = self.future.remove(0);
        let market = self.market();
        let m = self.d.markets[market].clone();
        let mut actions: Vec<Action> = [m.base, m.quote]
            .into_iter()
            .map(|token| {
                Action::of(
                    actions::approve(owner, token, address),
                    format!("{owner:#x} allows {address:#x} {token:#x} before it exists"),
                    Effect::None,
                )
            })
            .collect();
        let data = abi_call(
            "createAt(address,bytes32)",
            vec![Abi::address(owner), Abi::Word(salt)],
        );
        let clone = Clone {
            clone: address,
            owner,
            delegate: None,
        };
        let factory = self.d.broker_factory;
        actions.push(Action::of(
            Tx {
                from: owner,
                to: Some(factory),
                data,
                what: "create at",
            },
            format!("{owner:#x} makes clone {address:#x} with createAt"),
            Effect::Created(clone),
        ));
        let amount = self.funds(m.quote);
        let call = BrokerCall::DepositToBook {
            token: m.quote,
            amount,
        };
        actions.push(Action::of(
            actions::clone_call(owner, address, call, "deposit"),
            format!("{owner:#x} deposits {amount} into the new clone"),
            Effect::None,
        ));
        let (p, mut order) = self.place_params(&m, mode::AUTO);
        (order.maker, order.owner, order.by_clone) = (address, owner, true);
        let call = BrokerCall::Op {
            op: MarketOp::Place { k: m.k, p },
            settlement: None,
        };
        actions.push(Action::of(
            actions::clone_call(owner, address, call, "place"),
            format!("{owner:#x} places through the new clone"),
            Effect::Place(order),
        ));
        actions
    }
}
