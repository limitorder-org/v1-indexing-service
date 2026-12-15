//! The draws of Hosting (VERIFICATION.md 2, "Generator"): Flip to Make pairs hosted, amended and cancelled through a
//! clone's FlipStrategy by its owner or its delegate, flipped by anyone, moved into a newer version by the book owner's
//! fee change and a flip; a bulk's Flip operation before a take, naming a strategy of another clone, one of the same
//! clone, or a contract that is no strategy; and a clone made with `createAt`, its first calls in the same transaction.

use alloy_primitives::{Address, U256};
use olobook_core::protocol::Pos;
use olobook_core::protocol::config_word::ConfigWord;
use olobook_core::protocol::market_op::MarketOp;
use olobook_core::protocol::params::{Tag, TakeParams, mode};
use olobook_core::protocol::take_list::{PoolEntry, TakeList};

use super::{Action, Effect, Generator, Order, Pair};
use crate::chain::Clone;
use crate::support::actions::{self, Abi, Tx, abi_call};
use olobook_core::protocol::broker_ops::encode_bulk;
use olobook_core::protocol::calls::BrokerCall;

/// A bulk's Flip operation's header byte: OpKind.Flip (v1-periphery IBroker), its bit 7 clear.
const FLIP_OP: u8 = 8;
/// The byte offset of a pool list's first entry (its kind u8 and length u16 before it): where a flip writes its rest.
const FIRST_ENTRY: u16 = 3;
/// A pair's legs' place flags: AUTO (FlipStrategy `hostPairs`).
const AUTO: u64 = 0x04;
/// The least fee a market may carry: the book's global floor (tools/attribution/Setup.s.sol).
const FEE_FLOOR_PPM: u32 = 50;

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

    /// A clone that has a FlipStrategy, and who acts on it: its owner, or its delegate when it has one.
    fn hosted_clone(&mut self) -> Option<(Clone, Address, Address)> {
        let hosted: Vec<Clone> = self
            .d
            .clones
            .iter()
            .filter(|c| c.strategy.is_some())
            .copied()
            .collect();
        let clone = self.pick(&hosted)?;
        let actor = match clone.delegate {
            Some(delegate) if self.rng.bool() => delegate,
            _ => clone.owner,
        };
        Some((clone, actor, clone.strategy.unwrap()))
    }

    /// One to four pairs hosted in a market's current version, paid from the clone's account and the owner's wallet.
    pub(super) fn host(&mut self) -> Option<Action> {
        let (clone, actor, strategy) = self.hosted_clone()?;
        let market = self.market();
        let m = self.d.markets[market].clone();
        let mut bytes = Vec::new();
        let mut pairs = Vec::new();
        for _ in 0..self.rng.usize(1..=4) {
            let (bid_tick, ask_tick) = (self.tick(&m, true), self.tick(&m, false));
            let (bid_pos, ask_pos) = (Pos(self.next_pos), Pos(self.next_pos + 1));
            self.next_pos += 2;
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
            for (pos, tick, amount) in [
                (bid_pos, bid_tick, bid_amount),
                (ask_pos, ask_tick, ask_amount),
            ] {
                bytes.extend(pos.0.to_be_bytes());
                bytes.extend(tick.0.to_be_bytes());
                bytes.extend(&amount.to_be_bytes::<32>()[18..]);
            }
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
        let data = abi_call(
            "hostPairs(uint256,bytes,uint8)",
            vec![Abi::Word(m.c), Abi::Bytes(bytes), Abi::uint(AUTO)],
        );
        let what = format!(
            "{actor:#x} hosts {} pairs in market {} on strategy {strategy:#x}",
            pairs.len(),
            m.id
        );
        Some(Action::of(
            Tx {
                from: actor,
                to: Some(strategy),
                data,
                what: "host",
            },
            what,
            Effect::Hosted(pairs),
        ))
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
        Some(Action::of(
            Tx {
                from: actor,
                to: Some(pair.strategy),
                data,
                what: "amend pair",
            },
            what,
            Effect::None,
        ))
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
        let pair = self.pairs[index].clone();
        let m = self.d.markets[pair.market].clone();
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
        Some(Action::of(
            Tx {
                from: self.d.actor("D"),
                to: Some(book),
                data,
                what: "fee",
            },
            what,
            Effect::Version(pair.market),
        ))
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
            strategy: None,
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
