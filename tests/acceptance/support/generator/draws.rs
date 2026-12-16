//! The draws of each kind of transaction (VERIFICATION.md 8, "A run"), from the seed and the model.

use super::{DEPOSIT, Drawn, Effect, FUNDS, Generator, Maker, Market, Order, deposit};
use crate::support::actions::{self, Abi, Tx};
use crate::support::anvil::{Anvil, quantity};
use alloy_primitives::{Address, U256};
use olobook_core::protocol::calls::{BookCall, BrokerCall, RouterCall};
use olobook_core::protocol::market_op::MarketOp;
use olobook_core::protocol::params::{
    ModifyParams, PlaceParams, SettleParams, Tag, TakeParams, hop,
};
use olobook_core::protocol::router_words::{Amounts, Dest, Hop};
use olobook_core::protocol::take_list::{PoolEntry, TakeList};
use olobook_core::protocol::{Pos, Tick};
use serde_json::json;

fn one(tx: Tx, effect: Effect) -> Vec<Drawn> {
    vec![Drawn { tx, effect }]
}

/// The address the next `CREATE` of `creator` makes.
async fn next_created(anvil: &Anvil, creator: Address) -> Address {
    let nonce: String = anvil
        .call(
            "eth_getTransactionCount",
            json!([format!("{creator:#x}"), "latest"]),
        )
        .await;
    actions::created(creator, quantity(&nonce))
}

impl Generator {
    fn pick<T: Copy>(&mut self, items: &[T]) -> Option<T> {
        (!items.is_empty()).then(|| items[self.rng.usize(..items.len())])
    }

    /// The live orders the model holds, by index.
    fn live(&self, keep: impl Fn(&Order) -> bool) -> Vec<usize> {
        (0..self.orders.len())
            .filter(|i| self.orders[*i].closed.is_none() && keep(&self.orders[*i]))
            .collect()
    }

    /// A base amount of `market`: a thousandth of a token to two tokens, with odd digits.
    fn amount(&mut self, market: &Market) -> U256 {
        let unit = 10_u64.pow(market.base_decimals.min(18) - 3);
        U256::from(self.rng.u64(1..2_000)) * U256::from(unit) + U256::from(self.rng.u64(..unit))
    }

    /// A maker tick of `market` on its side of the mid: a bid below, an ask above.
    fn tick(&mut self, market: &Market, bid: bool) -> Tick {
        let steps = self.rng.u32(1..=150) * market.spacing;
        Tick(if bid {
            market.mid.0 - steps
        } else {
            market.mid.0 + steps
        })
    }

    /// An order placed by a wallet, or by `clone` for its owner.
    pub(super) fn place(&mut self, _block: u64, clone: Option<(Address, Address)>) -> Vec<Drawn> {
        let Some(market) = self
            .markets
            .len()
            .checked_sub(1)
            .map(|last| self.rng.usize(..=last))
        else {
            return Vec::new();
        };
        let m = self.markets[market].clone();
        let bid = self.rng.bool();
        let (tick, amount) = (self.tick(&m, bid), self.amount(&m));
        let pos = Pos(self.next_pos);
        self.next_pos += 1;
        let op = MarketOp::Place {
            k: m.k,
            p: PlaceParams {
                is_bid: bid,
                tick,
                amount,
                pos,
                flags: 0,
            },
        };
        let (maker, tx) = match clone {
            Some((clone, owner)) => (
                Maker::Clone { clone, owner },
                actions::clone_op(owner, clone, op, "clone place"),
            ),
            None => {
                let wallet = self.pick(&self.wallets.clone()).unwrap();
                (
                    Maker::Wallet(wallet),
                    actions::book_op(wallet, self.d.book, op, "place"),
                )
            }
        };
        let order = Order {
            maker,
            market,
            pos,
            tick,
            bid,
            amount,
            placed: 0,
            closed: None,
        };
        one(tx, Effect::Place(order))
    }

    /// The best live orders of one side of a market, at most three, and the side a taker of them buys.
    fn takeable(&mut self, taker: Address) -> Option<(usize, bool, Vec<usize>)> {
        let market = self
            .markets
            .len()
            .checked_sub(1)
            .map(|last| self.rng.usize(..=last))?;
        let buy = self.rng.bool();
        let mut side = self.live(|o| {
            o.market == market
                && o.bid != buy
                && match o.maker {
                    Maker::Wallet(w) => w != taker,
                    Maker::Clone { owner, .. } => owner != taker,
                }
        });
        // best first: the lowest ask, the highest bid
        side.sort_by_key(|i| {
            if buy {
                self.orders[*i].tick.0
            } else {
                u32::MAX - self.orders[*i].tick.0
            }
        });
        side.truncate(3);
        (!side.is_empty()).then_some((market, buy, side))
    }

    fn take_list(&self, orders: &[usize]) -> TakeList {
        TakeList::pool(orders.iter().map(|i| PoolEntry {
            pos: self.orders[*i].pos,
            tick: self.orders[*i].tick.0,
        }))
        .unwrap()
    }

    /// Part of the best orders of a side, taken by a wallet in the book (its account settles).
    pub(super) fn take(&mut self) -> Vec<Drawn> {
        let taker = self.pick(&self.wallets.clone()).unwrap();
        let Some((market, buy, orders)) = self.takeable(taker) else {
            return Vec::new();
        };
        let m = self.markets[market].clone();
        let total: U256 = orders.iter().map(|i| self.orders[*i].amount).sum();
        let amount = total * U256::from(self.rng.u64(1..=100)) / U256::from(100);
        let p = TakeParams {
            buy_base: buy,
            amount,
            mode: 0,
            max_left: U256::ZERO,
            router: 0,
            tag: Tag::of_config(m.c),
        };
        let op = MarketOp::Take {
            k: m.k,
            list: self.take_list(&orders),
            p,
        };
        one(
            actions::book_op(taker, self.d.book, op, "take"),
            Effect::None,
        )
    }

    /// The same through the router: a one-hop route whose input the router takes from the payer's wallet and whose
    /// output goes to a wallet (OLO_ROUTER "Interface").
    pub(super) fn swap(&mut self) -> Vec<Drawn> {
        let payer = self.pick(&self.wallets.clone()).unwrap();
        let recipient = self.pick(&self.wallets.clone()).unwrap();
        let Some((market, buy, orders)) = self.takeable(payer) else {
            return Vec::new();
        };
        let m = self.markets[market].clone();
        let total: U256 = orders.iter().map(|i| self.orders[*i].amount).sum();
        let amount = total * U256::from(self.rng.u64(1..=100)) / U256::from(100);
        let take = TakeParams {
            buy_base: buy,
            amount,
            mode: 0,
            max_left: U256::ZERO,
            router: hop::FROM_PAYER | hop::TO_RECIPIENT,
            tag: Tag::default(),
        };
        let hops = vec![Hop {
            c: m.c,
            take,
            keep: U256::ZERO,
            list: self.take_list(&orders),
            flips: Vec::new(),
        }];
        let call = RouterCall::SwapRoute {
            amounts: Amounts {
                amount_in: U256::from(FUNDS),
                amount_out: U256::from(1),
            },
            dest: Dest {
                recipient,
                deadline: self.far,
                unwrap: false,
            },
            hops,
        };
        one(
            actions::router_call(payer, self.d.router, call, "router swap"),
            Effect::None,
        )
    }

    /// A wallet's own live order moved to another tick on its side, with another amount.
    pub(super) fn modify(&mut self) -> Vec<Drawn> {
        let mine = self.live(|o| matches!(o.maker, Maker::Wallet(_)));
        let Some(order) = self.pick(&mine) else {
            return Vec::new();
        };
        let o = self.orders[order].clone();
        let m = self.markets[o.market].clone();
        let (tick, amount) = (self.tick(&m, o.bid), self.amount(&m));
        let Maker::Wallet(wallet) = o.maker else {
            return Vec::new();
        };
        let p = ModifyParams {
            pos: o.pos,
            new_tick: tick,
            new_amount: amount,
            flags: 0,
            tag: Tag::of_config(m.c),
        };
        let tx = actions::book_op(
            wallet,
            self.d.book,
            MarketOp::Modify { k: m.k, p },
            "modify",
        );
        one(
            tx,
            Effect::Modify {
                order,
                tick,
                amount,
            },
        )
    }

    /// A wallet's or a clone's order cancelled (it closes) or claimed (it may stay).
    pub(super) fn close(&mut self) -> Vec<Drawn> {
        let any = self.live(|_| true);
        let Some(order) = self.pick(&any) else {
            return Vec::new();
        };
        let o = self.orders[order].clone();
        let m = self.markets[o.market].clone();
        let p = SettleParams {
            pos: o.pos,
            flags: 0,
            tag: Tag::of_config(m.c),
        };
        let cancel = self.rng.bool();
        let op = if cancel {
            MarketOp::Cancel { k: m.k, p }
        } else {
            MarketOp::Claim { k: m.k, p }
        };
        let tx = match o.maker {
            Maker::Wallet(wallet) => actions::book_op(
                wallet,
                self.d.book,
                op,
                if cancel { "cancel" } else { "claim" },
            ),
            Maker::Clone { clone, owner } => actions::clone_op(
                owner,
                clone,
                op,
                if cancel {
                    "clone cancel"
                } else {
                    "clone claim"
                },
            ),
        };
        one(
            tx,
            if cancel {
                Effect::Close(order)
            } else {
                Effect::None
            },
        )
    }

    /// A clone's owner's call: an order placed through it, a deposit into its book account, or a withdrawal.
    pub(super) fn clone_action(&mut self, block: u64) -> Vec<Drawn> {
        let clones: Vec<(Address, Address)> = self.clones.iter().map(|c| (c.0, c.1)).collect();
        let Some((clone, owner)) = self.pick(&clones) else {
            return Vec::new();
        };
        let token = if self.rng.bool() {
            self.d.base
        } else {
            self.d.quote
        };
        match self.rng.u32(..4) {
            0 | 1 => self.place(block, Some((clone, owner))),
            2 => {
                let amount = deposit(token == self.d.quote) / U256::from(10);
                let call = BrokerCall::DepositToBook { token, amount };
                one(
                    actions::clone_call(owner, clone, call, "clone deposit"),
                    Effect::None,
                )
            }
            _ => {
                let amount = deposit(token == self.d.quote) / U256::from(self.rng.u64(100..1_000));
                let call = BrokerCall::Withdraw { token, amount };
                one(
                    actions::clone_call(owner, clone, call, "clone withdraw"),
                    Effect::None,
                )
            }
        }
    }

    /// For the block right after `block`: a call to each clone `block` created that logs on the clone itself and
    /// changes the state, its owner's `addDelegate` of a wallet (the clone's `DelegateAdded`, EVENTS.md 5.4; a deposit
    /// or a withdrawal logs nothing the state takes from the clone).
    pub(crate) fn calls_to_new_clones(&mut self, block: u64) -> Vec<Drawn> {
        let created: Vec<(Address, Address)> = (self.clones.iter())
            .filter(|c| c.2 == block)
            .map(|c| (c.0, c.1))
            .collect();
        let mut drawn = Vec::new();
        for (clone, owner) in created {
            let who = self.pick(&self.wallets.clone()).unwrap();
            let data = actions::abi_call(
                "addDelegate(address,bool,uint16,uint64)",
                vec![
                    Abi::address(who),
                    Abi::uint(u64::from(self.rng.bool())),
                    Abi::uint(self.rng.u64(1..64)),
                    Abi::uint(self.far),
                ],
            );
            let tx = Tx {
                from: owner,
                to: Some(clone),
                data,
                what: "a delegate of the clone of the block before",
            };
            drawn.extend(one(tx, Effect::None));
        }
        drawn
    }

    /// A clone (sometimes with its strategy) created by an owner who allowed it both tokens beforehand, and in the
    /// same block a call to it: a deposit into its book account, sometimes an order after it.
    pub(super) async fn create_clone(&mut self, anvil: &Anvil) -> Vec<Drawn> {
        let owner = self.pick(&self.owners.clone()).unwrap();
        let clone = next_created(anvil, self.d.broker_factory).await;
        let strategy = self.rng.bool().then_some((self.d.flip_factory, self.far));
        let mut drawn = Vec::new();
        for token in [self.d.base, self.d.quote] {
            drawn.push(Drawn {
                tx: actions::approve(owner, token, clone),
                effect: Effect::None,
            });
        }
        drawn.push(Drawn {
            tx: actions::create_clone(owner, self.d.broker_factory, strategy),
            effect: Effect::Clone { clone, owner },
        });
        for token in [self.d.base, self.d.quote] {
            let call = BrokerCall::DepositToBook {
                token,
                amount: deposit(token == self.d.quote) / U256::from(4),
            };
            drawn.push(Drawn {
                tx: actions::clone_call(owner, clone, call, "deposit into a new clone"),
                effect: Effect::None,
            });
        }
        if self.rng.bool() {
            drawn.extend(self.place(0, Some((clone, owner))));
        }
        drawn
    }

    /// A wallet's deposit, withdrawal, or withdrawal to another wallet, of a market's token.
    pub(super) fn move_funds(&mut self) -> Vec<Drawn> {
        let wallet = self.pick(&self.wallets.clone()).unwrap();
        let Some(market) = self
            .markets
            .len()
            .checked_sub(1)
            .map(|last| self.rng.usize(..=last))
        else {
            return Vec::new();
        };
        let m = self.markets[market].clone();
        let quote = self.rng.bool();
        let token = if quote { m.quote } else { m.base };
        let unit = if quote || m.base_decimals == 6 {
            U256::from(1_000_000)
        } else {
            U256::from(DEPOSIT / 1_000)
        };
        let amount = unit * U256::from(self.rng.u64(1..1_000)) / U256::from(7);
        let call = match self.rng.u32(..3) {
            0 => BookCall::Deposit { token, amount },
            1 => BookCall::Withdraw { token, amount },
            _ => BookCall::WithdrawTo {
                token,
                amount,
                to: self.pick(&self.wallets.clone()).unwrap(),
            },
        };
        one(
            actions::book_call(wallet, self.d.book, call, "deposit or withdrawal"),
            Effect::None,
        )
    }

    /// A new token (18 or 6 decimals), a market of it over QUOTE that registers it, and every wallet funded with it.
    pub(super) async fn new_market(&mut self, anvil: &Anvil) -> Vec<Drawn> {
        let token = next_created(anvil, self.d.owner).await;
        let (code, decimals) = self.codes[self.rng.usize(..self.codes.len())].clone();
        let n = self.tokens.len() + 1;
        let (name, symbol) = (format!("Random Token {n}"), format!("RT{n}"));
        let mut drawn = vec![
            Drawn {
                tx: actions::create_token(self.d.owner, &code, (&name, &symbol)),
                effect: Effect::Token { token, decimals },
            },
            Drawn {
                tx: actions::list_market(
                    self.d.owner,
                    self.d.book,
                    (token, self.d.quote),
                    &self.market_params,
                ),
                effect: Effect::Market {
                    base: token,
                    quote: self.d.quote,
                },
            },
        ];
        let funds = U256::from(10_u64).pow(U256::from(decimals)) * U256::from(1_000_000);
        for wallet in self.wallets.clone() {
            for tx in [
                actions::mint(wallet, token, wallet, funds),
                actions::approve(wallet, token, self.d.book),
                actions::approve(wallet, token, self.d.router),
                actions::book_call(
                    wallet,
                    self.d.book,
                    BookCall::Deposit {
                        token,
                        amount: funds / U256::from(10),
                    },
                    "deposit",
                ),
            ] {
                drawn.push(Drawn {
                    tx,
                    effect: Effect::None,
                });
            }
        }
        drawn
    }
}
