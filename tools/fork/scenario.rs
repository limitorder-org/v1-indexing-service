//! The fork test's transactions (VERIFICATION.md 6, step 2), on the deployment's first market and its real tokens:
//! the actors funded (the wrapped native token wrapped, the other token sent by an impersonated holder), orders
//! placed, taken in the book and swapped through the router, a clone created with a deposit into it in the same block,
//! a clone and its strategy created with an order through the new clone in the same block; the second set deployed, a
//! clone with a strategy of each FlipStrategyFactory that serves it, a pair on each strategy and a swap through each
//! router; withdrawals, a market listed by the impersonated book owner over a real token the book has not registered
//! (its metadata is read from that token), a claim and a cancel. Each block is built from the fork's state when its
//! turn comes.

use alloy_primitives::{Address, U256};
use olobook_core::protocol::calls::{BookCall, BrokerCall, RouterCall};
use olobook_core::protocol::config_word::ConfigWord;
use olobook_core::protocol::grid;
use olobook_core::protocol::market_op::MarketOp;
use olobook_core::protocol::params::{PlaceParams, SettleParams, Tag, TakeParams, hop};
use olobook_core::protocol::router_words::{Amounts, Dest, Hop};
use olobook_core::protocol::take_list::{PoolEntry, TakeList};
use olobook_core::protocol::{Pos, Tick};
use serde_json::{Value, json};

use super::actions::{self, Abi, Tx, abi_call};
use super::chain::{Deployment, Fork, Holders};
use super::second::SecondSet;

/// A deadline no transaction reaches.
const FAR: u64 = 4_000_000_000;
/// The first position the run looks for a free one from.
const FIRST_POS: u32 = 0x7000_0000;

/// The market the run trades: the deployment's market 1.
struct Market {
    c: U256,
    k: U256,
    spacing: u32,
    min_quote: U256,
    fee_ppm: u32,
    base: Address,
    quote: Address,
}

/// One block of the run: what it does, and its transactions with their native values.
pub(crate) struct Step {
    pub(crate) what: &'static str,
    pub(crate) txs: Vec<(Tx, U256)>,
}

/// The run's state between its blocks.
pub(crate) struct Scenario {
    book: Address,
    router: Address,
    broker_factory: Address,
    flip_factory: Address,
    wrapped: Address,
    new_tokens: Vec<Address>,
    holders: Holders,
    market: Market,
    actors: [Address; 5],
    ask: (Pos, Tick),
    bid: (Pos, Tick),
    amount: U256,
    second: SecondSet,
    /// The clone made with a strategy, and each strategy: of the deployment's factory, then of the second set's two.
    hosted: Address,
    strategies: Vec<Address>,
    next: usize,
}

fn plain(txs: Vec<Tx>) -> Vec<(Tx, U256)> {
    txs.into_iter().map(|tx| (tx, U256::ZERO)).collect()
}

impl Scenario {
    /// The run on `fork`: its market read from the book, its actors anvil's funded accounts 1 to 5, its orders' ticks
    /// around the deployment's price and their amount twice the market's minQuote.
    pub(crate) async fn new(fork: &Fork, dep: &Deployment, second_set: SecondSet) -> Scenario {
        let book = dep.book.0;
        let c = fork
            .word(book, "configOf(uint32)", vec![Abi::uint(1)])
            .await;
        let word = ConfigWord::decode(c);
        // the book's token registry has no getter: `tokenAddr`, a mapping at storage slot 5 (OLO_INDEXING 1.3, its
        // storage layout)
        let token = |id: u32| {
            let key = [
                U256::from(id).to_be_bytes::<32>(),
                U256::from(5).to_be_bytes::<32>(),
            ]
            .concat();
            fork.storage(book, alloy_primitives::keccak256(key))
        };
        let (base, quote) = (token(word.base_id.0).await, token(word.quote_id.0).await);
        let (base, quote) = (address_of(base), address_of(quote));
        let decimals = |t: Address| fork.word(t, "decimals()", Vec::new());
        let (bd, qd) = (
            decimals(base).await.to::<i32>(),
            decimals(quote).await.to::<i32>(),
        );
        let mid = grid::tick_at(dep.price.0, dep.price.1 + qd - bd)
            .unwrap_or_else(|| panic!("the deployment's price is off the grid"));
        let mid = grid::snap(mid, word.spacing, false);
        let (ask, bid) = (
            Tick(mid.0 + 20 * word.spacing),
            Tick(mid.0 - 20 * word.spacing),
        );
        let mut amount = U256::from(10_u64).pow(U256::from(bd - 3));
        while !grid::meets_min_quote(amount, bid, word.min_quote).unwrap() {
            amount *= U256::from(2);
        }
        amount *= U256::from(2);
        let accounts: Vec<String> = fork.call("eth_accounts", json!([])).await;
        let actor = |i: usize| accounts[i].parse::<Address>().unwrap();
        let first = free_pos(fork, book, c, FIRST_POS).await;
        let second = free_pos(fork, book, c, first.0 + 1).await;
        Scenario {
            book,
            router: dep.router.0,
            broker_factory: dep.broker_factory.0,
            flip_factory: dep.flip_factory.0,
            wrapped: dep.wrapped_native,
            new_tokens: dep.new_tokens.clone(),
            holders: dep.holders,
            market: Market {
                c,
                k: word.key(),
                spacing: word.spacing,
                min_quote: word.min_quote,
                fee_ppm: word.fee_ppm,
                base,
                quote,
            },
            actors: [actor(1), actor(2), actor(3), actor(4), actor(5)],
            ask: (first, ask),
            bid: (second, bid),
            amount,
            second: second_set,
            hosted: Address::ZERO,
            strategies: Vec::new(),
            next: 0,
        }
    }

    /// The next block, built from the fork's state; none after the last.
    pub(crate) async fn next(&mut self, fork: &Fork) -> Option<Step> {
        self.next += 1;
        let step = match self.next {
            1 => self.fund(fork).await,
            2 => self.allow(),
            3 => self.orders(),
            4 => self.takes(),
            5 => self.clone(fork, false).await,
            6 => self.clone(fork, true).await,
            7 => self.deploy(),
            8 => self.second_clones(fork).await,
            9 => self.second_used(fork).await,
            10 => self.withdrawals(),
            11 => self.new_market(fork).await,
            12 => self.settle(),
            _ => return None,
        };
        Some(step)
    }

    /// Each actor given ten orders' worth of both tokens: the wrapped native token by wrapping, the other by an
    /// impersonated holder.
    async fn fund(&self, fork: &Fork) -> Step {
        let m = &self.market;
        let quote_need = grid::quote_up(self.amount, self.ask.1).unwrap() * U256::from(10);
        let mut txs = Vec::new();
        for (token, each) in [
            (m.base, self.amount * U256::from(10)),
            (m.quote, quote_need),
        ] {
            if token == self.wrapped {
                for actor in self.actors {
                    let wrap = Tx {
                        from: actor,
                        to: Some(token),
                        data: abi_call("deposit()", Vec::new()),
                        what: "wrap",
                    };
                    txs.push((wrap, each));
                }
                continue;
            }
            let holder = fork
                .holder(
                    token,
                    each * U256::from(self.actors.len()),
                    (self.book, self.holders),
                )
                .await;
            fork.impersonate(holder).await;
            for actor in self.actors {
                let data = abi_call(
                    "transfer(address,uint256)",
                    vec![Abi::address(actor), Abi::Word(each)],
                );
                txs.push((
                    Tx {
                        from: holder,
                        to: Some(token),
                        data,
                        what: "fund",
                    },
                    U256::ZERO,
                ));
            }
        }
        Step {
            what: "the actors funded",
            txs,
        }
    }

    /// Every actor allows the book and the router both tokens; maker and taker fund their book accounts.
    fn allow(&self) -> Step {
        let m = &self.market;
        let mut txs = Vec::new();
        for actor in self.actors {
            for token in [m.base, m.quote] {
                txs.push(actions::approve(actor, token, self.book));
                txs.push(actions::approve(actor, token, self.router));
            }
        }
        for actor in &self.actors[..2] {
            for (token, amount) in [
                (m.base, self.amount * U256::from(4)),
                (m.quote, self.quote(4)),
            ] {
                txs.push(actions::book_call(
                    *actor,
                    self.book,
                    BookCall::Deposit { token, amount },
                    "deposit",
                ));
            }
        }
        Step {
            what: "allowances and deposits",
            txs: plain(txs),
        }
    }

    fn quote(&self, orders: u64) -> U256 {
        grid::quote_up(self.amount, self.ask.1).unwrap() * U256::from(orders)
    }

    fn place(&self, (pos, tick): (Pos, Tick), is_bid: bool) -> MarketOp {
        let p = PlaceParams {
            is_bid,
            tick,
            amount: self.amount,
            pos,
            flags: 0,
        };
        MarketOp::Place {
            k: self.market.k,
            p,
        }
    }

    /// The maker rests an ask and a bid.
    fn orders(&self) -> Step {
        let maker = self.actors[0];
        let txs = vec![
            actions::book_op(
                maker,
                self.book,
                self.place(self.ask, false),
                "place an ask",
            ),
            actions::book_op(maker, self.book, self.place(self.bid, true), "place a bid"),
        ];
        Step {
            what: "orders placed",
            txs: plain(txs),
        }
    }

    /// The taker buys half the ask in the book; the payer sells half the bid's base through the router, paid from
    /// its wallet and paid out to it (OLO_ROUTER "Interface").
    fn takes(&self) -> Step {
        let m = &self.market;
        let half = self.amount / U256::from(2);
        let list =
            |(pos, tick): (Pos, Tick)| TakeList::pool([PoolEntry { pos, tick: tick.0 }]).unwrap();
        let p = TakeParams {
            buy_base: true,
            amount: half,
            mode: 0,
            max_left: U256::ZERO,
            router: 0,
            tag: Tag::of_config(m.c),
        };
        let take = actions::book_op(
            self.actors[1],
            self.book,
            MarketOp::Take {
                k: m.k,
                list: list(self.ask),
                p,
            },
            "take",
        );
        let swap = self.sale(self.actors[2], self.router, self.bid, half);
        Step {
            what: "a take and a router swap",
            txs: plain(vec![take, swap]),
        }
    }

    /// A clone created by an owner who allowed it beforehand, and in the same block a deposit into its book account;
    /// with `strategy`, a FlipStrategy module too and an ask placed through the new clone in the same block.
    async fn clone(&mut self, fork: &Fork, strategy: bool) -> Step {
        let m = &self.market;
        let owner = self.actors[if strategy { 4 } else { 3 }];
        let clone = fork.next_created(self.broker_factory).await;
        let token = if strategy { m.base } else { m.quote };
        let amount = if strategy {
            self.amount * U256::from(2)
        } else {
            self.quote(2)
        };
        let module = strategy.then_some((self.flip_factory, FAR));
        if strategy {
            self.hosted = clone;
            self.strategies
                .push(fork.next_created(self.flip_factory).await);
        }
        let mut txs = vec![
            actions::approve(owner, token, clone),
            actions::create_clone(owner, self.broker_factory, module),
            actions::clone_call(
                owner,
                clone,
                BrokerCall::DepositToBook { token, amount },
                "deposit into the new clone",
            ),
        ];
        if strategy {
            let pos = free_pos(fork, self.book, m.c, self.bid.0.0 + 1).await;
            let op = self.place((pos, Tick(self.ask.1.0 + m.spacing)), false);
            txs.push(actions::clone_op(
                owner,
                clone,
                op,
                "an ask through the new clone",
            ));
        }
        let what = if strategy {
            "a clone and its strategy, and an order through it"
        } else {
            "a clone and a deposit"
        };
        Step {
            what,
            txs: plain(txs),
        }
    }

    /// The maker withdraws quote; the taker withdraws base to the payer.
    fn withdrawals(&self) -> Step {
        let m = &self.market;
        let (maker, taker, payer) = (self.actors[0], self.actors[1], self.actors[2]);
        let txs = vec![
            actions::book_call(
                maker,
                self.book,
                BookCall::Withdraw {
                    token: m.quote,
                    amount: self.quote(1) / U256::from(3),
                },
                "withdraw",
            ),
            actions::book_call(
                taker,
                self.book,
                BookCall::WithdrawTo {
                    token: m.base,
                    amount: self.amount / U256::from(5),
                    to: payer,
                },
                "withdraw to",
            ),
        ];
        Step {
            what: "withdrawals",
            txs: plain(txs),
        }
    }

    /// The impersonated book owner lists a market over the first candidate token the book has not registered, paying
    /// the listing fee (OLO_INDEXING 1.3): the token is registered, and its metadata read from it. Its taker fee is the
    /// first market's, or the least the book lists the pair at now where that is more.
    async fn new_market(&self, fork: &Fork) -> Step {
        let owner = address_of(fork.word(self.book, "owner()", Vec::new()).await);
        let fee = fork
            .word(self.book, "listingFeeCurrent()", Vec::new())
            .await;
        let mut token = None;
        for candidate in &self.new_tokens {
            let code: String = fork
                .call("eth_getCode", json!([format!("{candidate:#x}"), "latest"]))
                .await;
            let id = fork
                .word(
                    self.book,
                    "tokenId(address)",
                    vec![Abi::address(*candidate)],
                )
                .await;
            if code.len() > 2 && id.is_zero() {
                token = Some(*candidate);
                break;
            }
        }
        let token =
            token.unwrap_or_else(|| panic!("no candidate token the book has not registered"));
        fork.impersonate(owner).await;
        let m = &self.market;
        // the pair's own fee floor when it has one, else the book's: the first word of `IOloBook.pairDefaultsOf`
        let floor = fork
            .word(
                self.book,
                "pairDefaultsOf(address,address)",
                vec![Abi::address(token), Abi::address(m.quote)],
            )
            .await;
        let params: Value = json!({
            "feePpm": floor.to::<u32>().max(m.fee_ppm),
            "sigFigs": grid::sig_figs(m.spacing).unwrap_or(4),
            "minQuote": m.min_quote.to_string(),
            "positionsToWarm": 0,
        });
        let listing = actions::list_market(owner, self.book, (token, m.quote), &params);
        Step {
            what: "a market over a token the book had not registered",
            txs: vec![(listing, fee)],
        }
    }

    /// The second set deployed by the maker.
    fn deploy(&self) -> Step {
        Step {
            what: "the second set deployed",
            txs: plain(self.second.deploy(self.actors[0])),
        }
    }

    /// The strategy's owner's clone takes a strategy of the second FlipStrategyFactory that serves it, and a clone of
    /// the second BrokerFactory is made with a strategy of that one's own factory; each is funded for its pairs.
    async fn second_clones(&mut self, fork: &Fork) -> Step {
        let m = &self.market;
        let owner = self.actors[4];
        let first = self.hosted;
        let second = fork.next_created(self.second.broker_factory).await;
        let added = fork.next_created(self.second.flip_factory).await;
        let own = fork.next_created(self.second.own_flip_factory).await;
        self.strategies.extend([added, own]);
        let create = Tx {
            from: owner,
            to: Some(self.second.flip_factory),
            data: abi_call("create(address)", vec![Abi::address(first)]),
            what: "a strategy",
        };
        // seated with every action, without an expiry that a run reaches
        let seat = Tx {
            from: owner,
            to: Some(first),
            data: abi_call(
                "addDelegate(address,bool,uint16,uint64)",
                vec![
                    Abi::address(added),
                    Abi::uint(1),
                    Abi::uint(15),
                    Abi::uint(FAR),
                ],
            ),
            what: "seat",
        };
        let module = Some((self.second.own_flip_factory, FAR));
        let mut txs = vec![
            create,
            seat,
            actions::create_clone(owner, self.second.broker_factory, module),
        ];
        for clone in [first, second] {
            let amount = self.amount;
            txs.push(actions::approve(owner, m.base, clone));
            txs.push(actions::clone_call(
                owner,
                clone,
                BrokerCall::DepositToBook {
                    token: m.base,
                    amount,
                },
                "deposit",
            ));
        }
        Step {
            what: "a strategy of each of the second set's factories",
            txs: plain(txs),
        }
    }

    /// Each strategy hosts a pair of one ask; the maker rests a bid, and the payer sells half of it through each
    /// router.
    async fn second_used(&self, fork: &Fork) -> Step {
        let m = &self.market;
        let (maker, payer, owner) = (self.actors[0], self.actors[2], self.actors[4]);
        let mut next = self.bid.0.0 + 100;
        let mut free = Vec::new();
        for _ in 0..=2 * self.strategies.len() {
            let pos = free_pos(fork, self.book, m.c, next).await;
            next = pos.0 + 1;
            free.push(pos);
        }
        let mut txs = Vec::new();
        for (strategy, legs) in self.strategies.iter().zip(free.as_chunks::<2>().0) {
            let mut bytes = Vec::new();
            // the bid leg rests nothing, the ask above the maker's
            for (pos, tick, amount) in [
                (legs[0], self.bid.1, U256::ZERO),
                (
                    legs[1],
                    Tick(self.ask.1.0 + m.spacing),
                    self.amount / U256::from(2),
                ),
            ] {
                bytes.extend(pos.0.to_be_bytes());
                bytes.extend(tick.0.to_be_bytes());
                bytes.extend(&amount.to_be_bytes::<32>()[18..]);
            }
            txs.push(Tx {
                from: owner,
                to: Some(*strategy),
                data: abi_call(
                    "hostPairs(uint256,bytes,uint8)",
                    vec![Abi::Word(m.c), Abi::Bytes(bytes), Abi::uint(0)],
                ),
                what: "host a pair",
            });
        }
        let bid = (free[2 * self.strategies.len()], self.bid.1);
        txs.push(actions::book_op(
            maker,
            self.book,
            self.place(bid, true),
            "place a bid",
        ));
        txs.push(actions::approve(payer, m.base, self.second.router));
        for router in [self.router, self.second.router] {
            txs.push(self.sale(payer, router, bid, self.amount / U256::from(2)));
        }
        Step {
            what: "a pair on each strategy and a swap through each router",
            txs: plain(txs),
        }
    }

    /// `payer` sells `base` into the bid at `(pos, tick)` through `router`, paid from its wallet and paid out to it
    /// (OLO_ROUTER "Interface").
    fn sale(&self, payer: Address, router: Address, (pos, tick): (Pos, Tick), base: U256) -> Tx {
        let take = TakeParams {
            buy_base: false,
            amount: base,
            mode: 0,
            max_left: U256::ZERO,
            router: hop::FROM_PAYER | hop::TO_RECIPIENT,
            tag: Tag::default(),
        };
        let call = RouterCall::SwapRoute {
            amounts: Amounts {
                amount_in: base,
                amount_out: U256::from(1),
            },
            dest: Dest {
                recipient: payer,
                deadline: FAR,
                unwrap: false,
            },
            hops: vec![Hop {
                c: self.market.c,
                take,
                keep: U256::ZERO,
                list: TakeList::pool([PoolEntry { pos, tick: tick.0 }]).unwrap(),
                flips: Vec::new(),
            }],
        };
        actions::router_call(payer, router, call, "router swap")
    }

    /// The maker claims its bid's fills and cancels what is left of its ask.
    fn settle(&self) -> Step {
        let m = &self.market;
        let maker = self.actors[0];
        let settle = |pos: Pos| SettleParams {
            pos,
            flags: 0,
            tag: Tag::of_config(m.c),
        };
        let txs = vec![
            actions::book_op(
                maker,
                self.book,
                MarketOp::Claim {
                    k: m.k,
                    p: settle(self.bid.0),
                },
                "claim",
            ),
            actions::book_op(
                maker,
                self.book,
                MarketOp::Cancel {
                    k: m.k,
                    p: settle(self.ask.0),
                },
                "cancel",
            ),
        ];
        Step {
            what: "a claim and a cancel",
            txs: plain(txs),
        }
    }
}

fn address_of(word: U256) -> Address {
    Address::from_slice(&word.to_be_bytes::<32>()[12..])
}

/// The first position from `from` on whose order word is empty in the market's version of `c`.
async fn free_pos(fork: &Fork, book: Address, c: U256, from: u32) -> Pos {
    for pos in from..from + 1_000 {
        let word = fork
            .word(
                book,
                "orderWord(uint256,uint32)",
                vec![Abi::Word(c), Abi::uint(u64::from(pos))],
            )
            .await;
        if word.is_zero() {
            return Pos(pos);
        }
    }
    panic!("no free position from {from}");
}
