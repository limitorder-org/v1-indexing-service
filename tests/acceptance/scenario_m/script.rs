//! Scenario M's transactions (ACCEPTANCE.md 8): set 2, deployed by CREATE2 with the creation code of set 1's own
//! deployments, the steps M1 to M7 on the local chain, and where each step's orders are. One transaction a block, each
//! sent once every live process serves the head (ACCEPTANCE.md 6).

use alloy_primitives::{Address, B256, U256, b256, keccak256};
use olobook_core::protocol::Pos;
use olobook_core::protocol::Tick;
use olobook_core::protocol::calls::{BrokerCall, RouterCall, Swap};
use olobook_core::protocol::config_word::ConfigWord;
use olobook_core::protocol::market_op::MarketOp;
use olobook_core::protocol::params::{PlaceParams, Tag, TakeParams, hop};
use olobook_core::protocol::router_words::{Amounts, Dest, Flip, Hop};
use olobook_core::protocol::take_list::{PoolEntry, TakeList};
use serde_json::{Value, json};

use super::trades::{Parts, json_of};
use crate::support::actions::{self, Abi, PROXY, Tx, abi_call};
use crate::support::anvil::{Anvil, Fixture};
use crate::support::service::Stepwise;
use crate::support::strategy::{words, words_at};

/// The salt of set 2's deployments: their code or arguments differ from set 1's by the address alone.
const SALT: B256 = b256!("0x0000000000000000000000000000000000000000000000000000000000000002");
/// BASE/WETH's id, from the fixture's deployment; M's is A1's.
pub(super) const WETH_MARKET: u32 = 2;
/// The seat actions of a strategy: place, amend, cancel and claim.
const ACTIONS: u64 = 15;
/// A leg's amount, 0.1 BASE and some: what is stored of it drops digits.
pub(super) const LEG: u128 = 100_000_000_012_345_678;
/// What each clone holds in its book account: 10 BASE and 10,000 QUOTE.
const CLONE_BASE: u128 = 10_000_000_000_000_000_000;
const CLONE_QUOTE: u128 = 10_000_000_000;
/// What `Z` holds to pay its two swaps with: 1,000 QUOTE.
pub(super) const Z_QUOTE: u128 = 1_000_000_000;
/// What a swap paid in native ETH sends, of which the router refunds what the take does not cost.
pub(super) const NATIVE: u128 = 1_000_000_000_000_000;
/// The base a swap of M4 and M7 buys, 0.01 BASE.
pub(super) const SWAP_BASE: u128 = 10_000_000_000_000_000;
/// The byte offset of a pool list's first entry, where a flip writes its leg's position.
const FIRST_ENTRY: u16 = 3;

/// A pair a strategy hosts: each leg's position and tick.
#[derive(Clone, Copy)]
pub(super) struct Placed {
    pub(super) bid: (u32, u32),
    pub(super) ask: (u32, u32),
}

/// Each strategy's pair 0 (M3).
pub(super) const PAIRS: [Placed; 3] = [
    Placed {
        bid: (11, 26_190_000),
        ask: (12, 26_220_000),
    },
    Placed {
        bid: (21, 26_180_000),
        ask: (22, 26_230_000),
    },
    Placed {
        bid: (31, 26_170_000),
        ask: (32, 26_240_000),
    },
];
/// M5's pair `Y`, S2's pair 1: its bid leg where S1's pair `X` (its pair 0) had its own, at the same tick.
pub(super) const Y: Placed = Placed {
    bid: PAIRS[0].bid,
    ask: (23, 26_250_000),
};
/// M6c's pair `X'`, S1's pair 1.
pub(super) const X2: Placed = Placed {
    bid: (41, 26_160_000),
    ask: (42, 26_260_000),
};
/// M6c's pair `Y'`, S2's pair 2: its ask leg where `X'` had its own.
pub(super) const Y2: Placed = Placed {
    bid: (43, 26_150_000),
    ask: X2.ask,
};

/// The contracts of one set; set 2's FlipStrategyFactory is `F2`, which serves set 1's clones, and `second_flip` `F3`,
/// which serves its own.
#[derive(Clone, Copy, Debug)]
pub(super) struct Contracts {
    pub(super) router: Address,
    pub(super) broker_factory: Address,
    pub(super) flip_factory: Address,
}

/// The clones and strategies of M2.
#[derive(Clone, Copy, Debug)]
pub(super) struct Clones {
    pub(super) c1: Address,
    pub(super) c2: Address,
    /// S1, S2 (both of C1) and S3 (of C2).
    pub(super) strategies: [Address; 3],
}

/// The script's chain: its sets, actors, tokens and market M.
pub(super) struct Script<'a> {
    pub(super) chain: Stepwise<'a>,
    /// R1, B1 and F1.
    pub(super) set1: Contracts,
    /// R2, B2 and F2.
    pub(super) set2: Contracts,
    /// F3.
    pub(super) flip3: Address,
    /// R3 with its rules, and what else its trades name.
    pub(super) parts: Parts,
    /// Set 2's deployments, in M1's order.
    deployments: [Vec<u8>; 6],
    pub(super) book: Address,
    pub(super) base: Address,
    pub(super) quote: Address,
    pub(super) weth: Address,
    d: Address,
    pub(super) o: Address,
    pub(super) w1: Address,
    pub(super) w2: Address,
    /// The contract `Z`, at the address the test places it.
    pub(super) z: Address,
    far: u64,
    a1: Value,
    /// Market M's id and config word.
    pub(super) market: u32,
    pub(super) c: U256,
}

impl<'a> Script<'a> {
    /// The script on `anvil`, the fixture's chain with `Z` placed, followed by no process yet: set 2's addresses follow
    /// from the creation code of set 1's deployment transactions before anything of set 2 is sent.
    pub(super) async fn new(anvil: &'a Anvil, fixture: &Fixture) -> Script<'a> {
        let at = |key: &str| address_of(&fixture.deployment[key]);
        let actor = |name: &str| address_of(&fixture.deployment["actors"][name]);
        let set1 = Contracts {
            router: at("router"),
            broker_factory: at("brokerFactory"),
            flip_factory: at("flipFactory"),
        };
        let router = creation(anvil, fixture, "router").await;
        let broker_factory = creation(anvil, fixture, "brokerFactory").await;
        let flip_factory = creation(anvil, fixture, "flipFactory").await;
        let made = |init: &[u8]| PROXY.create2(SALT, keccak256(init));
        let set2 = Contracts {
            router: made(&router),
            broker_factory: made(&broker_factory),
            flip_factory: made(&flip_factory),
        };
        // F3: F1's creation code, its last argument B2 instead of B1
        let mut flip3 = flip_factory.clone();
        let end = flip3.len();
        flip3[end - 20..].copy_from_slice(set2.broker_factory.as_slice());
        // R3 of the book and WETH, and its rules, of F3's strategies
        let shipping = json_of("router-6f0c2c8.json");
        let (book, weth, base) = (at("book"), at("weth"), at("base"));
        let router3 = with_arguments(&shipping["routerCreationCode"], &[book, weth]);
        let flip_rules = with_arguments(&shipping["flipRulesCreationCode"], &[made(&flip3)]);
        let parts = Parts::place(anvil, (made(&router3), made(&flip_rules)), base).await;
        let calls = json_of("calls.json");
        let z = address_of(&calls["address"]);
        placed(anvil, z, &calls["runtimeCode"]).await;
        Script {
            chain: Stepwise::alone(anvil),
            set1,
            set2,
            flip3: made(&flip3),
            parts,
            deployments: [
                router,
                broker_factory,
                flip_factory,
                flip3,
                router3,
                flip_rules,
            ],
            book,
            base,
            quote: at("quote"),
            weth,
            d: actor("D"),
            o: actor("O"),
            w1: actor("W1"),
            w2: actor("W2"),
            z,
            far: fixture.params["farTime"].as_u64().unwrap(),
            a1: fixture.step("A1").clone(),
            market: u32::try_from(fixture.deployment["marketId"].as_u64().unwrap()).unwrap(),
            c: U256::ZERO,
        }
    }

    pub(super) async fn send(&self, tx: &Tx) -> Value {
        self.chain.send(&tx.json()).await
    }

    pub(super) fn tx(from: Address, to: Address, data: Vec<u8>, what: &'static str) -> Tx {
        Tx {
            from,
            to: Some(to),
            data,
            what,
        }
    }

    /// Market M listed (A1), as every step needs it.
    pub(super) async fn list_market(&mut self) {
        self.chain.send(&self.a1).await;
        self.c = self.config(self.market).await;
    }

    pub(super) async fn config(&self, market: u32) -> U256 {
        let data = abi_call("configOf(uint32)", vec![Abi::uint(u64::from(market))]);
        words(self.chain.anvil, self.book, &data).await[0]
    }

    /// What rests at `pos` of market M: its owner, open and filled base.
    pub(super) async fn order(&self, pos: u32) -> (Address, U256, U256) {
        self.order_at(pos, "latest").await
    }

    /// As [`Script::order`], at the block `block` (a number or a tag).
    pub(super) async fn order_at(&self, pos: u32, block: &str) -> (Address, U256, U256) {
        let data = abi_call(
            "orderOf(uint256,uint32)",
            vec![Abi::Word(self.c), Abi::uint(u64::from(pos))],
        );
        // tick, open, filled, isBid, owner
        let answer = words_at(self.chain.anvil, self.book, &data, block).await;
        (
            Address::from_word(B256::from(answer[4])),
            answer[1],
            answer[2],
        )
    }

    /// M1: set 2's contracts, one a transaction.
    pub(super) async fn m1(&self) {
        for init in &self.deployments {
            let mut data = SALT.to_vec();
            data.extend_from_slice(init);
            self.send(&Self::tx(self.d, PROXY, data, "deploy")).await;
        }
        for made in [
            self.set2.router,
            self.set2.broker_factory,
            self.set2.flip_factory,
            self.flip3,
            self.parts.r3,
            self.parts.flip_rules,
        ] {
            let code: String = self
                .chain
                .anvil
                .call("eth_getCode", json!([format!("{made:#x}"), "latest"]))
                .await;
            assert!(code.len() > 2, "no code at {made:#x}");
        }
    }

    /// The clone and strategy that `createWith` at `factory` makes with a strategy of `flip_factory`.
    async fn create_hosted(&self, factory: Address, flip_factory: Address) -> (Address, Address) {
        let tx = actions::create_clone(self.o, factory, Some((flip_factory, self.far)));
        let receipt = self.send(&tx).await;
        (
            topic(&receipt, "BrokerCreated(address,address)", 2),
            topic(&receipt, "StrategyCreated(address,address,address)", 3),
        )
    }

    /// `O` sets `strategy`'s policy: enabled or not, with no minimum.
    pub(super) async fn set_enabled(&self, strategy: Address, enabled: bool) {
        let data = abi_call(
            "setPolicy((bool,uint112))",
            vec![Abi::Tuple(vec![
                Abi::uint(u64::from(enabled)),
                Abi::uint(0),
            ])],
        );
        self.send(&Self::tx(self.o, strategy, data, "policy")).await;
    }

    /// `O` retires `strategy`'s seat on `clone`.
    pub(super) async fn retire_seat(&self, clone: Address, strategy: Address) {
        let data = abi_call("revokeDelegate(address)", vec![Abi::address(strategy)]);
        self.send(&Self::tx(self.o, clone, data, "retire a seat"))
            .await;
    }

    /// What `holder` had of `token` at the block `block`; of the zero address, its native ETH.
    pub(super) async fn balance(&self, token: Address, holder: Address, block: &str) -> U256 {
        if token == Address::ZERO {
            let wei: String = self
                .chain
                .anvil
                .call("eth_getBalance", json!([format!("{holder:#x}"), block]))
                .await;
            return U256::from_str_radix(wei.trim_start_matches("0x"), 16).unwrap();
        }
        let data = abi_call("balanceOf(address)", vec![Abi::address(holder)]);
        words_at(self.chain.anvil, token, &data, block).await[0]
    }

    /// M2: C1 of B1 with S1 of F1, then S2 of F2, seated by itself; C2 of B2 with S3 of F3. Each strategy is enabled.
    pub(super) async fn m2(&self) -> Clones {
        let (c1, s1) = self
            .create_hosted(self.set1.broker_factory, self.set1.flip_factory)
            .await;
        let data = abi_call("create(address)", vec![Abi::address(c1)]);
        let tx = Self::tx(self.o, self.set2.flip_factory, data, "a second strategy");
        let receipt = self.send(&tx).await;
        let s2 = topic(&receipt, "StrategyCreated(address,address,address)", 3);
        let data = abi_call(
            "addDelegate(address,bool,uint16,uint64)",
            vec![
                Abi::address(s2),
                Abi::uint(1),
                Abi::uint(ACTIONS),
                Abi::uint(self.far),
            ],
        );
        self.send(&Self::tx(self.o, c1, data, "seat")).await;
        let (c2, s3) = self
            .create_hosted(self.set2.broker_factory, self.flip3)
            .await;
        for strategy in [s1, s2, s3] {
            self.set_enabled(strategy, true).await;
        }
        Clones {
            c1,
            c2,
            strategies: [s1, s2, s3],
        }
    }

    /// `strategy` hosts `pair` in market M, both legs funded from its clone's account.
    async fn host(&self, strategy: Address, pair: Placed) {
        let mut bytes = Vec::new();
        for (pos, tick) in [pair.bid, pair.ask] {
            bytes.extend(pos.to_be_bytes());
            bytes.extend(tick.to_be_bytes());
            bytes.extend(&LEG.to_be_bytes()[2..]);
        }
        let data = abi_call(
            "hostPairs(uint256,bytes,uint8)",
            vec![Abi::Word(self.c), Abi::Bytes(bytes), Abi::uint(0)],
        );
        self.send(&Self::tx(self.o, strategy, data, "host")).await;
    }

    /// M3: each clone funded, then each strategy's pair 0.
    pub(super) async fn m3(&self, clones: &Clones) {
        for clone in [clones.c1, clones.c2] {
            for (token, amount) in [(self.base, CLONE_BASE), (self.quote, CLONE_QUOTE)] {
                self.send(&actions::approve(self.o, token, clone)).await;
                let call = BrokerCall::DepositToBook {
                    token,
                    amount: U256::from(amount),
                };
                self.send(&actions::clone_call(self.o, clone, call, "fund"))
                    .await;
            }
        }
        for (strategy, pair) in clones.strategies.into_iter().zip(PAIRS) {
            self.host(strategy, pair).await;
        }
    }

    /// A buy of `SWAP_BASE` from the ask at `(pos, tick)` of the version `c`, to `recipient`, its input at most
    /// `amount_in`.
    pub(super) fn swap(
        c: U256,
        (pos, tick): (u32, u32),
        recipient: Address,
        amount_in: u128,
    ) -> RouterCall {
        RouterCall::Swap(Swap {
            c,
            take: TakeParams {
                buy_base: true,
                amount: U256::from(SWAP_BASE),
                mode: 0,
                max_left: U256::ZERO,
                router: hop::FROM_PAYER | hop::TO_RECIPIENT,
                tag: Tag::default(),
            },
            amounts: Amounts {
                amount_in: U256::from(amount_in),
                amount_out: U256::ZERO,
            },
            dest: Dest {
                recipient,
                deadline: 4_000_000_000,
                unwrap: false,
            },
            list: TakeList::pool([PoolEntry {
                pos: Pos(pos),
                tick,
            }])
            .unwrap(),
        })
    }

    /// W2's swap through `router` against S3's ask leg, from its wallet.
    async fn swap_from_wallet(&self, router: Address) -> Value {
        let call = Self::swap(self.c, PAIRS[2].ask, self.w2, u128::MAX >> 1);
        self.send(&actions::router_call(self.w2, router, call, "swap"))
            .await
    }

    /// The calldata that has `Z`, or another wallet of its code, make `calls`, each with its value.
    pub(super) fn run(calls: Vec<(Address, u128, Vec<u8>)>) -> Vec<u8> {
        let calls = calls
            .into_iter()
            .map(|(target, value, data)| {
                Abi::Tuple(vec![
                    Abi::address(target),
                    Abi::Word(U256::from(value)),
                    Abi::Bytes(data),
                ])
            })
            .collect();
        abi_call("run((address,uint256,bytes)[])", vec![Abi::Array(calls)])
    }

    /// One transaction of W2 to `Z`, which makes `calls`, each with its value.
    pub(super) async fn through_z(&self, calls: Vec<(Address, u128, Vec<u8>)>) -> Value {
        let value: u128 = calls.iter().map(|c| c.1).sum();
        let mut step = Self::tx(self.w2, self.z, Self::run(calls), "through Z").json();
        step["value"] = json!(format!("{value:#x}"));
        self.chain.send(&step).await
    }

    /// M4: W2 swaps through R1, then R2, then through both by `Z`: once paid from `Z`'s own tokens, once in native
    /// ETH, against W1's ask in BASE/WETH. Answers the four swaps' receipts.
    pub(super) async fn m4(&self) -> [Value; 4] {
        self.send(&actions::approve(self.w2, self.quote, self.set2.router))
            .await;
        let data = abi_call(
            "transfer(address,uint256)",
            vec![Abi::address(self.z), Abi::Word(U256::from(Z_QUOTE))],
        );
        self.send(&Self::tx(self.w2, self.quote, data, "fund Z"))
            .await;
        let weth_c = self.config(WETH_MARKET).await;
        let ask = (1, PAIRS[0].ask.1);
        let place = MarketOp::Place {
            k: ConfigWord::decode(weth_c).key(),
            p: PlaceParams {
                is_bid: false,
                tick: Tick(ask.1),
                amount: U256::from(CLONE_BASE / 10),
                pos: Pos(ask.0),
                flags: 0,
            },
        };
        self.send(&actions::book_op(self.w1, self.book, place, "place"))
            .await;

        let first = self.swap_from_wallet(self.set1.router).await;
        let second = self.swap_from_wallet(self.set2.router).await;
        let routers = [self.set1.router, self.set2.router];
        let mut calls: Vec<(Address, u128, Vec<u8>)> = routers
            .iter()
            .map(|router| {
                let data = actions::approve(self.z, self.quote, *router).data;
                (self.quote, 0, data)
            })
            .collect();
        for router in routers {
            let call = Self::swap(self.c, PAIRS[2].ask, self.w2, Z_QUOTE / 2);
            let data = actions::router_call(self.z, router, call, "swap").data;
            calls.push((router, 0, data));
        }
        let own = self.through_z(calls).await;
        let calls = routers
            .into_iter()
            .map(|router| {
                let call = Self::swap(weth_c, ask, self.w2, NATIVE);
                let data = actions::router_call(self.z, router, call, "swap").data;
                (router, NATIVE, data)
            })
            .collect();
        let native = self.through_z(calls).await;
        [first, second, own, native]
    }

    /// W2 takes all of what rests at `orders` (`(pos, tick)`, all of one side), from and to its book account.
    async fn take_whole(&self, buy: bool, orders: &[(u32, u32)]) {
        let mut amount = U256::ZERO;
        for (pos, _) in orders {
            amount += self.order(*pos).await.1;
        }
        let list = TakeList::pool(orders.iter().map(|(pos, tick)| PoolEntry {
            pos: Pos(*pos),
            tick: *tick,
        }))
        .unwrap();
        let take = MarketOp::Take {
            k: ConfigWord::decode(self.c).key(),
            list,
            p: TakeParams {
                buy_base: buy,
                amount,
                mode: 0,
                max_left: U256::ZERO,
                router: 0,
                tag: Tag::of_config(self.c),
            },
        };
        self.send(&actions::book_op(self.w2, self.book, take, "take"))
            .await;
    }

    /// W1's flip of `strategy`'s pair `pair_id`; its receipt.
    pub(super) async fn flip(&self, strategy: Address, pair_id: u32) -> Value {
        let data = abi_call(
            "flip(uint256,uint256,uint32,uint8)",
            vec![
                Abi::Word(self.c),
                Abi::uint(u64::from(pair_id)),
                Abi::uint(0),
                Abi::uint(0),
            ],
        );
        self.send(&Self::tx(self.w1, strategy, data, "flip")).await
    }

    /// M5: `X`'s bid leg is taken whole and claimed by a flip into its ask leg; S2 rests `Y`'s bid leg where it was,
    /// and W2 takes that order whole.
    pub(super) async fn m5(&self, clones: &Clones) {
        self.rest_y(clones).await;
        self.take_whole(false, &[Y.bid]).await;
    }

    /// M5 until `Y`'s bid leg rests where `X`'s was, which is flipped into `X`'s ask leg.
    pub(super) async fn rest_y(&self, clones: &Clones) {
        let [s1, s2, _] = clones.strategies;
        self.take_whole(false, &[PAIRS[0].bid]).await;
        self.flip(s1, 0).await;
        self.host(s2, Y).await;
    }

    /// One transaction through `Z`, seated on `C1` first, that cancels `S2`'s pair `Y` and then `S1`'s pair `X`, whose
    /// bid legs are one order.
    pub(super) async fn cancel_y_then_x(&self, clones: &Clones) {
        let [s1, s2, _] = clones.strategies;
        let seat = abi_call(
            "addDelegate(address,bool,uint16,uint64)",
            vec![
                Abi::address(self.z),
                Abi::uint(1),
                Abi::uint(ACTIONS),
                Abi::uint(self.far),
            ],
        );
        self.send(&Self::tx(self.o, clones.c1, seat, "seat")).await;
        let cancel = |strategy, pair_id: u32| {
            let data = abi_call(
                "cancelPairs(uint256,uint32[],uint8)",
                vec![
                    Abi::Word(self.c),
                    Abi::Array(vec![Abi::uint(u64::from(pair_id))]),
                    Abi::uint(0),
                ],
            );
            (strategy, 0, data)
        };
        self.through_z(vec![cancel(s2, 1), cancel(s1, 0)]).await;
    }

    /// M6c: `X'`'s ask leg is taken whole and claimed by a flip into its bid leg, S2 rests `Y'`'s ask leg where it was,
    /// W2 takes both bid legs whole, then swaps through R2 with a FLIPS hop that flips `X'`, then `Y'`, and takes the
    /// whole ask leg. Answers that swap's receipt.
    pub(super) async fn m6c(&self, clones: &Clones) -> Value {
        let [s1, s2, _] = clones.strategies;
        self.host(s1, X2).await;
        self.take_whole(true, &[X2.ask]).await;
        self.flip(s1, 1).await;
        self.host(s2, Y2).await;
        self.take_whole(false, &[X2.bid, Y2.bid]).await;
        let flip = |strategy, pair_id| Flip {
            strategy,
            pair_id,
            rest_pos: Pos(0),
            probes: 0,
            entry: FIRST_ENTRY,
            version_tag: 0,
        };
        let (pos, tick) = X2.ask;
        let call = RouterCall::SwapRoute {
            amounts: Amounts {
                amount_in: U256::from(u128::MAX >> 1),
                amount_out: U256::ZERO,
            },
            dest: Dest {
                recipient: self.w2,
                deadline: 4_000_000_000,
                unwrap: false,
            },
            hops: vec![Hop {
                c: self.c,
                take: TakeParams {
                    buy_base: true,
                    // more than the leg can hold after both flips: the take empties it
                    amount: U256::from(10 * LEG),
                    mode: 0,
                    max_left: U256::ZERO,
                    router: hop::FROM_PAYER | hop::TO_RECIPIENT | hop::FLIPS,
                    tag: Tag::default(),
                },
                keep: U256::ZERO,
                list: TakeList::pool([PoolEntry {
                    pos: Pos(pos),
                    tick,
                }])
                .unwrap(),
                flips: vec![flip(s1, 1), flip(s2, 2)],
            }],
        };
        self.send(&actions::router_call(
            self.w2,
            self.set2.router,
            call,
            "swap",
        ))
        .await
    }

    /// M7's transactions: a clone of B2 with a strategy of F3, and W2's trade through R3.
    pub(super) async fn m7(&self) -> (Address, Address) {
        let made = self
            .create_hosted(self.set2.broker_factory, self.flip3)
            .await;
        self.trade_with_s3().await;
        made
    }
}

fn address_of(value: &Value) -> Address {
    value.as_str().unwrap().parse().unwrap()
}

/// `creation` with the addresses `arguments` of its constructor.
fn with_arguments(creation: &Value, arguments: &[Address]) -> Vec<u8> {
    let mut code = alloy_primitives::hex::decode(creation.as_str().unwrap()).unwrap();
    code.extend(arguments.iter().flat_map(|argument| argument.into_word().0));
    code
}

/// Places the runtime code `code` at `address`.
pub(super) async fn placed(anvil: &Anvil, address: Address, code: &Value) {
    let _: Value = (anvil.call("anvil_setCode", json!([format!("{address:#x}"), code]))).await;
}

/// The creation code and arguments of set 1's `source`: its deployment transaction's calldata, in the fixture's chain.
async fn creation(anvil: &Anvil, fixture: &Fixture, source: &str) -> Vec<u8> {
    let number = fixture.deployment["startBlocks"][source].as_u64().unwrap();
    let block: Value = anvil
        .call(
            "eth_getBlockByNumber",
            json!([format!("{number:#x}"), true]),
        )
        .await;
    let input = block["transactions"][0]["input"].as_str().unwrap();
    alloy_primitives::hex::decode(input).unwrap()
}

/// The address in topic `index` of the receipt's log of the event `signature`.
fn topic(receipt: &Value, signature: &str, index: usize) -> Address {
    let topic0 = format!("{:#x}", keccak256(signature.as_bytes()));
    let log = receipt["logs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|l| l["topics"][0] == topic0.as_str())
        .unwrap_or_else(|| panic!("no {signature} in {receipt}"));
    let word: B256 = log["topics"][index].as_str().unwrap().parse().unwrap();
    Address::from_word(word)
}
