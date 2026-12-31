//! Scenario M's trades through `R3`, the router that logs an event for each of its trades (ACCEPTANCE.md 8, M4b): the
//! contracts they name, what they need beforehand, and T1 to T15, one transaction each.

use alloy_primitives::{Address, U256};
use olobook_core::protocol::calls::{BookCall, RouterCall};
use olobook_core::protocol::config_word::ConfigWord;
use olobook_core::protocol::flip_rules::{Chance, FlipRulesData};
use olobook_core::protocol::market_op::MarketOp;
use olobook_core::protocol::params::{PlaceParams, Tag, TakeParams, mode};
use olobook_core::protocol::router_trade::{Approval, Executor, RouterTake, RouterTrade, Rules};
use olobook_core::protocol::router_words::{Amounts, Dest};
use olobook_core::protocol::take_list::{PoolEntry, TakeList};
use olobook_core::protocol::{Pos, Tick};
use serde_json::{Value, json};

use super::script::{Clones, PAIRS, SWAP_BASE, Script, WETH_MARKET, Z_QUOTE, placed};
use crate::support::actions::{self, Abi, Tx, abi_call};
use crate::support::anvil::{Anvil, fixtures};

/// `W1`'s ask of 1 BASE in M, at a worse price than any pair's, and its bid of 1 BASE in BASE/WETH.
pub(super) const ASK: (u32, u32) = (101, 26_300_000);
pub(super) const WETH_BID: (u32, u32) = (2, 26_190_000);
const ONE_BASE: u128 = 1_000_000_000_000_000_000;
/// The WETH that pays for the bid, and some.
const WETH: u128 = 10_000_000_000;
/// The most a trade here pays: 100 QUOTE, of which none needs a half.
pub(super) const MOST: u128 = 100_000_000;
/// What a trade in native ETH sends, nearly all of which comes back.
const ETH: u128 = 1_000_000_000_000_000;
/// What the rules of T5 and of T9 keep.
const KEPT: u64 = 2_000_000_000_000_000;
/// T7's payment, and the BASE that `ASK` alone would give for it, less the fee: what comes above it stays.
const SPENT: u128 = 30_000_000;
const EXPECTED: u64 = 9_900_000_000_000_000;
/// What the executor of T8, of T9 and of T15 is paid, in the token that it sells for the trade, and what it gives.
const ASKED: u64 = 5_000_000;
const GIVEN: u64 = 3_000_000_000_000_000;
/// The channels of T1 and of T8, whose is the largest there is.
const CHANNEL: u32 = 7;
const LAST_CHANNEL: u32 = 0xff_ffff;

/// The contracts of the trades beside set 1's and set 2's.
#[derive(Clone, Copy, Debug)]
pub(super) struct Parts {
    /// The router that logs an event for each trade.
    pub(super) r3: Address,
    /// Its rules FlipRules, of `F3`'s strategies.
    pub(super) flip_rules: Address,
    /// A second smart wallet of `Z`'s code.
    pub(super) z2: Address,
    /// Rules and an executor that do what a trade tells them (tools/chain/Told.sol).
    pub(super) told: Address,
    permit2: Address,
    /// A token that no market lists.
    pub(super) unlisted: Address,
}

impl Parts {
    /// Places what the trades need that no transaction deploys; `r3` and `flip_rules` are M1's.
    pub(super) async fn place(
        anvil: &Anvil,
        (r3, flip_rules): (Address, Address),
        base: Address,
    ) -> Parts {
        let calls = json_of("calls.json")["runtimeCode"].clone();
        let token: Value = anvil
            .call("eth_getCode", json!([format!("{base:#x}"), "latest"]))
            .await;
        let [z2, unlisted] =
            [0xca12, 0x70c2].map(|low: u64| Address::from_word(U256::from(low).into()));
        placed(anvil, z2, &calls).await;
        placed(anvil, unlisted, &token).await;
        let frozen = async |file: &str| {
            let contract = json_of(file);
            let address = contract["address"].as_str().unwrap().parse().unwrap();
            placed(anvil, address, &contract["runtimeCode"]).await;
            address
        };
        Parts {
            r3,
            flip_rules,
            z2,
            told: frozen("told.json").await,
            permit2: frozen("permit2.json").await,
            unlisted,
        }
    }
}

/// The JSON of the fixture's file `name`.
pub(super) fn json_of(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(fixtures().join(name)).unwrap()).unwrap()
}

/// What a trade of `R3`'s is, besides what its call and the router's answer say.
#[derive(Clone, Debug)]
pub(super) struct Trade {
    /// The token paid; WETH for native ETH.
    pub(super) pays: Address,
    /// The token given.
    pub(super) gives: Address,
    /// How many takes of the book it has.
    pub(super) takes: usize,
    /// What its executor answered, when it called one.
    pub(super) says: Option<Vec<u8>>,
}

/// A transaction of M4b: its name in ACCEPTANCE.md 8, its receipt, and `R3`'s trades in it, in order.
pub(super) struct Sent {
    pub(super) name: &'static str,
    pub(super) receipt: Value,
    pub(super) trades: Vec<Trade>,
}

/// A take of `R3`'s from the sender to the recipient, without rules: `amount` base from or to the order at `at`.
pub(super) fn take(c: U256, buy_base: bool, amount: u128, at: (u32, u32)) -> RouterTake {
    let word = TakeParams {
        buy_base,
        amount: U256::from(amount),
        mode: 0,
        max_left: U256::ZERO,
        router: 0,
        tag: Tag::default(),
    };
    RouterTake {
        c,
        word,
        from_sender: true,
        to_recipient: true,
        list: entry(at),
        rules: None,
    }
}

pub(super) fn entry((pos, tick): (u32, u32)) -> TakeList {
    let pos = Pos(pos);
    TakeList::pool([PoolEntry { pos, tick }]).unwrap()
}

/// A trade of `takes` that pays at most `most` and gives its sender whatever comes.
pub(super) fn trade(most: u128, takes: Vec<RouterTake>) -> RouterTrade {
    let amounts = Amounts {
        amount_in: U256::from(most),
        amount_out: U256::ZERO,
    };
    let dest = Dest {
        recipient: Address::ZERO,
        deadline: 4_000_000_000,
        unwrap: false,
    };
    RouterTrade::over_the_book(amounts, dest, takes)
}

impl Script<'_> {
    /// `take` with rules that have its output wait and keep `kept` of all that waited.
    fn keeping(&self, kept: U256, take: RouterTake) -> RouterTake {
        RouterTake {
            rules: Some(Rules {
                address: self.parts.told,
                data: kept.to_be_bytes::<32>().to_vec(),
            }),
            ..take
        }
    }

    /// An executor's part that sells `sells` for `gives`: paid `ASKED`, it gives `GIVEN` and answers `says`.
    fn told(&self, (sells, gives): (Address, Address), says: &[u8]) -> Executor {
        let plan = vec![
            Abi::uint(ASKED),
            Abi::uint(GIVEN),
            Abi::Bytes(says.to_vec()),
        ];
        Executor {
            address: self.parts.told,
            token_in: sells,
            token_out: gives,
            by_output: false,
            // the arguments alone, without a selector
            plan: abi_call("", plan).split_off(4),
        }
    }

    /// The transaction of `trade` by `from`, `value` wei of native ETH with it.
    fn through_r3(&self, from: Address, trade: &RouterTrade, value: u128) -> Value {
        let call = RouterCall::Trade(trade.clone());
        let mut step = actions::router_call(from, self.parts.r3, call, "trade").json();
        step["value"] = json!(format!("{value:#x}"));
        step
    }

    /// Sends `trade` of `W2`'s, `name` by its place in the document.
    async fn sent(
        &self,
        name: &'static str,
        (trade, value): (RouterTrade, u128),
        what: Trade,
    ) -> Sent {
        let step = self.through_r3(self.w2, &trade, value);
        Sent {
            name,
            receipt: self.chain.send(&step).await,
            trades: vec![what],
        }
    }

    /// `W1`'s two orders, what `W2` and the executor need, tokens and approvals, and a fill of S3's bid leg.
    async fn before_the_trades(&self, weth_c: U256, clones: &Clones) {
        let call =
            |from, to, signature, args| Self::tx(from, to, abi_call(signature, args), "set up");
        let mut wrap = call(self.w1, self.weth, "deposit()", vec![]).json();
        wrap["value"] = json!(format!("{:#x}", WETH + u128::from(GIVEN)));
        self.chain.send(&wrap).await;
        let place = |c: U256, is_bid, (pos, tick)| {
            let op = MarketOp::Place {
                k: ConfigWord::decode(c).key(),
                p: PlaceParams {
                    is_bid,
                    tick: Tick(tick),
                    amount: U256::from(ONE_BASE),
                    pos: Pos(pos),
                    flags: 0,
                },
            };
            actions::book_op(self.w1, self.book, op, "place")
        };
        let deposit = BookCall::Deposit {
            token: self.weth,
            amount: U256::from(WETH),
        };
        let (w2, r3, permit2) = (self.w2, self.parts.r3, self.parts.permit2);
        let given = || vec![Abi::address(self.parts.told), Abi::uint(2 * GIVEN)];
        let allowed = vec![
            Abi::address(self.quote),
            Abi::address(r3),
            Abi::uint(u64::MAX),
            Abi::uint(4_000_000_000),
        ];
        let weth_given = vec![Abi::address(self.parts.told), Abi::uint(GIVEN)];
        let steps: [Tx; 11] = [
            actions::approve(self.w1, self.weth, self.book),
            actions::book_call(self.w1, self.book, deposit, "deposit"),
            place(weth_c, true, WETH_BID),
            place(self.c, false, ASK),
            actions::approve(w2, self.base, r3),
            actions::approve(w2, self.quote, r3),
            actions::approve(w2, self.quote, permit2),
            call(
                w2,
                permit2,
                "approve(address,address,uint160,uint48)",
                allowed,
            ),
            call(w2, self.base, "transfer(address,uint256)", given()),
            call(w2, self.parts.unlisted, "mint(address,uint256)", given()),
            call(self.w1, self.weth, "transfer(address,uint256)", weth_given),
        ];
        for step in steps {
            self.send(&step).await;
        }
        // what M4 took of S3's ask leg goes to its bid leg, so that T7's rules flip the fill of the bid leg alone
        self.flip(clones.strategies[2], 0).await;
        self.send(&self.sale_to_s3()).await;
    }

    /// `W2`'s sale of twice `SWAP_BASE` into S3's bid leg, from its book account.
    fn sale_to_s3(&self) -> Tx {
        let sale = MarketOp::Take {
            k: ConfigWord::decode(self.c).key(),
            list: entry(PAIRS[2].bid),
            p: TakeParams {
                buy_base: false,
                amount: U256::from(2 * SWAP_BASE),
                mode: 0,
                max_left: U256::ZERO,
                router: 0,
                tag: Tag::of_config(self.c),
            },
        };
        actions::book_op(self.w2, self.book, sale, "sell")
    }

    /// M4b: T1 to T15.
    pub(super) async fn m4b(&self, clones: &Clones) -> Vec<Sent> {
        let weth_c = self.config(WETH_MARKET).await;
        self.before_the_trades(weth_c, clones).await;
        let of = |pays, gives, takes| Trade {
            pays,
            gives,
            takes,
            says: None,
        };
        let bought = |takes| of(self.quote, self.base, takes);
        let buy = || take(self.c, true, SWAP_BASE, ASK);
        let mut out = Vec::new();

        let mut t1 = trade(MOST, vec![buy()]);
        (t1.recipient, t1.channel) = (self.o, CHANNEL);
        out.push(self.sent("T1", (t1, 0), bought(1)).await);

        let t2 = take(weth_c, true, SWAP_BASE, (1, PAIRS[0].ask.1));
        let t2 = (trade(ETH, vec![t2]), ETH);
        out.push(self.sent("T2", t2, of(self.weth, self.base, 1)).await);

        let to_weth = |pays, takes| of(pays, self.weth, takes);
        let t3 = (self.t3(weth_c), 0);
        out.push(self.sent("T3", t3, to_weth(self.base, 1)).await);

        // half of what the first take gives is the second's
        let first = RouterTake {
            to_recipient: false,
            ..take(self.c, true, 2 * SWAP_BASE, ASK)
        };
        let second = RouterTake {
            from_sender: false,
            ..take(weth_c, false, SWAP_BASE, WETH_BID)
        };
        let t4 = trade(MOST, vec![first, second]);
        out.push(self.sent("T4", (t4, 0), to_weth(self.quote, 2)).await);

        let kept = |kept| self.keeping(kept, buy());
        let t5 = trade(MOST, vec![kept(U256::from(KEPT)), kept(U256::from(KEPT))]);
        out.push(self.sent("T5", (t5, 0), bought(2)).await);

        let t6 = trade(MOST, vec![kept(U256::MAX)]);
        out.push(self.sent("T6", (t6, 0), bought(1)).await);

        out.push(self.sent("T7", (self.t7(), 0), bought(1)).await);

        // more than a row keeps, and in no form the service could know
        let says: Vec<u8> = (0..=255).cycle().take(3_001).collect();
        let t8 = RouterTrade {
            executor: Some(self.told((self.quote, self.parts.unlisted), &says)),
            channel: LAST_CHANNEL,
            ..trade(MOST, vec![])
        };
        let alone = Trade {
            says: Some(says),
            ..of(self.quote, self.parts.unlisted, 0)
        };
        out.push(self.sent("T8", (t8, 0), alone).await);

        let t9 = RouterTrade {
            executor: Some(self.told((self.quote, self.base), b"")),
            ..trade(MOST, vec![kept(U256::from(KEPT))])
        };
        // an executor beside the takes, which answers nothing
        let beside = |what| Trade {
            says: Some(Vec::new()),
            ..what
        };
        out.push(self.sent("T9", (t9, 0), beside(bought(1))).await);

        out.push(self.t10(&trade(MOST, vec![buy()]), bought(1)).await);
        out.push(self.t11(kept(U256::MAX), buy(), bought(1)).await);

        let t12 = RouterTrade {
            approval: Approval::Permit2(None),
            ..trade(MOST, vec![buy()])
        };
        out.push(self.sent("T12", (t12, 0), bought(1)).await);

        let t13 = trade(MOST, vec![kept(U256::MAX), buy()]);
        out.push(self.sent("T13", (t13, 0), bought(2)).await);
        let to_the_route = RouterTake {
            to_recipient: false,
            ..buy()
        };
        let t14 = trade(MOST, vec![to_the_route, buy()]);
        out.push(self.sent("T14", (t14, 0), bought(2)).await);

        let t15 = (self.t15(weth_c), 0);
        let what = beside(to_weth(self.base, 1));
        out.push(self.sent("T15", t15, what).await);
        out
    }

    /// T3: a take that sells BASE for WETH, which reaches `O` as native ETH.
    fn t3(&self, weth_c: U256) -> RouterTrade {
        RouterTrade {
            unwrap: true,
            recipient: self.o,
            ..trade(SWAP_BASE, vec![take(weth_c, false, SWAP_BASE, WETH_BID)])
        }
    }

    /// T7: `SPENT` QUOTE over `ASK`, with FlipRules' chance that S3's bid leg was filled: the flip makes of it an order at S3's
    /// ask, which is the better one, and what that brings above `EXPECTED` stays.
    fn t7(&self) -> RouterTrade {
        let data = FlipRulesData {
            book_line: U256::from(EXPECTED),
            trade_line: U256::ZERO,
            reserve: 200_000,
            chances: vec![Chance {
                // the list's first entry
                place: 3,
                pair_id: 0,
                leg: Pos(PAIRS[2].bid.0),
                tick: PAIRS[2].ask.1,
            }],
            counted_on: Vec::new(),
        };
        let mut of_quote = take(self.c, true, SPENT, ASK);
        of_quote.word.mode = mode::QUOTE;
        of_quote.rules = Some(Rules {
            address: self.parts.flip_rules,
            data: data.encode().unwrap(),
        });
        trade(SPENT, vec![of_quote])
    }

    /// T15: a take of the book and an executor each sell BASE for WETH, which reaches `O` as native ETH.
    fn t15(&self, weth_c: U256) -> RouterTrade {
        let most = SWAP_BASE + u128::from(ASKED);
        RouterTrade {
            executor: Some(self.told((self.base, self.weth), b"")),
            unwrap: true,
            recipient: self.o,
            ..trade(most, vec![take(weth_c, false, SWAP_BASE, WETH_BID)])
        }
    }

    /// A call that `Z` makes of `R3`, a trade of its own.
    fn of_r3(&self, trade: &RouterTrade) -> (Address, u128, Vec<u8>) {
        let call = RouterCall::Trade(trade.clone());
        let data = actions::router_call(self.z, self.parts.r3, call, "trade").data;
        (self.parts.r3, 0, data)
    }

    /// M7's trade: `W2` buys `SWAP_BASE` from S3's ask leg through `R3`.
    pub(super) async fn trade_with_s3(&self) {
        let buy = take(self.c, true, SWAP_BASE, PAIRS[2].ask);
        let step = self.through_r3(self.w2, &trade(MOST, vec![buy]), 0);
        self.chain.send(&step).await;
    }

    /// Me's two transactions of `W2` through `Z`, each with a swap through `R1` and a trade of `Z`'s through `R3`: the one that
    /// the reorg replaces, whose trade's output waits, and the one in its place, in the other order and without rules.
    pub(super) fn mixed(&self) -> [Value; 2] {
        let older = Self::swap(self.c, ASK, self.w2, Z_QUOTE / 4);
        let older = actions::router_call(self.z, self.set1.router, older, "swap").data;
        let older = (self.set1.router, 0, older);
        let buy = || take(self.c, true, SWAP_BASE, ASK);
        let waiting = trade(MOST, vec![self.keeping(U256::from(KEPT), buy())]);
        let plain = RouterTrade {
            channel: CHANNEL,
            ..trade(MOST, vec![buy(), buy()])
        };
        [
            vec![older.clone(), self.of_r3(&waiting)],
            vec![self.of_r3(&plain), older],
        ]
        .map(|calls| Self::tx(self.w2, self.z, Self::run(calls), "through Z").json())
    }

    /// T10: one transaction of `W2` through `Z`: a swap through `R1`, `trade` of `Z`'s through `R3`, a swap through `R2`, and
    /// `trade` again through `R3` by `Z2`, which `Z` pays and calls.
    async fn t10(&self, trade: &RouterTrade, what: Trade) -> Sent {
        let (z, z2, r3) = (self.z, self.parts.z2, self.parts.r3);
        let approve = |from| (self.quote, 0, actions::approve(from, self.quote, r3).data);
        let older = |router| {
            let call = Self::swap(self.c, ASK, self.w2, Z_QUOTE / 2);
            (
                router,
                0,
                actions::router_call(z, router, call, "swap").data,
            )
        };
        let fund = abi_call(
            "transfer(address,uint256)",
            vec![Abi::address(z2), Abi::Word(U256::from(MOST))],
        );
        let by_z2 = Self::run(vec![approve(z2), self.of_r3(trade)]);
        let calls = vec![
            approve(z),
            older(self.set1.router),
            self.of_r3(trade),
            older(self.set2.router),
            (self.quote, 0, fund),
            (z2, 0, by_z2),
        ];
        Sent {
            name: "T10",
            receipt: self.through_z(calls).await,
            trades: vec![what.clone(), what],
        }
    }

    /// T11: one transaction of `W2` through `Z`: a trade all of whose output stays, the sweep of `R3`'s BASE, and another trade.
    async fn t11(&self, all_stays: RouterTake, plain: RouterTake, what: Trade) -> Sent {
        let sweep = abi_call("sweepToFees(address)", vec![Abi::address(self.base)]);
        let calls = vec![
            self.of_r3(&trade(MOST, vec![all_stays])),
            (self.parts.r3, 0, sweep),
            self.of_r3(&trade(MOST, vec![plain])),
        ];
        Sent {
            name: "T11",
            receipt: self.through_z(calls).await,
            trades: vec![what.clone(), what],
        }
    }
}
