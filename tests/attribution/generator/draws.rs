//! The draws of each kind of action (VERIFICATION.md 2, "Generator"), from the seed and the model.

use alloy_primitives::{Address, U256};
use olobook_core::protocol::calls::{BookCall, BrokerCall, Settlement};
use olobook_core::protocol::market_op::MarketOp;
use olobook_core::protocol::params::{ModifyParams, PlaceParams, SettleParams, Tag, mode};
use olobook_core::protocol::{Pos, Tick};

use super::{Action, Effect, Generator, Order};
use crate::chain::{Clone, Market};
use crate::support::actions::{self, Abi, Tx, abi_call};

/// A withdrawal of the whole balance (v1-periphery IBroker `withdraw`: `type(uint256).max`).
const WHOLE: U256 = U256::MAX;
/// The markets the random draws use: the fixture's first five, over the standard tokens, WETH, the fee-on-transfer
/// token and the callback token (the hostile token's and the receiver hook token's are the corpus's).
pub(super) const MARKETS: usize = 5;
/// The settle flags' WALLET, a place's, a modify's or a settle's (`PlaceParams`: WALLET 0x02, AUTO 0x04). olobook-core
/// names no constant for the settle flags: its `mode` is a take word's mode byte, whose WALLET is 0x01, which these
/// flags reject (`BadFlags`).
pub(super) const SETTLE_WALLET: u8 = 0x02;
/// The settle flags' CALLBACK: what the wallet pays, it pays by the book's call of its `oloPayCallback`.
pub(super) const SETTLE_CALLBACK: u8 = 0x08;
/// The wallets that act on their own: the owners, the wallets and the third party.
pub(super) const WALLETS: [&str; 6] = ["O1", "O2", "O3", "W1", "W2", "T"];

impl Generator {
    /// One action, drawn with its weight; a clone's place when the drawn one has nothing to act on.
    pub(super) fn action(&mut self) -> Action {
        let drawn = match self.rng.u32(..100) {
            0..11 => None,
            11..14 => self.own_at_leg(),
            14..18 => self.amend(),
            18..23 => self.close(true),
            23..27 => self.close(false),
            27..31 => Some(self.clone_funds(true)),
            31..35 => Some(self.clone_funds(false)),
            35..39 => Some(self.own_place()),
            39..42 => self.own_close(),
            42..46 => Some(self.own_funds()),
            46..50 => self.take(),
            50 => {
                let either = self.rng.bool();
                self.take_then_rest(either)
            }
            51 => self.clone_take(),
            52 => {
                let either = self.rng.bool();
                self.stream(either)
            }
            53 => {
                let either = self.rng.bool();
                self.callback(either)
            }
            54..60 => self.swap(),
            60..64 => self.trade(),
            64..68 => Some(self.third_party_withdraw_to()),
            68..72 => Some(self.plain_transfer()),
            72..77 => Some(self.zero()),
            77..83 => self.host(),
            83..88 => self.flip(),
            88..90 => self.amend_pair(),
            90..92 => self.cancel_pairs(),
            92 => self.fee_change(),
            93..97 => self.flip_op(),
            97 | 98 => {
                let (clone, actor) = self.clone_and_actor();
                let market = self.market();
                Some(self.batch_post((clone, actor), market))
            }
            _ => self.batch_settle(),
        };
        drawn.unwrap_or_else(|| self.clone_place())
    }

    pub(super) fn pick<T: Copy>(&mut self, items: &[T]) -> Option<T> {
        (!items.is_empty()).then(|| items[self.rng.usize(..items.len())])
    }

    pub(super) fn market(&mut self) -> usize {
        self.rng.usize(..MARKETS)
    }

    pub(super) fn live(&self, keep: impl Fn(&Order) -> bool) -> Vec<usize> {
        (0..self.orders.len())
            .filter(|i| self.orders[*i].as_ref().is_some_and(&keep))
            .collect()
    }

    pub(super) fn order(&self, index: usize) -> Order {
        self.orders[index].clone().unwrap()
    }

    pub(super) fn wallet(&mut self) -> Address {
        let name = WALLETS[self.rng.usize(..WALLETS.len())];
        self.d.actor(name)
    }

    fn owner(&mut self) -> Address {
        let name = ["O1", "O2", "O3"][self.rng.usize(..3)];
        self.d.actor(name)
    }

    /// A base amount of `market`: a thousandth of a token to two tokens, with odd digits.
    pub(super) fn base_amount(&mut self, market: &Market) -> U256 {
        let unit = 10_u64.pow(market.base_decimals - 3);
        U256::from(self.rng.u64(1..2_000)) * U256::from(unit) + U256::from(self.rng.u64(..unit))
    }

    /// An amount of `token` to deposit, withdraw or send: up to about a thousand tokens, with odd digits.
    pub(super) fn funds(&mut self, token: Address) -> U256 {
        let unit = 10_u64.pow(self.d.decimals(token) - 3);
        U256::from(self.rng.u64(1..1_000_000)) * U256::from(unit) / U256::from(7_u8)
    }

    /// A maker tick of `market` on its side of the mid: a bid below, an ask above.
    pub(super) fn tick(&mut self, market: &Market, bid: bool) -> Tick {
        let steps = self.rng.u32(1..=150) * market.spacing;
        Tick(if bid {
            market.mid.0 - steps
        } else {
            market.mid.0 + steps
        })
    }

    /// A token of a market.
    pub(super) fn token(&mut self) -> Address {
        let market = self.market();
        let m = &self.d.markets[market];
        if self.rng.bool() { m.base } else { m.quote }
    }

    /// A clone of the fixture, and who acts on it: its owner, or its delegate when it has one.
    pub(super) fn clone_and_actor(&mut self) -> (Clone, Address) {
        let clone = self.d.clones[self.rng.usize(..self.d.clones.len())];
        let actor = match clone.delegate {
            Some(delegate) if self.rng.bool() => delegate,
            _ => clone.owner,
        };
        (clone, actor)
    }

    /// Who acts on an order: its wallet, or for a clone's, the owner or the clone's delegate.
    fn actor_of(&mut self, o: &Order) -> Address {
        match o.delegate {
            Some(delegate) if o.by_clone && self.rng.bool() => delegate,
            _ => o.owner,
        }
    }

    pub(super) fn clone_action(
        &self,
        actor: Address,
        clone: Address,
        call: BrokerCall,
        what: String,
        effect: Effect,
    ) -> Action {
        Action::of(
            actions::clone_call(actor, clone, call, "clone call"),
            what,
            effect,
        )
    }

    pub(super) fn book_action(
        &self,
        actor: Address,
        call: BookCall,
        what: String,
        effect: Effect,
    ) -> Action {
        Action::of(
            actions::book_call(actor, self.d.book, call, "book call"),
            what,
            effect,
        )
    }

    pub(super) fn place_params(&mut self, m: &Market, flags: u8) -> (PlaceParams, Order) {
        let bid = self.rng.bool();
        let (tick, amount) = (self.tick(m, bid), self.base_amount(m));
        let pos = Pos(self.next_pos);
        self.next_pos += 1;
        let p = PlaceParams {
            is_bid: bid,
            tick,
            amount,
            pos,
            flags,
        };
        let market = self.d.markets.iter().position(|x| x.id == m.id).unwrap();
        let order = Order {
            maker: Address::ZERO,
            owner: Address::ZERO,
            delegate: None,
            by_clone: false,
            market,
            c: m.c,
            pos,
            tick,
            bid,
            amount,
        };
        (p, order)
    }

    /// An order placed through a clone, paid from the owner's wallet for what the clone's account lacks (AUTO).
    pub(super) fn clone_place(&mut self) -> Action {
        let (c, actor) = self.clone_and_actor();
        let market = self.market();
        let m = self.d.markets[market].clone();
        let (p, mut order) = self.place_params(&m, mode::AUTO);
        (order.maker, order.owner, order.delegate, order.by_clone) =
            (c.clone, c.owner, c.delegate, true);
        let what = format!(
            "{actor:#x} places at {:?} in market {} through clone {:#x}",
            p.pos, m.id, c.clone
        );
        let call = BrokerCall::Op {
            op: MarketOp::Place { k: m.k, p },
            settlement: None,
        };
        self.clone_action(actor, c.clone, call, what, Effect::Place(order))
    }

    /// An order placed by a wallet in its own name, paid from its wallet.
    fn own_place(&mut self) -> Action {
        let actor = self.wallet();
        let market = self.market();
        let m = self.d.markets[market].clone();
        let (p, mut order) = self.place_params(&m, SETTLE_WALLET);
        (order.maker, order.owner) = (actor, actor);
        let what = format!("{actor:#x} places at {:?} in market {} itself", p.pos, m.id);
        let tx = actions::book_op(actor, self.d.book, MarketOp::Place { k: m.k, p }, "place");
        Action::of(tx, what, Effect::Place(order))
    }

    /// A clone's live order moved to another tick on its side, with another amount, paid as a place is.
    fn amend(&mut self) -> Option<Action> {
        let index = self.pick(&self.live(|o| o.by_clone))?;
        let o = self.order(index);
        let actor = self.actor_of(&o);
        let m = self.d.markets[o.market].clone();
        let (tick, amount) = (self.tick(&m, o.bid), self.base_amount(&m));
        let p = ModifyParams {
            pos: o.pos,
            new_tick: tick,
            new_amount: amount,
            flags: mode::AUTO,
            tag: Tag::of_config(o.c),
        };
        let call = BrokerCall::Op {
            op: MarketOp::Modify { k: m.k, p },
            settlement: None,
        };
        let what = format!("{actor:#x} amends {:?} of clone {:#x}", o.pos, o.maker);
        let effect = Effect::Modify {
            order: index,
            tick,
            amount,
        };
        Some(self.clone_action(actor, o.maker, call, what, effect))
    }

    /// A clone's live order cancelled (it closes) or claimed (it stays), settled in the clone's account or paid to the
    /// owner's wallet.
    fn close(&mut self, cancel: bool) -> Option<Action> {
        let index = self.pick(&self.live(|o| o.by_clone))?;
        Some(self.close_order(index, cancel))
    }

    /// The clone's order at `index` cancelled or claimed (above).
    pub(super) fn close_order(&mut self, index: usize, cancel: bool) -> Action {
        let o = self.order(index);
        let actor = self.actor_of(&o);
        let m = self.d.markets[o.market].clone();
        let p = SettleParams {
            pos: o.pos,
            flags: 0,
            tag: Tag::of_config(o.c),
        };
        let wallet = self.rng.bool();
        let (op, effect) = if cancel {
            (MarketOp::Cancel { k: m.k, p }, Effect::Close(index))
        } else {
            (MarketOp::Claim { k: m.k, p }, Effect::None)
        };
        let call = BrokerCall::Op {
            op,
            settlement: Some(if wallet {
                Settlement::OwnerWallet
            } else {
                Settlement::Internal
            }),
        };
        let what = format!(
            "{actor:#x} {} {:?} of clone {:#x} to its {}",
            if cancel { "cancels" } else { "claims" },
            o.pos,
            o.maker,
            if wallet { "owner's wallet" } else { "account" }
        );
        self.clone_action(actor, o.maker, call, what, effect)
    }

    /// A wallet's own live order cancelled or claimed, paid to its wallet (WALLET).
    fn own_close(&mut self) -> Option<Action> {
        let index = self.pick(&self.live(|o| !o.by_clone))?;
        let o = self.order(index);
        let m = self.d.markets[o.market].clone();
        let p = SettleParams {
            pos: o.pos,
            flags: SETTLE_WALLET,
            tag: Tag::of_config(o.c),
        };
        let cancel = self.rng.bool();
        let (op, effect, verb) = if cancel {
            (
                MarketOp::Cancel { k: m.k, p },
                Effect::Close(index),
                "cancels",
            )
        } else {
            (MarketOp::Claim { k: m.k, p }, Effect::None, "claims")
        };
        let what = format!("{:#x} {verb} its own {:?} to its wallet", o.owner, o.pos);
        Some(Action::of(
            actions::book_op(o.owner, self.d.book, op, "own"),
            what,
            effect,
        ))
    }

    /// The owner's `depositToBook` into one of its clones' accounts, or its `withdraw` of an amount or of the whole
    /// balance.
    fn clone_funds(&mut self, deposit: bool) -> Action {
        let c = self.d.clones[self.rng.usize(..self.d.clones.len())];
        let token = self.token();
        let (call, what) = if deposit {
            let amount = self.funds(token);
            (
                BrokerCall::DepositToBook { token, amount },
                format!("deposits {amount}"),
            )
        } else {
            let amount = if self.rng.u32(..4) == 0 {
                WHOLE
            } else {
                self.funds(token)
            };
            (
                BrokerCall::Withdraw { token, amount },
                format!("withdraws {amount}"),
            )
        };
        let what = format!(
            "{:#x} {what} of {token:#x} for clone {:#x}",
            c.owner, c.clone
        );
        self.clone_action(c.owner, c.clone, call, what, Effect::None)
    }

    /// A wallet's own `deposit`, `withdraw`, or `withdrawTo` itself.
    fn own_funds(&mut self) -> Action {
        let actor = self.wallet();
        let token = self.token();
        let amount = self.funds(token);
        let (call, what) = match self.rng.u32(..3) {
            0 => (BookCall::Deposit { token, amount }, "deposits"),
            1 => (BookCall::Withdraw { token, amount }, "withdraws"),
            _ => (
                BookCall::WithdrawTo {
                    token,
                    amount,
                    to: actor,
                },
                "withdraws to itself",
            ),
        };
        let what = format!("{actor:#x} {what} {amount} of {token:#x} itself");
        self.book_action(actor, call, what, Effect::None)
    }

    /// The third party's `withdrawTo` an owner from its own account, after a deposit of the same token when its
    /// account may lack it (S2).
    fn third_party_withdraw_to(&mut self) -> Action {
        let actor = self.d.actor("T");
        let token = self.token();
        let amount = self.funds(token);
        if self.rng.bool() {
            let what = format!("the third party deposits {amount} of {token:#x}");
            return self.book_action(
                actor,
                BookCall::Deposit { token, amount },
                what,
                Effect::None,
            );
        }
        let to = self.owner();
        let what = format!("the third party withdraws {amount} of {token:#x} to owner {to:#x}");
        self.book_action(
            actor,
            BookCall::WithdrawTo { token, amount, to },
            what,
            Effect::None,
        )
    }

    /// A plain ERC-20 transfer to the book's address, by a wallet: no book call.
    fn plain_transfer(&mut self) -> Action {
        let actor = self.wallet();
        let token = self.token();
        let amount = self.funds(token) / U256::from(1_000_u16) + U256::from(1_u8);
        let tx = Tx {
            from: actor,
            to: Some(token),
            data: abi_call(
                "transfer(address,uint256)",
                vec![Abi::address(self.d.book), Abi::Word(amount)],
            ),
            what: "transfer",
        };
        let what = format!("{actor:#x} sends {amount} of {token:#x} to the book's address");
        Action::of(tx, what, Effect::None)
    }

    /// The third party's moves of nothing next to an owner's money: `transferFrom(owner, book, 0)` and
    /// `transferFrom(book, owner, 0)`, which most tokens let anyone log with no allowance, and the book's
    /// `withdrawTo(token, 0, owner)`, which logs a Withdraw and no Transfer (the book moves no amount of 0).
    fn zero(&mut self) -> Action {
        let actor = self.d.actor("T");
        let owner = self.owner();
        let token = self.token();
        let book = self.d.book;
        let (data, to, what) = match self.rng.u32(..3) {
            0 => (
                abi_call(
                    "transferFrom(address,address,uint256)",
                    vec![Abi::address(owner), Abi::address(book), Abi::uint(0)],
                ),
                token,
                format!("the third party logs {token:#x} of 0 from owner {owner:#x} to the book"),
            ),
            1 => (
                abi_call(
                    "transferFrom(address,address,uint256)",
                    vec![Abi::address(book), Abi::address(owner), Abi::uint(0)],
                ),
                token,
                format!("the third party logs {token:#x} of 0 from the book to owner {owner:#x}"),
            ),
            _ => {
                let call = BookCall::WithdrawTo {
                    token,
                    amount: U256::ZERO,
                    to: owner,
                };
                return self.book_action(
                    actor,
                    call,
                    format!("the third party withdraws 0 of {token:#x} to owner {owner:#x}"),
                    Effect::None,
                );
            }
        };
        Action::of(
            Tx {
                from: actor,
                to: Some(to),
                data,
                what: "zero",
            },
            what,
            Effect::None,
        )
    }
}
