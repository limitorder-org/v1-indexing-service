//! The book's logs as EVENTS.md 7.3 and 7.4 read a Transfer's neighbours by, decoded here from the receipt by the
//! catalogue of EVENTS.md 3.1, not by olobook-core: each log's kind, settle position, the caller it names and what it
//! can move (its market's tokens, a take's input and output, a deposit's or a withdrawal's token, party and amount).
//! Over them, a Transfer's candidates by EVENTS.md 7.4, "The call that moved a Transfer", which P1 reads the rows'
//! `attributed` against (properties.rs).

use alloy_primitives::{Address, B256, U256, b256};
use serde_json::Value;

use crate::chain::Deployment;
use crate::support::anvil::quantity;
use crate::truth::Transfer;

const PLACED: B256 = b256!("7f83844ee16ab57c95950569409b49b833951c60a7115c84e39987ff2e753728");
const MODIFIED: B256 = b256!("432339483776f6e7267e74f376bd6eaf0155e0b9c400b17b8e1d6fbeac911f11");
const CANCELLED: B256 = b256!("36ea5cd5608625e789af0282eecdb4eae1cb7c1cf6d0ec3f9a84f35be850260b");
const CLAIMED: B256 = b256!("987d620f307ff6b94d58743cb7a7509f24071586a77759b77c2d4e29f75a2f9a");
const OPS: B256 = b256!("86f39e3ee163e612125dabc54fde9c7173712b1f2d6729c0aee67d15908ce802");
const TAKE: B256 = b256!("4c07ba3db217ac137e823b21232f1dc5d592a06e096514b0682c75aca3b1366f");
const BATCH_UPDATED: B256 =
    b256!("99fceb7e0de7f843a7ff80d07364bf82da8b377aa39c929313d0af88a3292cc3");
const DEPOSIT: B256 = b256!("5548c837ab068cf56a2c2479df0882a4922fd203edb7517321831d95078c5f62");
const WITHDRAW: B256 = b256!("3115d1449a7b732c986cba18244e897a450f61e1bb8d589cd2e69e6c8924f9f7");
const FEES_COLLECTED: B256 =
    b256!("9bcb6d1f38f6800906185471a11ede9a8e16200853225aa62558db6076490f2d");

/// When a book call moves its tokens against its log (EVENTS.md 7.3, "Pre- and post-settle logs").
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Settle {
    /// It moves them, then logs: Placed, Take, Deposit, Withdraw, FeesCollected.
    Pre,
    /// It logs, then moves them: Claimed, Cancelled, Modified, BatchUpdated, Ops.
    Post,
    /// A log of a call that moves no token (a listing, a setting, Flash, ...): never a candidate.
    None,
}

/// What a log can move (EVENTS.md 7.4, "Can move").
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Moves {
    Nothing,
    /// Ops: any token, either way.
    Any,
    /// A market's base or quote, into the book and out of it as the flags say.
    Market {
        base: Address,
        quote: Address,
        into: bool,
        out: bool,
    },
    /// A take: into the book its input; out of it its output, of value `got`.
    Take {
        input: Address,
        output: Address,
        paid: U256,
        got: U256,
    },
    /// A deposit (`into`: `token` from `party`) or a withdrawal or fees' collection (out: `token` to `party`), of
    /// exactly `amount`.
    Exact {
        token: Address,
        party: Address,
        amount: U256,
        into: bool,
    },
}

/// A log the book emitted, in its transaction.
#[derive(Clone, Copy, Debug)]
pub(crate) struct BookLog {
    pub(crate) tx: usize,
    pub(crate) log_index: u64,
    /// Its topic 0.
    pub(crate) topic: B256,
    pub(crate) settle: Settle,
    /// The address it names as acting (EVENTS.md 7.4, "caller"): `maker`, `taker` or `user`; none for FeesCollected
    /// and the logs of calls that move nothing.
    pub(crate) caller: Option<Address>,
    pub(crate) moves: Moves,
    /// Of a `Cancelled`, the order it ended.
    pub(crate) ended: Option<Ended>,
}

/// The order a `Cancelled` ended, by its packed word (EVENTS.md 3.1.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Ended {
    pub(crate) market: u32,
    pub(crate) version: u16,
    pub(crate) pos: u32,
    pub(crate) bid: bool,
    pub(crate) tick: u32,
    pub(crate) open: U256,
}

impl Ended {
    fn of(packed: U256) -> Ended {
        Ended {
            market: bits(packed, 192, 32).to(),
            version: bits(packed, 176, 16).to(),
            pos: bits(packed, 144, 32).to(),
            bid: packed.bit(26),
            tick: bits(packed, 0, 26).to(),
            open: bits(packed, 32, 112),
        }
    }
}

impl BookLog {
    /// A `Take` or a `Placed`, which a multicall TAKE op settles after (EVENTS.md 7.3).
    fn deferrable(&self) -> bool {
        self.topic == TAKE || self.topic == PLACED
    }
}

fn word(data: &[u8], i: usize) -> U256 {
    U256::from_be_slice(&data[32 * i..32 * (i + 1)])
}

fn topic_address(topics: &[Value], i: usize) -> Address {
    let word: B256 = topics[i].as_str().unwrap().parse().unwrap();
    Address::from_slice(&word[12..])
}

/// `bits` bits of `w` from bit `at` (bit 0 the least significant).
fn bits(w: U256, at: usize, bits: usize) -> U256 {
    (w >> at) & ((U256::from(1_u8) << bits) - U256::from(1_u8))
}

/// The receipt's log `r`, which the book emitted, of transaction `tx`.
pub(crate) fn decode(r: &Value, d: &Deployment, tx: usize) -> BookLog {
    let topics = r["topics"].as_array().unwrap();
    let topic: B256 = topics[0].as_str().unwrap().parse().unwrap();
    let data = alloy_primitives::hex::decode(r["data"].as_str().unwrap()).unwrap();
    let maker = || Some(topic_address(topics, 1));
    let (settle, caller, moves) = match topic {
        PLACED => (Settle::Pre, maker(), market(d, &data, 192, (true, false))),
        MODIFIED => (Settle::Post, maker(), market(d, &data, 192, (true, true))),
        CANCELLED | CLAIMED => (Settle::Post, maker(), market(d, &data, 192, (false, true))),
        BATCH_UPDATED => (Settle::Post, maker(), market(d, &data, 160, (true, true))),
        OPS => (Settle::Post, maker(), Moves::Any),
        TAKE => (
            Settle::Pre,
            Some(topic_address(topics, 2)),
            take(d, topics, &data),
        ),
        DEPOSIT => {
            let user = topic_address(topics, 1);
            let moves = Moves::Exact {
                token: topic_address(topics, 2),
                party: user,
                amount: word(&data, 0),
                into: true,
            };
            (Settle::Pre, Some(user), moves)
        }
        WITHDRAW => {
            let moves = Moves::Exact {
                token: topic_address(topics, 2),
                party: Address::from_slice(&data[12..32]),
                amount: word(&data, 1),
                into: false,
            };
            (Settle::Pre, maker(), moves)
        }
        FEES_COLLECTED => {
            let moves = Moves::Exact {
                token: topic_address(topics, 1),
                party: Address::from_slice(&data[12..32]),
                amount: word(&data, 1),
                into: false,
            };
            (Settle::Pre, None, moves)
        }
        _ => (Settle::None, None, Moves::Nothing),
    };
    BookLog {
        tx,
        log_index: quantity(r["logIndex"].as_str().unwrap()),
        topic,
        settle,
        caller,
        moves,
        ended: (topic == CANCELLED).then(|| Ended::of(word(&data, 0))),
    }
}

/// What a log of a market can move: the market its packed word names at bit `at` (EVENTS.md 3.1.1, 3.1.2), into the
/// book and out of it as `(into, out)` say.
fn market(d: &Deployment, data: &[u8], at: usize, (into, out): (bool, bool)) -> Moves {
    let id = bits(word(data, 0), at, 32).to::<u32>();
    let m = d.markets.iter().find(|m| m.id == id).unwrap();
    Moves::Market {
        base: m.base,
        quote: m.quote,
        into,
        out,
    }
}

/// What a `Take` can move: its input, and its output of value `got` (EVENTS.md 3.1, 7.3: a buy pays `quote + fee` and
/// gets `base`, a sell pays `base` and gets `quote - fee`), of the market its key names.
fn take(d: &Deployment, topics: &[Value], data: &[u8]) -> Moves {
    // the market key: `marketId << 16 | version` (OLO_INDEXING 1.1)
    let key: B256 = topics[1].as_str().unwrap().parse().unwrap();
    let id = (U256::from_be_bytes(key.0) >> 16_usize).to::<u32>();
    let m = d.markets.iter().find(|m| m.id == id).unwrap();
    let buy = !bits(word(data, 0), 0, 8).is_zero();
    let (base, quote, fee) = (word(data, 1), word(data, 2), word(data, 3));
    if buy {
        Moves::Take {
            input: m.quote,
            output: m.base,
            paid: quote + fee,
            got: base,
        }
    } else {
        Moves::Take {
            input: m.base,
            output: m.quote,
            paid: base,
            got: quote - fee,
        }
    }
}

/// Whether `log` can have moved `t` (`into`: into the book), by what it names (EVENTS.md 7.4, "Can move").
fn can_move(log: &BookLog, t: &Transfer, into: bool) -> bool {
    match log.moves {
        Moves::Nothing => false,
        Moves::Any => true,
        Moves::Market {
            base,
            quote,
            into: i,
            out: o,
        } => (t.token == base || t.token == quote) && ((into && i) || (!into && o)),
        Moves::Take {
            input, output, got, ..
        } => (into && t.token == input) || (!into && t.token == output && t.amount == got),
        Moves::Exact { .. } => exactly(log, t, into),
    }
}

/// Whether `t` is exactly what a Deposit, a Withdraw, a FeesCollected or a Take's output names (EVENTS.md 7.4).
fn exactly(log: &BookLog, t: &Transfer, into: bool) -> bool {
    match log.moves {
        Moves::Exact {
            token,
            party,
            amount,
            into: i,
        } => {
            i == into
                && t.token == token
                && t.amount == amount
                && party == if into { t.from } else { t.to }
        }
        Moves::Take { output, got, .. } => !into && t.token == output && t.amount == got,
        Moves::Nothing | Moves::Any | Moves::Market { .. } => false,
    }
}

/// The logs and Transfers of a run, and its deployment: what a Transfer's candidates are read from.
pub(crate) struct View<'a> {
    pub(crate) truth: &'a [Transfer],
    pub(crate) logs: &'a [BookLog],
    pub(crate) d: &'a Deployment,
}

impl View<'_> {
    /// The owner of `caller` when it is a registered clone.
    fn owner(&self, caller: Option<Address>) -> Option<Address> {
        caller.and_then(|c| self.d.clone_at(c)).map(|c| c.owner)
    }

    /// Whether `log` may move money with `o`: a registered clone's only with its owner (EVENTS.md 7.4).
    fn with_owner(&self, log: &BookLog, o: Address) -> bool {
        self.owner(log.caller).is_none_or(|owner| owner == o)
    }

    /// Another pull of `t` strictly between the positions `from` and `to` (EVENTS.md 7.4, "One pull per token"): a
    /// Transfer into the book of t's token, of a value above 0, from t's `from` or from `also`.
    fn another_pull(&self, t: &Transfer, (from, to): (u64, u64), also: Option<Address>) -> bool {
        (self.truth.iter()).any(|u| {
            u.tx == t.tx
                && u.inbound(self.d.book)
                && u.token == t.token
                && !u.amount.is_zero()
                && (u.from == t.from || Some(u.from) == also)
                && from < u.log_index
                && u.log_index < to
        })
    }

    /// `t`'s candidates (EVENTS.md 7.4, "The call that moved a Transfer"): none for a Transfer of value 0.
    pub(crate) fn candidates(&self, t: &Transfer) -> Vec<BookLog> {
        if t.amount.is_zero() {
            return Vec::new();
        }
        let into = t.inbound(self.d.book);
        let o = t.counterparty(self.d.book);
        let of_tx = || self.logs.iter().filter(|l| l.tx == t.tx);
        let b = of_tx()
            .filter(|l| l.log_index < t.log_index)
            .max_by_key(|l| l.log_index);
        let a = of_tx()
            .filter(|l| l.log_index > t.log_index)
            .min_by_key(|l| l.log_index);
        let movable = |l: &BookLog| self.with_owner(l, o) && can_move(l, t, into);
        let router = |l: &BookLog| self.d.is_router(l.caller);
        let clone = |l: &BookLog| self.owner(l.caller).is_some();
        if let Some(a) = a {
            let last_before_a = !(self.truth.iter()).any(|u| {
                u.tx == t.tx
                    && !u.amount.is_zero()
                    && t.log_index < u.log_index
                    && u.log_index < a.log_index
            });
            if last_before_a && self.with_owner(a, o) && exactly(a, t, into) {
                return vec![*a];
            }
        }
        let mut out = Vec::new();
        if let Some(b) = b.filter(|b| {
            (b.settle == Settle::Post || (b.deferrable() && !router(b)))
                && movable(b)
                && !(into && clone(b) && self.another_pull(t, (b.log_index, t.log_index), None))
        }) {
            out.push(*b);
        }
        if let Some(a) = a.filter(|a| {
            a.settle == Settle::Pre
                && movable(a)
                && !(into
                    && (clone(a) || router(a))
                    && self.another_pull(
                        t,
                        (t.log_index, a.log_index),
                        a.caller.filter(|_| router(a)),
                    ))
        }) {
            out.push(*a);
        }
        out
    }
}
