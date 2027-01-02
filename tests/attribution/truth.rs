//! The truth (VERIFICATION.md 2, "Truth"): who moved each Transfer into or out of the book, read from the local chain's
//! call trees (`debug_traceTransaction` with the call tracer and its logs), never from the reducer. A Transfer is a book
//! call's own when the token call that logged it was made by that call of the book itself (a pull or a push of the
//! book; the book's extension runs in it by DELEGATECALL) or by the pay callback the book called on that call's caller;
//! its money is that call's caller's. A Transfer that other code made while a book call ran, deeper in its subtree (a
//! token's hook, a recipient's), is no book call's, as a plain transfer is not: it has no caller.
//!
//! The tree's logs are put in the order the chain logged them (a frame's logs before and between its calls, by their
//! `position`; a reverted frame's logs dropped with it) and matched one for one with the receipt's, which fails the run
//! when they differ: the receipt gives each its block and log index.
//!
//! The same trees show what the contract assumptions of VERIFICATION.md 1 say of each transaction: A4, no book call
//! made inside another runs, but in a flash's callback; A5, no pull of the fee-on-transfer token once its fee is on;
//! A8, a clone's book calls move money with its owner alone, and never to the clone itself; A12, a trade through the router
//! that logs events logs one, which names its caller and, a `TradedOnBook`, holds the call's `dest`.

use alloy_primitives::{Address, B256, U256, keccak256};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

use crate::book_logs::{self, BookLog, Moves};
use crate::chain::Deployment;
use crate::pairs::{self, PairLog};
use crate::support::anvil::quantity;

/// A FlipStrategy's `Flipped`'s topic 0 (EVENTS.md 3.5).
const FLIPPED: B256 =
    alloy_primitives::b256!("0ec7138e88e68ca5b520eee64b1a9486e8ba2e0fd025abdb339d15070783429a");
/// `Transfer(address,address,uint256)`'s topic 0.
const TRANSFER: B256 =
    alloy_primitives::b256!("ddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef");
/// The book's `flash`, whose callback may call the book (A3).
const FLASH: &str = "flash(address,uint256,bytes)";
/// The book's read of a position.
const ORDER_OF: &str = "orderOf(uint256,uint32)";

/// A Transfer into or out of the book, and the caller of the book call that moved it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Transfer {
    /// The run's transaction it is in, by its index.
    pub(crate) tx: usize,
    pub(crate) block: u64,
    pub(crate) log_index: u64,
    pub(crate) token: Address,
    pub(crate) from: Address,
    pub(crate) to: Address,
    pub(crate) amount: U256,
    /// The caller of the book call it is the own Transfer of; none for a plain transfer.
    pub(crate) caller: Option<Address>,
    /// That book call, by its frame's index in the transaction's call tree.
    pub(crate) frame: Option<usize>,
    /// Made by the pay callback the book called on that call's caller, not by the book itself.
    pub(crate) callback: bool,
    /// A push of the fee-on-transfer token once its fee is on: its two Transfers log the fee and the rest, not the
    /// amount the book moved (A5, S6).
    pub(crate) s6: bool,
}

impl Transfer {
    /// Into the book (a deposit for a clone) or out of it.
    pub(crate) fn inbound(&self, book: Address) -> bool {
        self.to == book
    }

    /// The other side than the book.
    pub(crate) fn counterparty(&self, book: Address) -> Address {
        if self.inbound(book) {
            self.from
        } else {
            self.to
        }
    }
}

/// An assumption of VERIFICATION.md 1 a transaction breaks.
#[derive(Debug)]
pub(crate) struct Broken {
    pub(crate) assumption: &'static str,
    pub(crate) tx: usize,
    pub(crate) why: String,
}

fn address(value: &Value) -> Address {
    value.as_str().unwrap().parse().unwrap()
}

fn topic_word(topic: &Value) -> U256 {
    topic.as_str().unwrap().parse().unwrap()
}

fn topic_address(topic: &Value) -> Address {
    let word: B256 = topic.as_str().unwrap().parse().unwrap();
    Address::from_slice(&word[12..])
}

/// A frame of a call tree is a call of the book: a CALL to its address.
fn book_call(frame: &Value, book: Address) -> bool {
    frame["type"] == "CALL" && frame.get("to").is_some_and(|to| address(to) == book)
}

/// A log of a call tree, in the chain's order: the book call it is the own Transfer of and the book call that logged
/// it, each by its frame's index in the tree, if any, and the strategy whose call it ran in, if one's, with that call's
/// frame's index.
struct Logged {
    log: Value,
    own: Option<(usize, Address, bool)>,
    logged_by: Option<usize>,
    under: Option<(usize, Address)>,
}

/// What the book answered a strategy that read a position (`orderOf`): the version and the position asked for, and the
/// order there, its tick, side and maker and what it has open.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct OrderRead {
    pub(crate) version: u16,
    pub(crate) pos: u32,
    pub(crate) tick: u32,
    pub(crate) bid: bool,
    pub(crate) maker: Address,
    pub(crate) open: U256,
}

impl OrderRead {
    /// The read that `frame`, a call of the book, makes, when it is one.
    fn of(frame: &Value) -> Option<OrderRead> {
        let bytes = |field: &str| alloy_primitives::hex::decode(frame[field].as_str()?).ok();
        let (input, output) = (bytes("input")?, bytes("output")?);
        let asked = input.strip_prefix(&keccak256(ORDER_OF)[..4])?;
        let word = |of: &[u8], i: usize| U256::from_be_slice(&of[32 * i..32 * (i + 1)]);
        Some(OrderRead {
            // a config word's version, bits 208-223 (OLO_INDEXING 1.1)
            version: ((word(asked, 0) >> 208_usize) & U256::from(u16::MAX)).to(),
            pos: word(asked, 1).to(),
            tick: word(&output, 0).to(),
            bid: !word(&output, 3).is_zero(),
            maker: Address::from_word(word(&output, 4).into()),
            open: word(&output, 1),
        })
    }
}

/// A CALL frame (a DELEGATECALL runs in its caller's): its index in the tree, its target, its caller, and whether it is
/// a call of the book.
#[derive(Clone, Copy)]
struct Context {
    id: usize,
    to: Address,
    from: Address,
    book: bool,
}

/// The book call (its frame's index and its caller) a log of the frame `contexts` ends with is the own Transfer of:
/// the frame's caller is that book call itself (a pull or a push of the book), or the pay callback the book called on
/// its own caller (the clone's, the router's, a wallet's). A log any other code made, deeper in a book call's subtree
/// (a token's hook, a recipient's), is no book call's.
fn own_call(contexts: &[Context]) -> Option<(usize, Address, bool)> {
    let n = contexts.len();
    let parent = contexts.get(n.checked_sub(2)?)?;
    if parent.book {
        return Some((parent.id, parent.from, false));
    }
    let grandparent = contexts.get(n.checked_sub(3)?)?;
    (grandparent.book && parent.to == grandparent.from).then_some((
        grandparent.id,
        grandparent.from,
        true,
    ))
}

/// A walk of a call tree: the frames seen, the CALL frames above the current one, the logs in the chain's order, the
/// strategies called, and what each call of a strategy read of the book, by its frame's index, in order.
struct Walk<'a> {
    d: &'a Deployment,
    frames: usize,
    contexts: Vec<Context>,
    out: Vec<Logged>,
    called: BTreeSet<Address>,
    reads: BTreeMap<usize, Vec<OrderRead>>,
}

/// The logs of `frame`'s subtree in the order the chain logged them: a log's `position` is the number of the frame's
/// calls made before it. A reverted frame's logs, and its calls', are not the chain's.
fn ordered(frame: &Value, walk: &mut Walk<'_>) {
    walk.frames += 1;
    if frame.get("error").is_some() {
        return;
    }
    let own = frame["type"] != "DELEGATECALL" && frame["type"] != "CALLCODE";
    if own {
        walk.contexts.push(Context {
            id: walk.frames,
            to: frame.get("to").map_or(Address::ZERO, address),
            from: address(&frame["from"]),
            book: book_call(frame, walk.d.book),
        });
    }
    let strategy = (walk.contexts.iter().rev())
        .map(|c| (c.id, c.to))
        .find(|(_, to)| walk.d.is_strategy(*to));
    walk.called.extend(strategy.map(|(_, strategy)| strategy));
    if let Some((call, strategy)) = strategy
        && frame["type"] == "STATICCALL"
        && address(&frame["from"]) == strategy
        && address(&frame["to"]) == walk.d.book
        && let Some(read) = OrderRead::of(frame)
    {
        walk.reads.entry(call).or_default().push(read);
    }
    let call = own_call(&walk.contexts);
    let logged_by = walk.contexts.last().filter(|c| c.book).map(|c| c.id);
    let none = Vec::new();
    let calls = frame["calls"].as_array().unwrap_or(&none);
    let mut logs = frame["logs"].as_array().unwrap_or(&none).iter().peekable();
    let position =
        |log: &Value| usize::try_from(quantity(log["position"].as_str().unwrap())).unwrap();
    for (i, child) in calls.iter().enumerate() {
        while let Some(log) = logs.next_if(|log| position(log) <= i) {
            walk.out.push(Logged {
                log: log.clone(),
                own: call,
                logged_by,
                under: strategy,
            });
        }
        ordered(child, walk);
    }
    walk.out.extend(logs.map(|log| Logged {
        log: log.clone(),
        own: call,
        logged_by,
        under: strategy,
    }));
    if own {
        walk.contexts.pop();
    }
}

/// A call of the router that did not revert: who called it, and what it returned (`charged`, `received`).
#[derive(Clone, Debug)]
pub(crate) struct RouterCall {
    pub(crate) caller: Address,
    pub(crate) charged: U256,
    pub(crate) received: U256,
    /// What a trade through the router that logs events says of itself; none of a call of an earlier router.
    pub(crate) trade: Option<Trade>,
}

/// A trade as the words of its call say it (v1-periphery docs/OLO_ROUTER.md, "The entry").
#[derive(Clone, Debug)]
pub(crate) struct Trade {
    pub(crate) recipient: Address,
    pub(crate) channel: u64,
    pub(crate) native_in: bool,
    pub(crate) native_out: bool,
}

impl Trade {
    /// The trade that the call `frame` of `caller`'s makes: `dest`, its second word, has the recipient (0: the sender) at
    /// 0-159, the channel at 224-247 and whether the output is paid in native ETH at 255.
    fn of(frame: &Value, caller: Address) -> Trade {
        let input = alloy_primitives::hex::decode(frame["input"].as_str().unwrap()).unwrap();
        let dest = U256::from_be_slice(&input[36..68]);
        let recipient = Address::from_slice(&input[48..68]);
        Trade {
            recipient: if recipient.is_zero() {
                caller
            } else {
                recipient
            },
            channel: ((dest >> 224_usize) & U256::from(0xff_ffff_u32)).to(),
            native_in: frame["value"].as_str().is_some_and(|value| value != "0x0"),
            native_out: dest.bit(255),
        }
    }
}

/// A12 of the call `frame` of the router that logs events: it logged one event, which names its caller and, a `TradedOnBook`,
/// holds `dest`, the call's second word, as it is.
fn one_event(frame: &Value) -> bool {
    let [on_book, traded] = [
        "TradedOnBook(address,uint256)",
        "Traded(address,address,address,address,uint256,uint256,uint256,bytes)",
    ]
    .map(|event| json!(keccak256(event)));
    let is_one = |log: &&Value| [&on_book, &traded].contains(&&log["topics"][0]);
    let logs = frame["logs"].as_array().into_iter().flatten();
    let logged: Vec<&Value> = logs.filter(is_one).collect();
    let [event] = logged[..] else {
        return false;
    };
    // a word of a call begins after its selector and those before it, 64 hex digits each
    let dest = &frame["input"].as_str().unwrap()[2 + 8 + 64..2 + 8 + 2 * 64];
    let same_dest = event["data"].as_str().unwrap()[2..] == *dest;
    topic_address(&event["topics"][1]) == address(&frame["from"])
        && (event["topics"][0] == traded || same_dest)
}

/// The routers' calls in `frame`'s subtree that did not revert, with their returns, in the order they ended.
fn router_calls(frame: &Value, d: &Deployment, read: &mut Read, tx: usize) {
    if frame.get("error").is_some() {
        return;
    }
    for call in frame["calls"].as_array().into_iter().flatten() {
        router_calls(call, d, read, tx);
    }
    let to_router = frame["type"] == "CALL" && d.is_router(frame.get("to").map(address));
    if to_router {
        let output = alloy_primitives::hex::decode(frame["output"].as_str().unwrap_or("0x"))
            .unwrap_or_default();
        // a router's pay callback and `pull`, which the book and an executor call, answer nothing
        if output.len() >= 64 {
            let caller = address(&frame["from"]);
            let logs_events = address(&frame["to"]) == d.event_router;
            if logs_events && !one_event(frame) {
                read.broken.push(Broken {
                    assumption: "A12",
                    tx,
                    why: format!(
                        "a trade of {caller:#x} logged not one event of its own, with its own dest: {}",
                        frame["logs"]
                    ),
                });
            }
            read.routers.push(RouterCall {
                caller,
                charged: U256::from_be_slice(&output[..32]),
                received: U256::from_be_slice(&output[32..64]),
                trade: logs_events.then(|| Trade::of(frame, caller)),
            });
        }
    }
}

/// A4 over `frame`'s subtree: a book call made while another runs (`outer`: whether that one is a `flash`) reverted,
/// unless the other is a flash, whose callback may call the book.
fn locked(frame: &Value, book: Address, outer: Option<bool>, tx: usize, out: &mut Vec<Broken>) {
    let is_book = book_call(frame, book);
    if is_book && outer == Some(false) && frame.get("error").is_none() {
        out.push(Broken {
            assumption: "A4",
            tx,
            why: format!(
                "a book call ran inside another book call: {}",
                frame["input"]
            ),
        });
    }
    let outer = if is_book {
        let input = frame["input"].as_str().unwrap_or_default();
        let flash = format!(
            "0x{}",
            alloy_primitives::hex::encode(&keccak256(FLASH)[..4])
        );
        Some(input.starts_with(&flash))
    } else {
        outer
    };
    for call in frame["calls"].as_array().into_iter().flatten() {
        locked(call, book, outer, tx, out);
    }
}

/// The run's transaction `tx`: its receipt and call tree. `fee_on`: whether the fee-on-transfer token's fee was on.
pub(crate) struct Mined<'a> {
    pub(crate) tx: usize,
    pub(crate) receipt: &'a Value,
    pub(crate) trace: &'a Value,
    pub(crate) fee_on: bool,
}

/// A router take (a `Take` whose taker is a router) and its true flows: the payer of its own Transfer into the book,
/// and the recipient of its own Transfer out of it, each none when it moved none (EVENTS.md 7.3); with its input token
/// and `paid` from its log, and the position of the book log before it, after which its window starts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RouterTake {
    pub(crate) tx: usize,
    pub(crate) block: u64,
    pub(crate) log_index: u64,
    pub(crate) router: Address,
    pub(crate) in_from: Option<Address>,
    pub(crate) out_to: Option<Address>,
    pub(crate) input: Address,
    pub(crate) paid: U256,
    pub(crate) after: Option<u64>,
}

/// A flip a strategy logged (`Flipped`): where it stands, the strategy, the pair's id, and of the leg's word its side (bit
/// 26), its amount (27-138), its version (208-223) and the version its fills were in (224-239).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Flip {
    /// The run's transaction it is in, by its index.
    pub(crate) tx: usize,
    pub(crate) block: u64,
    pub(crate) log_index: u64,
    pub(crate) strategy: Address,
    pub(crate) pair: u32,
    pub(crate) bid: bool,
    pub(crate) amount: U256,
    pub(crate) version: u16,
    pub(crate) from_version: u16,
    /// What its call read of the book, in order.
    pub(crate) reads: Vec<OrderRead>,
}

/// What the chain says of a mined transaction: its book Transfers with their true callers, its book logs, its router
/// takes, its router calls, its strategies' flips and pairs, the book logs a strategy's call made, the strategies it
/// called, and the assumptions it breaks; nothing of a transaction that reverted.
#[derive(Default)]
pub(crate) struct Read {
    pub(crate) transfers: Vec<Transfer>,
    pub(crate) book_logs: Vec<BookLog>,
    pub(crate) takes: Vec<RouterTake>,
    pub(crate) routers: Vec<RouterCall>,
    pub(crate) flips: Vec<Flip>,
    pub(crate) pairs: Vec<PairLog>,
    /// Each book log a strategy's call made, by its block and log index, with that strategy.
    pub(crate) under: Vec<((u64, u64), Address)>,
    pub(crate) called: BTreeSet<Address>,
    pub(crate) broken: Vec<Broken>,
}

/// The walk of a mined transaction's call tree, its logs matched one for one with the receipt's.
fn logged<'a>(mined: &Mined<'_>, d: &'a Deployment) -> Walk<'a> {
    let mut walk = Walk {
        d,
        frames: 0,
        contexts: Vec::new(),
        out: Vec::new(),
        called: BTreeSet::new(),
        reads: BTreeMap::new(),
    };
    ordered(mined.trace, &mut walk);
    let receipt_logs = mined.receipt["logs"].as_array().unwrap();
    assert_eq!(
        walk.out.len(),
        receipt_logs.len(),
        "transaction {}: the call tree's logs are not the receipt's",
        mined.tx
    );
    for (l, r) in walk.out.iter().zip(receipt_logs) {
        for field in ["address", "topics", "data"] {
            let (ours, chain) = (&l.log[field], &r[field]);
            assert!(
                ours.to_string().eq_ignore_ascii_case(&chain.to_string()),
                "transaction {}: log {field} {ours} in the call tree, {chain} in the receipt",
                mined.tx
            );
        }
    }
    walk
}

/// What the chain says of a mined transaction (above).
pub(crate) fn read(mined: &Mined<'_>, d: &Deployment) -> Read {
    let mut read = Read::default();
    if mined.receipt["status"] != "0x1" {
        return read;
    }
    locked(mined.trace, d.book, None, mined.tx, &mut read.broken);
    router_calls(mined.trace, d, &mut read, mined.tx);
    let Walk {
        out: logged,
        called,
        reads,
        ..
    } = logged(mined, d);
    read.called = called;
    let receipt_logs = mined.receipt["logs"].as_array().unwrap();
    let mut frames = Vec::new();
    for (l, r) in logged.iter().zip(receipt_logs) {
        let topics = r["topics"].as_array().unwrap();
        let topic = |i: usize| topics[i].as_str().unwrap().parse::<B256>().unwrap();
        let data = r["data"].as_str().unwrap();
        let block = quantity(r["blockNumber"].as_str().unwrap());
        let log_index = quantity(r["logIndex"].as_str().unwrap());
        let emitter = address(&r["address"]);
        if d.is_strategy(emitter) {
            let reads = l.under.and_then(|(call, _)| reads.get(&call));
            let reads = reads.map_or(&[][..], |reads| reads);
            strategy_log(&mut read, (mined.tx, block, log_index), (emitter, reads), r);
            continue;
        }
        if emitter == d.book {
            let log = book_logs::decode(r, d, mined.tx);
            (read.under).extend(l.under.map(|(_, s)| ((block, log_index), s)));
            if let (Moves::Take { input, paid, .. }, Some(router)) =
                (log.moves, log.caller.filter(|c| d.is_router(Some(*c))))
            {
                frames.push(TakeFrame {
                    frame: l.logged_by,
                    router,
                    block,
                    log_index,
                    input,
                    paid,
                    after: read.book_logs.last().map(|l| l.log_index),
                });
            }
            read.book_logs.push(log);
            continue;
        }
        if topics.len() != 3 || topic(0) != TRANSFER || data.len() != 66 {
            continue;
        }
        let (from, to) = (topic_address(&topics[1]), topic_address(&topics[2]));
        if from != d.book && to != d.book {
            continue;
        }
        let token = address(&r["address"]);
        let t = Transfer {
            tx: mined.tx,
            block,
            log_index,
            token,
            from,
            to,
            amount: data.parse().unwrap(),
            caller: l.own.map(|(_, caller, _)| caller),
            frame: l.own.map(|(frame, _, _)| frame),
            callback: l.own.is_some_and(|(_, _, callback)| callback),
            s6: mined.fee_on && token == d.token("FEE") && to != d.book,
        };
        assumptions(&t, d, mined.fee_on, &mut read.broken);
        read.transfers.push(t);
    }
    for frame in frames {
        let take = router_take(&mut read, d, frame, mined.tx);
        read.takes.push(take);
    }
    read
}

/// A router take's log, and the book call that logged it, by its frame's index in the call tree.
struct TakeFrame {
    frame: Option<usize>,
    router: Address,
    block: u64,
    log_index: u64,
    input: Address,
    paid: U256,
    /// The log index of the book log before it.
    after: Option<u64>,
}

/// A strategy's log at `(tx, block, log_index)`, its `PairSet` or its `Flipped`, in a call that made `reads`.
fn strategy_log(
    read: &mut Read,
    (tx, block, log_index): (usize, u64, u64),
    (strategy, reads): (Address, &[OrderRead]),
    log: &Value,
) {
    let topics = log["topics"].as_array().unwrap();
    let topic: B256 = topics[0].as_str().unwrap().parse().unwrap();
    let data = || log["data"].as_str().unwrap().parse::<U256>().unwrap();
    if topic == pairs::PAIR_SET {
        let pair_id = topic_word(&topics[1]).to::<u32>();
        (read.pairs).push(PairLog::of(
            (tx, block, log_index),
            strategy,
            pair_id,
            data(),
        ));
    } else if topic == FLIPPED {
        let leg = data();
        let field =
            |at: usize, bits: usize| (leg >> at) & ((U256::from(1_u8) << bits) - U256::from(1_u8));
        read.flips.push(Flip {
            tx,
            block,
            log_index,
            strategy,
            pair: topic_word(&topics[2]).to::<u32>(),
            bid: leg.bit(26),
            amount: field(27, 112),
            version: field(208, 16).to(),
            from_version: field(224, 16).to(),
            reads: reads.to_vec(),
        });
    }
}

/// A router take's true flows: its own Transfers, the one into the book and the one out of it; and A7 of them: it
/// pulls at most once, from a caller of a router or its router itself (for native ETH in), and pushes at most once.
fn router_take(read: &mut Read, d: &Deployment, take: TakeFrame, tx: usize) -> RouterTake {
    let TakeFrame {
        frame,
        router,
        block,
        log_index,
        input,
        paid,
        after,
    } = take;
    // the fee-on-transfer token's own Transfer of its fee is the token's, not the take's (S6)
    let fee_leg = |t: &Transfer| t.s6 && t.counterparty(d.book) == d.actor("D");
    let own: Vec<&Transfer> = (read.transfers.iter())
        .filter(|t| frame.is_some() && t.frame == frame && !fee_leg(t))
        .collect();
    let (pulls, pushes): (Vec<&&Transfer>, Vec<&&Transfer>) =
        own.iter().partition(|t| t.inbound(d.book));
    let take = RouterTake {
        tx,
        block,
        log_index,
        router,
        in_from: pulls.first().map(|t| t.from),
        out_to: pushes.first().map(|t| t.to),
        input,
        paid,
        after,
    };
    let payers: Vec<Address> = (read.routers.iter().map(|r| r.caller))
        .chain([router])
        .collect();
    let wrong_payer = take.in_from.is_some_and(|from| !payers.contains(&from));
    if pulls.len() > 1 || pushes.len() > 1 || wrong_payer {
        read.broken.push(Broken {
            assumption: "A7",
            tx,
            why: format!(
                "a router take pulled {} times and pushed {} times, its payer one of {payers:?}: {take:?}",
                pulls.len(),
                pushes.len()
            ),
        });
    }
    take
}

/// A5 and A8 of one Transfer.
fn assumptions(t: &Transfer, d: &Deployment, fee_on: bool, broken: &mut Vec<Broken>) {
    if fee_on && t.caller.is_some() && t.inbound(d.book) && t.token == d.token("FEE") {
        broken.push(Broken {
            assumption: "A5",
            tx: t.tx,
            why: format!(
                "a book call pulled the fee-on-transfer token while its fee was on: {t:?}"
            ),
        });
    }
    if let Some(clone) = t.caller.and_then(|c| d.clone_at(c))
        && t.counterparty(d.book) != clone.owner
        && !(t.s6 && t.counterparty(d.book) == d.actor("D"))
    {
        broken.push(Broken {
            assumption: "A8",
            tx: t.tx,
            why: format!(
                "clone {:#x} moved money with another than its owner: {t:?}",
                clone.clone
            ),
        });
    }
}
