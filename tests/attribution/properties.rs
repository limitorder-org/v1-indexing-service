//! The properties (VERIFICATION.md 2, "Properties") the service's rows must have against the truth: P1, every
//! attributed `broker_transfers` row belongs to its true caller; P2, every true external flow of a clone has a row for
//! that clone; P4, no batch has a `mismatch` outcome but S6's. Each failure names its transaction, which the run prints
//! with its seed.
//!
//! P3 checks the router takes' `takes` rows and the API's swap rows (ALGORITHMS.md 10.1) against the truth, but counts
//! and reports S5's case (VERIFICATION.md 2): a take whose input came from the router's account, read as paid by
//! whoever sent a plain transfer of its input token to the book in its window; and its swap row.
//!
//! P1 reads the rows against the truth and against EVENTS.md 7.4's candidates of each Transfer, which book_logs.rs
//! reads from the chain's own logs: an attributed row is its Transfer's true caller's, but for S8's case
//! (VERIFICATION.md 2), a plain transfer of the clone's owner's own tokens into the book whose only candidate is the
//! clone's call, which the logs cannot tell from the clone's pull; an unknown row is of its Transfer, and its clone and
//! another caller are both candidates of it; no row is of a Transfer of value 0 (EVENTS.md 7.3). S8 is counted and
//! reported, not failed, as P2 counts the clone's pull such a transfer took the place of inside the clone's settle. P4
//! counts a mismatch of a clone or the router and a token in a batch that holds a case counted of them as that case.

use alloy_primitives::{Address, U256};
use std::collections::{BTreeMap, BTreeSet};

use crate::book_logs::View;
use crate::chain::Deployment;
use crate::rows::{BrokerTransfer, Mismatch, RouterTakeRow, SwapRow};
use crate::truth::{RouterCall, RouterTake, Transfer};

/// The cases P1, P2 and P3 count instead of failing (above).
pub(crate) const S5: &str = "S5";
pub(crate) const S8: &str = "S8";

/// A property that does not hold for one row or Transfer.
#[derive(Debug)]
pub(crate) struct Failure {
    pub(crate) property: &'static str,
    /// The run's transaction, by its index; none for a row the truth holds no Transfer of.
    pub(crate) tx: Option<usize>,
    pub(crate) why: String,
}

/// A case P1, P2 or P3 counted instead of failing: its name (above), the account whose pair it can make mismatch (the
/// clone, or the router), the token and the block of its row, for P4; and for S5 the payer its row reads.
#[derive(Debug)]
pub(crate) struct Counted {
    pub(crate) case: &'static str,
    pub(crate) account: Address,
    pub(crate) token: Address,
    pub(crate) block: u64,
    pub(crate) payer: Option<Address>,
}

/// What the properties found: failures, and the cases they counted instead.
#[derive(Debug, Default)]
pub(crate) struct Findings {
    pub(crate) failures: Vec<Failure>,
    pub(crate) counted: Vec<Counted>,
}

/// Whether `row` is of `t`: the same token, amount, direction and owner (EVENTS.md 7.4, "Rows").
fn same_flow(row: &BrokerTransfer, t: &Transfer, book: Address) -> bool {
    row.token == t.token
        && row.amount == t.amount
        && row.inbound == t.inbound(book)
        && row.owner == t.counterparty(book)
}

/// P1. Sound: a row is of a registered clone of its owner; a row with `attributed = true` is a Transfer the book moved,
/// whose true caller is the row's clone, of the row's flow, but for S8 and for the pushes of S6; a row with `attributed = false` is of its Transfer, whose candidates are its clone's
/// call and another caller's; no row has a Transfer of value 0 (above).
pub(crate) fn p1(rows: &[BrokerTransfer], view: &View<'_>, out: &mut Findings) {
    let book = view.d.book;
    let by_position: BTreeMap<(u64, u64), &Transfer> = (view.truth.iter())
        .map(|t| ((t.block, t.log_index), t))
        .collect();
    for row in rows {
        let t = by_position.get(&(row.block, row.log_index)).copied();
        let mut fail = |why: String| {
            out.failures.push(Failure {
                property: "P1",
                tx: t.map(|t| t.tx),
                why,
            });
        };
        let Some(t) = t else {
            fail(format!("{row:?} names no Transfer the book moved"));
            continue;
        };
        if row.amount.is_zero() || t.amount.is_zero() {
            fail(format!(
                "{row:?} is a row of a Transfer of value 0, which is no book call's"
            ));
            continue;
        }
        if !same_flow(row, t, book) {
            fail(format!("{row:?} is not of its Transfer {t:?}"));
            continue;
        }
        if !view
            .d
            .clone_at(row.clone)
            .is_some_and(|c| c.owner == row.owner)
        {
            fail(format!(
                "{row:?} is a row of {:#x}, which is no registered clone of {:#x}",
                row.clone, row.owner
            ));
            continue;
        }
        // S6: a push of the fee-on-transfer token once its fee is on logs less than the book moved, so no rule can
        // read it as its call's (its row reconciles as S6's mismatch, P4)
        if t.s6 {
            continue;
        }
        let callers: BTreeSet<Option<Address>> =
            view.candidates(t).iter().map(|l| l.caller).collect();
        if !row.attributed {
            if !(callers.contains(&Some(row.clone)) && callers.len() > 1) {
                fail(format!(
                    "{row:?} is unknown, but its Transfer's candidates are those of {callers:?}: {t:?}"
                ));
            }
            continue;
        }
        if t.caller == Some(row.clone) {
            continue;
        }
        let only = callers.len() == 1 && callers.contains(&Some(row.clone));
        if t.caller.is_none() && row.inbound && only {
            out.counted.push(Counted {
                case: S8,
                account: row.clone,
                token: row.token,
                block: row.block,
                payer: None,
            });
        } else {
            fail(format!(
                "{row:?} is attributed, but the Transfer's true caller is {:?} and its candidates are those of \
                 {callers:?}: {t:?}",
                t.caller
            ));
        }
    }
}

/// P2. Nothing lost: a Transfer whose true caller is a clone of the deployment has a row for that clone, attributed or
/// not, but for S8's: the clone's pull, into the book, after a plain transfer of its owner's that came first inside its
/// settle (no book log between them) and took its row.
pub(crate) fn p2(rows: &[BrokerTransfer], view: &View<'_>, out: &mut Findings) {
    let (d, book) = (view.d, view.d.book);
    let rowed: BTreeSet<(u64, u64, Address)> = rows
        .iter()
        .map(|r| (r.block, r.log_index, r.clone))
        .collect();
    for u in view.truth {
        let Some(clone) = u.caller.filter(|c| d.clone_at(*c).is_some() && !u.s6) else {
            continue;
        };
        if rowed.contains(&(u.block, u.log_index, clone)) {
            continue;
        }
        let taken = u.inbound(book)
            && (view.truth.iter()).any(|t| {
                t.tx == u.tx
                    && t.caller.is_none()
                    && t.inbound(book)
                    && t.from == u.from
                    && t.token == u.token
                    && t.log_index < u.log_index
                    && rowed.contains(&(t.block, t.log_index, clone))
                    && !(view.logs.iter()).any(|l| {
                        l.tx == u.tx && t.log_index < l.log_index && l.log_index < u.log_index
                    })
            });
        if taken {
            out.counted.push(Counted {
                case: S8,
                account: clone,
                token: u.token,
                block: u.block,
                payer: None,
            });
        } else {
            out.failures.push(Failure {
                property: "P2",
                tx: Some(u.tx),
                why: format!("clone {clone:#x} moved {u:?}, and no row of it has it"),
            });
        }
    }
}

/// P4's view of the run: the block whose transaction turned the fee-on-transfer token's fee on, and the clone's
/// withdrawal of that token alone after it, which must show S6's mismatch.
pub(crate) struct FeeToken {
    pub(crate) on: u64,
    pub(crate) withdrawal: (Address, u64),
}

/// P4. Reconciled: no `account_mismatches` row but on the fee-on-transfer token's pairs in a batch after its fee went
/// on (S6), and one there for the clone's withdrawal of that token after the fee is on. A mismatch of a clone and a token
/// in a batch that holds a case P1 counted of them is that case's.
pub(crate) fn p4(mismatches: &[Mismatch], fee: &FeeToken, d: &Deployment, out: &mut Findings) {
    let fee_token = d.token("FEE");
    for m in mismatches {
        let s6 = m.token == fee_token && m.from > fee.on;
        let counted = (out.counted.iter()).any(|c| {
            c.account == m.account && c.token == m.token && (m.from..=m.to).contains(&c.block)
        });
        if !s6 && !counted {
            out.failures.push(Failure {
                property: "P4",
                tx: None,
                why: format!("{m:?}: a mismatch S6 does not explain"),
            });
        }
    }
    let (clone, block) = fee.withdrawal;
    let shown = (mismatches.iter())
        .any(|m| m.account == clone && m.token == fee_token && (m.from..=m.to).contains(&block));
    if !shown {
        out.failures.push(Failure {
            property: "P4",
            tx: None,
            why: format!("clone {clone:#x}'s withdrawal of the fee-on-transfer token at block {block} shows no mismatch: S6 hidden"),
        });
    }
}

/// The truth of a transaction's swaps: the takes and the calls of the routers that log no event, with the payers those takes
/// counted as S5's read (P3 of the takes); and the trades through the router that logs one, in order, with what that router
/// held in the book before and after them.
pub(crate) struct SwapTruth<'a> {
    pub(crate) takes: Vec<&'a RouterTake>,
    pub(crate) calls: Vec<&'a RouterCall>,
    pub(crate) s5_payers: Vec<Address>,
    pub(crate) trades: Vec<&'a RouterCall>,
    pub(crate) account: Option<[BTreeMap<Address, U256>; 2]>,
}

/// P3 of the takes: a router take with `flows_known = true` has the true `in_from` and `out_to` (EVENTS.md 7.3), but
/// for S5's case, which is counted (above).
pub(crate) fn p3_takes(
    rows: &[RouterTakeRow],
    (truth, transfers): (&[RouterTake], &[Transfer]),
    d: &Deployment,
    out: &mut Findings,
) {
    let by_position: BTreeMap<(u64, u64), &RouterTake> =
        truth.iter().map(|t| ((t.block, t.log_index), t)).collect();
    for row in rows {
        let Some(t) = by_position.get(&(row.block, row.log_index)) else {
            out.failures.push(Failure {
                property: "P3",
                tx: None,
                why: format!("{row:?} is a router take the chain did not make"),
            });
            continue;
        };
        if !row.flows_known || (row.in_from == t.in_from && row.out_to == t.out_to) {
            continue;
        }
        // S5: the take's input came from the router's account, and the row reads as its payer the sender of a plain
        // transfer of the take's input token of value `paid` into the book in the take's window (after the book log
        // before it), its output read right
        let plain = row.in_from.and_then(|y| {
            (transfers.iter()).find(|u| {
                u.tx == t.tx
                    && u.caller.is_none()
                    && u.from == y
                    && u.inbound(d.book)
                    && u.token == t.input
                    && u.amount == t.paid
                    && t.after.is_none_or(|after| after < u.log_index)
                    && u.log_index < t.log_index
            })
        });
        match plain {
            Some(u) if t.in_from.is_none() && row.out_to == t.out_to => out.counted.push(Counted {
                case: S5,
                account: t.router,
                token: u.token,
                block: row.block,
                payer: Some(u.from),
            }),
            _ => out.failures.push(Failure {
                property: "P3",
                tx: Some(t.tx),
                why: format!("{row:?} has flows_known, but the take's true flows are {t:?}"),
            }),
        }
    }
}

/// One side's party of a swap row against the truth: the same, or none with `native` when a router was it.
fn party(
    row: Option<Address>,
    native: Option<bool>,
    truth: Option<Address>,
    d: &Deployment,
) -> bool {
    match native {
        Some(true) => row.is_none() && d.is_router(truth),
        _ => row.is_some() && row == truth,
    }
}

/// P3 of the swap rows: each transaction's calls of the routers that log no event are one row, and each trade through the
/// router that logs one a row of its caller's, with its channel; a call that moved nothing is none (EVENTS.md 7.3). A row
/// says what stayed with the router exactly when it has an event and its takes' flows are known.
pub(crate) fn p3_swaps(
    rows: &[SwapRow],
    truth: &BTreeMap<String, SwapTruth<'_>>,
    d: &Deployment,
    out: &mut Findings,
) {
    let mut fail = |tx: Option<usize>, why: String| {
        out.failures.push(Failure {
            property: "P3",
            tx,
            why,
        });
    };
    let with_event = |row: &SwapRow| row.by_executor || row.routers.contains(&d.event_router);
    if let Some(row) = rows.iter().find(|row| !truth.contains_key(&row.tx)) {
        fail(
            None,
            format!("{row:?} is a swap of a transaction the run did not send"),
        );
    }
    for (tx, t) in truth {
        let mut rows: Vec<&SwapRow> = rows.iter().filter(|row| row.tx == *tx).collect();
        rows.sort_by_key(|row| row.log_index);
        let (by_event, others): (Vec<_>, Vec<_>) = rows.into_iter().partition(|r| with_event(r));
        let moved = |calls: &[&RouterCall]| calls.iter().filter(|c| !c.charged.is_zero()).count();
        let index = t.takes.first().map(|k| k.tx);
        if others.len() != moved(&t.calls).min(1) {
            fail(index, format!("{others:?} for the calls {:?}", t.calls));
        }
        let says = |row: &&SwapRow| row.kept.is_some() == (with_event(row) && row.takes_known);
        for row in others.iter().chain(&by_event).filter(|row| !says(row)) {
            fail(index, format!("{row:?}: what stayed with the router"));
        }
        if let Some(why) = t.account.as_ref().and_then(|held| stayed(&by_event, held)) {
            fail(None, why);
        }
        for row in others {
            if let Err(why) = without_event(row, t, d) {
                fail(index, why);
            }
        }
        let trades: Vec<&&RouterCall> = t.trades.iter().filter(|c| !c.charged.is_zero()).collect();
        if by_event.len() != trades.len() {
            fail(None, format!("{by_event:?} for the trades {trades:?}"));
        }
        for (row, call) in by_event.into_iter().zip(trades) {
            if !is_the_trade(row, call) {
                fail(None, format!("{row:?} for the trade {call:?}"));
            }
        }
    }
}

/// What is wrong with the `kept` of a transaction's trades with an event: the router's account in the book, which held the
/// first of `held` before them, holds the second after, unless one of them does not say what stayed.
fn stayed(rows: &[&SwapRow], [before, after]: &[BTreeMap<Address, U256>; 2]) -> Option<String> {
    let mut account = before.clone();
    for row in rows {
        let kept = row.kept?;
        if !kept.is_zero() {
            *account
                .entry(row.token_out.unwrap_or_default())
                .or_default() += kept;
        }
    }
    (account != *after).then(|| {
        format!("{rows:?}: the router's account held {before:?} before them, and {after:?} after")
    })
}

/// `row` against the calls of the routers that log no event: a determined side has `amountIn = charged` (`amountOut =
/// received`), summed over them, and its true payer (recipient), null for native ETH (ALGORITHMS.md 10.1); but a payer that
/// a take counted as S5's read (above).
fn without_event(row: &SwapRow, t: &SwapTruth<'_>, d: &Deployment) -> Result<(), String> {
    let charged: U256 = t.calls.iter().map(|c| c.charged).sum();
    let received: U256 = t.calls.iter().map(|c| c.received).sum();
    let payer = t.takes.iter().find_map(|k| k.in_from);
    let recipient = t.takes.iter().find_map(|k| k.out_to);
    let s5 = row.payer.is_some_and(|p| t.s5_payers.contains(&p));
    let pay_ok = row.amount_in.is_none_or(|amount| {
        amount == charged && (s5 || party(row.payer, row.native_in, payer, d))
    });
    let receive_ok = row.amount_out.is_none_or(|amount| {
        amount == received && party(row.recipient, row.native_out, recipient, d)
    });
    (pay_ok && receive_ok).then_some(()).ok_or_else(|| {
        format!(
            "{row:?}: the routers charged {charged} and delivered {received}, paid by {payer:?} to {recipient:?}"
        )
    })
}

/// `row` is the trade `call` through the router that logs an event: its caller's, with its channel; its pay side, when it is
/// determined, what the call charged, paid by the caller, and its receive side what the call's recipient received, in native ETH
/// when the call says so.
fn is_the_trade(row: &SwapRow, call: &RouterCall) -> bool {
    let Some(trade) = &call.trade else {
        return false;
    };
    let paid = (Some(call.charged), Some(call.caller), Some(trade.native_in));
    let given = (
        Some(call.received),
        Some(trade.recipient),
        Some(trade.native_out),
    );
    let pay = (row.amount_in, row.payer, row.native_in);
    let receive = (row.amount_out, row.recipient, row.native_out);
    (row.sender, row.channel) == (call.caller, trade.channel)
        && (pay == paid || pay == (None, None, None))
        && (receive == given || receive == (None, None, None))
}
