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

/// The truth of a transaction's swap: its router takes, its router calls, and the payers its takes counted as S5's
/// read (P3 of the takes).
pub(crate) struct SwapTruth<'a> {
    pub(crate) takes: Vec<&'a RouterTake>,
    pub(crate) calls: Vec<&'a RouterCall>,
    pub(crate) s5_payers: Vec<Address>,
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
                account: d.router,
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

/// One side's party of a swap row against the truth: the same, or none with `native` when the router was it.
fn party(
    row: Option<Address>,
    native: Option<bool>,
    truth: Option<Address>,
    router: Address,
) -> bool {
    match native {
        Some(true) => row.is_none() && truth == Some(router),
        _ => row.is_some() && row == truth,
    }
}

/// P3 of the swap rows: a determined side has `amountIn = charged` (`amountOut = received`), summed over the
/// transaction's router calls, and its true payer (recipient), null for native ETH (ALGORITHMS.md 10.1); but a payer
/// that a take counted as S5's read (above).
pub(crate) fn p3_swaps(
    rows: &[SwapRow],
    truth: &BTreeMap<String, SwapTruth<'_>>,
    d: &Deployment,
    out: &mut Findings,
) {
    for row in rows {
        let Some(t) = truth.get(&row.tx) else {
            out.failures.push(Failure {
                property: "P3",
                tx: None,
                why: format!("{row:?} is a swap of a transaction the run did not send"),
            });
            continue;
        };
        let charged: U256 = t.calls.iter().map(|c| c.charged).sum();
        let received: U256 = t.calls.iter().map(|c| c.received).sum();
        let payer = t.takes.iter().find_map(|k| k.in_from);
        let recipient = t.takes.iter().find_map(|k| k.out_to);
        let s5 = row.payer.is_some_and(|p| t.s5_payers.contains(&p));
        let pay_ok = row.amount_in.is_none_or(|amount| {
            amount == charged && (s5 || party(row.payer, row.native_in, payer, d.router))
        });
        let receive_ok = row.amount_out.is_none_or(|amount| {
            amount == received && party(row.recipient, row.native_out, recipient, d.router)
        });
        if !(pay_ok && receive_ok) {
            out.failures.push(Failure {
                property: "P3",
                tx: t.takes.first().map(|k| k.tx),
                why: format!(
                    "{row:?}: the router charged {charged} and delivered {received}, paid by {payer:?} to {recipient:?}"
                ),
            });
        }
    }
}
