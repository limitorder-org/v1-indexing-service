//! The account reconciliation of a batch (SYNC.md 5.4): for every checked pair, `A1 − A0 = G + X` exactly, from the
//! balance reads (5.1) and the flows the core computed as it applied the batch. It changes no state: a mismatch is an
//! `account_mismatches` row, a warning log and a metric.
//!
//! The checked accounts are the registered clones (with the Broker source) and the router (with the Router source). A
//! pair is checked when the batch touched it, its previous read is current (`read_block ≥ touched_block` before the
//! batch: `A0`) and the batch read it (`A1`). One outcome each, decided in this order: unread, unexpected, unknown,
//! then the equation.

use alloy_primitives::{Address, U256, U512};
use olobook_core::state::types::Account;
use olobook_core::state::{BalanceRead, DeploymentState, Flow, Flows};
use std::collections::{BTreeMap, BTreeSet};

use super::balances::Pair;
use crate::store::rows::history::MismatchRow;

/// A checked pair's outcome, the label of `olobook_reconcile_total{outcome}` (SYNC.md 9).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// The equation holds.
    Ok,
    /// It does not: a row, a warning and an alert.
    Mismatch,
    /// `A0` or `A1` is unknown.
    SkippedUnread,
    /// `X` is not determined: the residual is logged.
    SkippedUnknown,
    /// A call the table of SYNC.md 5.4 does not cover.
    SkippedUnexpected,
}

impl Outcome {
    /// The metric's label.
    pub fn label(self) -> &'static str {
        match self {
            Outcome::Ok => "ok",
            Outcome::Mismatch => "mismatch",
            Outcome::SkippedUnread => "skipped_unread",
            Outcome::SkippedUnknown => "skipped_unknown",
            Outcome::SkippedUnexpected => "skipped_unexpected",
        }
    }
}

/// The batch a reconciliation covers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Window {
    /// The batch's first block.
    pub from: u64,
    /// Its last block, where `A1` was read.
    pub to: u64,
    /// The last block's time.
    pub time: u64,
}

/// A batch's reconciliation: each checked pair's outcome, and the rows of its mismatches.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Reconciled {
    /// Every checked pair, with its outcome.
    pub outcomes: Vec<(Pair, Outcome)>,
    /// The `account_mismatches` rows.
    pub mismatches: Vec<MismatchRow>,
    /// Each `skipped_unknown` pair's residual `A1 − A0 − G − X`, as a magnitude and whether it is negative: which
    /// candidate the unknown Transfers belonged to (logged; SYNC.md 5.4). Taken in 512 bits, as the check is.
    pub residuals: Vec<(Pair, (U512, bool))>,
}

/// The accounts the state checks: its registered clones with the Broker source, and the router with the Router source.
pub fn checked_accounts(state: &DeploymentState) -> BTreeSet<Address> {
    let config = state.config();
    let clones: Vec<Address> = if config.broker_factory.is_some() {
        state.book().brokers().map(|(clone, _)| *clone).collect()
    } else {
        Vec::new()
    };
    clones.into_iter().chain(config.router).collect()
}

/// The accounts of `owners` as they stand: taken before a batch, what its `A0` rests on.
pub fn accounts_of(state: &DeploymentState, owners: &BTreeSet<Address>) -> BTreeMap<Pair, Account> {
    state
        .accounts()
        .filter(|(key, _)| owners.contains(&key.0))
        .map(|(key, account)| (*key, *account))
        .collect()
}

/// `a − b` as a magnitude and whether it is negative.
fn signed(a: U256, b: U256) -> (U256, bool) {
    match a.checked_sub(b) {
        Some(difference) => (difference, false),
        // b > a here, so the subtraction cannot underflow
        None => (b.saturating_sub(a), true),
    }
}

/// `A1 + gross_out + external_out` and `A0 + gross_in + external_in`, the two sides of the check, in 512 bits: each a
/// sum of three amounts of 256 bits, which can pass 256 bits though no term does.
fn sides(a0: U256, a1: U256, flow: &Flow) -> (U512, U512) {
    let wide = U512::from;
    // saturating: three terms below 2^256 each, whose sum is below 2^258, never near 2^512
    let left = wide(a1)
        .saturating_add(wide(flow.gross_out))
        .saturating_add(wide(flow.external_out));
    // saturating: as above
    let right = wide(a0)
        .saturating_add(wide(flow.gross_in))
        .saturating_add(wide(flow.external_in));
    (left, right)
}

/// Whether `A1 − A0 = (gross_in − gross_out) + (external_in − external_out)`, exactly (SYNC.md 5.4): its two sides
/// equal in 512 bits.
fn holds(a0: U256, a1: U256, flow: &Flow) -> bool {
    let (left, right) = sides(a0, a1, flow);
    left == right
}

/// `A1 − A0 − G − X` = `(A1 + gross_out + external_out) − (A0 + gross_in + external_in)`, signed, in 512 bits.
fn residual(a0: U256, a1: U256, flow: &Flow) -> (U512, bool) {
    let (left, right) = sides(a0, a1, flow);
    match left.checked_sub(right) {
        Some(difference) => (difference, false),
        // right > left here, so the subtraction cannot underflow
        None => (right.saturating_sub(left), true),
    }
}

/// Reconciles the batch: `accounts` the checked accounts after it, `before` their rows before it, `touched` and
/// `flows` the batch's (the sums of its blocks'), `reads` its balance reads.
pub fn reconcile(
    accounts: &BTreeSet<Address>,
    before: &BTreeMap<Pair, Account>,
    touched: &BTreeSet<Pair>,
    flows: &Flows,
    reads: &[BalanceRead],
    window: Window,
) -> Reconciled {
    let after: BTreeMap<Pair, U256> = reads
        .iter()
        .map(|read| ((read.owner, read.token_id), read.balance))
        .collect();
    let mut reconciled = Reconciled::default();
    for pair in touched.iter().filter(|pair| accounts.contains(&pair.0)) {
        let a0 = before
            .get(pair)
            .and_then(|account| match (account.balance, account.read_block) {
                (Some(balance), Some(read)) if read >= account.touched_block => {
                    Some((balance, read))
                }
                _ => None,
            });
        let flow = flows.get(pair).copied().unwrap_or_default();
        let outcome = match (a0, after.get(pair)) {
            (Some((a0, read_before)), Some(&a1)) => {
                let outcome = if flow.unexpected {
                    Outcome::SkippedUnexpected
                } else if flow.unknown {
                    Outcome::SkippedUnknown
                } else if holds(a0, a1, &flow) {
                    Outcome::Ok
                } else {
                    Outcome::Mismatch
                };
                if outcome == Outcome::SkippedUnknown {
                    reconciled.residuals.push((*pair, residual(a0, a1, &flow)));
                }
                if outcome == Outcome::Mismatch {
                    reconciled.mismatches.push(MismatchRow {
                        block_number: window.to,
                        block_time: window.time,
                        batch_from: window.from,
                        account: pair.0,
                        token_id: pair.1.0,
                        read_before,
                        balance_before: a0,
                        balance_after: a1,
                        gross: signed(flow.gross_in, flow.gross_out),
                        external: signed(flow.external_in, flow.external_out),
                    });
                }
                outcome
            }
            _ => Outcome::SkippedUnread,
        };
        reconciled.outcomes.push((*pair, outcome));
    }
    reconciled
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_primitives::address;
    use olobook_core::protocol::ids::TokenId;

    const CLONE: Address = address!("0x00000000000000000000000000000000000000c1");
    const WALLET: Address = address!("0x00000000000000000000000000000000000000e1");
    const WINDOW: Window = Window {
        from: 101,
        to: 110,
        time: 1_800_000_000,
    };

    fn u(v: u64) -> U256 {
        U256::from(v)
    }

    fn account(balance: Option<u64>, read_block: Option<u64>, touched_block: u64) -> Account {
        Account {
            balance: balance.map(u),
            read_block,
            touched_block,
        }
    }

    fn read(owner: Address, token: u32, balance: u64) -> BalanceRead {
        BalanceRead {
            owner,
            token_id: TokenId(token),
            balance: u(balance),
        }
    }

    fn run(before: Account, flow: Flow, a1: Option<u64>) -> Reconciled {
        let pair = (CLONE, TokenId(1));
        let reads: Vec<BalanceRead> = a1.map(|b| read(CLONE, 1, b)).into_iter().collect();
        reconcile(
            &BTreeSet::from([CLONE]),
            &BTreeMap::from([(pair, before)]),
            &BTreeSet::from([pair, (WALLET, TokenId(1))]),
            &Flows::from([(pair, flow)]),
            &reads,
            WINDOW,
        )
    }

    /// Spec: SYNC 5.4 (A1 − A0 = G + X, exact: 1,000 − 300 + 50 − 20 = 730; a wallet that is no checked account is not
    /// checked)
    #[test]
    fn a_balance_that_moved_by_its_flows_is_ok() {
        let flow = Flow {
            gross_in: u(50),
            gross_out: u(300),
            external_in: u(0),
            external_out: u(20),
            ..Flow::default()
        };
        let reconciled = run(account(Some(1_000), Some(100), 100), flow, Some(730));
        assert_eq!(
            reconciled.outcomes,
            vec![((CLONE, TokenId(1)), Outcome::Ok)]
        );
        assert!(reconciled.mismatches.is_empty());
    }

    /// Spec: SYNC 5.4 (a mismatch: a row with A0, A1, G, X and the window); SCHEMA 4.8 (gross and external signed:
    /// G = 50 − 300 = −250, X = 40 − 20 = +20)
    #[test]
    fn a_balance_off_its_flows_is_a_mismatch_row() {
        let flow = Flow {
            gross_in: u(50),
            gross_out: u(300),
            external_in: u(40),
            external_out: u(20),
            ..Flow::default()
        };
        let reconciled = run(account(Some(1_000), Some(105), 100), flow, Some(731));
        assert_eq!(
            reconciled.outcomes,
            vec![((CLONE, TokenId(1)), Outcome::Mismatch)]
        );
        assert_eq!(
            reconciled.mismatches,
            vec![MismatchRow {
                block_number: 110,
                block_time: 1_800_000_000,
                batch_from: 101,
                account: CLONE,
                token_id: 1,
                read_before: 105,
                balance_before: u(1_000),
                balance_after: u(731),
                gross: (u(250), true),
                external: (u(20), false),
            }]
        );
    }

    /// Spec: SYNC 5.4 (skipped_unread: no earlier read, an earlier read older than the last touch, a failed read)
    #[test]
    fn an_unknown_balance_is_skipped_unread() {
        let flow = Flow::default();
        for (before, a1) in [
            (account(None, None, 100), Some(5)),
            (account(Some(5), Some(99), 100), Some(5)),
            (account(Some(5), Some(100), 100), None),
        ] {
            assert_eq!(
                run(before, flow, a1).outcomes,
                vec![((CLONE, TokenId(1)), Outcome::SkippedUnread)]
            );
        }
    }

    /// Spec: SYNC 5.4 (skipped_unknown when X is not determined, skipped_unexpected for a call the table does not
    /// cover; neither writes a row)
    #[test]
    fn undetermined_flows_are_skipped() {
        let unknown = Flow {
            unknown: true,
            ..Flow::default()
        };
        let unexpected = Flow {
            unexpected: true,
            ..unknown
        };
        let before = account(Some(5), Some(100), 100);
        let reconciled = run(before, unknown, Some(9));
        assert_eq!(
            reconciled.outcomes,
            vec![((CLONE, TokenId(1)), Outcome::SkippedUnknown)]
        );
        assert!(reconciled.mismatches.is_empty());
        // 9 − 5 − 0 − 0 = +4
        assert_eq!(
            reconciled.residuals,
            vec![((CLONE, TokenId(1)), (U512::from(4_u64), false))]
        );
        let reconciled = run(before, unexpected, Some(9));
        assert_eq!(
            reconciled.outcomes,
            vec![((CLONE, TokenId(1)), Outcome::SkippedUnexpected)]
        );
    }

    /// Spec: SYNC 5.4 (the check is exact, `A1 + G's debits + X's outflow = A0 + G's credits + X's inflow`, though its
    /// sides pass 256 bits and none of its terms does; the residual of a `skipped_unknown` pair taken whole)
    #[test]
    fn the_check_is_exact_past_256_bits() {
        let max = U256::MAX;
        let pair = (CLONE, TokenId(1));
        let check = |flow: Flow| {
            reconcile(
                &BTreeSet::from([CLONE]),
                &BTreeMap::from([(
                    pair,
                    Account {
                        balance: Some(max),
                        read_block: Some(100),
                        touched_block: 100,
                    },
                )]),
                &BTreeSet::from([pair]),
                &Flows::from([(pair, flow)]),
                &[BalanceRead {
                    owner: CLONE,
                    token_id: TokenId(1),
                    balance: max,
                }],
                WINDOW,
            )
        };
        // A1 − A0 = 0 = (max − max) + (7 − 7): each side 2^257 + 5
        let flow = Flow {
            gross_in: max,
            gross_out: max,
            external_in: u(7),
            external_out: u(7),
            ..Flow::default()
        };
        assert_eq!(check(flow).outcomes, vec![(pair, Outcome::Ok)]);
        // one wei more pulled in than the balance shows: a mismatch
        let off = check(Flow {
            external_in: u(8),
            ..flow
        });
        assert_eq!(off.outcomes, vec![(pair, Outcome::Mismatch)]);
        assert_eq!(off.mismatches[0].external, (u(1), false));
        // A1 − A0 − G − X = 0 − (2^256 − 1) − (2^256 − 1)
        let unknown = check(Flow {
            gross_in: max,
            external_in: max,
            unknown: true,
            ..Flow::default()
        });
        assert_eq!(unknown.outcomes, vec![(pair, Outcome::SkippedUnknown)]);
        let twice = U512::from(max).saturating_add(U512::from(max));
        assert_eq!(unknown.residuals, vec![(pair, (twice, true))]);
        // sides that differ by exactly 2^256: A0 = 0, A1 = 2^256 − 1, one wei out is 2^256 on one side and 0 on the
        // other, equal only modulo 2^256
        let wrapped = reconcile(
            &BTreeSet::from([CLONE]),
            &BTreeMap::from([(pair, account(Some(0), Some(100), 100))]),
            &BTreeSet::from([pair]),
            &Flows::from([(
                pair,
                Flow {
                    gross_out: u(1),
                    ..Flow::default()
                },
            )]),
            &[BalanceRead {
                owner: CLONE,
                token_id: TokenId(1),
                balance: max,
            }],
            WINDOW,
        );
        assert_eq!(wrapped.outcomes, vec![(pair, Outcome::Mismatch)]);
    }
}
