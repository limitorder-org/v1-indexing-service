//! P5 and P6 (VERIFICATION.md 2, "Properties"). P5: a chain generated twice from a seed gives the same transactions, and
//! the service's syncs of it under the splits the seed draws (one block a batch, a few blocks, the whole chain in one
//! range) give the same rows and state: every table of SCHEMA.md 3 and 4 dumped row for row, and the state's full hash,
//! which holds every field of the state but the balance reads and the tokens' metadata (STATE.md 9.1). The balance reads
//! of SYNC.md 5.1 are left out: their columns, the mismatches reconciliation draws from them, and the snapshot encoding,
//! which carries them, follow the batches' ends. P6: a deployment imported from the
//! daily export the run makes and synced on to the chain's end gives every strategy the `flips` and `roundTrips` of the
//! replay from the start (API.md 6.6; ALGORITHMS.md 11.4), and the same full hash; both equal the counts of the
//! strategies' own `Flipped` logs, each of which has its `flips` row, a move's with what its leg grew by.

use alloy_primitives::{Address, B256, U256};
use olobook_core::state::DeploymentConfig;
use std::collections::{BTreeMap, BTreeSet};

use crate::chain::Deployment;
use crate::pairs::Before;
use crate::properties::{Counted, Failure, Findings};
use crate::support::anvil::Fixture;
use crate::support::dump::{self, HISTORY_TABLES, Rows, STATE_TABLES};
use crate::support::pg::TestDb;
use crate::support::service::read;
use crate::truth::Flip;

/// A move whose grown leg the clone itself cancelled before it in the transaction, of as much as the `Flipped` says or
/// more, and of less (EVENTS.md 5.6, "Whose cancel it was").
pub(crate) const OWN_CANCEL: &str = "P6 own cancel";
pub(crate) const OWN_CANCEL_OF_LESS: &str = "P6 own cancel of less";

/// The columns that follow the balance reads (SYNC.md 5.1) or the head a token's metadata was read at (SYNC.md 5.3).
const READS: [&str; 3] = [
    "book_accounts.balance",
    "book_accounts.read_block",
    "tokens.metadata_block",
];

/// What a sync is compared by: its block, its state's full hash, and its tables but the reads' columns and
/// `account_mismatches`.
pub(crate) struct Outcome {
    pub(crate) block: u64,
    pub(crate) full: B256,
    tables: BTreeMap<String, Rows>,
}

/// The deployment's config, from the fixture.
fn config(fixture: &Fixture) -> DeploymentConfig {
    DeploymentConfig {
        chain_id: fixture.deployment["chainId"].as_u64().unwrap(),
        book: fixture.deployment["book"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap(),
    }
}

/// The outcome the database `db` holds.
pub(crate) async fn outcome(db: &TestDb, fixture: &Fixture) -> Outcome {
    let state = dump::loaded(&db.pool, config(fixture)).await;
    let full = B256::from(state.hashes().full.to_be_bytes::<32>());
    let dep = dump::only_dep(&db.pool).await;
    let tables: Vec<&str> = [&STATE_TABLES[..], &HISTORY_TABLES[..]]
        .concat()
        .into_iter()
        .filter(|t| *t != "account_mismatches")
        .collect();
    Outcome {
        block: state.book().cursor().block,
        full,
        tables: dump::tables(&db.pool, dep, &tables, &READS).await,
    }
}

/// P5 of two syncs: the same block, full hash and tables; a failure names each table that differs.
pub(crate) fn p5(ours: &Outcome, reference: &Outcome, what: &str, out: &mut Vec<Failure>) {
    let mut fail = |why: String| {
        out.push(Failure {
            property: "P5",
            tx: None,
            why: format!("{what}: {why}"),
        });
    };
    if ours.block != reference.block || ours.full != reference.full {
        fail(format!(
            "block {} and full hash {:#x}, against {} and {:#x}",
            ours.block, ours.full, reference.block, reference.full
        ));
    }
    for (name, rows) in &reference.tables {
        let theirs = ours.tables.get(name).cloned().unwrap_or_default();
        if &theirs != rows {
            let missing: Vec<_> = rows
                .iter()
                .filter(|r| !theirs.contains(r))
                .take(3)
                .collect();
            let extra: Vec<_> = theirs
                .iter()
                .filter(|r| !rows.contains(r))
                .take(3)
                .collect();
            fail(format!(
                "table {name} differs ({} rows against {}): missing {missing:?}, extra {extra:?}",
                theirs.len(),
                rows.len()
            ));
        }
    }
}

/// Flips and round trips by strategy.
pub(crate) type FlipCounts = BTreeMap<Address, (u64, u64)>;

/// Each strategy's `flips` and `roundTrips` as the process at `base` serves them in its clone's hosting (API.md 6.6).
pub(crate) async fn hostings(
    base: &str,
    chain: u64,
    d: &Deployment,
) -> BTreeMap<Address, (u64, u64)> {
    let mut out = BTreeMap::new();
    let clones: BTreeSet<Address> = d.strategies.iter().map(|(_, c)| c.clone).collect();
    for clone in clones {
        let answer = read(&format!("{base}/v1/{chain}/hostings/{clone:#x}"))
            .await
            .unwrap_or_else(|why| panic!("{why}"));
        for strategy in answer["hosting"]["strategies"].as_array().unwrap() {
            out.insert(
                strategy["address"].as_str().unwrap().parse().unwrap(),
                (
                    strategy["flips"].as_u64().unwrap(),
                    strategy["roundTrips"].as_u64().unwrap(),
                ),
            );
        }
    }
    out
}

/// Each strategy's flips and round trips counted from its `Flipped` logs: a pair's round trips are the fewer of its
/// bid-leg and ask-leg flips (ALGORITHMS.md 11.4), every hosted strategy listed, those that never flipped at 0.
pub(crate) fn counted(flips: &[Flip], d: &Deployment) -> FlipCounts {
    let mut legs: BTreeMap<(Address, u32), (u64, u64)> = BTreeMap::new();
    for f in flips {
        let leg = legs.entry((f.strategy, f.pair)).or_default();
        if f.bid {
            leg.0 += 1;
        } else {
            leg.1 += 1;
        }
    }
    let mut out: FlipCounts = d.strategies.iter().map(|(s, _)| (*s, (0, 0))).collect();
    for ((strategy, _), (bid, ask)) in legs {
        let counts = out.entry(strategy).or_default();
        counts.0 += bid + ask;
        counts.1 += bid.min(ask);
    }
    out
}

/// P6: every `Flipped` of the strategies has its `flips` row, `rows` each one's `grown_by` by its place, and no other row
/// stands; and a move's leg grew by its amount less what it held right before, as `before` says. The moves after the
/// clone's own cancel of the leg are counted, by whether it ended less than the flip logs.
pub(crate) fn p6_rows(
    flips: &[Flip],
    rows: &BTreeMap<(u64, u64), U256>,
    before: impl Fn(&Flip) -> Before,
    out: &mut Findings,
) {
    let moves: BTreeMap<(u64, u64), Before> = (flips.iter())
        .filter(|f| f.from_version < f.version)
        .map(|f| ((f.block, f.log_index), before(f)))
        .collect();
    for flip in flips {
        let gone = (moves.get(&(flip.block, flip.log_index))).and_then(|b| b.own_cancel);
        out.counted.extend(gone.map(|open| Counted {
            case: if open < flip.amount {
                OWN_CANCEL_OF_LESS
            } else {
                OWN_CANCEL
            },
            account: flip.strategy,
            token: Address::ZERO,
            block: flip.block,
            payer: None,
        }));
    }
    let mut fail = |tx: Option<usize>, why: String| {
        out.failures.push(Failure {
            property: "P6",
            tx,
            why,
        });
    };
    let logged: BTreeSet<(u64, u64)> = flips.iter().map(|f| (f.block, f.log_index)).collect();
    for at in rows.keys().filter(|at| !logged.contains(at)) {
        fail(
            None,
            format!("a flips row at {at:?}, where no strategy logged a Flipped"),
        );
    }
    for flip in flips {
        let Some(grown_by) = rows.get(&(flip.block, flip.log_index)) else {
            fail(Some(flip.tx), format!("{flip:?} has no flips row"));
            continue;
        };
        if let Some(Before { held, .. }) = (moves.get(&(flip.block, flip.log_index)))
            .filter(|b| b.bound_alike && *grown_by != flip.amount - b.held)
        {
            fail(
                Some(flip.tx),
                format!("{flip:?}, whose leg held {held}, has a row that grew by {grown_by}"),
            );
        }
    }
}

/// P6: the imported deployment's flips and round trips, and its full hash, equal the replay's from the start, and both
/// counts equal the `Flipped` logs'.
pub(crate) fn p6(
    (imported, replayed, logged): (&FlipCounts, &FlipCounts, &FlipCounts),
    (imported_full, replayed_full): (B256, B256),
    out: &mut Vec<Failure>,
) {
    if imported != replayed || replayed != logged {
        out.push(Failure {
            property: "P6",
            tx: None,
            why: format!(
                "flips and round trips by strategy: imported {imported:?}, replayed {replayed:?}, logged {logged:?}"
            ),
        });
    }
    if imported_full != replayed_full {
        out.push(Failure {
            property: "P6",
            tx: None,
            why: format!("full hash {imported_full:#x} imported, {replayed_full:#x} replayed"),
        });
    }
}
