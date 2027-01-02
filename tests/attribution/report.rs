//! A run's report (VERIFICATION.md 2): its transactions in `run.txt`, its counts, and every failure with its run and
//! transaction. A failing run also writes its transactions as a corpus file, `candidate.json` next to `run.txt`, which
//! the change that fixes it adds to the corpus (corpus.rs).

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::Path;

use crate::corpus::{self, Case};
use crate::pairs;
use crate::properties::Findings;
use crate::rows;
use crate::run::Ran;
use crate::sender::{Chain, Plan};

/// The reference's rows and counts the report prints.
pub(crate) struct Tables {
    pub(crate) rows: Vec<rows::BrokerTransfer>,
    pub(crate) takes: Vec<rows::RouterTakeRow>,
    pub(crate) swaps: usize,
    /// What P7 compared.
    pub(crate) paired: pairs::Checked,
    pub(crate) outcomes: BTreeMap<String, u64>,
}

/// Every transaction of the run, with its block, hash and each action's outcome, in `run.txt` under `dir`.
pub(crate) fn record(dir: &Path, chain: &Chain) {
    let mut text = String::new();
    for (i, s) in chain.sent.iter().enumerate() {
        writeln!(
            text,
            "#{i} block {} {} {} {:?}: {}",
            s.block, s.hash, s.tag, s.ok, s.what
        )
        .unwrap();
    }
    std::fs::write(dir.join("run.txt"), text).unwrap();
}

/// The clones' Transfers.
fn flows(ran: &Ran) -> usize {
    (ran.chain.truth.iter())
        .filter(|t| t.caller.is_some_and(|c| ran.d.clone_at(c).is_some()))
        .count()
}

/// The run's counts: what it sent, what the chain moved, the rows, the cases counted, and the reconciliation's outcomes.
pub(crate) fn summary(ran: &Ran) -> String {
    let Ran {
        chain,
        findings,
        tables,
        ..
    } = ran;
    let flows = flows(ran);
    let Tables {
        rows,
        takes,
        swaps,
        paired,
        outcomes,
    } = tables;
    let unknown = rows.iter().filter(|r| !r.attributed).count();
    let mut counted = BTreeMap::<&str, usize>::new();
    for c in &findings.counted {
        *counted.entry(c.case).or_default() += 1;
    }
    let unknown_takes = takes.iter().filter(|t| !t.flows_known).count();
    format!(
        "{} transactions ({} actions reverted), {} Transfers of the book, {flows} of clones; {} broker_transfers rows, \
         {unknown} with attributed = false; {} router takes, {unknown_takes} with flows_known = false, {} swap rows; \
         pairs compared: {paired:?}; counted, not failed: {counted:?}; reconciled: {outcomes:?}",
        chain.sent.len(),
        chain.reverted,
        chain.truth.len(),
        rows.len(),
        takes.len(),
        swaps,
    )
}

/// Prints the run's counts and every failure, with its run and transaction; fails the test on any failure, any broken
/// assumption, or a run that checked nothing (no clone's money moved, no pair reconciled), a failing run's transactions
/// written as a corpus candidate first.
pub(crate) fn report(test: &str, plan: &Plan, ran: &Ran) {
    let Ran {
        chain,
        findings,
        tables,
        dir,
        ..
    } = ran;
    let Tables {
        rows,
        takes,
        swaps,
        paired,
        outcomes,
    } = tables;
    let flows = flows(ran);
    eprintln!("attribution {test}: {}", summary(ran));
    let text = failures(test, chain, findings);
    if !text.is_empty() {
        let candidate = dir.join("candidate.json");
        self::candidate(&candidate, test, plan, ran);
        panic!(
            "{test} (its transactions: {}; as a corpus file: {}):\n{text}",
            dir.join("run.txt").display(),
            candidate.display()
        );
    }
    let checked = |account: &str| outcomes.get(&format!("{account}/ok")).copied().unwrap_or(0);
    assert!(
        flows > 0
            && !rows.is_empty()
            && checked("clone") > 0
            && !takes.is_empty()
            && *swaps > 0
            && checked("router") > 0
            && paired.placed > 0
            && paired.bindings > 0,
        "{test} checked nothing: {flows} flows of clones, {} rows, {} router takes, {swaps} swap rows, {} clone \
         pairs and {} router pairs reconciled, pairs compared {paired:?}",
        rows.len(),
        takes.len(),
        checked("clone"),
        checked("router")
    );
}

/// A failing run's transactions written as a corpus file at `path` (corpus.rs).
pub(crate) fn candidate(path: &Path, test: &str, plan: &Plan, ran: &Ran) {
    let case = Case {
        what: format!("{test}'s failing run"),
        seed: plan.seed(),
        first_part: plan.first_part(),
        mined: Some(ran.mined),
        transactions: ran.chain.written.clone(),
    };
    corpus::write(path, &case);
}

/// Every failure and broken assumption of the run, one a line, with its transaction.
pub(crate) fn failures(test: &str, chain: &Chain, findings: &Findings) -> String {
    let tx = |index: Option<usize>| {
        index.and_then(|i| chain.sent.get(i)).map_or_else(
            || "the run".to_owned(),
            |s| {
                format!(
                    "transaction #{} ({}, block {}: {})",
                    index.unwrap_or_default(),
                    s.hash,
                    s.block,
                    s.what
                )
            },
        )
    };
    let mut text = String::new();
    for f in &findings.failures {
        writeln!(
            text,
            "{test}, {}: {} fails: {}",
            tx(f.tx),
            f.property,
            f.why
        )
        .unwrap();
    }
    for b in &chain.broken {
        writeln!(
            text,
            "{test}, {}: {} broken: {}",
            tx(Some(b.tx)),
            b.assumption,
            b.why
        )
        .unwrap();
    }
    text
}
