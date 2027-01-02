//! The corpus (VERIFICATION.md 2, "Corpus"): runs kept as the transactions they sent, replayed as written so that each
//! still reproduces its case when the generator's draws change. `tests/attribution/corpus/` holds one file a run: the
//! scenarios' run, made once from the generator with every biased sequence and scenario forced in turn
//! (`OLOBOOK_ATTRIBUTION_CORPUS=write`), and each failing seed's run, which a failing run writes as a candidate next to
//! its log (run.rs) and the change that fixes it adds.

use alloy_primitives::{Address, Bytes, U256};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use crate::book_logs::Moves;
use crate::chain::Clone;
use crate::generator::{Action, Drawn, Effect, Step, TEMPLATES};
use crate::invariance;
use crate::properties::{self, Failure};
use crate::run::{self, Ran};
use crate::sender::Plan;

/// A run of the corpus: what it reproduces, where its first part ends (the chain's time is moved past the daily
/// export's after it: sender.rs) and its transactions, in order.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Case {
    pub(crate) what: String,
    /// The seed it was drawn from, which the run's other draws still come from (P5's split).
    pub(crate) seed: u64,
    pub(crate) first_part: usize,
    /// The blocks its run mined while the reference awaited the daily export, which a replay mines at once; none for
    /// a run that mines as it waits.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) mined: Option<u64>,
    pub(crate) transactions: Vec<Written>,
}

/// A transaction as it was sent: its tag, sender, target, value and calldata, the fee-on-transfer step it is, and its
/// actions.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Written {
    pub(crate) tag: String,
    pub(crate) from: Address,
    pub(crate) to: Address,
    pub(crate) value: U256,
    pub(crate) data: Bytes,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) step: Option<Step>,
    pub(crate) actions: Vec<WrittenAction>,
}

/// An action as it was sent, with what the run reads back after it: a clone `createAt` made, or a market's new version.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct WrittenAction {
    pub(crate) kind: String,
    pub(crate) what: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) created: Option<Clone>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) version: Option<usize>,
}

/// The corpus's directory.
pub(crate) fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/attribution/corpus")
}

/// Every file of the corpus, in name order.
pub(crate) fn files() -> Vec<PathBuf> {
    let mut out: Vec<PathBuf> = std::fs::read_dir(dir())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == "json"))
        .collect();
    out.sort();
    out
}

pub(crate) fn read(path: &Path) -> Case {
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

pub(crate) fn write(path: &Path, case: &Case) {
    std::fs::write(
        path,
        format!("{}\n", serde_json::to_string_pretty(case).unwrap()),
    )
    .unwrap();
}

/// A static name for a written string: the tags and kinds of a replayed run (a test leaks these few).
fn name(s: &str) -> &'static str {
    Box::leak(s.to_owned().into_boxed_str())
}

impl Written {
    /// A sent transaction, written.
    pub(crate) fn of(drawn: &Drawn) -> Written {
        Written {
            tag: drawn.tag.to_owned(),
            from: drawn.from,
            to: drawn.to,
            value: drawn.value,
            data: Bytes::from(drawn.data.clone()),
            step: drawn.step,
            actions: (drawn.actions.iter())
                .map(|a| WrittenAction {
                    kind: a.kind.to_owned(),
                    what: a.what.clone(),
                    created: match &a.effect {
                        Effect::Created(c) => Some(*c),
                        _ => None,
                    },
                    version: match &a.effect {
                        Effect::Version(m) => Some(*m),
                        _ => None,
                    },
                })
                .collect(),
        }
    }

    /// The transaction to send again, as the generator would have drawn it.
    pub(crate) fn drawn(&self) -> Drawn {
        let actions = (self.actions.iter())
            .map(|a| Action {
                kind: name(&a.kind),
                actor: self.from,
                to: self.to,
                value: U256::ZERO,
                data: Vec::new(),
                what: a.what.clone(),
                effect: match (a.created, a.version) {
                    (Some(c), _) => Effect::Created(c),
                    (None, Some(m)) => Effect::Version(m),
                    (None, None) => Effect::None,
                },
            })
            .collect();
        Drawn {
            tag: name(&self.tag),
            from: self.from,
            to: self.to,
            value: self.value,
            data: self.data.to_vec(),
            step: self.step,
            actions,
        }
    }
}

/// The scenarios' run's file.
pub(crate) const SCENARIOS: &str = "scenarios.json";
/// Its transactions: a third of them forced, every biased sequence and scenario about four times.
const SCENARIO_TRANSACTIONS: usize = 270;
/// The seeds tried for it, in order.
const SCENARIO_SEEDS: u64 = 20;

/// Writes the scenarios' run (`OLOBOOK_ATTRIBUTION_CORPUS=write`): the first seed whose forced run passes every check
/// and in which each biased sequence and scenario took effect at least once (`effective`).
pub(crate) async fn write_scenarios() {
    for seed in 1..=SCENARIO_SEEDS {
        let plan = Plan::Drawn {
            seed,
            count: SCENARIO_TRANSACTIONS,
            forced: true,
        };
        let Some(ran) = run::checked(&format!("corpus/{SCENARIOS}"), &plan).await else {
            return;
        };
        let missing: Vec<&str> = (TEMPLATES.iter().copied())
            .filter(|tag| !effective(&ran, tag))
            .collect();
        let failed = ran.findings.failures.len() + ran.chain.broken.len();
        if missing.is_empty() && failed == 0 {
            let case = Case {
                what: "every biased sequence and scenario of VERIFICATION.md 2, forced in turn"
                    .to_owned(),
                seed,
                first_part: plan.first_part(),
                mined: None,
                transactions: ran.chain.written,
            };
            write(&dir().join(SCENARIOS), &case);
            eprintln!("corpus: {SCENARIOS} written from seed {seed}");
            return;
        }
        eprintln!(
            "corpus: seed {seed} has {failed} failures, and these took no effect: {missing:?}"
        );
    }
    panic!("no seed of 1 to {SCENARIO_SEEDS} ran every biased sequence and scenario");
}

/// Whether `tag` took effect in `ran`: a transaction of it whose every action succeeded, and in it the case its
/// sequence is for (generator/biased.rs): S5's take counted, S5a's and S5b's hostile transfer sent and their second
/// take's flows unknown; an S8 counted (two for S8a, P1's and P2's); S2's and S4's flip; MV's and MVa's move
/// after the clone's own cancel, of as much as the flip logs or more and of less; R1's recipient's hook and H1's and H2's
/// token's hook sending to the book; B4's clone's pull right after the router take's log; ST's clone's pull after the
/// transaction's last book log (a stream's deferred settle, A10); CB's wallet paying itself in its pay callback; CT's
/// take by a clone, TR's by a clone or a wallet; EV's trades of two senders with an event, and an earlier router's swap
/// that took too.
fn effective(ran: &Ran, tag: &str) -> bool {
    (ran.chain.sent.iter().enumerate())
        .filter(|(_, s)| s.tag == tag && s.ok.iter().all(|ok| *ok))
        .any(|(tx, s)| happened(ran, tag, (tx, s.block)))
}

fn happened(ran: &Ran, tag: &str, (tx, block): (usize, u64)) -> bool {
    let d = &ran.d;
    let counted = |case: &str| {
        (ran.findings.counted.iter())
            .filter(|c| c.case == case && c.block == block)
            .count()
    };
    let sent_by = |from: Address| {
        (ran.chain.truth.iter()).any(|t| t.tx == tx && t.from == from && t.inbound(d.book))
    };
    match tag {
        "S5" => counted(properties::S5) > 0,
        "S5a" | "S5b" => sent_by(d.hostile_strategy) && !second_take_known(ran, block),
        "S8" | "S8b" => counted(properties::S8) > 0,
        "S8a" => counted(properties::S8) >= 2,
        "S2" | "S4" => ran.chain.flips.iter().any(|f| f.tx == tx),
        "MV" => counted(invariance::OWN_CANCEL) > 0,
        "MVa" => counted(invariance::OWN_CANCEL_OF_LESS) > 0,
        "R1" => sent_by(d.recipient),
        "H1" | "H2" => sent_by(d.token("HOST")),
        "ST" => {
            let last = (ran.chain.book_logs.iter())
                .filter(|l| l.tx == tx)
                .map(|l| l.log_index)
                .max();
            (ran.chain.truth.iter()).any(|t| {
                t.tx == tx
                    && t.inbound(d.book)
                    && t.caller.is_some_and(|c| d.clone_at(c).is_some())
                    && last.is_some_and(|last| t.log_index > last)
            })
        }
        "CB" => (ran.chain.truth.iter())
            .any(|t| t.tx == tx && t.inbound(d.book) && t.callback && t.caller == Some(t.from)),
        "EV" => {
            let moved =
                (ran.chain.routers.iter()).filter(|(at, c)| *at == tx && !c.charged.is_zero());
            let (trades, swaps): (Vec<_>, Vec<_>) = moved.partition(|(_, c)| c.trade.is_some());
            let senders: BTreeSet<Address> = trades.iter().map(|(_, c)| c.caller).collect();
            senders.len() == 2 && !swaps.is_empty()
        }
        "CT" | "TR" => (ran.chain.book_logs.iter()).any(|l| {
            let clone = l.caller.is_some_and(|c| d.clone_at(c).is_some());
            l.tx == tx
                && matches!(l.moves, Moves::Take { .. })
                && (clone || (tag == "TR" && l.caller.is_some() && !d.is_router(l.caller)))
        }),
        "B4" => (ran.chain.truth.iter()).any(|t| {
            let clone = t.caller.is_some_and(|c| d.clone_at(c).is_some());
            let before = (ran.chain.book_logs.iter())
                .filter(|l| l.tx == tx && l.log_index < t.log_index)
                .max_by_key(|l| l.log_index);
            t.tx == tx
                && clone
                && t.inbound(d.book)
                && before
                    .is_some_and(|l| d.is_router(l.caller) && matches!(l.moves, Moves::Take { .. }))
        }),
        _ => true,
    }
}

/// Whether the second router take of the transaction in `block` (S5's route's second hop) has `flows_known = true`.
fn second_take_known(ran: &Ran, block: u64) -> bool {
    let mut takes: Vec<_> = (ran.tables.takes.iter())
        .filter(|t| t.block == block)
        .collect();
    takes.sort_by_key(|t| t.log_index);
    takes.get(1).is_none_or(|t| t.flows_known)
}

/// The corpus's checks of its scenarios' run (`scenarios.json`): each biased sequence and scenario took effect.
pub(crate) fn scenarios(ran: &Ran) -> Vec<Failure> {
    (TEMPLATES.iter())
        .filter(|tag| !effective(ran, tag))
        .map(|tag| Failure {
            property: "corpus",
            tx: None,
            why: format!("{tag}: no transaction of it took the effect it is for"),
        })
        .collect()
}
