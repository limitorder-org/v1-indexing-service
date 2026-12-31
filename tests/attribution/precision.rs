//! The precision baseline (VERIFICATION.md 2): the share of `broker_transfers` rows with `attributed = false`, and of
//! router takes with `flows_known = false`, per scenario (the tag of each row's transaction: generator.rs), stored by
//! test in `tests/attribution/baseline.json` as counts, `[unknown, all]`, so that a share is exact. A share more than
//! one percentage point above its baseline fails the run: a rule has become less precise. With
//! `OLOBOOK_ATTRIBUTION_BASELINE=write` the run writes its shares as its test's baseline instead, under a lock of the
//! file, so that tests run at once each write their own; the commit that moves a baseline says why.
//!
//! Each scenario's baseline also holds the cases P1, P2 and P3 counted in it (S5, S8): a run's must be the same, so
//! that a case counted where none was, or no longer counted, fails the run.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::io::{Read as _, Seek as _, Write as _};
use std::path::PathBuf;

use crate::properties::{self, Counted, Failure};
use crate::rows::{BrokerTransfer, RouterTakeRow};
use crate::sender::Chain;

/// The environment variable whose value `write` writes the baselines.
const WRITE: &str = "OLOBOOK_ATTRIBUTION_BASELINE";

/// A scenario's counts: `[unknown, all]` of its rows and of its router takes, and the cases counted in it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Share {
    pub(crate) transfers: [u64; 2],
    pub(crate) router_takes: [u64; 2],
    #[serde(default)]
    pub(crate) s5: u64,
    #[serde(default)]
    pub(crate) s8: u64,
}

/// The baselines: by test, by scenario.
type Baselines = BTreeMap<String, BTreeMap<String, Share>>;

fn path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/attribution/baseline.json")
}

/// The run's shares by scenario.
pub(crate) fn shares(
    chain: &Chain,
    (rows, takes): (&[BrokerTransfer], &[RouterTakeRow]),
    counted: &[Counted],
) -> BTreeMap<String, Share> {
    let tags: BTreeMap<u64, &str> = chain.sent.iter().map(|s| (s.block, s.tag)).collect();
    let tag = |block: u64| tags.get(&block).copied().unwrap_or("random").to_owned();
    let mut out: BTreeMap<String, Share> = BTreeMap::new();
    for row in rows {
        let share = out.entry(tag(row.block)).or_default();
        share.transfers[1] += 1;
        share.transfers[0] += u64::from(!row.attributed);
    }
    for take in takes {
        let share = out.entry(tag(take.block)).or_default();
        share.router_takes[1] += 1;
        share.router_takes[0] += u64::from(!take.flows_known);
    }
    for c in (counted.iter()).filter(|c| [properties::S5, properties::S8].contains(&c.case)) {
        let share = out.entry(tag(c.block)).or_default();
        share.s5 += u64::from(c.case == properties::S5);
        share.s8 += u64::from(c.case == properties::S8);
    }
    out
}

/// Whether the share `now` is more than one percentage point above `base`: `u/t − ub/tb > 1/100`, in integers.
fn rose(now: [u64; 2], base: [u64; 2]) -> bool {
    let ([u, t], [ub, tb]) = (now.map(u128::from), base.map(u128::from));
    if t == 0 {
        return false;
    }
    if tb == 0 {
        return u * 100 > t;
    }
    100 * u * tb > 100 * ub * t + t * tb
}

/// Checks the run's shares against its test's baseline, or writes them as that baseline (above).
pub(crate) fn check(test: &str, shares: &BTreeMap<String, Share>, out: &mut Vec<Failure>) {
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path())
        .unwrap();
    file.lock().unwrap();
    let mut text = String::new();
    file.read_to_string(&mut text).unwrap();
    let mut baselines: Baselines = if text.trim().is_empty() {
        Baselines::new()
    } else {
        serde_json::from_str(&text).unwrap()
    };
    if std::env::var(WRITE).as_deref() == Ok("write") {
        baselines.insert(test.to_owned(), shares.clone());
        file.set_len(0).unwrap();
        file.rewind().unwrap();
        file.write_all(
            format!("{}\n", serde_json::to_string_pretty(&baselines).unwrap()).as_bytes(),
        )
        .unwrap();
        eprintln!("attribution {test}: its precision baseline written");
        return;
    }
    let mut fail = |why: String| {
        out.push(Failure {
            property: "precision",
            tx: None,
            why: format!("{test}: {why} ({WRITE}=write writes the baseline)"),
        });
    };
    let Some(base) = baselines.get(test) else {
        fail("no baseline".to_owned());
        return;
    };
    for (tag, now) in shares {
        match base.get(tag) {
            None => fail(format!("no baseline of scenario {tag}")),
            Some(b)
                if rose(now.transfers, b.transfers) || rose(now.router_takes, b.router_takes) =>
            {
                fail(format!(
                    "scenario {tag} less precise: {now:?} against its baseline {b:?}"
                ));
            }
            Some(b) if (now.s5, now.s8) != (b.s5, b.s8) => fail(format!(
                "scenario {tag} counted S5 {} and S8 {} times, its baseline {} and {}",
                now.s5, now.s8, b.s5, b.s8
            )),
            Some(_) => {}
        }
    }
    // a scenario counted in the baseline and absent from the run counted its cases no longer
    for (tag, b) in base.iter().filter(|(tag, _)| !shares.contains_key(*tag)) {
        if b.s5 + b.s8 > 0 {
            fail(format!(
                "scenario {tag} counted no case, its baseline S5 {} and S8 {}",
                b.s5, b.s8
            ));
        }
    }
}
