//! A shard of the long run (VERIFICATION.md 2, "Runs"), which a scheduler may run as shards: the seeds
//! `OLOBOOK_ATTRIBUTION_SEEDS` names (`first..last`, both included), each drawn for `OLOBOOK_ATTRIBUTION_TXS`
//! transactions and checked as a fixed seed's run is (P1 to P7, the assumptions), one after another, each in a task of
//! its own. Every seed runs, failing or not, each within `SEED_WITHIN`: a seed that takes longer or whose run panics is
//! a failure (named by its seed, which replays it), and the shard goes on; a failing seed's transactions are written as
//! a corpus file, `seed-<seed>.json`, into `OLOBOOK_ATTRIBUTION_OUT`, and the shard fails at its end. The precision of
//! a shard alone is not checked: after each seed it writes its counts by tag so far and each seed's seconds,
//! `shares.json`, which are summed over every shard and checked against `baseline.json`'s `nightly`.

use serde_json::json;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use crate::precision::Share;
use crate::report;
use crate::run;
use crate::sender::Plan;

/// How long one seed's run may take: a run of 500 transactions takes about a minute alone.
const SEED_WITHIN: Duration = Duration::from_secs(600);

/// Runs the shard the environment names; nothing without it.
pub(crate) async fn shard() {
    let (Ok(seeds), Ok(count)) = (
        std::env::var("OLOBOOK_ATTRIBUTION_SEEDS"),
        std::env::var("OLOBOOK_ATTRIBUTION_TXS"),
    ) else {
        eprintln!("nightly: OLOBOOK_ATTRIBUTION_SEEDS and OLOBOOK_ATTRIBUTION_TXS name no shard");
        return;
    };
    let (first, last) = seeds.split_once("..").unwrap();
    let (first, last): (u64, u64) = (first.parse().unwrap(), last.parse().unwrap());
    let count: usize = count.parse().unwrap();
    let out = PathBuf::from(std::env::var("OLOBOOK_ATTRIBUTION_OUT").unwrap());
    std::fs::create_dir_all(&out).unwrap();
    let mut total: BTreeMap<String, Share> = BTreeMap::new();
    let mut seconds: BTreeMap<u64, u64> = BTreeMap::new();
    let mut failed = Vec::new();
    for seed in first..=last {
        let started = Instant::now();
        let plan = Plan::Drawn {
            seed,
            count,
            forced: false,
        };
        let test = format!("nightly/{seed}");
        // a task of its own, so that a panic in it is that seed's failure and the shard goes on
        let task = tokio::spawn({
            let (test, plan) = (test.clone(), plan.clone());
            async move { run::checked(&test, &plan).await }
        });
        let abort = task.abort_handle();
        match tokio::time::timeout(SEED_WITHIN, task).await {
            Err(_) => {
                abort.abort();
                failed.push(format!("{test}: no result within {SEED_WITHIN:?}\n"));
            }
            Ok(Err(join)) => failed.push(format!(
                "{test}: its run {} ({join}); replay it with OLOBOOK_ATTRIBUTION_SEEDS={seed}..{seed}\n",
                if join.is_panic() { "panicked" } else { "was cancelled" }
            )),
            Ok(Ok(None)) => break,
            Ok(Ok(Some(ran))) => {
                eprintln!("attribution {test}: {}", report::summary(&ran));
                add(&mut total, &ran.shares);
                let text = report::failures(&test, &ran.chain, &ran.findings);
                if !text.is_empty() {
                    let file = out.join(format!("seed-{seed}.json"));
                    report::candidate(&file, &test, &plan, &ran);
                    failed.push(format!(
                        "{text}(its transactions as a corpus file: {})\n",
                        file.display()
                    ));
                }
            }
        }
        seconds.insert(seed, started.elapsed().as_secs());
        eprintln!(
            "nightly: seed {seed} in {}s, {} failing so far",
            seconds[&seed],
            failed.len()
        );
        let shares = json!({
            "seeds": format!("{first}..{seed}"),
            "transactions": count,
            "shares": total,
            "seconds": seconds,
        });
        std::fs::write(out.join("shares.json"), format!("{shares:#}\n")).unwrap();
    }
    assert!(failed.is_empty(), "nightly {seeds}:\n{}", failed.concat());
}

/// `shares` added into `total`, tag by tag.
fn add(total: &mut BTreeMap<String, Share>, shares: &BTreeMap<String, Share>) {
    for (tag, share) in shares {
        let sum = total.entry(tag.clone()).or_default();
        for (into, from) in [
            (&mut sum.transfers, share.transfers),
            (&mut sum.router_takes, share.router_takes),
        ] {
            into[0] += from[0];
            into[1] += from[1];
        }
        sum.s5 += share.s5;
        sum.s8 += share.s8;
    }
}
