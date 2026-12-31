//! The fork test (VERIFICATION.md 6), run by hand by `tools/fork/run.sh`, never by `scripts/check.sh`: it reaches a
//! mainnet provider (CONTRIBUTING.md R28). An anvil node forks a mainnet at a recent block, so a deployment's contracts
//! (tools/deployments.rs) and the real tokens of its markets are on it; a scenario of OLO transactions (scenario.rs) is
//! mined on top, a second set of the contracts (second.rs) listed from the start and deployed by it. The follower follows the fork while it is mined, its live mode taking every block by the per-block
//! fetch; a reference, synced to the fork's first block and stopped meanwhile, syncs the new blocks afterwards by
//! catch-up rounds alone. The two must give the same full hash at every block both published and the same state and
//! tables at the end (ACCEPTANCE.md 1), and the follower's state must match the fork at its last block (STATE.md 9.2).
//! The run's transactions, the services' logs and a report go to its directory.
//!
//! Its environment: `OLOBOOK_FORK_RPC_URL`, the provider (it serves the fork block's state; anvil reaches it through a
//! loopback proxy of this process, and nothing writes or logs it); `OLOBOOK_FORK_BLOCK`, the fork block (default the
//! provider's finalized block); `OLOBOOK_FORK_SNAPSHOT`, the manifest the processes import at their first start,
//! verified by the deployments file's store's key (default the store's published snapshot of a deployment that starts
//! from one, none for another; `none` replays from the start blocks); `OLOBOOK_DEPLOYMENTS`, the deployments file
//! (tools/deployments.rs; default tools/deployments.toml); `OLOBOOK_TEST_PG_URL`, the PostgreSQL server of the
//! temporary databases; `OLOBOOK_FORK_OUT`, the run's directory. tools/fork/README.md says how to run it; the run
//! itself is flow.rs.

#![expect(
    clippy::unwrap_used,
    clippy::panic,
    clippy::print_stdout,
    clippy::print_stderr,
    reason = "a tool run by hand, like a test: a failure ends the run with its message"
)]

#[path = "../../tests/acceptance/support/actions.rs"]
#[expect(
    dead_code,
    reason = "the acceptance tests' module, shared: the fork test uses part of it"
)]
mod actions;
mod chain;
#[path = "../../tests/acceptance/support/contracts.rs"]
#[expect(
    dead_code,
    reason = "the tests' module, shared: the fork test names its deployment's contracts itself"
)]
mod contracts;
#[path = "../deployments.rs"]
#[expect(
    dead_code,
    reason = "the tools' deployments file, shared: the fork test reads its fork deployments alone"
)]
mod deployments;
#[path = "../../tests/acceptance/support/dump.rs"]
#[expect(
    dead_code,
    reason = "the acceptance tests' module, shared: the fork test uses part of it"
)]
mod dump;
mod flow;
#[path = "../../tests/acceptance/support/metrics.rs"]
mod metrics;
#[path = "../../tests/integration/support/pg.rs"]
mod pg;
#[path = "../../tests/acceptance/support/recorder.rs"]
#[expect(
    dead_code,
    reason = "the acceptance tests' module, shared: the fork test uses part of it"
)]
mod recorder;
mod runs;
mod scenario;
mod second;

use std::path::PathBuf;

use crate::chain::{Snapshot, deployment, snapshot_pubkey, upstream_finalized};

/// The service's binary, built beside this tool (`target/<profile>/olobook-indexer`).
fn binary() -> PathBuf {
    let exe = std::env::current_exe().unwrap();
    let dir = exe.parent().and_then(|examples| examples.parent()).unwrap();
    dir.join("olobook-indexer")
}

#[tokio::main]
async fn main() {
    rustls::crypto::ring::default_provider()
        .install_default()
        .unwrap();
    let chain = std::env::args().nth(1).unwrap_or_else(|| {
        panic!("usage: fork <a fork deployment of tools/deployments.toml|acceptance>")
    });
    let mut dep = deployment(&chain);
    // a manifest of the store's, such as a rebuild stack's (SYNC.md 7.7), so verified by the store's key; or none
    match std::env::var("OLOBOOK_FORK_SNAPSHOT").as_deref() {
        Err(_) => {}
        Ok("none") => dep.snapshot = None,
        Ok(url) => {
            dep.snapshot = Some(Snapshot {
                url: url.to_owned(),
                pubkey: snapshot_pubkey(),
            });
        }
    }
    let upstream = std::env::var("OLOBOOK_FORK_RPC_URL")
        .unwrap_or_else(|_| panic!("OLOBOOK_FORK_RPC_URL is not set"));
    let block = match std::env::var("OLOBOOK_FORK_BLOCK") {
        Ok(block) => block.parse().unwrap(),
        Err(_) => upstream_finalized(&upstream).await,
    };
    let dir = runs::directory(&dep, block);
    println!(
        "fork of {} at block {block}; the run's files in {}",
        dep.name,
        dir.display()
    );
    let report = flow::run(&dep, (&upstream, block), &dir, &binary()).await;
    let snapshot = report
        .snapshot
        .map_or_else(|| "null".to_owned(), |at| at.to_string());
    let waited: u64 = report.waited.iter().sum();
    let json = format!(
        "{{\"chain\":\"{}\",\"forkBlock\":{block},\"snapshotBlock\":{snapshot},\"historyFrom\":{},\"head\":{},\
         \"blocksCompared\":{},\"blocksWaited\":{},\"verified\":true}}\n",
        dep.name, report.history_from, report.head, report.compared, waited
    );
    std::fs::write(dir.join("report.json"), &json).unwrap();
    let start = report.snapshot.map_or_else(
        || "from the start blocks".to_owned(),
        |at| format!("from the snapshot at block {at}"),
    );
    println!(
        "ok: {start}, {} blocks compared, the state verified against the fork at block {}",
        report.compared, report.head
    );
}
