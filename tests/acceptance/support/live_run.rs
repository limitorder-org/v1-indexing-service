//! A live run beside a reference (ACCEPTANCE.md 6, L9; VERIFICATION.md 8): a process with two providers, the anvil node
//! under two names, each with its WebSocket; a reference's config, synced by catch-up rounds alone; the process with
//! its database, its stream's recorder and its metrics.

use std::path::Path;

use crate::support::anvil::{Anvil, Fixture};
use crate::support::pg::TestDb;
use crate::support::recorder::Recorder;
use crate::support::service::{self, Options, Process, database_url, wait_for_synced};

/// The acceptance chain's id, its API path (API.md 1.2).
const CHAIN: u64 = 31_337;

/// A reference's config: its live mode hands over to catch-up mode as soon as the head is a block ahead (SYNC.md
/// 10.1), so once resumed it syncs the mined chain by catch-up rounds alone.
pub(crate) fn catch_up_only(config: &mut service::Config) {
    let table = "  [chains.live]\n";
    assert_eq!(config.text.matches(table).count(), 1, "{}", config.text);
    config.text = config
        .text
        .replacen(table, &format!("{table}  max_lag_blocks = 1\n"), 1);
}

/// How a live mode takes a block that cannot hold the deployment's logs (SYNC.md 10.4; CONFIG.md 3.4).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Empty {
    /// As any other, every header read over HTTP.
    Read,
    /// Every header read over HTTP, its logs not asked for ("The logs bloom").
    Bloom,
    /// With no request: from its pushed header ("Pushed headers"), its logs not asked for.
    Pushed,
}

/// A config whose live mode takes a block that cannot hold the deployment's logs as `empty` says.
pub(crate) fn taking(config: &mut service::Config, empty: Empty) {
    let keys = match empty {
        Empty::Read => "  push_headers = false\n",
        Empty::Bloom => "  logs_bloom = true\n  push_headers = false\n",
        Empty::Pushed => "  logs_bloom = true\n",
    };
    let table = "  [chains.live]\n";
    assert_eq!(config.text.matches(table).count(), 1, "{}", config.text);
    config.text = config.text.replacen(table, &format!("{table}{keys}"), 1);
}

/// A process's config (support/service.rs) with two providers, the anvil node under two names, and provider `i`'s
/// WebSocket `ws[i]` (CONFIG.md 3.4).
pub(crate) fn config_with(
    (fixture, anvil, db): (&Fixture, &Anvil, &TestDb),
    ws: [&str; 2],
) -> service::Config {
    let options = Options {
        metrics: true,
        ..Options::default()
    };
    let mut config = service::config(fixture, (&anvil.url, &database_url(db)), &options);
    let one = format!("rpc_http = [\"{}\"]\n", anvil.url);
    let other = anvil.url.replacen("127.0.0.1", "localhost", 1);
    let two = format!(
        "rpc_http = [\"{}\", \"{other}\"]\nrpc_ws = [\"{}\", \"{}\"]\n",
        anvil.url, ws[0], ws[1]
    );
    assert_eq!(config.text.matches(&one).count(), 1, "{}", config.text);
    config.text = config.text.replacen(&one, &two, 1);
    config
}

/// A process with its database, its stream's recorder and its metrics' URL.
pub(crate) struct Run {
    pub(crate) process: Process,
    pub(crate) db: TestDb,
    pub(crate) recorder: Recorder,
    metrics: String,
}

impl Run {
    /// Starts it with `config` and waits until it serves `head` and its recorder has loaded the snapshot.
    pub(crate) async fn start(config: &service::Config, db: TestDb, log: &Path, head: u64) -> Run {
        let process = Process::start(config, &[], log).await;
        wait_for_synced(&process.base, head).await;
        let recorder = Recorder::start(&process.base, CHAIN);
        recorder.loaded().await;
        let metrics = process.metrics.clone().unwrap();
        Run {
            process,
            db,
            recorder,
            metrics,
        }
    }

    pub(crate) async fn metrics(&self) -> String {
        reqwest::get(&self.metrics)
            .await
            .unwrap()
            .text()
            .await
            .unwrap()
    }
}
