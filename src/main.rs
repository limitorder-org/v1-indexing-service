//! The `olobook-indexer` binary (ARCHITECTURE.md, "Code layout"): `run`, the default, starts the service from its
//! configuration (CONFIG.md 1: `--config <path>` or `OLOBOOK_CONFIG`). The operators' commands, `verify`, `health`
//! and `publish-stack` (SYNC.md 7.4, API.md 2.2, SYNC.md 7.7) are subcommands of the same binary.

#![forbid(unsafe_code)]
#![cfg_attr(
    not(test),
    deny(
        clippy::arithmetic_side_effects,
        clippy::indexing_slicing,
        clippy::wildcard_enum_match_arm
    )
)]

use anyhow::Context;
use clap::{CommandFactory, FromArgMatches, Parser, Subcommand};
use olobook_indexer::config::{self, ProcessEnvironment};
use olobook_indexer::{advertise, process, store, version, writer};
use std::path::PathBuf;
use std::sync::Arc;

/// The process's command line. Its `--version` is the process's version, set at start (`main`).
#[derive(Debug, Parser)]
#[command(name = "olobook-indexer", about = "OloBook's indexing service")]
struct Cli {
    /// The configuration file; without it, the environment variable OLOBOOK_CONFIG holds the document.
    #[arg(long, global = true)]
    config: Option<PathBuf>,
    #[command(subcommand)]
    command: Option<Action>,
}

#[derive(Debug, Subcommand)]
enum Action {
    /// Runs the service (the default).
    Run,
    /// Lifts a deployment's pause (SYNC.md 7.4).
    Unpause {
        /// The deployment: the chain id, or `<chainId>:<book>` (API.md 1.7).
        #[arg(long)]
        chain: String,
        #[command(flatten)]
        queue: Queue,
    },
    /// Rebuilds one deployment from a snapshot or from its start (SYNC.md 7.4).
    ResyncChain {
        /// The deployment.
        #[arg(long)]
        chain: String,
        /// A manifest's URL.
        #[arg(long)]
        snapshot: Option<String>,
        /// From the book's start block.
        #[arg(long)]
        from_start: bool,
        #[command(flatten)]
        queue: Queue,
    },
    /// Drops the oldest month of history (SYNC.md 7.4).
    DropHistoryMonth {
        /// `YYYY-MM`.
        #[arg(long)]
        month: String,
        #[command(flatten)]
        queue: Queue,
    },
    /// Removes a deployment the config no longer names: its rows, its cursor and its row (SYNC.md 7.4).
    RetireChain {
        /// The deployment: `<chainId>:<book>`, always with its book.
        #[arg(long)]
        chain: String,
        #[command(flatten)]
        queue: Queue,
    },
    /// Exports a deployment's snapshot now (SYNC.md 7.4).
    ExportSnapshot {
        /// The deployment.
        #[arg(long)]
        chain: String,
        #[command(flatten)]
        queue: Queue,
    },
    /// Prints a command's row.
    CommandStatus {
        /// The command's id.
        #[arg(long)]
        id: i64,
    },
    /// Cancels a command that is still queued.
    Cancel {
        /// The command's id.
        #[arg(long)]
        id: i64,
    },
    /// Compares the service's snapshot with the chain at its block (SYNC.md 7.4, STATE.md 9.2).
    Verify {
        /// The deployment.
        #[arg(long)]
        chain: String,
        /// The service's API; default this config's `service.listen`.
        #[arg(long)]
        api: Option<String>,
    },
    /// The container health check: `GET /v1/live` of this process (API.md 2.2).
    Health,
    /// Hands each deployment's published snapshot pointer to this stack (SYNC.md 7.7 step 4).
    PublishStack,
}

/// Every command's queueing options (SYNC.md 7.4).
#[derive(Debug, clap::Args)]
struct Queue {
    /// Seconds to wait for the result; 0 returns once queued.
    #[arg(long, default_value_t = 600)]
    wait: u64,
    /// The idempotency key; default a random one.
    #[arg(long)]
    idempotency_key: Option<String>,
    /// Who or what asks; default the user and host.
    #[arg(long)]
    by: Option<String>,
}

fn main() -> anyhow::Result<()> {
    let env = ProcessEnvironment;
    // API.md 2.1: the release this process is, which `--version` prints too; any value of OLOBOOK_VERSION but a version
    // refuses the start. clap without its `string` feature takes a `&'static str`: the one copy lives as long as the
    // process.
    let version = version::of_process()?;
    let shown: &'static str = version.clone().leak();
    let cli = Cli::from_arg_matches(&Cli::command().version(shown).get_matches())
        .unwrap_or_else(|error| error.exit());
    let source = config::source(cli.config, &env)?;
    let config = config::load(&source, &env)?;
    tracing_subscriber::fmt()
        .json()
        .with_env_filter(tracing_subscriber::EnvFilter::try_new(&config.service.log)?)
        .init();
    // One crypto provider for every TLS client (the RPC providers, PostgreSQL, the object store).
    rustls::crypto::ring::default_provider()
        .install_default()
        .map_err(|_| anyhow::anyhow!("a TLS crypto provider is installed already"))?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let command = cli.command.unwrap_or(Action::Run);
    let code = match command {
        Action::Run => {
            runtime.block_on(run(config, version))?;
            0
        }
        Action::Health => runtime.block_on(health(&config)),
        Action::PublishStack => runtime.block_on(publish_stack(&config))?,
        Action::Verify { chain, api } => runtime.block_on(verify(&config, &chain, api))?,
        other @ (Action::Unpause { .. }
        | Action::ResyncChain { .. }
        | Action::DropHistoryMonth { .. }
        | Action::ExportSnapshot { .. }
        | Action::RetireChain { .. }
        | Action::CommandStatus { .. }
        | Action::Cancel { .. }) => runtime.block_on(operate(&config, other))?,
    };
    std::process::exit(code)
}

/// The binary's `health` (API.md 2.2): `GET /v1/live` from the process's own `service.listen` (an unspecified address
/// at the loopback), 0 on a `200`, 1 on any other answer, a refused connection, or no answer within 5 seconds.
async fn health(config: &config::Config) -> i32 {
    let mut addr = config.service.listen;
    if addr.ip().is_unspecified() {
        addr.set_ip(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST));
    }
    let answer = reqwest::Client::new()
        .get(format!("http://{addr}/v1/live"))
        .timeout(std::time::Duration::from_secs(5))
        .send()
        .await;
    match answer {
        Ok(response) if response.status().as_u16() == 200 => 0,
        _ => 1,
    }
}

/// `verify` (SYNC.md 7.4): one JSON line with the snapshot's block and the differences; exit code 0 when the state
/// agrees, 1 with differences, 2 when it could not decide.
async fn verify(config: &config::Config, chain: &str, api: Option<String>) -> anyhow::Result<i32> {
    use olobook_indexer::api::state::paths;
    let Some(found) = config
        .chains
        .iter()
        .zip(paths(&config.chains))
        .find(|(_, path)| path == chain)
        .map(|(c, _)| c.clone())
    else {
        return Ok(olobook_indexer::commands::cli::refused(
            "unknown_deployment",
            "the config does not name the deployment",
        ));
    };
    let base = api.unwrap_or_else(|| {
        let mut addr = config.service.listen;
        if addr.ip().is_unspecified() {
            addr.set_ip(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST));
        }
        format!("http://{addr}")
    });
    let rpc = writer::providers(&found, &reqwest::Client::new()).map_err(|e| anyhow::anyhow!(e))?;
    let url = format!("{}/v1/{chain}/snapshot", base.trim_end_matches('/'));
    let answer =
        olobook_indexer::verify::from_api(&rpc, &found, (&url, config.service.api_key.as_deref()))
            .await;
    let (line, code) = match answer {
        Ok(verdict) => {
            let differences: Vec<serde_json::Value> = verdict
                .differences
                .iter()
                .map(olobook_indexer::verify::Difference::json)
                .collect();
            let code = i32::from(!differences.is_empty());
            (
                serde_json::json!({ "block": verdict.block, "hash": format!("{:#x}", verdict.hash), "differences": differences }),
                code,
            )
        }
        Err(error) => (
            serde_json::json!({ "error": "no_verdict", "message": error.to_string() }),
            2,
        ),
    };
    use std::io::Write;
    writeln!(std::io::stdout().lock(), "{line}").ok();
    Ok(code)
}

/// `publish-stack` (SYNC.md 7.7 step 4): one JSON line per deployment of the config, in its order; exit code 0 when the
/// published pointer of every one names this stack's manifest, 1 when one does not (no manifest of this stack, or an
/// error), 4 without `[snapshots.export]`. It takes no lock and touches no database.
async fn publish_stack(config: &config::Config) -> anyhow::Result<i32> {
    use olobook_indexer::snapshot::export::{self, Handed};
    let Some(setup) = writer::export_setup(config).await else {
        return Ok(olobook_indexer::commands::cli::refused(
            "export_not_configured",
            "the config has no [snapshots.export]",
        ));
    };
    let objects =
        olobook_indexer::snapshot::objects::Objects::of(&setup.config.bucket, setup.aws.as_ref())?;
    let mut code = 0;
    for chain in &config.chains {
        let deployment = serde_json::json!({
            "chainId": chain.chain_id,
            "book": format!("{:#x}", chain.book.address.0),
            "stack": setup.config.stack,
        });
        let (outcome, done) = match export::publish_stack(&objects, &setup.config, chain).await {
            Ok(Handed::Published {
                block,
                object,
                from,
            }) => (
                serde_json::json!({ "result": "published", "block": block, "object": object, "from": from }),
                true,
            ),
            Ok(Handed::Already { block }) => (
                serde_json::json!({ "result": "already", "block": block }),
                true,
            ),
            Ok(Handed::NoManifest) => (serde_json::json!({ "result": "no_manifest" }), false),
            Err(error) => (
                serde_json::json!({ "result": "error", "message": error.to_string() }),
                false,
            ),
        };
        let mut line = deployment;
        if let (Some(line), serde_json::Value::Object(outcome)) = (line.as_object_mut(), outcome) {
            line.extend(outcome);
        }
        use std::io::Write;
        writeln!(std::io::stdout().lock(), "{line}").ok();
        if !done {
            code = 1;
        }
    }
    Ok(code)
}

/// An operator's command or table subcommand (SYNC.md 7.4): its exit code.
async fn operate(config: &config::Config, command: Action) -> anyhow::Result<i32> {
    use olobook_indexer::commands::{cli, names};
    let env = ProcessEnvironment;
    let pool = store::pool(&config.database, &env)
        .await
        .context("connecting to the database")?;
    let request = |command, chain: Option<String>, params, queue: Queue| cli::Request {
        command,
        chain,
        params,
        wait_secs: queue.wait,
        key: queue.idempotency_key,
        by: queue.by,
    };
    let timing = cli::Timing::default();
    let code = match command {
        Action::Unpause { chain, queue } => {
            let request = request(names::UNPAUSE, Some(chain), serde_json::json!({}), queue);
            cli::queue_and_wait(config, &pool, &request, timing).await?
        }
        Action::ExportSnapshot { chain, queue } => {
            let request = request(names::EXPORT, Some(chain), serde_json::json!({}), queue);
            cli::queue_and_wait(config, &pool, &request, timing).await?
        }
        Action::RetireChain { chain, queue } => {
            let request = request(names::RETIRE, Some(chain), serde_json::json!({}), queue);
            cli::queue_and_wait(config, &pool, &request, timing).await?
        }
        Action::ResyncChain {
            chain,
            snapshot,
            from_start,
            queue,
        } => {
            let params = match (snapshot, from_start) {
                (Some(url), false) => serde_json::json!({ "snapshot": url }),
                (None, true) => serde_json::json!({ "fromStart": true }),
                _ => return Ok(cli::refused("usage", "one of --snapshot and --from-start")),
            };
            cli::queue_and_wait(
                config,
                &pool,
                &request(names::RESYNC, Some(chain), params, queue),
                timing,
            )
            .await?
        }
        Action::DropHistoryMonth { month, queue } => {
            let params = serde_json::json!({ "month": month });
            cli::queue_and_wait(
                config,
                &pool,
                &request(names::DROP_MONTH, None, params, queue),
                timing,
            )
            .await?
        }
        Action::CommandStatus { id } => cli::command_status(&pool, id).await?,
        Action::Cancel { id } => cli::cancel(&pool, id).await?,
        Action::Run | Action::Health | Action::Verify { .. } | Action::PublishStack => cli::REFUSED,
    };
    pool.close().await;
    Ok(code)
}

/// SCHEMA.md (opening section): migrations run at start, before anything else touches the database; then the process
/// is the writer once its lock is granted (SYNC.md 7.2), until `SIGTERM` (SYNC.md 7.6). Exit code 3: no longer the
/// writer. Its API reports `version` (API.md 2.1).
async fn run(config: config::Config, version: String) -> anyhow::Result<()> {
    let env = ProcessEnvironment;
    let options = store::connect_options(&config.database, &env).context("the database URL")?;
    let pool = store::pool(&config.database, &env)
        .await
        .context("connecting to the database")?;
    store::migrate::run(&pool)
        .await
        .context("migrating the database")?;
    tracing::info!(
        deployments = config.chains.len(),
        rebuild_epoch = store::migrate::rebuild_epoch()?,
        reducer_version = olobook_core::REDUCER_VERSION,
        "migrated"
    );
    let endpoint = advertise::resolve(
        config.service.advertise.as_deref(),
        config.service.listen,
        &env,
    )
    .await?;
    if let Some(addr) = config.service.metrics {
        olobook_indexer::metrics::install(addr)
            .map_err(|e| anyhow::anyhow!("the metrics exporter: {e}"))?;
    }
    let shutdown = olobook_indexer::shutdown::Shutdown::default();
    let listener = tokio::net::TcpListener::bind(config.service.listen)
        .await
        .context("binding service.listen")?;
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let signals = {
        let shutdown = shutdown.clone();
        // SYNC.md 7.6, 7.8: SIGTERM or SIGINT is a planned stop, before which a writer hands over; a second, at once
        tokio::spawn(async move {
            tokio::select! {
                _ = terminate.recv() => {}
                _ = tokio::signal::ctrl_c() => {}
            }
            tracing::info!("shutting down");
            shutdown.terminate();
            tokio::select! {
                _ = terminate.recv() => {}
                _ = tokio::signal::ctrl_c() => {}
            }
            tracing::info!("stopping at once");
            shutdown.stop_now();
        })
    };
    let exit = process::run(
        Arc::new(config),
        version,
        (pool.clone(), options),
        (endpoint, listener),
        shutdown.clone(),
    )
    .await;
    shutdown.stop_now();
    signals.abort();
    pool.close().await;
    match exit.context("the writer")? {
        writer::Exit::Shutdown => Ok(()),
        writer::Exit::Deposed => {
            tracing::error!(
                "the writer role ended: no longer the writer, or a write of unknown outcome"
            );
            std::process::exit(3)
        }
        writer::Exit::ReducerMismatch(message) | writer::Exit::Defect(message) => {
            Err(anyhow::anyhow!(message))
        }
    }
}
