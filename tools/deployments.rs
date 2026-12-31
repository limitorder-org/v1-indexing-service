//! The deployments the fork test (tools/fork, VERIFICATION.md 6) and the provider probe (tools/probe, VERIFICATION.md
//! 7) run against, read from a TOML file: `tools/deployments.toml`, or the file `OLOBOOK_DEPLOYMENTS` names.
//! `tools/deployments.example.toml` shows every key. Its tables:
//!
//! - `[contracts.<name>]`: a set of a deployment's four contracts (CONFIG.md 3.4's `book`, `router`, `broker_factory`
//!   and `flip_strategy_factory`), which a deployment names by `contracts`, as one set may be deployed at the same
//!   addresses on several chains;
//! - `[snapshots]`: a store of published snapshots (STATE.md 8.2), its `url` and the PEM of the public key its
//!   manifests are signed with (`pubkey`, CONFIG.md 3.4's `snapshot_pubkey`);
//! - `[fork.<name>]`: a deployment the fork test runs on (`tools/fork/run.sh <name>`): its chain, its contracts and
//!   their start blocks, its wrapped native token, the tokens a new market may list (the first the book has not
//!   registered), a price near the market's own, `mantissa × 10^exp10` quote tokens a base token (OLO_INDEXING 1.2's
//!   grid), that the run's orders rest around, where its holders are searched for, and whether its processes start
//!   from the store's published snapshot of it (`from_snapshot`) or replay from the start blocks;
//! - `[probe.<name>]`: a deployment the provider probe reads (`tools/probe/run.sh <name>`): its chain, its contracts,
//!   how long it waits for the WebSocket's heads, how far below a provider's head it reads the state, and how long it
//!   watches the providers' pushed headers side by side.
//!
//! Every key is required but `from_snapshot`, and none other is known.

use alloy_primitives::Address;
use olobook_core::state::DeploymentConfig;
use serde::Deserialize;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

/// The variable naming another file than `tools/deployments.toml`.
pub(crate) const VARIABLE: &str = "OLOBOOK_DEPLOYMENTS";

/// The fork test's own deployment, the acceptance chain's, which no file names (tools/fork/chain.rs).
const ACCEPTANCE: &str = "acceptance";

/// The file the tools read: `OLOBOOK_DEPLOYMENTS`, else `tools/deployments.toml`.
pub(crate) fn path() -> PathBuf {
    std::env::var_os(VARIABLE).map_or_else(
        || {
            PathBuf::from(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tools/deployments.toml"
            ))
        },
        PathBuf::from,
    )
}

/// A deployment's four contracts.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Contracts {
    pub(crate) book: Address,
    pub(crate) router: Address,
    pub(crate) broker_factory: Address,
    pub(crate) flip_strategy_factory: Address,
}

/// Where the fork test's holder search (`Fork::holder`) reads a token's `Transfer`s: its windows' blocks, the first
/// one's and the widest's, and the blocks back from the head it reads at most.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Holders {
    pub(crate) windows: (u64, u64),
    pub(crate) reach: u64,
}

/// A snapshot the fork test's processes start from (CONFIG.md 3.4 `snapshot_import`, STATE.md 8.3): a manifest's URL
/// and the PEM of the public key that verifies it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Snapshot {
    pub(crate) url: String,
    pub(crate) pubkey: String,
}

/// A deployment of the fork test: its chain and name, its sources and their start blocks, its wrapped native token,
/// the tokens a new market may list, the price its orders rest around (`mantissa`, `exp10`), where its holders are
/// searched for, and the snapshot its processes start from, none for a replay from the start blocks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ForkDeployment {
    pub(crate) chain_id: u64,
    pub(crate) name: String,
    pub(crate) book: (Address, u64),
    pub(crate) router: (Address, u64),
    pub(crate) broker_factory: (Address, u64),
    pub(crate) flip_factory: (Address, u64),
    pub(crate) wrapped_native: Address,
    pub(crate) new_tokens: Vec<Address>,
    pub(crate) price: (u32, i32),
    pub(crate) holders: Holders,
    pub(crate) snapshot: Option<Snapshot>,
}

/// A deployment of the provider probe: its chain and book, how long it waits for the WebSocket's heads, how far below a
/// provider's head it reads the state, and how long it watches the pushed headers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ProbeDeployment {
    pub(crate) config: DeploymentConfig,
    pub(crate) wait: Duration,
    pub(crate) state_depth: u64,
    pub(crate) watch: Duration,
}

/// The `[snapshots]` table.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Store {
    pub(crate) url: String,
    pub(crate) pubkey: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct StartBlocks {
    book: u64,
    router: u64,
    broker_factory: u64,
    flip_strategy_factory: u64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ForkEntry {
    chain_id: u64,
    contracts: String,
    start_blocks: StartBlocks,
    wrapped_native: Address,
    new_tokens: Vec<Address>,
    price: (u32, i32),
    holders: Holders,
    #[serde(default)]
    from_snapshot: bool,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ProbeEntry {
    chain_id: u64,
    contracts: String,
    wait_secs: u64,
    state_depth: u64,
    watch_secs: u64,
}

/// The file's tables.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Deployments {
    #[serde(default)]
    contracts: BTreeMap<String, Contracts>,
    snapshots: Option<Store>,
    #[serde(default)]
    fork: BTreeMap<String, ForkEntry>,
    #[serde(default)]
    probe: BTreeMap<String, ProbeEntry>,
}

impl Deployments {
    /// The file at `path`, or why it cannot be read.
    pub(crate) fn read(path: &Path) -> Result<Deployments, String> {
        let text = std::fs::read_to_string(path).map_err(|error| {
            format!(
                "{}: {error} (copy tools/deployments.example.toml to tools/deployments.toml and give it your \
                 deployments, or name a file in {VARIABLE})",
                path.display()
            )
        })?;
        Deployments::parse(&text).map_err(|error| format!("{}: {error}", path.display()))
    }

    /// The file's text parsed, or why it is refused: an unknown or missing key, a deployment naming contracts the
    /// file does not hold, a fork deployment from a snapshot without `[snapshots]`, or one named `acceptance`.
    pub(crate) fn parse(text: &str) -> Result<Deployments, String> {
        let file: Deployments = toml::from_str(text).map_err(|error| error.to_string())?;
        let named = file
            .fork
            .iter()
            .map(|(name, entry)| (format!("fork.{name}"), &entry.contracts))
            .chain(
                file.probe
                    .iter()
                    .map(|(name, entry)| (format!("probe.{name}"), &entry.contracts)),
            );
        for (deployment, contracts) in named {
            if !file.contracts.contains_key(contracts) {
                return Err(format!(
                    "{deployment} names the contracts {contracts:?}, which no [contracts.{contracts}] holds"
                ));
            }
        }
        if file.snapshots.is_none()
            && let Some((name, _)) = file.fork.iter().find(|(_, entry)| entry.from_snapshot)
        {
            return Err(format!(
                "fork.{name} starts from a snapshot, but the file has no [snapshots]"
            ));
        }
        if file.fork.contains_key(ACCEPTANCE) {
            return Err(format!(
                "fork.{ACCEPTANCE} is the fork test's own deployment, the acceptance chain's"
            ));
        }
        Ok(file)
    }

    /// The store of published snapshots, when the file has one.
    pub(crate) fn store(&self) -> Option<&Store> {
        self.snapshots.as_ref()
    }

    fn contracts(&self, name: &str) -> Result<Contracts, String> {
        self.contracts
            .get(name)
            .copied()
            .ok_or_else(|| format!("no contracts {name:?}"))
    }

    /// The fork test's deployment `name`, with the store's published snapshot of it (STATE.md 8.2: its pointer
    /// `<url>/<chainId>/<book>/latest.json`) when it starts from one; or which deployments there are.
    pub(crate) fn fork(&self, name: &str) -> Result<ForkDeployment, String> {
        let entry = self.fork.get(name).ok_or_else(|| {
            let names: Vec<&str> = self.fork.keys().map(String::as_str).collect();
            format!(
                "no fork deployment {name:?}: {} or {ACCEPTANCE}",
                names.join(", ")
            )
        })?;
        let contracts = self.contracts(&entry.contracts)?;
        let snapshot = match (&self.snapshots, entry.from_snapshot) {
            (Some(store), true) => Some(Snapshot {
                url: format!(
                    "{}/{}/{:#x}/latest.json",
                    store.url.trim_end_matches('/'),
                    entry.chain_id,
                    contracts.book
                ),
                pubkey: store.pubkey.clone(),
            }),
            _ => None,
        };
        let blocks = &entry.start_blocks;
        Ok(ForkDeployment {
            chain_id: entry.chain_id,
            name: name.to_owned(),
            book: (contracts.book, blocks.book),
            router: (contracts.router, blocks.router),
            broker_factory: (contracts.broker_factory, blocks.broker_factory),
            flip_factory: (
                contracts.flip_strategy_factory,
                blocks.flip_strategy_factory,
            ),
            wrapped_native: entry.wrapped_native,
            new_tokens: entry.new_tokens.clone(),
            price: entry.price,
            holders: entry.holders,
            snapshot,
        })
    }

    /// The provider probe's deployment `name`; or which deployments there are.
    pub(crate) fn probe(&self, name: &str) -> Result<ProbeDeployment, String> {
        let entry = self.probe.get(name).ok_or_else(|| {
            let names: Vec<&str> = self.probe.keys().map(String::as_str).collect();
            format!("no probe deployment {name:?}: {}", names.join(", "))
        })?;
        let contracts = self.contracts(&entry.contracts)?;
        Ok(ProbeDeployment {
            config: DeploymentConfig {
                chain_id: entry.chain_id,
                book: contracts.book,
            },
            wait: Duration::from_secs(entry.wait_secs),
            state_depth: entry.state_depth,
            watch: Duration::from_secs(entry.watch_secs),
        })
    }
}
