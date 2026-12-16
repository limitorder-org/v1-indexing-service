//! The configuration's keys, with their types and defaults (CONFIG.md 3). Unknown keys refuse the start
//! (`deny_unknown_fields`, CONFIG.md 1 "Strict"); ranges are checked by `super::validate`.

use alloy_primitives::Address;
use serde::Deserialize;
use std::net::SocketAddr;

/// The whole document (CONFIG.md 2).
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// `[service]`.
    #[serde(default)]
    pub service: ServiceConfig,
    /// `[database]`.
    pub database: DatabaseConfig,
    /// `[snapshots]`: only `[snapshots.export]` lives there.
    #[serde(default)]
    pub snapshots: SnapshotsConfig,
    /// `[[chains]]`, one table per deployment.
    #[serde(default)]
    pub chains: Vec<ChainConfig>,
}

/// `[service]` (CONFIG.md 3.1).
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ServiceConfig {
    /// Names the advisory lock (SYNC.md 7.2).
    pub instance: String,
    /// The API's socket address.
    pub listen: SocketAddr,
    /// How followers reach this process as the writer: a URL, or `"ecs"`. None: `http://` + `listen`.
    pub advertise: Option<String>,
    /// Requires `x-api-key` (API.md 1.9).
    pub api_key: Option<String>,
    /// A level or a `tracing` `EnvFilter` directive.
    pub log: String,
    /// The Prometheus exporter's address (SYNC.md 9); none: off.
    pub metrics: Option<SocketAddr>,
    /// The events window, seconds of block time (STATE.md 4.2).
    pub events_window_secs: u32,
    /// How long a takeover's load keeps `/v1/live` at 200 (SYNC.md 7.3).
    pub takeover_grace_secs: u32,
    /// How long a writer stopped by `SIGTERM` goes on writing while a follower prepares to take over (SYNC.md 7.8); 0:
    /// no planned handover.
    pub handover_wait_ms: u32,
    /// Stream connections per process.
    pub max_stream_connections: u32,
    /// Requests per second per key or IP; 0: unlimited.
    pub rate_per_sec: u32,
}

impl Default for ServiceConfig {
    fn default() -> Self {
        Self {
            instance: "default".to_owned(),
            listen: SocketAddr::from(([127, 0, 0, 1], 8080)),
            advertise: None,
            api_key: None,
            log: "info".to_owned(),
            metrics: None,
            events_window_secs: 3_600,
            takeover_grace_secs: 1_800,
            handover_wait_ms: 5_000,
            max_stream_connections: 1_000,
            rate_per_sec: 0,
        }
    }
}

/// `[database]` (CONFIG.md 3.2).
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DatabaseConfig {
    /// A `postgres://` URL; the password from `PGPASSWORD` or in the URL, not both (CONFIG.md 1).
    pub url: String,
    /// Connections.
    #[serde(default = "default_pool")]
    pub pool: u32,
    /// Months of partitions created ahead (SCHEMA.md 5).
    #[serde(default = "default_partitions_ahead")]
    pub partitions_ahead: u32,
    /// For API queries.
    #[serde(default = "default_statement_timeout_ms")]
    pub statement_timeout_ms: u32,
}

fn default_pool() -> u32 {
    32
}
fn default_partitions_ahead() -> u32 {
    2
}
fn default_statement_timeout_ms() -> u32 {
    10_000
}

/// `[snapshots]`.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnapshotsConfig {
    /// `[snapshots.export]`; none: export nothing.
    pub export: Option<ExportConfig>,
}

/// `[snapshots.export]` (CONFIG.md 3.3).
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExportConfig {
    /// The S3 bucket.
    pub bucket: String,
    /// The asymmetric KMS key that signs manifests.
    pub kms_key: String,
    /// The daily export time, `"HH:MMZ"`.
    #[serde(default = "default_at")]
    pub at: String,
    /// Tries a day before the alert.
    #[serde(default = "default_max_attempts")]
    pub max_attempts: u32,
    /// This stack's name.
    pub stack: String,
    /// Whether this stack writes the published pointer.
    #[serde(default)]
    pub publish: bool,
}

fn default_at() -> String {
    "00:00Z".to_owned()
}
fn default_max_attempts() -> u32 {
    5
}

/// `finality` (CONFIG.md 3.4; SYNC.md 3.4).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(untagged)]
pub enum Finality {
    /// A depth below the head.
    Depth(u32),
    /// A block tag.
    Tag(FinalityTag),
}

/// The tags `finality` may name.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FinalityTag {
    /// `"finalized"`.
    Finalized,
    /// `"safe"`.
    Safe,
}

/// One `[[chains]]` table: a deployment (CONFIG.md 3.4).
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChainConfig {
    /// Checked against every provider's `eth_chainId`.
    pub chain_id: u64,
    /// For logs and metrics only.
    pub name: String,
    /// Providers in priority order. Secrets: never logged, only their index (CONFIG.md 1).
    pub rpc_http: Vec<String>,
    /// Agreeing answers a read needs (SYNC.md 3.1).
    #[serde(default = "one")]
    pub rpc_threshold: u32,
    /// SYNC.md 3.2.
    #[serde(default = "default_head_age")]
    pub max_head_age_secs: u32,
    /// SYNC.md 3.2; none: the chain's default (CONFIG.md 3.5).
    #[serde(default)]
    pub max_head_lag_blocks: Option<u32>,
    /// SYNC.md 3.2.
    #[serde(default = "default_quarantine")]
    pub quarantine_secs: u32,
    /// SYNC.md 3.6.
    #[serde(default = "default_disagreement")]
    pub max_disagreement_secs: u32,
    /// Each provider's WebSocket (SYNC.md 3.1, 10.3); `[]` by default.
    #[serde(default)]
    pub rpc_ws: RpcWs,
    /// SYNC.md 3.4.
    #[serde(default = "default_finality")]
    pub finality: Finality,
    /// API.md 2.2.
    #[serde(default = "default_health_lag")]
    pub health_max_lag_blocks: u32,
    /// STATE.md 9.2; 0: off.
    #[serde(default = "default_verify_every")]
    pub verify_every_blocks: u32,
    /// SYNC.md 5.4.
    #[serde(default)]
    pub reconcile_in_backfill: bool,
    /// `"none"` or the https URL of a manifest (SYNC.md 7.1).
    #[serde(default = "default_snapshot_import")]
    pub snapshot_import: String,
    /// A PEM SubjectPublicKeyInfo of a P-256 key; required with a URL.
    pub snapshot_pubkey: Option<String>,
    /// The book and its deployment block.
    pub book: SourceConfig,
    /// The Router source.
    pub router: Option<SourceConfig>,
    /// The Broker source.
    pub broker_factory: Option<SourceConfig>,
    /// The Hosting source; requires the Broker source.
    pub flip_strategy_factory: Option<SourceConfig>,
    /// `[chains.fetch]`.
    #[serde(default)]
    pub fetch: FetchConfig,
    /// `[chains.live]` (SYNC.md 10).
    #[serde(default)]
    pub live: LiveConfig,
}

impl ChainConfig {
    /// `max_head_lag_blocks`, or the chain's default (CONFIG.md 3.5).
    pub fn max_head_lag_blocks(&self) -> u32 {
        self.max_head_lag_blocks
            .unwrap_or(ChainDefaults::of(self.chain_id).max_head_lag_blocks)
    }

    /// `fetch.poll_ms`, or the chain's default (CONFIG.md 3.5).
    pub fn poll_ms(&self) -> u32 {
        self.fetch
            .poll_ms
            .unwrap_or(ChainDefaults::of(self.chain_id).poll_ms)
    }

    /// `[chains.live]` with each unset key at the chain's default (CONFIG.md 3.4, 3.5).
    pub fn live_settings(&self) -> LiveSettings {
        let defaults = ChainDefaults::of(self.chain_id);
        let live = &self.live;
        LiveSettings {
            max_lag_blocks: live.max_lag_blocks.unwrap_or(defaults.max_lag_blocks),
            queue_blocks: live.queue_blocks.unwrap_or(defaults.queue_blocks),
            ws_silence_ms: live.ws_silence_ms.unwrap_or(defaults.ws_silence_ms),
            finalized_poll_ms: live.finalized_poll_ms.unwrap_or(defaults.finalized_poll_ms),
            fetch_hedge_ms: live.fetch_hedge_ms,
            logs_bloom: live.logs_bloom,
            push_empty_blocks: live.push_empty_blocks,
        }
    }
}

/// `rpc_ws` (CONFIG.md 3.4): entry `i` is provider `i`'s WebSocket, none for a provider without one. A single URL is
/// also accepted: it is provider 0's (every other provider has none).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RpcWs {
    entries: Vec<Option<String>>,
    /// Written as a single string, not a list.
    single: bool,
}

impl RpcWs {
    /// Provider `index`'s WebSocket, if it has one.
    pub fn of(&self, index: usize) -> Option<&str> {
        self.entries.get(index).and_then(Option::as_deref)
    }

    /// Every entry as written, `""` read as none.
    pub fn entries(&self) -> &[Option<String>] {
        &self.entries
    }

    /// The single string's form: provider 0's.
    pub fn single(url: &str) -> RpcWs {
        RpcWs {
            entries: vec![Some(url.to_owned())],
            single: true,
        }
    }

    /// A list, one entry per provider.
    pub fn list(entries: Vec<Option<String>>) -> RpcWs {
        RpcWs {
            entries,
            single: false,
        }
    }

    /// Written as a single string (CONFIG.md 3.4: provider 0's, whatever the providers' count).
    pub fn is_single(&self) -> bool {
        self.single
    }
}

impl<'de> Deserialize<'de> for RpcWs {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Form {
            One(String),
            List(Vec<String>),
        }
        let entry = |url: String| (!url.is_empty()).then_some(url);
        Ok(match Form::deserialize(deserializer)? {
            Form::One(url) => RpcWs {
                entries: vec![entry(url)],
                single: true,
            },
            Form::List(urls) => RpcWs::list(urls.into_iter().map(entry).collect()),
        })
    }
}

/// `[chains.live]` (CONFIG.md 3.4): the live mode's keys; a key left out takes the chain's default (CONFIG.md 3.5).
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct LiveConfig {
    /// SYNC.md 10.1: the lag above which the live mode hands over.
    pub max_lag_blocks: Option<u32>,
    /// SYNC.md 10.1, 10.2: the block inputs that may wait.
    pub queue_blocks: Option<u32>,
    /// SYNC.md 10.3: the silence after which a WebSocket is reconnected.
    pub ws_silence_ms: Option<u32>,
    /// SYNC.md 3.4: how often the live mode reads the finalized block.
    pub finalized_poll_ms: Option<u32>,
    /// SYNC.md 10.4 (Hedged asks): how long a read waits on its asks in flight before it also asks a provider that has
    /// named the block; 0 turns this trigger off.
    pub fetch_hedge_ms: u32,
    /// SYNC.md 10.4 (The logs bloom): whether a block's logs are asked for only when its `logsBloom` may hold them.
    pub logs_bloom: bool,
    /// SYNC.md 10.4 (Pushed blocks): whether a block that cannot hold them is taken from the providers' pushed headers.
    pub push_empty_blocks: bool,
}

impl Default for LiveConfig {
    fn default() -> Self {
        Self {
            max_lag_blocks: None,
            queue_blocks: None,
            ws_silence_ms: None,
            finalized_poll_ms: None,
            fetch_hedge_ms: 1_000,
            logs_bloom: false,
            push_empty_blocks: false,
        }
    }
}

/// `[chains.live]` with every key set (CONFIG.md 3.4, 3.5).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LiveSettings {
    /// `live.max_lag_blocks`.
    pub max_lag_blocks: u32,
    /// `live.queue_blocks`.
    pub queue_blocks: u32,
    /// `live.ws_silence_ms`.
    pub ws_silence_ms: u32,
    /// `live.finalized_poll_ms`.
    pub finalized_poll_ms: u32,
    /// `live.fetch_hedge_ms`: 0, off.
    pub fetch_hedge_ms: u32,
    /// `live.logs_bloom`.
    pub logs_bloom: bool,
    /// `live.push_empty_blocks`.
    pub push_empty_blocks: bool,
}

/// CONFIG.md 3.5: the defaults a chain takes from its `chain_id`, by its block time: BSC (56) and BSC testnet (97)
/// take the first column, Robinhood Chain (4663) the second, Base (8453) the third, every other chain the Ethereum
/// column.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ChainDefaults {
    /// `fetch.poll_ms`.
    pub poll_ms: u32,
    /// `max_head_lag_blocks`.
    pub max_head_lag_blocks: u32,
    /// `live.max_lag_blocks`.
    pub max_lag_blocks: u32,
    /// `live.queue_blocks`.
    pub queue_blocks: u32,
    /// `live.ws_silence_ms`.
    pub ws_silence_ms: u32,
    /// `live.finalized_poll_ms`.
    pub finalized_poll_ms: u32,
}

/// The Ethereum column (CONFIG.md 3.5), which every chain not listed takes; BSC differs from it in four keys.
const ETHEREUM: ChainDefaults = ChainDefaults {
    poll_ms: 1_500,
    max_head_lag_blocks: 20,
    max_lag_blocks: 20,
    queue_blocks: 64,
    ws_silence_ms: 30_000,
    finalized_poll_ms: 60_000,
};

impl ChainDefaults {
    /// The column of `chain_id` (CONFIG.md 3.5).
    pub fn of(chain_id: u64) -> ChainDefaults {
        match chain_id {
            56 | 97 => ChainDefaults {
                poll_ms: 300,
                max_lag_blocks: 200,
                ws_silence_ms: 3_000,
                finalized_poll_ms: 3_000,
                ..ETHEREUM
            },
            // about 9.7 blocks a second
            4663 => ChainDefaults {
                poll_ms: 250,             // about 2.5 of its blocks
                max_head_lag_blocks: 100, // about 10 s
                max_lag_blocks: 300,      // about 30 s
                queue_blocks: 512,        // the inputs it takes at its entry
                ws_silence_ms: 2_000,     // about 20 of its blocks
                finalized_poll_ms: 1_000, // `fc` moves each second by the depth
            },
            // about 5 blocks a second
            8453 => ChainDefaults {
                poll_ms: 300,             // about 1.5 of its blocks
                max_head_lag_blocks: 50,  // about 10 s
                max_lag_blocks: 200,      // about 40 s
                queue_blocks: 256,        // the inputs it takes at its entry
                ws_silence_ms: 2_000,     // about 10 of its blocks
                finalized_poll_ms: 1_000, // as on Robinhood Chain
            },
            _ => ETHEREUM,
        }
    }
}

fn one() -> u32 {
    1
}
fn default_head_age() -> u32 {
    30
}
fn default_quarantine() -> u32 {
    600
}
fn default_disagreement() -> u32 {
    60
}
fn default_finality() -> Finality {
    Finality::Tag(FinalityTag::Finalized)
}
fn default_health_lag() -> u32 {
    40
}
fn default_verify_every() -> u32 {
    10_000
}
fn default_snapshot_import() -> String {
    "none".to_owned()
}

/// A source's contract and the block to read it from.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceConfig {
    /// Checksummed or lowercase `0x` and 40 hex digits (CONFIG.md 1).
    pub address: ConfigAddress,
    /// The first block read.
    pub start_block: u64,
}

/// `[chains.fetch]` (SYNC.md 2.1, 2.2).
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct FetchConfig {
    /// The range sizer's first size.
    pub range_initial: u32,
    /// Its largest.
    pub range_max: u32,
    /// Ranges fetched ahead in backfill.
    pub concurrency: u32,
    /// The head poll without a WebSocket; none: the chain's default (CONFIG.md 3.5).
    pub poll_ms: Option<u32>,
}

impl Default for FetchConfig {
    fn default() -> Self {
        Self {
            range_initial: 5_000,
            range_max: 100_000,
            concurrency: 4,
            poll_ms: None,
        }
    }
}

/// An address as CONFIG.md 1 accepts it: lowercase, or mixed case with a valid EIP-55 checksum.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ConfigAddress(pub Address);

impl<'de> Deserialize<'de> for ConfigAddress {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        parse_address(&text)
            .map(ConfigAddress)
            .ok_or_else(|| serde::de::Error::custom("not a lowercase or checksummed address"))
    }
}

/// Parses `0x` and 40 hex digits, all lowercase or checksummed (CONFIG.md 1).
pub(crate) fn parse_address(text: &str) -> Option<Address> {
    let hex = text.strip_prefix("0x")?;
    if hex.len() != 40 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    if hex.bytes().any(|b| b.is_ascii_uppercase()) {
        Address::parse_checksummed(text, None).ok()
    } else {
        text.parse().ok()
    }
}
