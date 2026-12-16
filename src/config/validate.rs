//! The ranges and rules of CONFIG.md 3 that the keys' types alone do not hold. Each refusal names the key's path.

use std::collections::BTreeSet;

use super::ConfigError;
use super::env::Environment;
use super::keys::{ChainConfig, Config, ExportConfig, Finality, ServiceConfig, SourceConfig};

/// Checks every rule of CONFIG.md 3 over a parsed document.
pub(crate) fn check(config: &Config, env: &dyn Environment) -> Result<(), ConfigError> {
    service(&config.service)?;
    let db = &config.database;
    if !(db.url.starts_with("postgres://") || db.url.starts_with("postgresql://")) {
        return Err(refuse("database.url", "not a postgres:// URL"));
    }
    if url_has_password(&db.url) && env.var("PGPASSWORD").is_some() {
        return Err(refuse(
            "database.url",
            "carries a password while PGPASSWORD is also set (CONFIG.md 1)",
        ));
    }
    range("database.pool", db.pool, 4, 512)?;
    range("database.partitions_ahead", db.partitions_ahead, 0, 24)?;
    range(
        "database.statement_timeout_ms",
        db.statement_timeout_ms,
        100,
        600_000,
    )?;
    if let Some(export) = &config.snapshots.export {
        self::export(export)?;
    }
    let mut seen = BTreeSet::new();
    for (index, chain) in config.chains.iter().enumerate() {
        let path = format!("chains[{index}]");
        self::chain(chain, &path)?;
        if !seen.insert((chain.chain_id, chain.book.address)) {
            return Err(refuse(
                &path,
                "repeats another chain's (chain_id, book.address)",
            ));
        }
    }
    Ok(())
}

fn service(service: &ServiceConfig) -> Result<(), ConfigError> {
    let instance_ok = (1..=64).contains(&service.instance.len())
        && service
            .instance
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
    if !instance_ok {
        return Err(refuse("service.instance", "1 to 64 of [a-z0-9-]"));
    }
    if let Some(advertise) = &service.advertise {
        let ok = advertise == "ecs"
            || advertise.starts_with("http://")
            || advertise.starts_with("https://");
        if !ok {
            return Err(refuse(
                "service.advertise",
                "an http or https URL, or \"ecs\"",
            ));
        }
    }
    if let Some(key) = &service.api_key
        && !(16..=256).contains(&key.chars().count())
    {
        return Err(refuse("service.api_key", "16 to 256 characters"));
    }
    if tracing_subscriber::EnvFilter::try_new(&service.log).is_err() {
        return Err(refuse(
            "service.log",
            "not a level or an EnvFilter directive",
        ));
    }
    range(
        "service.events_window_secs",
        service.events_window_secs,
        60,
        86_400,
    )?;
    range(
        "service.takeover_grace_secs",
        service.takeover_grace_secs,
        60,
        86_400,
    )?;
    range(
        "service.handover_wait_ms",
        service.handover_wait_ms,
        0,
        60_000,
    )?;
    range(
        "service.max_stream_connections",
        service.max_stream_connections,
        1,
        100_000,
    )?;
    range("service.rate_per_sec", service.rate_per_sec, 0, 100_000)
}

fn export(export: &ExportConfig) -> Result<(), ConfigError> {
    let stack_ok = (1..=32).contains(&export.stack.len())
        && export
            .stack
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
    if !stack_ok {
        return Err(refuse("snapshots.export.stack", "[a-z0-9-]{1,32}"));
    }
    if parse_export_at(&export.at).is_none() {
        return Err(refuse("snapshots.export.at", "\"HH:MMZ\""));
    }
    if export.max_attempts == 0 {
        return Err(refuse("snapshots.export.max_attempts", "at least 1"));
    }
    if export.bucket.is_empty() || export.kms_key.is_empty() {
        return Err(refuse(
            "snapshots.export",
            "bucket and kms_key are required",
        ));
    }
    Ok(())
}

/// The export time `"HH:MMZ"` as seconds after 00:00 UTC (CONFIG.md 3.3).
pub(crate) fn parse_export_at(at: &str) -> Option<u32> {
    let body = at.strip_suffix('Z')?;
    let (hours, minutes) = body.split_once(':')?;
    let two_digits = |s: &str| s.len() == 2 && s.bytes().all(|b| b.is_ascii_digit());
    if !two_digits(hours) || !two_digits(minutes) {
        return None;
    }
    let (h, m): (u32, u32) = (hours.parse().ok()?, minutes.parse().ok()?);
    (h < 24 && m < 60).then(|| h.checked_mul(3_600)?.checked_add(m.checked_mul(60)?))?
}

fn chain(chain: &ChainConfig, path: &str) -> Result<(), ConfigError> {
    let at = |key: &str| format!("{path}.{key}");
    if chain.chain_id == 0 {
        return Err(refuse(&at("chain_id"), "at least 1"));
    }
    let name_ok = !chain.name.is_empty()
        && chain
            .name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
    if !name_ok {
        return Err(refuse(&at("name"), "[a-z0-9-]"));
    }
    let providers = u32::try_from(chain.rpc_http.len()).unwrap_or(u32::MAX);
    range(&at("rpc_http"), providers, 1, 16)?;
    for (index, url) in chain.rpc_http.iter().enumerate() {
        if !(url.starts_with("http://") || url.starts_with("https://")) {
            return Err(refuse(
                &format!("{path}.rpc_http[{index}]"),
                "not an http or https URL",
            ));
        }
    }
    range(&at("rpc_threshold"), chain.rpc_threshold, 1, providers)?;
    range(&at("max_head_age_secs"), chain.max_head_age_secs, 1, 3_600)?;
    range(
        &at("max_head_lag_blocks"),
        chain.max_head_lag_blocks(),
        1,
        10_000,
    )?;
    range(&at("quarantine_secs"), chain.quarantine_secs, 10, 86_400)?;
    range(
        &at("max_disagreement_secs"),
        chain.max_disagreement_secs,
        1,
        3_600,
    )?;
    rpc_ws(chain, path)?;
    if let Finality::Depth(depth) = chain.finality {
        range(&at("finality"), depth, 1, 10_000)?;
    }
    range(
        &at("health_max_lag_blocks"),
        chain.health_max_lag_blocks,
        1,
        1_000_000,
    )?;
    range(
        &at("verify_every_blocks"),
        chain.verify_every_blocks,
        0,
        10_000_000,
    )?;
    snapshot_import(chain, path)?;
    sources(chain, path)?;
    let fetch = &chain.fetch;
    range(&at("fetch.range_max"), fetch.range_max, 1, 1_000_000)?;
    range(
        &at("fetch.range_initial"),
        fetch.range_initial,
        1,
        fetch.range_max,
    )?;
    range(&at("fetch.concurrency"), fetch.concurrency, 1, 64)?;
    range(&at("fetch.poll_ms"), chain.poll_ms(), 100, 60_000)?;
    live(chain, path)
}

/// `[chains.live]` (CONFIG.md 3.4), with the chain's defaults (3.5).
fn live(chain: &ChainConfig, path: &str) -> Result<(), ConfigError> {
    let at = |key: &str| format!("{path}.{key}");
    let live = chain.live_settings();
    range(&at("live.max_lag_blocks"), live.max_lag_blocks, 1, 100_000)?;
    range(&at("live.queue_blocks"), live.queue_blocks, 4, 10_000)?;
    range(&at("live.ws_silence_ms"), live.ws_silence_ms, 500, 600_000)?;
    range(
        &at("live.finalized_poll_ms"),
        live.finalized_poll_ms,
        500,
        600_000,
    )?;
    range(&at("live.fetch_hedge_ms"), live.fetch_hedge_ms, 0, 60_000)?;
    if live.push_empty_blocks && !live.logs_bloom {
        return Err(refuse(
            &at("live.push_empty_blocks"),
            "needs live.logs_bloom",
        ));
    }
    Ok(())
}

/// `rpc_ws` (CONFIG.md 3.4): empty, or one entry per provider, each a ws or wss URL or `""`; or one ws or wss URL.
fn rpc_ws(chain: &ChainConfig, path: &str) -> Result<(), ConfigError> {
    let entries = chain.rpc_ws.entries();
    if chain.rpc_ws.is_single() && entries.iter().all(Option::is_none) {
        return Err(refuse(&format!("{path}.rpc_ws"), "not a ws or wss URL"));
    }
    if !chain.rpc_ws.is_single() && !entries.is_empty() && entries.len() != chain.rpc_http.len() {
        return Err(refuse(
            &format!("{path}.rpc_ws"),
            "needs one entry per rpc_http entry",
        ));
    }
    for (index, entry) in entries.iter().enumerate() {
        if let Some(url) = entry
            && !(url.starts_with("ws://") || url.starts_with("wss://"))
        {
            let at = if chain.rpc_ws.is_single() {
                format!("{path}.rpc_ws")
            } else {
                format!("{path}.rpc_ws[{index}]")
            };
            return Err(refuse(&at, "not a ws or wss URL"));
        }
    }
    Ok(())
}

fn snapshot_import(chain: &ChainConfig, path: &str) -> Result<(), ConfigError> {
    let at = |key: &str| format!("{path}.{key}");
    if chain.snapshot_import == "none" {
        return Ok(());
    }
    if !snapshot_url_allowed(&chain.snapshot_import) {
        return Err(refuse(
            &at("snapshot_import"),
            "\"none\" or an https URL of a manifest",
        ));
    }
    match &chain.snapshot_pubkey {
        Some(pem) if pem.contains("-----BEGIN PUBLIC KEY-----") => Ok(()),
        Some(_) => Err(refuse(&at("snapshot_pubkey"), "not a PEM public key")),
        None => Err(refuse(
            &at("snapshot_pubkey"),
            "required with a snapshot_import URL",
        )),
    }
}

/// An https URL; a build with the test-only `fault-injection` feature also takes an http URL on the loopback address
/// (ACCEPTANCE.md 1: the local object store stands in for S3 and the HTTPS server of its snapshots).
fn snapshot_url_allowed(url: &str) -> bool {
    if url.starts_with("https://") {
        return true;
    }
    cfg!(feature = "fault-injection") && url.starts_with("http://127.0.0.1:")
}

fn sources(chain: &ChainConfig, path: &str) -> Result<(), ConfigError> {
    if chain.book.start_block == 0 {
        // SYNC.md 7.1: the cursor starts at the block before the book's.
        return Err(refuse(&format!("{path}.book.start_block"), "at least 1"));
    }
    let optional: [(&str, &Option<SourceConfig>); 3] = [
        ("router", &chain.router),
        ("broker_factory", &chain.broker_factory),
        ("flip_strategy_factory", &chain.flip_strategy_factory),
    ];
    for (key, source) in optional {
        if let Some(source) = source
            && source.start_block < chain.book.start_block
        {
            return Err(refuse(
                &format!("{path}.{key}.start_block"),
                "before book.start_block",
            ));
        }
    }
    if chain.flip_strategy_factory.is_some() && chain.broker_factory.is_none() {
        return Err(refuse(
            &format!("{path}.flip_strategy_factory"),
            "requires broker_factory",
        ));
    }
    Ok(())
}

/// Whether a `postgres://` URL carries a password in its user information.
pub(crate) fn url_has_password(url: &str) -> bool {
    let Some((_, rest)) = url.split_once("://") else {
        return false;
    };
    let authority = rest.split(['/', '?']).next().unwrap_or_default();
    authority
        .rsplit_once('@')
        .is_some_and(|(userinfo, _)| userinfo.contains(':'))
}

fn range(path: &str, value: u32, low: u32, high: u32) -> Result<(), ConfigError> {
    if (low..=high).contains(&value) {
        Ok(())
    } else {
        Err(refuse(path, &format!("{value} is outside {low} to {high}")))
    }
}

fn refuse(path: &str, message: &str) -> ConfigError {
    ConfigError::Invalid {
        path: path.to_owned(),
        message: message.to_owned(),
    }
}
