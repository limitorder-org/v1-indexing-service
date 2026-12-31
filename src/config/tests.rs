//! Tests of the configuration against CONFIG.md 1 to 3.

use alloy_primitives::Address;
use std::collections::BTreeMap;

use super::validate::{parse_export_at, url_has_password};
use super::*;

/// CONFIG.md 2's example, verbatim.
const EXAMPLE: &str = r#"
[service]
instance = "prod"                      # the advisory lock's name (SYNC.md 7.2)
listen = "0.0.0.0:8080"
advertise = "ecs"                      # how a follower reaches this process when it is the writer
api_key = "${API_KEY}"                 # optional
log = "info"
metrics = "0.0.0.0:9090"
events_window_secs = 3600
max_stream_connections = 1000
rate_per_sec = 0                       # 0: unlimited

[database]
url = "${DATABASE_URL}"                # without the password, which PGPASSWORD gives (section 1)
pool = 32
partitions_ahead = 2
statement_timeout_ms = 10000

[snapshots.export]                     # omit to export nothing
bucket = "my-olobook-snapshots"
kms_key = "${SNAPSHOT_KMS_KEY}"
at = "00:00Z"
stack = "r7-e1-a"
publish = true

[[chains]]
chain_id = 56
name = "bsc"
rpc_http = ["${BSC_RPC_1}", "${BSC_RPC_2}", "${BSC_RPC_3}"]
rpc_threshold = 2
max_head_age_secs = 30
max_head_lag_blocks = 20
quarantine_secs = 600
max_disagreement_secs = 60
rpc_ws = ["${BSC_WS_1}", "", "ws://c.example"]
finality = "finalized"
health_max_lag_blocks = 40
verify_every_blocks = 10000
snapshot_import = "none"
routers = ["0x2222222222222222222222222222222222222222", "0x5555555555555555555555555555555555555555"]
broker_factories = ["0x3333333333333333333333333333333333333333"]
flip_strategy_factories = [
  { address = "0x4444444444444444444444444444444444444444", broker_factory = "0x3333333333333333333333333333333333333333" },
]

  [chains.book]
  address = "0x1111111111111111111111111111111111111111"
  start_block = 1000000

  [chains.fetch]
  range_initial = 5000
  range_max = 100000
  concurrency = 4
  poll_ms = 1000
"#;

fn env(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

fn example_env() -> BTreeMap<String, String> {
    env(&[
        ("API_KEY", "test-api-key-not-a-secret"),
        ("DATABASE_URL", "postgres://indexer@localhost:5432/olobook"),
        ("SNAPSHOT_KMS_KEY", "alias/my-olobook-signing"),
        ("BSC_RPC_1", "https://a.example/key1"),
        ("BSC_RPC_2", "https://b.example/key2"),
        ("BSC_RPC_3", "https://c.example/key3"),
        ("BSC_WS_1", "wss://a.example/key1"),
    ])
}

fn invalid_path(result: Result<Config, ConfigError>) -> String {
    match result {
        Err(ConfigError::Invalid { path, .. } | ConfigError::Key { path, .. }) => path,
        other => panic!("expected a refusal naming a key, got {other:?}"),
    }
}

/// Spec: CONFIG 2 (the example), 3 (its keys and defaults)
#[test]
fn the_example_parses() {
    let config = parse(EXAMPLE, &example_env()).unwrap();
    assert_eq!(config.service.instance, "prod");
    assert_eq!(config.service.takeover_grace_secs, 1_800);
    assert_eq!(config.service.stop_delay_ms, 20_000);
    assert_eq!(config.service.handover_wait_ms, 5_000);
    assert_eq!(
        config.database.url,
        "postgres://indexer@localhost:5432/olobook"
    );
    let export = config.snapshots.export.as_ref().unwrap();
    assert!(export.publish);
    assert_eq!(export.max_attempts, 5);
    let chain = &config.chains[0];
    assert_eq!(chain.rpc_http[2], "https://c.example/key3");
    assert_eq!(chain.finality, Finality::Tag(FinalityTag::Finalized));
    assert!(!chain.reconcile_in_backfill);
    assert_eq!(chain.book.start_block, 1_000_000);
    assert_eq!(
        format!("{:#x}", chain.book.address.0),
        "0x1111111111111111111111111111111111111111"
    );
    let [router, broker_factory, flip_factory, second_router] =
        [0x22, 0x33, 0x44, 0x55].map(Address::repeat_byte);
    let expected = Sources {
        routers: vec![router, second_router],
        broker_factories: vec![broker_factory],
        flip_factories: vec![FlipFactory {
            address: flip_factory,
            broker_factory,
        }],
    };
    assert_eq!(chain.sources(), expected);
}

/// Spec: CONFIG 1 (Source: exactly one of --config and OLOBOOK_CONFIG; neither reads no default file)
#[test]
fn exactly_one_source() {
    let with = env(&[(CONFIG_VAR, "x")]);
    let none = env(&[]);
    assert!(matches!(
        source(Some("a.toml".into()), &with),
        Err(ConfigError::TwoSources)
    ));
    assert!(matches!(source(None, &none), Err(ConfigError::NoSource)));
    assert_eq!(source(None, &with).unwrap(), ConfigSource::Text("x".into()));
    assert_eq!(
        source(Some("a.toml".into()), &none).unwrap(),
        ConfigSource::File("a.toml".into())
    );
}

/// Spec: CONFIG 1 (Strict: an unknown key, a wrong type or a value outside its range refuses the start with the key's
/// path)
#[test]
fn unknown_keys_and_wrong_types_name_their_path() {
    let unknown = EXAMPLE.replace("poll_ms = 1000", "poll_ms = 1000\npoll_secs = 1");
    assert_eq!(
        invalid_path(parse(&unknown, &example_env())),
        "chains[0].fetch.poll_secs"
    );
    let wrong = EXAMPLE.replace("pool = 32", "pool = \"32\"");
    assert_eq!(invalid_path(parse(&wrong, &example_env())), "database.pool");
    // a table the configuration does not know is an unknown key
    let text = format!("{EXAMPLE}  [chains.unknown]\n  delay_ms = 1\n");
    assert_eq!(
        invalid_path(parse(&text, &example_env())),
        "chains[0].unknown"
    );
}

/// Spec: CONFIG 1 (a non-string key MAY be given as exactly one `${NAME}`, read as the key's type), 3.4
#[test]
fn every_non_string_key_reads_from_the_environment() {
    let mut text = String::from(
        "[service]\nevents_window_secs = \"${A}\"\ntakeover_grace_secs = \"${A}\"\nstop_delay_ms = \"${A}\"\n\
         handover_wait_ms = \"${A}\"\n\
         max_stream_connections = \"${A}\"\nrate_per_sec = \"${A}\"\n\
         [database]\nurl = \"postgres://h/d\"\npool = \"${S}\"\npartitions_ahead = \"${S}\"\n\
         statement_timeout_ms = \"${A}\"\n\
         [snapshots.export]\nbucket = \"b\"\nkms_key = \"k\"\nstack = \"s\"\nmax_attempts = \"${S}\"\n\
         publish = \"${T}\"\n[[chains]]\nname = \"c\"\nrpc_http = [\"http://x\"]\n",
    );
    for key in [
        "chain_id",
        "rpc_threshold",
        "max_head_age_secs",
        "max_head_lag_blocks",
        "quarantine_secs",
        "max_disagreement_secs",
        "finality",
        "health_max_lag_blocks",
        "verify_every_blocks",
    ] {
        let var = if key == "rpc_threshold" { "ONE" } else { "S" };
        text.push_str(&format!("{key} = \"${{{var}}}\"\n"));
    }
    text.push_str("reconcile_in_backfill = \"${T}\"\n");
    text.push_str(&format!(
        "[chains.book]\naddress = \"0x{}\"\nstart_block = \"${{S}}\"\n",
        "11".repeat(20)
    ));
    text.push_str(
        "[chains.fetch]\nrange_initial = \"${S}\"\nrange_max = \"${A}\"\nconcurrency = \"${S}\"\n\
         poll_ms = \"${A}\"\n[chains.live]\nmax_lag_blocks = \"${A}\"\nqueue_blocks = \"${S}\"\n\
         ws_silence_ms = \"${A}\"\nfinalized_poll_ms = \"${A}\"\nfetch_hedge_ms = \"${A}\"\n\
         logs_bloom = \"${T}\"\npush_headers = \"${T}\"\n",
    );
    let vars = env(&[("A", "600"), ("S", "12"), ("T", "true"), ("ONE", "1")]);
    let config = parse(&text, &vars).unwrap();
    assert_eq!(config.service.rate_per_sec, 600);
    assert_eq!(config.chains[0].finality, Finality::Depth(12));
    assert!(config.chains[0].reconcile_in_backfill);
    assert!(config.snapshots.export.unwrap().publish);
    assert_eq!(config.chains[0].fetch.poll_ms, Some(600));
    assert_eq!(config.chains[0].live.queue_blocks, Some(12));
    assert_eq!(config.chains[0].max_head_lag_blocks(), 12);
    assert_eq!(config.chains[0].live.finalized_poll_ms, Some(600));
    assert_eq!(config.chains[0].live.fetch_hedge_ms, 600);
    assert!(config.chains[0].live.logs_bloom && config.chains[0].live.push_headers);
    assert_eq!(super::env::TYPED_KEYS.len(), 34);
    assert_eq!(config.service.stop_delay_ms, 600);
    assert_eq!(config.service.handover_wait_ms, 600);
    // the earlier name of a key, which the file cannot set beside the present one (3.4)
    let earlier = parse(&text.replace("push_headers", "push_empty_blocks"), &vars).unwrap();
    assert!(earlier.chains[0].live.push_headers);
}

/// Spec: CONFIG 1 (the database password: a URL with a password while PGPASSWORD is set refuses the start)
#[test]
fn a_password_in_both_places_is_refused() {
    let mut vars = example_env();
    vars.insert(
        "DATABASE_URL".into(),
        "postgres://u:p%40ss@localhost/d".into(),
    );
    assert!(parse(EXAMPLE, &vars).is_ok());
    vars.insert("PGPASSWORD".into(), "secret".into());
    assert_eq!(invalid_path(parse(EXAMPLE, &vars)), "database.url");
    assert!(!url_has_password("postgres://u@h/d?sslmode=require"));
    assert!(url_has_password("postgres://u:p@localhost:5432/d"));
}

/// Spec: CONFIG 1 (Addresses: checksummed or lowercase)
#[test]
fn addresses_are_checksummed_or_lowercase() {
    let book =
        |address: &str| EXAMPLE.replace("0x1111111111111111111111111111111111111111", address);
    // EIP-55's checksum of 0xaa..aa, its lowercase form, and the checksum with one letter's case changed
    let checksummed = book("0xaAaAaAaaAaAaAaaAaAAAAAAAAaaaAaAaAaaAaaAa");
    assert!(parse(&checksummed, &example_env()).is_ok());
    let lower = book("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
    assert!(parse(&lower, &example_env()).is_ok());
    let bad = book("0xAAaAaAaaAaAaAaaAaAAAAAAAAaaaAaAaAaaAaaAa");
    assert_eq!(
        invalid_path(parse(&bad, &example_env())),
        "chains[0].book.address"
    );
}

/// Spec: CONFIG 3.1 to 3.4 (ranges, `service.stop_delay_ms` and `service.handover_wait_ms` 0 to 60,000 included;
/// snapshot_pubkey required with a URL)
#[test]
fn ranges_and_rules() {
    let cases = [
        (
            "rpc_threshold = 2",
            "rpc_threshold = 4",
            "chains[0].rpc_threshold",
        ),
        ("pool = 32", "pool = 3", "database.pool"),
        (
            "instance = \"prod\"",
            "instance = \"prod\"\nstop_delay_ms = 60001",
            "service.stop_delay_ms",
        ),
        (
            "instance = \"prod\"",
            "instance = \"prod\"\nhandover_wait_ms = 60001",
            "service.handover_wait_ms",
        ),
        (
            "concurrency = 4",
            "concurrency = 65",
            "chains[0].fetch.concurrency",
        ),
        (
            "instance = \"prod\"",
            "instance = \"Prod\"",
            "service.instance",
        ),
        ("at = \"00:00Z\"", "at = \"24:00Z\"", "snapshots.export.at"),
        (
            "snapshot_import = \"none\"",
            "snapshot_import = \"https://x/latest.json\"",
            "chains[0].snapshot_pubkey",
        ),
    ];
    for (from, to, path) in cases {
        let text = EXAMPLE.replacen(from, to, 1);
        assert_eq!(invalid_path(parse(&text, &example_env())), path, "{to}");
    }
    for bound in [0, 60_000] {
        let written = format!("instance = \"prod\"\nstop_delay_ms = {bound}");
        let text = EXAMPLE.replacen("instance = \"prod\"", &written, 1);
        let config = parse(&text, &example_env()).unwrap();
        assert_eq!(config.service.stop_delay_ms, bound);
    }
    assert_eq!(parse_export_at("23:59Z"), Some(86_340));
}

/// Spec: CONFIG 3.4 (`routers`, `broker_factories` and `flip_strategy_factories`: `[]` by default; an address named
/// twice, `book.address` included, and a `broker_factory` that is not in `broker_factories` refuse the start)
#[test]
fn an_address_named_twice_and_an_unlisted_broker_factory_are_refused() {
    let none = chain_with(56, "");
    assert_eq!(none.sources(), Sources::default());
    let [book, router, factory, flips, second_router] =
        ["11", "22", "33", "44", "55"].map(|byte| format!("0x{}", byte.repeat(20)));
    let cases = [
        (&second_router, &router, "routers[1]"),
        (&second_router, &book, "routers[1]"),
        (&factory, &router, "broker_factories[0]"),
        (&flips, &factory, "flip_strategy_factories[0]"),
    ];
    for (from, to, key) in cases {
        let text = EXAMPLE.replacen(from, to, 1);
        let path = invalid_path(parse(&text, &example_env()));
        assert_eq!(path, format!("chains[0].{key}"), "{from} as {to}");
    }
    let unlisted = EXAMPLE.replace(
        &format!("broker_factory = \"{factory}\""),
        &format!("broker_factory = \"{second_router}\""),
    );
    assert_eq!(
        invalid_path(parse(&unlisted, &example_env())),
        "chains[0].flip_strategy_factories[0].broker_factory"
    );
}

/// Spec: CONFIG 3.4 (`rpc_ws`: empty, or one entry per `rpc_http` entry, `""` for a provider without one), 1 (a wrong
/// type is refused with the key's path, never its value)
#[test]
fn rpc_ws_is_one_entry_per_provider() {
    let line = "rpc_ws = [\"${BSC_WS_1}\", \"\", \"ws://c.example\"]";
    let config = parse(EXAMPLE, &example_env()).unwrap();
    let ws = &config.chains[0].rpc_ws;
    assert_eq!(ws.of(0), Some("wss://a.example/key1"));
    assert_eq!((ws.of(1), ws.of(2)), (None, Some("ws://c.example")));
    let none = EXAMPLE.replace(line, "");
    let ws = parse(&none, &example_env()).unwrap().chains[0]
        .rpc_ws
        .clone();
    assert_eq!((ws.of(0), ws.entries().len()), (None, 0));
    let refused = [
        ("rpc_ws = [\"ws://a\", \"\"]", "chains[0].rpc_ws"),
        (
            "rpc_ws = [\"ws://a\", \"https://b\", \"\"]",
            "chains[0].rpc_ws[1]",
        ),
        ("rpc_ws = \"${BSC_WS_1}\"", "chains[0].rpc_ws"),
    ];
    for (written, path) in refused {
        let text = EXAMPLE.replace(line, written);
        let error = parse(&text, &example_env()).unwrap_err();
        assert!(!error.to_string().contains("example"), "{error}");
        assert_eq!(invalid_path(Err(error)), path, "{written}");
    }
}

fn chain_with(chain_id: u64, extra: &str) -> ChainConfig {
    let text = format!(
        "[database]\nurl = \"postgres://h/d\"\n[[chains]]\nchain_id = {chain_id}\nname = \"c\"\n\
         rpc_http = [\"http://x\"]\n{extra}[chains.book]\naddress = \"0x{}\"\nstart_block = 1\n",
        "11".repeat(20)
    );
    parse(&text, &BTreeMap::new()).unwrap().chains.remove(0)
}

/// Spec: CONFIG 3.4 (`live.fetch_hedge_ms` 1,000, `live.logs_bloom` off and `live.push_headers` on on every chain), 3.5
/// (by chain: BSC 56 and 97 take 300 ms, 20, 200, 64, 3,000 and 3,000 ms; Robinhood Chain 4663 250 ms, 100, 300, 512, 2,000 and 1,000 ms; Base 8453 300 ms, 50, 200,
/// 256, 2,000 and 1,000 ms; every other chain 1,500 ms, 20, 20, 64, 30,000 and 60,000 ms; a key set in the config
/// overrides its default)
#[test]
fn live_keys_default_by_chain() {
    for (chain_id, poll, head_lag, lag, queue, silence, finalized) in [
        (56, 300, 20, 200, 64, 3_000, 3_000),
        (97, 300, 20, 200, 64, 3_000, 3_000),
        (4663, 250, 100, 300, 512, 2_000, 1_000),
        (8453, 300, 50, 200, 256, 2_000, 1_000),
        (1, 1_500, 20, 20, 64, 30_000, 60_000),
        (11_155_111, 1_500, 20, 20, 64, 30_000, 60_000),
        (31_337, 1_500, 20, 20, 64, 30_000, 60_000),
    ] {
        let chain = chain_with(chain_id, "");
        let live = chain.live_settings();
        assert_eq!(
            (
                chain.poll_ms(),
                chain.max_head_lag_blocks(),
                live.max_lag_blocks,
                live.queue_blocks,
                live.ws_silence_ms,
                live.finalized_poll_ms,
                live.fetch_hedge_ms,
                (live.logs_bloom, live.push_headers)
            ),
            (
                poll,
                head_lag,
                lag,
                queue,
                silence,
                finalized,
                1_000,
                (false, true)
            ),
            "chain {chain_id}"
        );
    }
    for chain_id in [56, 4663, 8453, 1] {
        let set = chain_with(
            chain_id,
            "max_head_lag_blocks = 5\n[chains.fetch]\npoll_ms = 900\n[chains.live]\nmax_lag_blocks = 7\n\
             queue_blocks = 9\nws_silence_ms = 800\nfinalized_poll_ms = 700\nfetch_hedge_ms = 0\n\
             logs_bloom = true\npush_headers = false\n",
        );
        assert_eq!(
            (set.poll_ms(), set.max_head_lag_blocks()),
            (900, 5),
            "chain {chain_id}"
        );
        assert_eq!(
            set.live_settings(),
            crate::config::LiveSettings {
                max_lag_blocks: 7,
                queue_blocks: 9,
                ws_silence_ms: 800,
                finalized_poll_ms: 700,
                fetch_hedge_ms: 0,
                logs_bloom: true,
                push_headers: false
            },
            "chain {chain_id}"
        );
    }
}

/// Spec: CONFIG 3.4 (`live.push_empty_blocks`, the name of `live.push_headers` up to v0.16, is read as it)
#[test]
fn a_configuration_with_the_earlier_name_of_push_headers_is_read() {
    let set = |line: &str| chain_with(4663, &format!("[chains.live]\n{line}\n")).live_settings();
    assert!(set("push_empty_blocks = true").push_headers);
    assert!(!set("push_empty_blocks = false").push_headers);
}

/// Spec: CONFIG 3.5 (`max_head_lag_blocks` by chain: 20 on BSC and Ethereum, 100 on Robinhood Chain, 50 on Base; a
/// key set overrides it); SYNC 3.2 (a provider more than `max_head_lag_blocks` behind the others is quarantined: the agreement's
/// bound)
#[test]
fn the_agreements_lag_bound_is_the_chains() {
    let bound = |chain_id: u64, extra: &str| {
        crate::rpc::agree::Settings::of(&chain_with(chain_id, extra)).max_head_lag
    };
    assert_eq!(
        (
            bound(56, ""),
            bound(1, ""),
            bound(4663, ""),
            bound(8453, ""),
            bound(4663, "max_head_lag_blocks = 7\n")
        ),
        (20, 20, 100, 50, 7)
    );
}

/// Spec: CONFIG 3.4 (ranges: `fetch.poll_ms` 100 to 60,000, `live.max_lag_blocks` 1 to 100,000, `live.queue_blocks` 4
/// to 10,000, `live.ws_silence_ms` and `live.finalized_poll_ms` 500 to 600,000, `live.fetch_hedge_ms` 0 to 60,000;
/// unknown `[chains.live]` keys refused)
#[test]
fn live_keys_are_checked() {
    let refused = [
        ("[chains.fetch]\npoll_ms = 99\n", "chains[0].fetch.poll_ms"),
        (
            "[chains.live]\nmax_lag_blocks = 0\n",
            "chains[0].live.max_lag_blocks",
        ),
        (
            "[chains.live]\nmax_lag_blocks = 100001\n",
            "chains[0].live.max_lag_blocks",
        ),
        (
            "[chains.live]\nqueue_blocks = 3\n",
            "chains[0].live.queue_blocks",
        ),
        (
            "[chains.live]\nqueue_blocks = 10001\n",
            "chains[0].live.queue_blocks",
        ),
        (
            "[chains.live]\nws_silence_ms = 499\n",
            "chains[0].live.ws_silence_ms",
        ),
        (
            "[chains.live]\nfinalized_poll_ms = 600001\n",
            "chains[0].live.finalized_poll_ms",
        ),
        (
            "[chains.live]\nfetch_hedge_ms = 60001\n",
            "chains[0].live.fetch_hedge_ms",
        ),
        ("[chains.live]\nmode = 1\n", "chains[0].live"),
    ];
    for (extra, path) in refused {
        let text = format!(
            "[database]\nurl = \"postgres://h/d\"\n[[chains]]\nchain_id = 56\nname = \"c\"\n\
             rpc_http = [\"http://x\"]\n[chains.book]\naddress = \"0x{}\"\nstart_block = 1\n{extra}",
            "11".repeat(20)
        );
        let refusal = invalid_path(parse(&text, &BTreeMap::new()));
        assert!(refusal.starts_with(path), "{extra}: {refusal}");
    }
}
